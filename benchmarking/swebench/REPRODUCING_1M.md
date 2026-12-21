# Reproducing the 1M-Scale Multi-Turn RL Benchmark on GKE

> [!WARNING]
> **Cost warning:** The full-scale tier in this guide provisions roughly 12,230 vCPUs of Compute Engine nodes (`536 × c3-standard-22-lssd`, `8 × c3-standard-44`, and `1 × c3-standard-88`), ~55 TB of Artifact Registry storage, a 2 TiB Persistent Disk for PostgreSQL, and a Cloud Storage snapshot bucket. Start with a small 4-node smoke test before scaling up, and run [Step 9: Teardown](#step-9-teardown) as soon as your run finishes so resources do not stay active.

This guide shows how to set up, run, verify, and tear down the multi-turn reinforcement learning (RL) benchmark at over one million concurrent active sandboxes across 36,000+ unique container images on a single Google Kubernetes Engine (GKE) cluster.

---

## Software versions and dependencies

This guide uses `gke-labs/env-rl` together with a pinned commit of [`gke-labs/substrate-rl`](https://github.com/gke-labs/substrate-rl) (the RL frontier dev stream of Agent Substrate). `env-rl`'s `go.mod` pins upstream `go.ate.dev/substrate v1.0.0`. The uniform `536 × c3-standard-22-lssd` (`11,792` vCPUs) layout below is a clean single-family target; the exact control-plane sizing, GKE Image Streaming settings, shard layout, and pacing flags were verified on a 628-node mixed (`n2-standard-16` + `c3-standard-22`) cluster of equivalent worker capacity (`11,800` worker vCPUs):

| Repository | Pinned commit | What it provides for this benchmark |
| :--- | :--- | :--- |
| `gke-labs/env-rl` (this repo) | `12c50c2f3b419291ee3a409df16825dc189f0a76` | `ate-env` CLI, `ate-env-api`, `ate-env-guest`, and `swebench-loader` (`run-in-cluster.sh`, `plan-placement`, built-in `workload-rl-think`) |
| [`gke-labs/substrate-rl`](https://github.com/gke-labs/substrate-rl) | `4093d80e67f357434394dfff039ef98fd12dc15f` | Substrate control plane, `atelet`, `ateworker-gvisor`, and the RL scale components listed below |

The full 1M-scale run relies on these components carried in `gke-labs/substrate-rl` at the pinned commit above:

- **Bundled image provider plugin for GKE Image Streaming** (`_fork/extern/image-provider-plugin-riptide/`): streams container image layers on demand through GKE's `gcfsd-v2` and `containerd-gcfs-grpc`.
- **Worker overcommit via `ActorTemplate` `resources.requests`** (`substrate-rl#23`): lets operators who set `WorkerPool` `spec.template.resources.limits` book smaller active requests during scheduling while enforcing higher burst `limits` (optional when `WorkerPool` leaves limits unset, as in Step 4.2).
- **Scope-level authz cache and worker cache indices** (`substrate-rl#22`): caches authorization checks per atespace with `--authz-cache-ttl=5m`.
- **`ActorTemplateReconciler` leader election** (`substrate-rl#36`): runs template reconciliation on a single elected `ate-api-server` replica instead of every replica scanning 36,000+ derived templates.
- **Router idle timeouts** (`substrate-rl#24`) and **`atelet` `tmpfs` high-watermark snapshot detach** (`substrate-rl#49`): bound router memory and prevent `tmpfs` exhaustion during parked-snapshot bursts.

---

## How the benchmark works

The benchmark simulates a 3-step multi-turn RL training loop with no model server:

1. **Cold start (Step 1):** 16 parallel `swebench-loader` Jobs create ~2,190,000 sandboxes (60 rollouts each across ~36,500 unique container images), keeping up to `16 × 66,000 = 1,056,000` sandboxes active at once using a per-shard `-width` slot pool. Each sandbox runs a fast startup check (`probe`), sleeps for simulated model think time (`THINK=180s`), runs a lightweight command (`act`), and suspends locally (`-park suspend-async -park-each`) so the next sandbox in the shard can take its slot.
2. **Warm resume turns (Steps 2 and 3):** Every sandbox wakes from its local `tmpfs` checkpoint, runs the next turn, sleeps for `THINK=180s`, and suspends again.
3. **Cleanup:** After Step 3 finishes, every sandbox is deleted so zero actors or worker assignments remain in PostgreSQL.

```text
swebench-loader (16 Jobs, -width 66000 each = 1,056,000 max concurrent)
        │  gRPC (-connections 64)
        ▼
  ate-env-api (14 pods)
        │  gRPC + mTLS
        ├──► ate-api-server (10 pods) ──► PostgreSQL (1 dedicated node)
        │
        └──► atenet-router (12 pods)  ──► Worker nodes (536 × c3-standard-22-lssd, 11,792 vCPUs)
                                           ├── atelet (checkpoint/restore on tmpfs)
                                           ├── image-provider-riptide (gcfsd-v2 streaming)
                                           └── ateworker-gvisor (10,240 worker pods across 64 domains)
```

---

## Before you start

Read these notes before provisioning a cluster:

- **Use GKE Container-Optimized OS (`COS_CONTAINERD`) nodes.** The bundled GKE Image Streaming plugin invokes `/home/kubernetes/bin/gcfsd-v2` and `/home/kubernetes/bin/containerd-gcfs-grpc`, which GKE preinstalls on `COS_CONTAINERD` nodes.
- **Mirror your 36,000+ images into a same-region Artifact Registry first.** Pulling ~55 TB across the public internet hits upstream rate limits and adds cross-region latency.
- **Turn off GKE Image Streaming disk layer caching (`ENABLE_GCFS_LAYER_CACHING=false`).** With 36,000+ unique images, storing full uncompressed layers on node disks fills disks and slows cold starts. Stream directly from same-region Artifact Registry instead.
- **Enable the `ImageProviderPlugin` preview gate.** Pass `--preview=ImageProviderPlugin` to `ate-setup`. Without it, `atelet` ignores `/run/ate/image-provider.sock` and pulls full images to disk.
- **Mount `tmpfs` at `/var/lib/ate/snapshots` and set `--snapshot-upload-delay=30m` on `atelet`.** Multi-turn RL suspends and resumes on the same node between steps. Keeping checkpoints in `tmpfs` keeps resumes fast and avoids object-storage upload storms during active turns.
- **Always pass `-park-each` with `-mode steps -park suspend-async`.** Without `-park-each`, `swebench-loader` tries to keep all ~2.19M sandboxes awake at once and runs out of worker capacity on Step 1.
- **Pre-expand shards round-robin (`-rollouts 1`).** Passing `-rollouts 60` directly in `-mode steps` sends 60 cold boots of image 1 to the same domain at once. Pre-expanding round-robin across 16 shards (Step 5.3) spreads images evenly across the fleet.
- **Restart `ate-env-api` whenever you resize `ate-api-server`.** `ate-env-api` holds persistent HTTP/2 gRPC connections to `ate-api-server`. Restarting `ate-env-api` after changing `ate-api-server` replicas spreads connections evenly across every API server pod.

### Local tools and GCP prerequisites

Install these tools on your workstation and ensure `${HOME}/go/bin` is on your `PATH`:

| Tool | Minimum version | Purpose |
| :--- | :--- | :--- |
| `gcloud` | latest | Create the GKE cluster, node pools, Artifact Registry, and Cloud Storage bucket |
| `kubectl` | 1.31+ | Apply manifests, check DaemonSets, and query PostgreSQL |
| `kustomize` | 5.x | Render the bundled GKE Image Streaming plugin manifests |
| `ko` | 0.17+ | Build and push Substrate, the GKE Image Streaming plugin, `ate-env-api`, and `swebench-loader` images |
| `go` | 1.27+ | Run `ate-setup`, `ate-env`, `kubectl-ate`, and `swebench-loader` |
| `python3` | **3.11+** | Patch manifests, split shards, and run the verifier (3.11+ is required for `datetime.fromisoformat` on Go nanosecond timestamps) |

Before creating the cluster, verify your GCP project has:

- **Enabled APIs:** `container.googleapis.com`, `artifactregistry.googleapis.com`, `storage.googleapis.com`, `compute.googleapis.com`, and `iam.googleapis.com`.
- **Quotas in your target region/zones:** ~12,250 C3 vCPUs (spread across zones if needed), 804,000 GB of C3 Local SSD quota (`LOCAL_SSD_TOTAL_GB_PER_VM_FAMILY`: 536 nodes × 4 × 375 GB = 2,144 disks), 2+ TiB `pd-balanced` disk, and a `/15` secondary Pod CIDR.
- **IAM permissions:** The GKE node service account needs `roles/artifactregistry.reader` on your Artifact Registry repository so `gcfsd-v2` and `kubelet` can pull images. On GKE, `ate-api-server` impersonates a dedicated snapshot-transfer Google service account (`ate-snapshot-transfer`), which needs `roles/storage.objectAdmin` and `roles/storage.legacyBucketReader` on `${BUCKET}` (Step 1 creates and binds this account).

Export your shared variables and check out the pinned commits:

```bash
export PROJECT_ID="your-gcp-project"
export REGION="us-central1"
export ZONE="us-central1-b"
export CLUSTER="substrate-rl-1m"
export REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/substrate-rl"
export BUCKET="your-substrate-snapshots-bucket"
export KO_DOCKER_REPO="${REPO}"
export PATH="${HOME}/go/bin:${PATH}"

export SUBSTRATE_RL_SHA="4093d80e67f357434394dfff039ef98fd12dc15f"
export ENV_RL_SHA="12c50c2f3b419291ee3a409df16825dc189f0a76"

# Enable required APIs
gcloud services enable \
  container.googleapis.com \
  artifactregistry.googleapis.com \
  storage.googleapis.com \
  compute.googleapis.com \
  iam.googleapis.com \
  --project="${PROJECT_ID}"

# Clone both repositories and check out the pinned commits
git clone https://github.com/gke-labs/substrate-rl.git
git -C substrate-rl checkout "${SUBSTRATE_RL_SHA}"

git clone https://github.com/gke-labs/env-rl.git
git -C env-rl checkout "${ENV_RL_SHA}"

export SUBSTRATE_RL_DIR="$(pwd)/substrate-rl"
export ENV_RL_DIR="$(pwd)/env-rl"
```

---

## Step 1: Create the GKE cluster and node pools

GKE 1.37+ serves `PodCertificateRequest` and `ClusterTrustBundle` by default. On GKE 1.36, pass `--enable-kubernetes-unstable-apis` when creating the cluster (see [`docs/deployment.md`](../../docs/deployment.md) for the exact version requirements).

### Cluster layout

| Node pool | Role | Machine type | Full scale | Smoke-test scale | Labels and taints |
| :--- | :--- | :--- | ---: | ---: | :--- |
| `rl-workers` | gVisor sandbox workers | `c3-standard-22-lssd` | 536 nodes (`11,792` vCPUs) | 4 nodes (`88` vCPUs) | `ate.dev/sandboxClass=gvisor` (`NoSchedule`) |
| `ate-control-plane` | `ate-api-server`, `atenet-router`, `ate-env-api`, `ate-controller`, loader Jobs | `c3-standard-44` | 8 nodes (`352` vCPUs) | 1 node (`44` vCPUs) | `ate.dev/workloadType=ate-system-infra:NoSchedule` |
| `ate-postgres` | Dedicated PostgreSQL primary | `c3-standard-88` | 1 node (`88` vCPUs) | 1 node (`c3-standard-44`) | `ate.dev/workloadType=ate-postgres:NoSchedule` |

> [!NOTE]
> C3 local NVMe SSDs are only available on `-lssd` machine types (`c3-standard-22-lssd`). If you need to split 536 worker nodes across multiple zones for quota, or mix machine families (such as `n2-standard-16` and `c3-standard-22-lssd`), create additional worker node pools with the same `ate.dev/sandboxClass=gvisor` label and taint, then generate their `WorkerPool` manifests with `ate-env manifest workerpool --domain-offset`.

Create the registry, snapshot bucket, cluster, and node pools. Pick either the full-scale or smoke-test preset at the top so the cluster, PostgreSQL node, and Steps 3–4 control-plane sizing stay consistent:

```bash
# Full-scale preset (536 workers, 8 CP nodes, c3-standard-88 Postgres):
export WORKER_NODES=536
export CP_NODES=8
export PG_MACHINE_TYPE="c3-standard-88"
export CLUSTER_SIZE="size10"

# Smoke-test preset (uncomment instead of the 4 lines above for a small 4-node test):
# export WORKER_NODES=4
# export CP_NODES=1
# export PG_MACHINE_TYPE="c3-standard-44"
# export CLUSTER_SIZE="size0"

# 1. Create the Artifact Registry repo, configure Docker/ko push auth, and create the snapshot bucket
gcloud artifacts repositories create substrate-rl \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --repository-format=docker

gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

gcloud storage buckets create "gs://${BUCKET}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}"

# Grant the default Compute Engine node service account Artifact Registry pull access
# (replace with your custom node service account if you pass --service-account).
PROJECT_NUM="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
NODE_SA="${PROJECT_NUM}-compute@developer.gserviceaccount.com"

gcloud artifacts repositories add-iam-policy-binding substrate-rl \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --member="serviceAccount:${NODE_SA}" \
  --role="roles/artifactregistry.reader"

# Create the snapshot-transfer Google service account required by ate-setup on GKE,
# allow ate-api-server's Workload Identity to impersonate it, and grant bucket access.
export SNAPSHOT_TRANSFER_GSA="ate-snapshot-transfer"
TRANSFER_SA="${SNAPSHOT_TRANSFER_GSA}@${PROJECT_ID}.iam.gserviceaccount.com"
API_WI_MEMBER="principal://iam.googleapis.com/projects/${PROJECT_NUM}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/ate-system/sa/ate-api-server"

gcloud iam service-accounts create "${SNAPSHOT_TRANSFER_GSA}" \
  --project="${PROJECT_ID}" \
  --display-name="Agent Substrate snapshot transfer"

gcloud iam service-accounts add-iam-policy-binding "${TRANSFER_SA}" \
  --project="${PROJECT_ID}" \
  --member="${API_WI_MEMBER}" \
  --role="roles/iam.serviceAccountTokenCreator"

for member in "serviceAccount:${TRANSFER_SA}" "${API_WI_MEMBER}"; do
  for role in "roles/storage.objectAdmin" "roles/storage.legacyBucketReader"; do
    gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
      --member="${member}" \
      --role="${role}"
  done
done

# 2. Create the GKE cluster (omit --enable-kubernetes-unstable-apis on GKE 1.37+)
#    A /15 secondary Pod CIDR (131,072 IPs) with --max-pods-per-node=64 (/25 = 128 IPs/node)
#    uses ~71,424 IPs across 536 worker nodes plus control-plane pools and leaves safe headroom
#    above the ~30 pods per worker node (up to 20 workers + 3 Substrate + 6-8 GKE system pods).
gcloud container clusters create "${CLUSTER}" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}" \
  --release-channel=rapid \
  --cluster-version=1.36 \
  --image-type=COS_CONTAINERD \
  --machine-type=e2-standard-4 \
  --num-nodes=2 \
  --workload-pool="${PROJECT_ID}.svc.id.goog" \
  --enable-ip-alias \
  --cluster-ipv4-cidr=/15 \
  --enable-kubernetes-unstable-apis=certificates.k8s.io/v1beta1/podcertificaterequests,certificates.k8s.io/v1beta1/clustertrustbundles

gcloud container clusters get-credentials "${CLUSTER}" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}"

# 3. Create the dedicated control-plane node pool
gcloud container node-pools create ate-control-plane \
  --project="${PROJECT_ID}" \
  --cluster="${CLUSTER}" \
  --zone="${ZONE}" \
  --image-type=COS_CONTAINERD \
  --machine-type=c3-standard-44 \
  --num-nodes="${CP_NODES}" \
  --node-labels=ate.dev/workloadType=ate-system-infra \
  --node-taints=ate.dev/workloadType=ate-system-infra:NoSchedule

# 4. Create the dedicated PostgreSQL node pool
gcloud container node-pools create ate-postgres \
  --project="${PROJECT_ID}" \
  --cluster="${CLUSTER}" \
  --zone="${ZONE}" \
  --image-type=COS_CONTAINERD \
  --machine-type="${PG_MACHINE_TYPE}" \
  --num-nodes=1 \
  --node-labels=ate.dev/workloadType=ate-postgres \
  --node-taints=ate.dev/workloadType=ate-postgres:NoSchedule

# 5. Create the gVisor worker node pool (c3-standard-22-lssd has 4 fixed local NVMe SSDs;
#    verified localSsdCount: 4 on GKE)
gcloud container node-pools create rl-workers \
  --project="${PROJECT_ID}" \
  --cluster="${CLUSTER}" \
  --zone="${ZONE}" \
  --image-type=COS_CONTAINERD \
  --machine-type=c3-standard-22-lssd \
  --ephemeral-storage-local-ssd=count=4 \
  --num-nodes="${WORKER_NODES}" \
  --max-pods-per-node=64 \
  --node-labels=ate.dev/sandboxClass=gvisor,rl-pool=workers \
  --node-taints=ate.dev/sandboxClass=gvisor:NoSchedule
```

---

## Step 2: Prepare worker nodes

Every worker node needs three host-level settings before `atelet` and the GKE Image Streaming plugin start:

1. **Larger Linux kernel tables:** Raise ARP neighbor table limits (`gc_thresh1..3`) and `fs.inotify.max_user_instances` so each node can run hundreds of active gVisor sandboxes.
2. **`tmpfs` for local checkpoints:** Mount a memory-backed `tmpfs` (`size=55%`) at `/var/lib/ate/snapshots` so local suspend and resume stay in memory without touching disk.
3. **Local NVMe SSD bind-mount for GKE Image Streaming:** Bind-mount `/mnt/stateful_partition/kube-ephemeral-ssd/ate-riptide-gcfs` onto `/var/lib/ate/image-plugin-cache/riptide-gcfs`. The script fails loudly if the local SSD mount is missing so GKE Image Streaming never falls back silently to the boot disk.

Create the `ate-system` namespace, apply `rl-worker-node-prep`, and wait for every worker node to finish before installing Substrate:

```bash
kubectl create namespace ate-system --dry-run=client -o yaml | kubectl apply -f -

cat <<'EOF' | kubectl apply -f -
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: rl-worker-node-prep
  namespace: ate-system
spec:
  selector:
    matchLabels:
      app: rl-worker-node-prep
  template:
    metadata:
      labels:
        app: rl-worker-node-prep
    spec:
      hostPID: true
      hostNetwork: true
      nodeSelector:
        ate.dev/sandboxClass: gvisor
      tolerations:
      - key: ate.dev/sandboxClass
        operator: Exists
        effect: NoSchedule
      containers:
      - name: prep
        image: busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662
        securityContext:
          privileged: true
        command:
        - /bin/sh
        - -ec
        - |
          nsenter -t 1 -m -u -i -n -- /bin/sh -ec '
            # 1. Raise kernel neighbor and inotify limits
            sysctl -w net.ipv4.neigh.default.gc_thresh1=4096
            sysctl -w net.ipv4.neigh.default.gc_thresh2=16384
            sysctl -w net.ipv4.neigh.default.gc_thresh3=32768
            sysctl -w fs.inotify.max_user_instances=131072
            sysctl -w fs.inotify.max_user_watches=1048576

            # 2. Mount tmpfs for local suspend/resume checkpoints
            mkdir -p /var/lib/ate/snapshots
            if ! mountpoint -q /var/lib/ate/snapshots; then
              mount -t tmpfs -o size=55%,mode=0755 tmpfs /var/lib/ate/snapshots
            fi

            # 3. Require local NVMe SSD and bind-mount it for GKE Image Streaming state
            if [ ! -d /mnt/stateful_partition/kube-ephemeral-ssd ]; then
              echo "ERROR: /mnt/stateful_partition/kube-ephemeral-ssd is missing (check -lssd machine type and --ephemeral-storage-local-ssd)" >&2
              exit 1
            fi
            mkdir -p /mnt/stateful_partition/kube-ephemeral-ssd/ate-riptide-gcfs
            mkdir -p /var/lib/ate/image-plugin-cache/riptide-gcfs
            if ! mountpoint -q /var/lib/ate/image-plugin-cache/riptide-gcfs; then
              mount --bind /mnt/stateful_partition/kube-ephemeral-ssd/ate-riptide-gcfs /var/lib/ate/image-plugin-cache/riptide-gcfs
            fi
          '
          sleep infinity
EOF

kubectl -n ate-system rollout status ds/rl-worker-node-prep --timeout=300s
```

> [!NOTE]
> **Nodes added later:** If you scale up the worker pool after Step 3, `atelet` or `image-provider-riptide` can start on a new node before `rl-worker-node-prep` creates the `tmpfs` and SSD bind-mounts. After adding nodes, wait for `rl-worker-node-prep` to report Ready on the new nodes and delete the `atelet` and `image-provider-riptide` pods on those nodes so they restart over the prepared mounts.

---

## Step 3: Install Agent Substrate (`substrate-rl`) and GKE Image Streaming

### 3.1 Install the control plane and `atelet`

From the `substrate-rl` checkout (at the pinned commit from Step 0), run `ate-setup`:

- `--cluster-size="${CLUSTER_SIZE}"` (`size10` for full scale; `size0` for the 4-node smoke test on `c3-standard-44`). `size10` applies the large PostgreSQL config (`80 vCPU` request, `140 GiB` RAM on `c3-standard-88`, `max_wal_size=16GB`, `autovacuum_max_workers=6`, `random_page_cost=1.1`), pins `ATE_API_POSTGRES_POOL_MAX_CONNS=64`, and raises `podcertificate-controller` rate limits.
- `--cordon-system-infra-components` schedules control-plane pods onto `ate-control-plane` (`ate.dev/workloadType=ate-system-infra`) and PostgreSQL onto `ate-postgres` (`ate.dev/workloadType=ate-postgres`).
- `--preview=ImageProviderPlugin` tells `atelet` to prepare images via `/run/ate/image-provider.sock` whenever the GKE Image Streaming plugin is running.
- `--sandbox-classes=gvisor` skips microVM guest asset staging (`gs://<bucket>-assets`) on this gVisor-only cluster.
- `--gcp-project-id`, `--snapshot-location`, and `--snapshot-transfer-gsa-name` wire GCS snapshot storage and credential exchange (all three are required by `ate-setup` on GKE).
- `--ingress-allowed-spiffe-ids` puts `ate-env-api` on `atenet-router`'s mTLS allow-list.
- `--credential-provider='{"enabled":false}'` disables egress credential injection (required by `ate-setup` unless you pass a credential provider or `--no-atenet-egress`).

```bash
cd "${SUBSTRATE_RL_DIR}"

go run ./cmd/ate-setup \
  --gcp-project-id="${PROJECT_ID}" \
  --snapshot-location="gs://${BUCKET}/ate-system/" \
  --snapshot-transfer-gsa-name="${SNAPSHOT_TRANSFER_GSA:-ate-snapshot-transfer}" \
  --cluster-size="${CLUSTER_SIZE}" \
  --ateapi-postgres-pool-max-conns=64 \
  --cordon-system-infra-components \
  --preview=ImageProviderPlugin \
  --ingress-allowed-spiffe-ids="spiffe://cluster.local/ns/ate-env/sa/ate-env-api" \
  --credential-provider='{"enabled":false}' \
  --rollout-timeout=300s \
  deploy ate-system \
  --sandbox-classes=gvisor
```

Publish `ateworker-gvisor` and record the digest-pinned image reference it prints (used in Step 4):

```bash
go run ./cmd/ate-setup publish worker-images
```

Confirm that `ate-setup` wired `--preview=ImageProviderPlugin` onto the `atelet` container (not `objectstore-plugin`), `--ingress-allowed-spiffe-ids` onto `atenet-router`, and `ATE_API_POSTGRES_POOL_MAX_CONNS=64` into `ate-api-server-envvars`:

```bash
kubectl -n ate-system get ds atelet -o jsonpath='{.spec.template.spec.containers[?(@.name=="atelet")].args}{"\n"}'
kubectl -n ate-system get deploy atenet-router -o jsonpath='{.spec.template.spec.containers[?(@.name=="atenet-router")].args}{"\n"}'
kubectl -n ate-system get cm ate-api-server-envvars -o jsonpath='{.data.ATE_API_POSTGRES_POOL_MAX_CONNS}{"\n"}'
```

### 3.2 Size the control plane and tune flags

Both `ate-api-server` and `atelet` run `objectstore-plugin` as a native sidecar (`initContainers` with `restartPolicy: Always`), and `atenet-router` runs both `atenet-router` and `envoy` in `containers`. The commands below always match containers by name so they stay safe regardless of container order:

| Component | Container | Full scale (replicas / CPU req-lim) | Smoke test (replicas / CPU req-lim) | Key settings |
| :--- | :--- | :--- | :--- | :--- |
| `ate-api-server` | `ate-api-server` | `10` / `4-8` | `2` / `2-4` | `ATE_API_POSTGRES_POOL_MAX_CONNS=64` (set by `ate-setup`), `--authz-cache-ttl=5m`, `--template-reconciler-workers=20` |
| `atenet-router` | `atenet-router` / `envoy` | `12` / `2-8` and `6-16` | `2` / `1-2` and `2-4` | `--ingress-allowed-spiffe-ids` (set by `ate-setup`) |
| `ate-env-api` (Step 4.1) | `ate-env-api` | `14` / `4-4` | `2` / `2-4` | `-router-pool-size=16`, `-wake-budget=5m`, `-reactive-wake=false` |
| `ate-controller` | `ate-controller` | `1` / default | `1` / default | default |
| `postgres` | `postgres` | `1` / `80` req (`140 GiB` from `size10`) | `1` / default (`size0`) | `2 TiB` (full) or `500 GiB` (smoke), `max_connections=1000`, `max_wal_size=16GB`, `synchronous_commit=on`, `autovacuum=on` |
| `atelet` | `atelet` | DaemonSet / default | DaemonSet / default | `--preview=ImageProviderPlugin` (set by `ate-setup`), `--snapshot-upload-delay=30m` |

Export either the full-scale or smoke-test sizing variables, then apply the updates (re-apply these if you re-run `ate-setup deploy` later, because `ate-setup` overwrites Deployment and ConfigMap specs):

```bash
# Full-scale preset (fits 8 x c3-standard-44 control-plane pool):
export API_REPLICAS=10 API_CPU_REQ=4 API_CPU_LIM=8
export ROUTER_REPLICAS=12 ROUTER_CPU_REQ=2 ROUTER_CPU_LIM=8 ENVOY_CPU_REQ=6 ENVOY_CPU_LIM=16
export ENV_API_REPLICAS=14 ENV_API_CPU_REQ=4 ENV_API_CPU_LIM=4
export PG_PVC_SIZE="2Ti"

# Smoke-test preset (uncomment instead of the 4 lines above; 14 vCPUs requested fits 1 x c3-standard-44):
# export API_REPLICAS=2 API_CPU_REQ=2 API_CPU_LIM=4
# export ROUTER_REPLICAS=2 ROUTER_CPU_REQ=1 ROUTER_CPU_LIM=2 ENVOY_CPU_REQ=2 ENVOY_CPU_LIM=4
# export ENV_API_REPLICAS=2 ENV_API_CPU_REQ=2 ENV_API_CPU_LIM=4
# export PG_PVC_SIZE="500Gi"

# 1. Size ate-api-server and add authz cache + reconciler flags
kubectl -n ate-system get deploy ate-api-server -o json \
  | python3 -c '
import json, os, sys
d = json.load(sys.stdin)
d["spec"]["replicas"] = int(os.environ["API_REPLICAS"])
c = next(c for c in d["spec"]["template"]["spec"]["containers"] if c["name"] == "ate-api-server")
res = c.setdefault("resources", {})
res.setdefault("requests", {})["cpu"] = os.environ["API_CPU_REQ"]
res.setdefault("limits", {})["cpu"] = os.environ["API_CPU_LIM"]
args = c.setdefault("args", [])
for flag in ("--authz-cache-ttl=5m", "--template-reconciler-workers=20"):
    key = flag.split("=")[0]
    args = [a for a in args if not a.startswith(key + "=")]
    args.append(flag)
c["args"] = args
print(json.dumps(d))
' | kubectl apply -f -

# 2. Scale atenet-router and size both atenet-router and envoy containers
kubectl -n ate-system get deploy atenet-router -o json \
  | python3 -c '
import json, os, sys
d = json.load(sys.stdin)
d["spec"]["replicas"] = int(os.environ["ROUTER_REPLICAS"])
sizing = {
    "atenet-router": (os.environ["ROUTER_CPU_REQ"], os.environ["ROUTER_CPU_LIM"]),
    "envoy": (os.environ["ENVOY_CPU_REQ"], os.environ["ENVOY_CPU_LIM"]),
}
for c in d["spec"]["template"]["spec"]["containers"]:
    if c["name"] in sizing:
        req, lim = sizing[c["name"]]
        res = c.setdefault("resources", {})
        res.setdefault("requests", {})["cpu"] = req
        res.setdefault("limits", {})["cpu"] = lim
print(json.dumps(d))
' | kubectl apply -f -

# 3. Raise PostgreSQL max_connections to 1000 (covers full-scale 10 API pods x 64 pool + overhead,
#    as well as the 2-pod smoke preset) and expand the Postgres PVC to PG_PVC_SIZE if smaller.
kubectl -n ate-system get cm postgres-config -o json \
  | python3 -c '
import json, re, sys
cm = json.load(sys.stdin)
conf = cm["data"]["postgresql.conf"]
if re.search(r"^\s*max_connections\s*=", conf, re.MULTILINE):
    conf = re.sub(r"max_connections\s*=\s*\d+", "max_connections = 1000", conf)
else:
    conf = conf.rstrip() + "\nmax_connections = 1000\n"
cm["data"]["postgresql.conf"] = conf
print(json.dumps(cm))
' | kubectl apply -f -

PG_PVC="$(kubectl -n ate-system get pvc -l app=postgres -o jsonpath='{.items[0].metadata.name}')"
kubectl -n ate-system patch pvc "${PG_PVC}" --type merge -p "{\"spec\":{\"resources\":{\"requests\":{\"storage\":\"${PG_PVC_SIZE}\"}}}}"
kubectl -n ate-system rollout restart sts/postgres
kubectl -n ate-system rollout status sts/postgres --timeout=300s

# 4. Delay background snapshot uploads on the atelet container so local suspend stays in tmpfs during active steps
#    (keep --snapshot-upload-delay <= --snapshot-detach-delay, which defaults to 30m).
kubectl -n ate-system get ds atelet -o json \
  | python3 -c '
import json, sys
ds = json.load(sys.stdin)
c = next(c for c in ds["spec"]["template"]["spec"]["containers"] if c["name"] == "atelet")
args = c.setdefault("args", [])
args = [a for a in args if not a.startswith("--snapshot-upload-delay=")]
args.append("--snapshot-upload-delay=30m")
c["args"] = args
print(json.dumps(ds))
' | kubectl apply -f -

kubectl -n ate-system rollout status deploy/ate-api-server --timeout=300s
kubectl -n ate-system rollout status deploy/atenet-router --timeout=180s
kubectl -n ate-system rollout status ds/atelet --timeout=300s
```

### 3.3 Deploy the bundled image provider plugin for GKE Image Streaming

Each `image-provider-riptide` pod runs two containers:

- `riptide-provider`: launches GKE's `gcfsd-v2` and `containerd-gcfs-grpc` on the host using the env vars below.
- `image-provider-riptide`: serves the Substrate image-provider plugin API on `/run/ate/image-provider.sock` (inspect this container's logs to confirm image streaming).

`ENABLE_GCFS_LAYER_CACHING=false` stops `gcfsd-v2` from saving full uncompressed layers to disk. `GCFSD_CACHE_SIZE_MIB` controls `gcfsd-v2`'s **in-memory** content cache (`--max_content_cache_size_mb`, 1 GiB default). Leave `GCFSD_CACHE_SIZE_MIB` unset or set a modest value (such as `2048` MiB) so it stays well within node memory; the local NVMe SSD bind-mounted in Step 2 holds `gcfsd-v2`'s FUSE mount metadata, `images_in_use.db`, and snapshotter DB off the boot disk.

```bash
(
  cd "${SUBSTRATE_RL_DIR}/_fork/extern/image-provider-plugin-riptide"
  kustomize build manifests \
    | ko resolve -f - \
    | kubectl apply -f -
)

# Pin to gVisor worker nodes and disable disk layer caching
kubectl -n ate-system patch ds image-provider-riptide --type merge -p '{
  "spec": {
    "template": {
      "spec": {
        "nodeSelector": {
          "ate.dev/sandboxClass": "gvisor"
        }
      }
    }
  }
}'

kubectl -n ate-system set env ds/image-provider-riptide -c riptide-provider \
  ENABLE_GCFS_V2_API=true \
  ENABLE_GCFS_LAYER_CACHING=false \
  ENABLE_USERNAMESPACE_SUPPORT=false \
  CLEAR_CACHE_ON_START=true \
  GCFSD_CACHE_SIZE_MIB=2048

kubectl -n ate-system rollout status ds/image-provider-riptide --timeout=300s
kubectl -n ate-system get ds image-provider-riptide atelet
```

---

## Step 4: Install Env-RL, WorkerPools, and the base ActorTemplate

Install `kubectl-ate` from `substrate-rl`, then install `ate-env` and build `ate-env-api` and `ate-env-guest` from `env-rl`:

```bash
(cd "${SUBSTRATE_RL_DIR}" && go install ./cmd/kubectl-ate)

cd "${ENV_RL_DIR}"
go install ./cmd/ate-env
make images
```

Export the digest-pinned references printed by `make images` and Step 3.1:

```bash
export ATE_ENV_API_IMAGE="${REPO}/ate-env-api@sha256:<digest>"
export ATE_ENV_GUEST_IMAGE="${REPO}/ate-env-guest@sha256:<digest>"
export WORKER_IMAGE="${REPO}/ateworker-gvisor@sha256:<digest>"
```

### 4.1 Create the `ate-env` atespace, access policies, and `ate-env-api`

```bash
kubectl ate create atespace ate-env
ate-env manifest access-policy | kubectl ate create access-policy -a ate-env -f -

# Grant ate-env-api global viewer access so `ate-env placement-domains` can list workers.
# On a fresh Substrate install (no global policy yet), create it once:
ate-env manifest access-policy --global | kubectl ate create access-policy --global -f -
# If a global policy already exists, inspect it with `kubectl ate get access-policy --global -o yaml`,
# merge the binding from `ate-env manifest access-policy --global`, and apply with
# `kubectl ate update access-policy --global -f <file>` (see docs/deployment.md).

# Deploy ate-env namespace, service account, service, and ate-env-api
# (--replicas 0 avoids scheduling untolerated default-template-workerpool pods; we delete
# that unused pool immediately so placement-domains only sees rl-workers-d* below).
ate-env manifest \
  --api-image "${ATE_ENV_API_IMAGE}" \
  --worker-image "${WORKER_IMAGE}" \
  --replicas 0 \
  --router-pool-size 16 | kubectl apply -f -

kubectl -n ate-env delete workerpool default-template-workerpool --ignore-not-found

# Create the bearer token secret (creates Secret/ate-env-api-token)
ate-env manifest auth-secret | kubectl create -f -
```

Place `ate-env-api` onto the `ate-control-plane` pool (because `ate-env manifest` renders no nodeSelector or tolerations), scale to `${ENV_API_REPLICAS}` (`14` for full scale, `2` for smoke test), and set `-wake-budget=5m` and `-reactive-wake=false`:

```bash
kubectl -n ate-env get deploy ate-env-api -o json \
  | python3 -c '
import json, os, sys
d = json.load(sys.stdin)
d["spec"]["replicas"] = int(os.environ["ENV_API_REPLICAS"])
pod = d["spec"]["template"]["spec"]
pod["nodeSelector"] = {"ate.dev/workloadType": "ate-system-infra"}
pod["tolerations"] = [{
    "key": "ate.dev/workloadType",
    "operator": "Equal",
    "value": "ate-system-infra",
    "effect": "NoSchedule",
}]
c = next(c for c in pod["containers"] if c["name"] == "ate-env-api")
res = c.setdefault("resources", {})
res.setdefault("requests", {})["cpu"] = os.environ["ENV_API_CPU_REQ"]
res.setdefault("limits", {})["cpu"] = os.environ["ENV_API_CPU_LIM"]
args = c.setdefault("args", [])
for flag in ("-router-pool-size=16", "-wake-budget=5m", "-reactive-wake=false"):
    key = flag.split("=")[0]
    args = [a for a in args if not a.startswith(key + "=")]
    args.append(flag)
c["args"] = args
print(json.dumps(d))
' | kubectl apply -f -

kubectl -n ate-env rollout status deploy/ate-env-api --timeout=180s
```

> [!TIP]
> Whenever you scale `ate-api-server` up or down, run `kubectl -n ate-env rollout restart deploy/ate-env-api` right after `ate-api-server` finishes rolling out. That reopens HTTP/2 connections evenly across all `ate-api-server` pods.

### 4.2 Label placement domains, create WorkerPools, and register the base ActorTemplate

Label worker nodes evenly across `NUM_DOMAINS` placement domains, then generate one `WorkerPool` per domain (`ate-controller` automatically adds the `ate.dev/sandboxClass=gvisor:NoSchedule` toleration onto each worker pod). Use matching values in both commands:

- **Full scale (536 worker nodes):** `NUM_DOMAINS=64`, `REPLICAS_PER_DOMAIN=160` (`64 × 160 = 10,240` worker pods, 18–20 worker pods per `c3-standard-22-lssd` node).
- **Smoke-test scale (4 worker nodes):** `NUM_DOMAINS=4`, `REPLICAS_PER_DOMAIN=16` (`4 × 16 = 64` worker pods, 16 per node).

```bash
# Full-scale preset (536 workers):
export NUM_DOMAINS=64
export REPLICAS_PER_DOMAIN=160

# Smoke-test preset (uncomment instead of the 2 lines above for a 4-node test):
# export NUM_DOMAINS=4
# export REPLICAS_PER_DOMAIN=16

# Label worker nodes evenly across d0 .. d(NUM_DOMAINS-1)
i=0
for node in $(kubectl get nodes -l ate.dev/sandboxClass=gvisor -o jsonpath='{.items[*].metadata.name}'); do
  dom="d$((i % NUM_DOMAINS))"
  kubectl label node "${node}" "ate-env/domain=${dom}" --overwrite >/dev/null
  i=$((i + 1))
done
echo "Labeled ${i} worker nodes across ${NUM_DOMAINS} domains"

# Deploy NUM_DOMAINS placement-domain WorkerPools sharing ate-env/workerpool=rl-workers
ate-env manifest workerpool \
  --workerpool rl-workers \
  --worker-image "${WORKER_IMAGE}" \
  --domains "${NUM_DOMAINS}" \
  --replicas "${REPLICAS_PER_DOMAIN}" \
  --node-selector ate.dev/sandboxClass=gvisor | kubectl apply -f -
```

#### How worker capacity and overcommit work at 1M scale

`ate-env manifest workerpool` leaves `spec.template.resources.limits` unset (`{}`). Per `docs/reference/api-guide.md` in `substrate-rl`, a worker pod with no declared CPU/memory limits reports `0` capacity for those dimensions, which the scheduler treats as unconstrained. Placement is bounded by `swebench-loader`'s `-width` slot pool, `ateworker`'s `--max-actors` (default `1000`), and the host node's actual CPU and memory. In this default layout, adding `resources.requests` to the `ActorTemplate` is optional and does not restrict placement. Only if you add explicit `spec.template.resources.limits` to your `WorkerPool`s to enforce a per-worker scheduling envelope do you need `ActorTemplate` `resources.requests` (`substrate-rl#23`) sized to `worker_limit / target_active_per_worker` (below the `1 vCPU / 2 GiB` burst `limits`). Multi-turn RL sandboxes spend most of each turn idle during simulated model `THINK` time, and `/var/lib/ate/snapshots` `tmpfs size=55%` (~48 GiB per 88 GiB `c3-standard-22-lssd` node) holds locally parked checkpoints; if parked checkpoints ever approach that cap, `atelet`'s `--snapshot-detach-high-watermark` flag (`substrate-rl#49`) detaches the oldest parked snapshots early.

Generate and register the base `ActorTemplate` (`rl-base`, `kubectl ate create actor-template` reads `metadata.atespace` from the manifest and does not take `-a`):

```bash
ate-env manifest template \
  --template rl-base \
  --workerpool rl-workers \
  --atespace ate-env \
  --guest-image "${ATE_ENV_GUEST_IMAGE}" \
  --cpu 1 \
  --memory 2Gi | kubectl ate create actor-template -f -
```

Wait until all worker pods are `Running` and registered in PostgreSQL (`10,240` for full scale, `64` for smoke-test scale):

```bash
kubectl -n ate-system exec postgres-0 -c postgres -- \
  psql -U postgres -d atepg -tAc "SELECT count(*) FROM substrate.workers;"
```

---

## Step 5: Prepare the image manifest, placement plan, and 16 round-robin shards

### 5.1 Mirror images and build `rl-36k.jsonl`

Mirror your 36,000+ container images into `${REPO}` (using `benchmarking/swebench/mirror-images.sh` or your own mirroring pipeline), and build a digest-pinned JSONL manifest (`/tmp/rl-36k.jsonl`) with one JSON object per line:

```json
{"instance_id": "task-000001", "image": "us-central1-docker.pkg.dev/your-project/substrate-rl/task-000001@sha256:..."}
```

Every image reference must be pinned by digest (`repo/name@sha256:...`). Tag-only references are rejected by `ate-env-api`.

### 5.2 Generate the placement plan

Export your placement domains through a temporary port-forward to `ate-env-api` (with the `servicedns` CA bundle and bearer token from Step 4.1) and build `/tmp/image-placement.json`. **Omit `-node-cache-bytes`** for GKE Image Streaming runs: `-node-cache-bytes` caps unpacked disk budget per node and silently leaves most images in `unplaced` (where they receive no domain selector at runtime) when the dataset totals ~55 TB.

```bash
cd "${ENV_RL_DIR}"

# Export the servicedns CA bundle and query placement domains over TLS port-forward
(
  kubectl get clustertrustbundles -l podcert.ate.dev/canarying=live \
    --field-selector spec.signerName=servicedns.podcert.ate.dev/identity \
    -o jsonpath='{range .items[*]}{.spec.trustBundle}{end}' > /tmp/servicedns-ca.pem

  export SUBSTRATE_ENV_AUTH_TOKEN="$(kubectl -n ate-env get secret ate-env-api-token -o jsonpath='{.data.token}' | base64 -d)"

  kubectl -n ate-env port-forward svc/ate-env-api 7777:7777 >/dev/null 2>&1 &
  PF_PID=$!
  trap 'kill "${PF_PID}" 2>/dev/null || true' EXIT

  python3 -c '
import socket, sys, time
for _ in range(30):
    try:
        with socket.create_connection(("127.0.0.1", 7777), timeout=0.5):
            sys.exit(0)
    except OSError:
        time.sleep(0.5)
raise SystemExit("Timed out waiting for kubectl port-forward on 127.0.0.1:7777")
' || exit 1

  ate-env placement-domains \
    --api https://127.0.0.1:7777 \
    --tls-server-name ate-env-api.ate-env.svc \
    --tls-ca-file /tmp/servicedns-ca.pem \
    --template rl-base \
    --json > /tmp/domains.json
)

go run ./cmd/benchmarking/swebench-loader plan-placement \
  -dataset /tmp/rl-36k.jsonl \
  -domains /tmp/domains.json \
  -replication 1 \
  -out /tmp/image-placement.json

# Confirm 0 unplaced images
python3 -c 'import json; p = json.load(open("/tmp/image-placement.json")); print("placed:", len(p.get("images", {})), "unplaced:", len(p.get("unplaced", [])))'
```

### 5.3 Split into 16 round-robin shards (`-rollouts 1`)

Pre-expand the dataset round-robin across 16 shard files (`shard-01.jsonl` through `shard-16.jsonl`) and run each shard with `-rollouts 1`. For ~36,500 unique images at 60 rollouts each, this produces ~2,190,000 sandboxes and ~6,570,000 tasks across 3 steps.

```bash
mkdir -p /tmp/shards

python3 - <<'EOF'
import json
from pathlib import Path

src = Path("/tmp/rl-36k.jsonl")
out_dir = Path("/tmp/shards")
num_shards = 16
rollouts_per_image = 60

rows = [json.loads(line) for line in src.open() if line.strip()]
if len(rows) < num_shards:
    raise SystemExit(f"Need at least {num_shards} images to split across {num_shards} shards (got {len(rows)})")
print(f"Loaded {len(rows)} unique images")

handles = [(out_dir / f"shard-{i+1:02d}.jsonl").open("w") for i in range(num_shards)]
try:
    total = 0
    for r in range(rollouts_per_image):
        for idx, row in enumerate(rows):
            shard_idx = (idx + r) % num_shards
            out_row = dict(row)
            out_row["instance_id"] = f"{row['instance_id']}-r{r}"
            handles[shard_idx].write(json.dumps(out_row) + "\n")
            total += 1
finally:
    for h in handles:
        h.close()

print(f"Wrote {total:,} expanded rows ({total * 3:,} tasks over 3 steps) across {num_shards} shards in {out_dir}")
EOF
```

---

## Step 6: Run a 1-shard smoke test

Run a 2-minute smoke test on 100 images (300 tasks across 3 steps) to confirm GKE Image Streaming, mTLS routing, `tmpfs` suspend, and warm wake all succeed with zero failures before launching all 16 shards. `RUN_ID` must be a lowercase DNS label of at most 20 characters (`maxRunIDLen` in `swebench-loader`).

```bash
head -n 100 /tmp/shards/shard-01.jsonl > /tmp/smoke-100.jsonl
mkdir -p /tmp/smoke-out && cd /tmp/smoke-out

AUTH_TOKEN_SECRET=ate-env-api-token \
LOADER_NODEPOOL=ate-control-plane \
LOADER_TOLERATION_KEY=ate.dev/workloadType \
  "${ENV_RL_DIR}/benchmarking/swebench/run-in-cluster.sh" \
    repro-smoke /tmp/smoke-100.jsonl \
    -mode steps -park suspend-async -park-each \
    -steps 3 -rollouts 1 \
    -width 100 -create-width 50 -wake-width 50 \
    -connections 16 -delete-rate 200 \
    -base-template rl-base \
    -placement /tmp/image-placement.json \
    -trajectory workload-rl-think -set THINK=5s
```

Confirm the output ends with `"failed":0` and `loader exit code 0`, and check one `image-provider-riptide` pod's `image-provider-riptide` container logs to verify that GKE Image Streaming prepared the images:

```bash
RPOD="$(kubectl -n ate-system get pods -l app=ate-image-provider -o jsonpath='{.items[0].metadata.name}')"
kubectl -n ate-system logs "${RPOD}" -c image-provider-riptide --tail=10
```

---

## Step 7: Run the full 1M-scale benchmark

### Key pacing flags

| Flag | Recommended value | What it controls |
| :--- | :--- | :--- |
| `-mode steps` | `steps` | Multi-turn RL step loop with a barrier between steps |
| `-park suspend-async` | `suspend-async` | Local checkpoint on worker `tmpfs` between turns (background upload delayed by `atelet`) |
| `-park-each` | enabled (required) | Suspends each sandbox as soon as its turn ends so total sandboxes (~2.19M) can exceed `-width` |
| `-steps` | `3` | 1 cold-start step + 2 warm-resume steps (~6.57M tasks across ~2.19M sandboxes) |
| `-rollouts` | `1` | Already expanded round-robin in Step 5.3 |
| `-width` | `66000` per shard | Concurrent active sandboxes per shard (`16 × 66,000 = 1,056,000` max concurrent active total) |
| `-create-width` | `250` per shard | In-flight cold starts per shard |
| `-wake-width` | `150` per shard | In-flight warm resumes per shard |
| `-connections` | `64` | gRPC connections per loader pod to `ate-env-api` |
| `-delete-rate` | `6000` | Sandbox delete rate cap per shard at the end of Step 3 |
| `-wake-budget` | `4m` | Retry budget for waking sandboxes under peak load |
| `-trajectory workload-rl-think` | built-in | Built-in `env-rl` multi-turn RL trajectory (`probe` -> `THINK` sleep -> `act`) |
| `-set THINK=180s` | `180s` | Simulated model think time per turn; long enough for all 16 shards to fill their `-width` slot pools together (>1M active) without leaving a long idle gap as slots recycle |

### Launch all 16 shards

Pre-build all 16 shard loader images up front with `BUILD_ONLY=1`, then launch all 16 Jobs with `LOADER_IMAGE=<image>` and a 6-second stagger (`~90` seconds from shard 1 to shard 16). Separating builds from launches removes `ko` build and push latency from the launch loop so every shard overlaps inside `THINK=180s` from any workstation:

```bash
mkdir -p /tmp/run-1m && cd /tmp/run-1m

export NAMESPACE="ate-env"
export AUTH_TOKEN_SECRET="ate-env-api-token"
export LOADER_NODEPOOL="ate-control-plane"
export LOADER_TOLERATION_KEY="ate.dev/workloadType"
export LOADER_CPU_REQUEST=4
export LOADER_MEM_REQUEST=6Gi
export LOADER_MEM_LIMIT=16Gi
export SKIP_REPORT=1

# Phase 1: pre-build all 16 shard images (dataset + placement baked into each image).
declare -a SHARD_IMAGES=()
BUILD_FAILED=0
for i in $(seq -w 1 16); do
  img="$(
    BUILD_ONLY=1 "${ENV_RL_DIR}/benchmarking/swebench/run-in-cluster.sh" \
      "rl1m-s${i}" "/tmp/shards/shard-${i}.jsonl" \
      -placement /tmp/image-placement.json \
      -trajectory workload-rl-think
  )" || BUILD_FAILED=1
  if (( BUILD_FAILED != 0 )) || [[ -z "${img}" ]]; then
    echo "shard ${i}: image build failed" >&2
    BUILD_FAILED=1
    break
  fi
  SHARD_IMAGES["$((10#${i}))"]="${img}"
  echo "built shard ${i}: ${img}"
done

# Phase 2: launch all 16 shards with deterministic 6s stagger and zero ko build wait.
PIDS=()
if (( BUILD_FAILED == 0 )); then
  for i in $(seq -w 1 16); do
    LOADER_IMAGE="${SHARD_IMAGES[$((10#${i}))]}" \
      "${ENV_RL_DIR}/benchmarking/swebench/run-in-cluster.sh" \
      "rl1m-s${i}" "/tmp/shards/shard-${i}.jsonl" \
      -mode steps -park suspend-async -park-each \
      -steps 3 -rollouts 1 \
      -width 66000 -create-width 250 -wake-width 150 \
      -connections 64 -delete-rate 6000 -wake-budget 4m \
      -base-template rl-base \
      -placement /tmp/image-placement.json \
      -trajectory workload-rl-think -set THINK=180s \
      > "rl1m-s${i}.log" 2>&1 &
    PIDS+=($!)
    if [[ "${i}" != "16" ]]; then
      sleep 6
    fi
  done
fi

FAILED="${BUILD_FAILED}"
for idx in "${!PIDS[@]}"; do
  s=$(printf "%02d" $((idx + 1)))
  if wait "${PIDS[$idx]}"; then
    echo "shard ${s}: OK"
  else
    echo "shard ${s}: FAILED (check rl1m-s${s}.log)"
    FAILED=$((FAILED + 1))
  fi
done
echo "All 16 shards finished (failed_shards=${FAILED})"
```

The 16-shard run takes roughly 25–35 minutes end to end and writes ~9 GB of event logs (`rl1m-s01.jsonl` through `rl1m-s16.jsonl`). `SKIP_REPORT=1` avoids launching 16 simultaneous local Go builds at exit so you can aggregate all 16 shards together in Step 8.

---

## Step 8: Verify results and check for zero leaked sandboxes

### 8.1 Run the fast parallel result verifier (Python 3.11+)

Write the verifier to `/tmp/verify_1m.py` with an `if __name__ == "__main__":` guard so `ProcessPoolExecutor` works cleanly across Linux (`fork` and `forkserver`) and macOS (`spawn`). It processes all ~9 GB of JSONL in under a minute using only the Python standard library:

```bash
cat <<'EOF' > /tmp/verify_1m.py
#!/usr/bin/env python3
"""Parallel 16-shard verifier for 1M-scale swebench-loader JSONL outputs (Python 3.11+)."""

import concurrent.futures
import datetime
import glob
import json
import os
import sys


def parse_ts(s: str) -> float:
    return datetime.datetime.fromisoformat(s).timestamp()


def scan_shard(path: str):
    counts = {}
    failed_tasks = 0
    other_failed = 0
    ttfic, wake, susp = [], [], []
    create_secs, wake_secs = [], []
    active_deltas = []
    with open(path) as f:
        for line in f:
            e = json.loads(line)
            ev = e.get("event")
            counts[ev] = counts.get(ev, 0) + 1
            if e.get("ok") is False:
                if ev == "task":
                    failed_tasks += 1
                else:
                    other_failed += 1
            ts = parse_ts(e["ts"])
            t = int(ts)
            dur_s = e.get("dur_ms", 0.0) / 1000.0
            if ev == "create":
                create_secs.append(t)
                active_deltas.append((ts, 1))
            elif ev == "wake":
                wake_secs.append(t)
                active_deltas.append((ts, 1))
                wake.append(e["dur_ms"])
            elif ev == "ttfic":
                ttfic.append(e["dur_ms"])
            elif ev == "suspend":
                active_deltas.append((ts - dur_s, -1))
                susp.append(e["dur_ms"])
            elif ev == "delete":
                active_deltas.append((ts - dur_s, -1))
    return counts, failed_tasks, other_failed, ttfic, wake, susp, create_secs, wake_secs, active_deltas


def peak_window(sec_counts: dict[int, int], window_sec: int) -> float:
    if not sec_counts:
        return 0.0
    t_min, t_max = min(sec_counts), max(sec_counts)
    arr = [sec_counts.get(t, 0) for t in range(t_min, t_max + 1)]
    prefix = [0]
    for v in arr:
        prefix.append(prefix[-1] + v)
    return max(
        (prefix[min(len(arr), i + window_sec)] - prefix[i]) / float(window_sec)
        for i in range(len(arr))
    )


def pct(xs: list[float], p: float) -> float:
    if not xs:
        return 0.0
    xs.sort()
    return xs[min(len(xs) - 1, int(len(xs) * p))] / 1000.0


def main() -> None:
    if sys.version_info < (3, 11):
        raise SystemExit("Python 3.11+ is required to parse nanosecond RFC 3339 timestamps")
    if len(sys.argv) not in (3, 4):
        raise SystemExit("Usage: python3 /tmp/verify_1m.py <run_dir> <worker_vcpus> [file_glob]")

    run_dir = sys.argv[1]
    worker_vcpus = int(sys.argv[2])
    pattern = sys.argv[3] if len(sys.argv) == 4 else "rl1m-s*.jsonl"
    files = sorted(glob.glob(os.path.join(run_dir, pattern)))
    if not files:
        raise SystemExit(f"No shard JSONL files matching {pattern} found in {run_dir}")

    totals = {}
    total_failed = 0
    total_other_failed = 0
    all_ttfic, all_wake, all_susp = [], [], []
    sec_starts, sec_creates, sec_wakes = {}, {}, {}
    all_deltas = []

    with concurrent.futures.ProcessPoolExecutor() as pool:
        for counts, failed, other_failed, ttfic, wake, susp, csecs, wsecs, deltas in pool.map(scan_shard, files):
            for k, v in counts.items():
                totals[k] = totals.get(k, 0) + v
            total_failed += failed
            total_other_failed += other_failed
            all_ttfic.extend(ttfic)
            all_wake.extend(wake)
            all_susp.extend(susp)
            for t in csecs:
                sec_creates[t] = sec_creates.get(t, 0) + 1
                sec_starts[t] = sec_starts.get(t, 0) + 1
            for t in wsecs:
                sec_wakes[t] = sec_wakes.get(t, 0) + 1
                sec_starts[t] = sec_starts.get(t, 0) + 1
            all_deltas.extend(deltas)

    all_deltas.sort(key=lambda x: x[0])
    cur = peak_active = 0
    for _, d in all_deltas:
        cur += d
        if cur > peak_active:
            peak_active = cur

    passed_tasks = totals.get("task", 0) - total_failed
    print(f"Shards analyzed:           {len(files)}")
    print(f"Sandboxes created/deleted: {totals.get('create', 0):,} / {totals.get('delete', 0):,}")
    print(f"Tasks passed / failed:     {passed_tasks:,} / {total_failed:,} (other failed events: {total_other_failed:,})")
    print(f"Peak concurrent active:    {peak_active:,} ({peak_active / worker_vcpus:.1f} active/vCPU)")
    print(
        f"Peak 5m starts+resumes/s:  {peak_window(sec_starts, 300):,.1f}/s "
        f"(creates={peak_window(sec_creates, 300):,.1f}/s, wakes={peak_window(sec_wakes, 300):,.1f}/s)"
    )
    print(f"Cold start (ttfic) P50:    {pct(all_ttfic, 0.50):.3f}s")
    print(f"Warm resume (wake) P50:    {pct(all_wake, 0.50):.3f}s")
    print(f"Local suspend P50:         {pct(all_susp, 0.50):.3f}s")


if __name__ == "__main__":
    main()
EOF

python3 /tmp/verify_1m.py /tmp/run-1m 11792
```

### 8.2 Confirm zero leaked sandboxes in PostgreSQL

```bash
kubectl -n ate-system exec postgres-0 -c postgres -- \
  psql -U postgres -d atepg -tAc \
  "SELECT 'actors='||(SELECT count(*) FROM substrate.actors)||' assigns='||(SELECT count(*) FROM substrate.worker_assignments);"
```

Expected output:

```text
actors=0 assigns=0
```

---

## Step 9: Teardown

Delete the GKE cluster, Artifact Registry repository, Cloud Storage snapshot bucket, and any leftover Persistent Disks once you have copied your results off the cluster:

```bash
# 1. Delete the PostgreSQL StatefulSet and PVC first and wait for GKE to release the PersistentVolume
PG_PV="$(kubectl -n ate-system get pvc -l app=postgres -o jsonpath='{.items[0].spec.volumeName}' 2>/dev/null || true)"
kubectl -n ate-system delete sts postgres --ignore-not-found --wait=true
kubectl -n ate-system delete pvc -l app=postgres --ignore-not-found --wait=true
if [[ -n "${PG_PV}" ]]; then
  kubectl wait --for=delete "pv/${PG_PV}" --timeout=180s || true
fi

# 2. Delete the GKE cluster (removes all worker, control-plane, and Postgres node pools)
gcloud container clusters delete "${CLUSTER}" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}" \
  --quiet

# 3. Delete the Artifact Registry repository (~55 TB of mirrored images)
gcloud artifacts repositories delete substrate-rl \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --quiet

# 4. Delete all objects and remove the snapshot bucket
gcloud storage rm -r "gs://${BUCKET}" --quiet

# 5. Delete the snapshot-transfer Google service account
gcloud iam service-accounts delete \
  "${SNAPSHOT_TRANSFER_GSA:-ate-snapshot-transfer}@${PROJECT_ID}.iam.gserviceaccount.com" \
  --project="${PROJECT_ID}" \
  --quiet

# 6. Check for any remaining orphaned Persistent Disks and delete them
gcloud compute disks list \
  --project="${PROJECT_ID}" \
  --filter="zone:(${ZONE}) AND -users:*"
# For any orphaned disk printed above:
# gcloud compute disks delete "<disk-name>" --project="${PROJECT_ID}" --zone="${ZONE}" --quiet
```

---

## Troubleshooting

| Symptom | Likely cause | Fix |
| :--- | :--- | :--- |
| `rl-worker-node-prep` crashes with `kube-ephemeral-ssd is missing` | Worker nodes do not have local NVMe SSD attached | Use an `-lssd` machine type (`c3-standard-22-lssd`) with `--ephemeral-storage-local-ssd=count=4`. |
| Cold starts are slow or worker boot disks fill up | GKE Image Streaming preview gate is off or disk layer caching is on | Confirm `atelet` has `--preview=ImageProviderPlugin`, `image-provider-riptide` is Ready on every worker node, and `ENABLE_GCFS_LAYER_CACHING=false` is set on container `riptide-provider`. |
| `no worker has room for the actor` during Step 1 | `-park-each` was omitted, so `swebench-loader` tried to keep all ~2.19M sandboxes awake at once | Always pass `-park-each` alongside `-mode steps -park suspend-async`. |
| One or two `ate-api-server` pods run hot while others stay idle | `ate-env-api` kept old HTTP/2 connections open after `ate-api-server` was resized | Run `kubectl -n ate-env rollout restart deploy/ate-env-api` after `ate-api-server` finishes rolling out. |
| `CreateContainerConfigError` on loader pods (`secret ... not found`) | `AUTH_TOKEN_SECRET` does not match the secret from `ate-env manifest auth-secret` | Check `kubectl -n ate-env get secrets` (default name is `ate-env-api-token`). |
| `tls: first record does not look like a TLS handshake` | `ate-env-api` runs plaintext (`--api-tls=off`) while `run-in-cluster.sh` defaults to `API_TLS=podcert` | Keep the default `--api-tls=podcert` on `ate-env-api`, or export `API_TLS=off` when launching `run-in-cluster.sh`. |
| `FailedPrecondition` or `connection refused` on first guest command | `ate-env-api` SPIFFE ID is missing from `atenet-router` | Confirm `atenet-router` has `--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-env/sa/ate-env-api`. |
| Loader pod OOMKills at `-width 66000` | Loader memory limit is too low for high-width shards | Keep `LOADER_MEM_REQUEST=6Gi` and `LOADER_MEM_LIMIT=16Gi` exported before launching `run-in-cluster.sh`. |
| Peak active stays below 1M or 5-minute throughput sits below 5,000/s with spare control-plane CPU | `-create-width` is too low, `THINK` is too short, or sequential `ko` builds spread shard 1 to shard 16 past `THINK=180s` | Keep `-create-width 250`, `-wake-width 150`, and `-set THINK=180s`, and pre-build all 16 shard images with `BUILD_ONLY=1` before launching with `LOADER_IMAGE` (as shown in Step 7) so all 16 shards start within ~90s. |
