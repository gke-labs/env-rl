# Terminal-Bench 2.0 on ate-env

Run a Harbor dataset with each trial in an ate-env environment, through the
provider in [`integrations/harbor`](../../integrations/harbor/README.md). The
steps below use Terminal-Bench 2.0; any task directory or registry dataset
works the same way.

## 1. Prerequisites

- A cluster with ate-env deployed ([deployment guide](../../docs/deployment.md))
  and `ate-env-api` port-forwarded:

  ```bash
  kubectl -n ate-env port-forward svc/ate-env-api 7777:7777 &
  export SUBSTRATE_ENV_API=127.0.0.1:7777
  export SUBSTRATE_ENV_AUTH_TOKEN=$(kubectl -n ate-env get secret ate-env-api-token -o jsonpath='{.data.token}' | base64 -d)
  ```

- A registry the cluster can pull task images from. With Artifact Registry on
  GKE, grant `roles/artifactregistry.reader` to both pull identities (or to the
  `atelet` principal alone on Workload Identity clusters without host-network
  streaming plugins). Plain pulls on Workload Identity clusters use
  `principal://iam.googleapis.com/projects/<project-number>/locations/global/workloadIdentityPools/<project>.svc.id.goog/subject/ns/ate-system/sa/atelet`
  (`ns/ate-system/sa/atelet`), while host-network streaming plugins (such as the
  GKE Image Streaming plugin) and non-Workload-Identity nodes use the node
  pool's service account. Without the `atelet` grant on a Workload Identity
  cluster, pulls fail with a denied error for
  `artifactregistry.repositories.downloadArtifacts`. Your machine also needs a
  registry login (`gcloud auth configure-docker <region>-docker.pkg.dev`):

  ```bash
  export SUBSTRATE_ENV_HARBOR_REGISTRY=us-central1-docker.pkg.dev/<project>/harbor
  ```

- Python 3.12 or newer, docker with buildx, and the two packages from this checkout:

  ```bash
  pip install -e clients/python -e integrations/harbor
  ```

- Egress from the actors. Most tasks and every installed agent download packages
  while they run. Terminal-Bench 2.0 tasks are `public`, and the provider refuses
  to start them unless one of two settings opens the network: a default policy
  on the server (`ate-env-api --default-egress-policy-file`, naming the hosts
  tasks install from), or `HB_PUBLIC_POLICY=allow-all`, which allows ports 80
  and 443 to every host. With a server default, check once with a throwaway
  environment:

  ```bash
  ate-env create hb-probe --rootfs-image ubuntu@sha256:<digest>
  ate-env hb-probe shell 'apt-get update >/dev/null && echo egress ok'
  ate-env delete hb-probe
  ```

## 2. Get the tasks

```bash
harbor datasets download terminal-bench@2.0 -o ./tb2   # ./tb2/terminal-bench/<task>/...
```

## 3. Images

Terminal-Bench 2.0 tasks already name a prebuilt image in `task.toml` (`docker_image`,
for example `alexgshaw/adaptive-rejection-sampler:20251031`). With the default
`HB_BUILD=none` the provider resolves that tag to a digest and the actors pull it from
Docker Hub: no build step, but the nodes need egress to Docker Hub and meet its pull
limits.

To serve the images from your own registry instead, mirror the dataset once. Harbor
rewrites `docker_image` in the task files only with `--override-config`, because the
tasks already have one; without the flag the push happens and the run keeps pulling
from Docker Hub:

```bash
harbor admin upload-images -t ./tb2/terminal-bench -r "$SUBSTRATE_ENV_HARBOR_REGISTRY" \
  --tag tb2 --push --update-config --override-config
```

The third option, `HB_BUILD=local` (or `cloud-build` for a build in your GCP project),
builds each task's `environment/Dockerfile` at its first trial. Builds are skipped when
the tag exists and happen once per task, but a run at `-n 50` then starts with up to 50
builds on your machine.

## 4. Register the resource classes

Substrate requires CPU and memory limits on every template, so each (cpus,
memory_mb) pair a task asks for needs a base template named for it. The script
prints one `ate-env manifest template` command per class the dataset uses; the
flags after `--` go on each, at least the guest image from your deployment;
add `--snapshots-bucket` only when the deployment uses per-template snapshot
locations:

```bash
integrations/harbor/hack/register-templates.sh ./tb2/terminal-bench -- \
  --guest-image <registry>/ate-env-guest@sha256:<digest> | sh
```

Without a class template the provider falls back to `default-template` with a
warning (the `auto` policy); `harbor run --cpus limit` makes that an error.

## 5. Warm the nodes

Optional, and worth it for a run at `-n 50` or a dataset run more than once:
the first trial of an image pulls it on its node and bakes the derived
template's golden snapshot. One step before the run pays both, on every node
of the pool the run uses:

```bash
export HB_WORKER_SELECTOR=pool=harbor   # the pool's labels
examples/harbor/run-tb2.sh warm ./tb2/terminal-bench --nodes 4
```

`warm` is `python -m ate_env_harbor.warm` with `HB_TEMPLATE`, `HB_ATESPACE` and
`HB_WORKER_SELECTOR` applied; flags after the tasks directory pass through
(`--nodes`, needed without the global viewer role; `--golden-timeout`,
`--parallel`, `--json`), and a `--domain` or `--selector` among them replaces
`HB_WORKER_SELECTOR` for the step. It works per (class template, image) pair, the
classes step 4 registered, prints one line per pair, and exits non-zero when
an image is not on every node or a golden snapshot failed, with the reason.
The same `HB_WORKER_SELECTOR` on the run (below) keeps the trials in that pool.

## 6. Run

```bash
examples/harbor/run-tb2.sh -p ./tb2/terminal-bench -a oracle -n 10
```

`run-tb2.sh` is `harbor run` with the provider selected and its settings read
from the environment (`HB_BUILD`, `HB_PLATFORM`, `HB_TEMPLATE`, `HB_ATESPACE`,
`HB_WORKER_SELECTOR`, `HB_PUBLIC_POLICY`, `SUBSTRATE_ENV_HARBOR_REGISTRY`); every flag is passed through. The `oracle`
agent runs each task's reference solution and needs no model: its rewards are
the dataset's ground truth, which makes it the right first run and the right
comparison with Docker. With a model:

```bash
export ANTHROPIC_API_KEY=...   # or the provider your model needs
examples/harbor/run-tb2.sh -p ./tb2/terminal-bench -a terminus-2 -m anthropic/claude-sonnet-5-5 -n 50
```

Keep the token in `SUBSTRATE_ENV_AUTH_TOKEN`, not in `--ek api_token=`: Harbor
records the environment kwargs in each trial's `result.json`.

## 7. Read the results

```bash
harbor view jobs/<job>
cat jobs/<job>/<trial>/result.json | jq .verifier_result.rewards
cat jobs/<job>/<trial>/ate_env.json          # environment id, atespace, template, image digest
```

`--no-delete` keeps each environment suspended after its trial; the log names
the `ate-env <id> shell` command to inspect it. Delete them when done:
`ate-env delete <id>`.

## 8. Compare with Docker

The same command with `-e docker` (Harbor's default) runs the tasks in local
containers:

```bash
harbor run -p ./tb2/terminal-bench -a oracle -n 10 -e docker
```

For `oracle` the rewards must match task by task. The numbers below are from
2026-11-03 on `rl-testing-tomer` (GKE, us-central2, Substrate v0.6.0, five
gVisor workers, `ate-env-api` through a port-forward): Harbor's `nop` agent
on the `echo` task (`integrations/harbor/tests/tasks/echo`, a prebuilt alpine
image), 10 and 50 trials at `-n 10` and `-n 50`, every environment deleted at
the end. The durations are Harbor's own, from each trial's `result.json`:
`environment_setup` is the create, the first guest answer and the
`environment/` upload; the verifier phase is the `tests/` upload, five
commands and the download of `/logs/verifier`.

| Measure | ate-env, plain create, `-n 10` | ate-env, plain create, `-n 50` | ate-env, warm nodes | Docker |
|---|---|---|---|---|
| Environment setup, p50 / p95 | 2.6 s / 3.9 s | 2.2 s / 7.6 s | not measured yet: `run-tb2.sh warm` (step 5), then the run, once the cluster runs `ate-env-api` from current `main` | not comparable: on 2026-11-06 Harbor's Docker provider on the measuring machine (Docker Desktop) started the containers (setup p50 2.8 s at `-n 10`) but every trial failed at the log download |
| Verifier phase, p50 / p95 | 1.7 s / 1.7 s | 1.7 s / 1.7 s | | |
| Trial, p50 / p95 | 6.4 s / 7.7 s | 6.5 s / 11.5 s | | |
| Job wall time | 7.9 s | 11.9 s | | |
| Infrastructure errors | 0 of 10 | 0 of 50 | | |

`hello-world` itself was not the task: its verifier downloads packages, and
the actors on that cluster have no egress.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `'<image>' is a tag and ate-env needs a digest` | The provider resolves tags with `docker buildx imagetools inspect` and `docker` is not on PATH. Install docker, or pin the digest in `task.toml`. |
| `cannot resolve '<image>' to a digest; does the image exist?` | `docker buildx imagetools inspect` found no such tag in the registry. Push the image or fix the tag in `task.toml`, or pin the digest. |
| `FailedPrecondition: base actor template "harbor-c..." not found` | Register the class template (step 4). Under the `auto` policy this is a warning and the run goes on with `default-template`. |
| The create succeeds, then `did not answer within 600s` | The nodes cannot pull the image from the registry, the image has no `sh`, or port 80 is taken inside it. Check the derived template's state and the worker pod logs. |
| `network_mode='public' needs an ate-env-api that lists the feature 'default_egress_policy'` | The server has no default policy. Start `ate-env-api` with `--default-egress-policy-file`, or set `HB_PUBLIC_POLICY=allow-all` (prerequisites). |
| `apt-get` or `curl` fail inside the task | The policy does not allow the task's hosts (prerequisites). |
| Slow first trials of an image | The first trial creates the derived template and bakes its golden snapshot; `ate-env image-status --template <class-template> <image>` (the task's `harbor-c<cpus>-m<memory_mb>`, else `default-template`) shows the template and the golden state (`FAILED` names the reason). Run `run-tb2.sh warm` (step 5) before the run. |
| The verifier fails at its first command with a permission error | The image runs as a non-root user and has no `sudo`; see the provider README's limits. |
| A guest call hangs, then fails with `Unavailable` and `connection refused` | The router's allow-list is empty, thus the router serves no TLS listener. ate-setup does not check the list. Set it to ate-env-api's SPIFFE ID (root README, deployment guide). |
| A guest call fails at once with `FailedPrecondition` about the client certificate | The router rejected `ate-env-api`'s certificate: its SPIFFE ID is missing from the router's allow-list. |
