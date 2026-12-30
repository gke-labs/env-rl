# Qwen3-1.7B agentic GRPO with verl: async, disaggregated, Substrate sandboxes

Qwen3-1.7B solves MATH as a tool agent: it writes Python, the code runs in an
Agent Substrate environment through `ate-env-api`, and the final answer is
rewarded. GRPO, full-weight FSDP, verl `fully_async_policy`: trainer on one
8-GPU node, vLLM rollout engines on a second 8-GPU node.

Pins: verl `60546ef2`, image `verlai/verl:vllm020.dev2`, client `clients/python` (`ate-env-rl`,
bundled from this checkout by `deploy.sh`; validated at `eedeb63`), model and dataset revisions in
`run_fully_async.sh`, `TransferQueue==0.1.11`, `cupy-cuda12x==13.6.0` (the image's `datasets` 4.8.5 is used as is).

## Prerequisites

- Agent Substrate v0.6.0 or later with this repository's `ate-env-api` installed in namespace
  `ate-env` per the Quickstart (which puts `ate-env-api` on the router's allow-list), with
  template `default-template` whose golden bake succeeded (`kubectl-ate get actor-template
  -a ate-env` shows a GOLDEN TAG, not ERROR; delete and recreate it otherwise). If
  `ate-env-api` requires a caller token (the `ate-env manifest` default), export
  `SUBSTRATE_ENV_AUTH_TOKEN` before `deploy.sh up`: it goes to both pods through a Secret, and the
  tool and the probe send it as the bearer token.
- TLS to `ate-env-api`: `tool_config.yaml` and `AteEnvCodeTool` default `endpoint` to
  `https://ate-env-api.ate-env.svc:7777`, for the default `ate-env manifest --api-tls=podcert`.
  Both Jobs in `job-fully-async.yaml` project the servicedns `ClusterTrustBundle` (signer
  `servicedns.podcert.ate.dev/identity`, label `podcert.ate.dev/canarying: live`) at
  `/run/servicedns-ca/trust-bundle.pem` and set `SUBSTRATE_ENV_TLS_CA_FILE` to it. Against a
  cluster that runs `ate-env manifest --api-tls=off`, run `API_TLS=off ./deploy.sh up`: it drops
  `https://` from the endpoint and the bundle and `SUBSTRATE_ENV_TLS_CA_FILE` from both Jobs. If you
  apply `job-fully-async.yaml` yourself, remove the lines that end in `# api-tls` and the `https://`
  in `tool_config.yaml`. `--api-tls=secret` has a CA of its own, which the Jobs do not mount.
- Two GKE GPU nodes with 8 GPUs each (validated on a3-ultragpu-8g / H200).
  Standard `nvidia.com/gpu` taint is tolerated; extra taints go in
  `GPU_TOLERATIONS`.
- CPU for the environments: the run keeps 64 environments (2 CPU / 4 GiB
  limits each) on Substrate's workers, which schedule on untainted nodes.
- GPU pod egress to GitHub, PyPI and Hugging Face; `kubectl` rights for Jobs,
  Services, ConfigMaps and Secrets in `default`. No Ray operator needed.

## Run

```bash
export KUBE_CONTEXT=<context>          # or PROJECT_ID ZONE CLUSTER
# export GPU_POOL=<node-pool>          # pin GPU pods to a pool (default: any GPU node)
# export GPU_TOLERATIONS=key=value     # extra NoSchedule taints on GPU nodes
# export API_TLS=off                   # ate-env-api deployed with --api-tls=off (default: podcert)
# export SUBSTRATE_ENV_AUTH_TOKEN=...  # caller token of ate-env-api
# export KUBECTL_ATE=<path>            # lets up/down delete leftover environments
./deploy.sh up
./deploy.sh logs
./deploy.sh down
```

Expect in the log: `ate-env-api probe ok`, `ray nodes with GPUs: 2/2`, then
`step:1` ... `step:12`, `=== DONE rc=0 ===`. About 8 minutes end to end on H200
(image pull, install and model download on both nodes; the first logged step takes
~12 s, later ones ~4.5 s).

Knobs (Job env in `job-fully-async.yaml`): `LOCAL_UPDATES` (24 local updates = 12 logged
steps, one per `SYNC_EVERY`: 1 warmup + 11 measured; 4 for a smoke test, 468 for one epoch of
the 7489 MATH prompts),
`PPO_MINI_BATCH` (16), `N_SAMPLES` (4), `SYNC_EVERY` (2), `STALENESS` (0.5),
`NGPUS_TRAIN`/`NGPUS_ROLLOUT` (8/8), `NODE_WAIT_S` (3600), `MODEL_ID`.
Tool settings in `tool_config.yaml`: `endpoint`, `max_envs`, `timeout_s`,
optional `rootfs_image`. Sizing: `max_envs` (32) x `agent.num_workers` (2, in
`run_fully_async.sh`) = `PPO_MINI_BATCH` x `N_SAMPLES`, so every trajectory of a step
can run a tool call at once instead of queueing on the pool. If the sandbox system
cannot hold that many environments, set `max_envs` to its maximum capacity divided by
the worker count.

## Files

| File | Purpose |
|---|---|
| `deploy.sh` | `up` / `logs` / `down`; renders the manifest, checks `ate-env-api` is up |
| `job-fully-async.yaml` | Ray head Job + worker Job + headless Service, pod anti-affinity, 8 GPUs each |
| `run_fully_async.sh` | runs in both pods: install, download, `ray start`; the head waits for the worker and trains |
| `ate_env_tool.py`, `tool_config.yaml` | verl `BaseTool` that runs code in Substrate environments; warm pool per rollout worker and event loop, deleted at process exit; `env_prefix` names this run's environments |

## What it covers

| Property | How |
|---|---|
| Agentic | `tool_agent` loop, up to 5 assistant turns, Python tool |
| GRPO, full weights | `adv_estimator=grpo`, n=4, FSDP actor, no LoRA, no offload |
| Async | rollouter streams into a queue, `staleness_threshold=0.5`, `partial_rollout=True`, NCCL weight push every 2 updates |
| Disaggregated | `hybrid_engine=False`; trainer and rollout pools each one whole node, pods anti-affine, so they never share a machine |
| Substrate sandbox | each environment is a Substrate actor; tool-call mean 0.3 to 0.6 s in validation |

## Scope note

MATH instead of SWE-bench because a 1.7B model solves essentially no SWE
instances and GRPO needs mixed outcomes per group. The sandbox is therefore
used only during the rollout; the reward is verl's rule-based MATH scorer, not
hidden tests run in a fresh environment. For both halves, switch to MBPP+ or
difficulty-filtered KodCode and add a verl `custom_reward_function` that runs
hidden tests through the `ate_env_rl` client; nothing else changes.

## Notes

- Jobs do not retry; Spot preemption or node upgrades mean `./deploy.sh up`
  again. Add PVC checkpointing for anything beyond a smoke run.
- Environments outlive the job; `up` and `down` delete them when
  `KUBECTL_ATE` is set, otherwise `kubectl-ate delete actor <id> -a ate-env --any-state`.
- The guest image is Python 3.11 standard library; set `rootfs_image` for
  other images.
- Nothing copies results out of the pods. Save `kubectl -n default logs
  job/verl-qwen3-1p7b-fully-async --tail=-1` after `=== DONE` and before `deploy.sh down`.
