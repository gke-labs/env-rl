# Miles in-process Harbor on ate-env

Run [Miles](https://github.com/radixark/miles) in-process Harbor rollouts
(`examples/experimental/harbor`) on Agent Substrate through
[`integrations/harbor`](../../integrations/harbor/README.md) (`ate_env_harbor:AteEnvEnvironment`).

There is no separate agent server or custom Miles sandbox client: Miles's
rollout workers invoke Harbor's `Trial.run()` in-process, and Harbor drives
`ate-env-api` over gRPC through `ate-env-harbor`.

## 1. Install in the Miles rollout environment

Miles requires the `harbor-miles-v0.20.0` branch of `harbor-framework/harbor`
for TITO truncation handling. Install that branch alongside `ate-env-rl` and
`ate-env-harbor` from this repository:

```bash
uv pip install "harbor @ git+https://github.com/harbor-framework/harbor@harbor-miles-v0.20.0"
uv pip install -e ./clients/python
uv pip install --no-deps -e ./integrations/harbor
uv pip install dockerfile-parse
```

(`--no-deps` keeps Miles's `harbor-miles-v0.20.0` pin intact while `ate-env-harbor`'s
`pyproject.toml` tracks upstream Harbor `>=0.25,<0.27`.)

## 2. Configure credentials and cluster endpoint

Miles launchers forward the token file **path** (never its contents) to Ray
workers. `ate-env-rl` reads `SUBSTRATE_ENV_AUTH_TOKEN_FILE` natively and reloads
the file on atomic replace:

```bash
mkdir -p ~/.config/ate-env
kubectl -n ate-env get secret ate-env-api-token -o jsonpath='{.data.token}' | base64 -d > ~/.config/ate-env/token
export SUBSTRATE_ENV_AUTH_TOKEN_FILE=~/.config/ate-env/token
export SUBSTRATE_ENV_API=127.0.0.1:7777   # or https://ate-env-api.ate-env.svc:7777 in-cluster
```

Register the dataset's resource class templates once (see
[`examples/harbor/README.md`](../harbor/README.md#4-register-the-resource-classes)).
Tasks whose verifier runs `apt-get` (including Terminal-Bench-2 `fix-git`)
need Linux capabilities beyond Substrate's minimal default set:

```bash
integrations/harbor/hack/register-templates.sh /path/to/tb2 -- \
  --add-capability CHOWN --add-capability DAC_OVERRIDE --add-capability FOWNER \
  --add-capability SETGID --add-capability SETUID \
  --guest-image <registry>/ate-env-guest@sha256:<digest> | sh
```

## 3. Single-task golden smoke (no GPUs required)

Verify the Miles Harbor connector, credential path forwarding, and `ate-env`
environment lifecycle on `fix-git` with Harbor's `oracle` agent:

```bash
export MILES_DIR=/path/to/miles
examples/miles/run-miles-ate-env.sh smoke --task fix-git
```

This runs `scripts/sandbox_smoke/run.py --connector harbor --backend ate-env`
and passes when the verifier returns `reward=1.0` and `exit_status='Submitted'`.

## 4. Launch a training rollout (start with host-process `terminus-2`)

Start with `terminus-2`, which runs in the Miles rollout worker process and
calls the session server over localhost/cluster network with **zero sandbox
egress** required:

```bash
export MILES_DIR=/path/to/miles
export HARBOR_ENV_KWARGS='{"build":"none","atespace":"ate-env","public_policy":"allow-all"}'
# Optional: warm derived templates and node caches once during preflight
export HARBOR_ATE_ENV_WARM=1

examples/miles/run-miles-ate-env.sh train \
  --num-nodes 1 --num-gpus-per-node 8 --skip-prepare \
  --hf-checkpoint /path/to/model \
  --ref-load /path/to/model_torch_dist \
  --save-dir /path/to/checkpoints \
  --prompt-data /path/to/tb2_train_terminus2.jsonl \
  --harbor-tasks-dir /path/to/tb2 \
  --rollout-batch-size 4 --n-samples-per-prompt 8 --global-batch-size 32
```

For in-sandbox agents (`mini-swe-agent`, `claude-code`, `opencode`), pass
`--session-server-external-host <reachable-host>` to `run.py` and ensure
`ate-env-api`'s egress policy allows the sandboxes to reach the session server
ports (`30000+` and SGLang router `31000`).
