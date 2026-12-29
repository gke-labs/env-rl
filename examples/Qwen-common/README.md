# Shared Qwen3.5 verl + uni-agent + Substrate library

Shared shell library and parameterized templates used by the two Qwen3.5 SWE RL recipes:

- [`examples/Qwen3.5-35B-A3B-verl`](../Qwen3.5-35B-A3B-verl/README.md): standalone 2-node 35B loop.
- [`examples/Qwen3.5-397B-A17B-verl`](../Qwen3.5-397B-A17B-verl/README.md): profile-driven 2- to 16-node 35B and 397B loops (with `JOB_SUFFIX` for multi-instance fleets).

Do not run files in this directory directly; follow either recipe's `README.md`.

## Files

| File | Purpose |
|---|---|
| `lib.sh` | Shared bash functions for deploy/render/purge (`qwen_init_kube_context`, `qwen_render_job`, `qwen_pack_configmap`, `qwen_apply_secrets`, `qwen_purge_envs`, `qwen_down`) and in-pod runtime (`qwen_check_topology`, `qwen_install_base_deps`, guarded verl patches, `qwen_probe_ate_env`, `qwen_download_model`, `qwen_render_task_config`, `qwen_build_datasets`, Ray head/worker helpers, `qwen_build_common_verl_overrides`, `qwen_run_verl_train`). Shipped into each pod's ConfigMap as `/workspace/cfg/lib.sh`. |
| `job-fully-async.yaml.tmpl` | Parameterized Kubernetes manifest (headless Ray Service + head Job + worker Job) rendered by `qwen_render_job`. |
| `task_config.yaml.tmpl` | Parameterized uni-agent task config (`r2e_gym` train + `swe_bench` validation, ReAct tools and SWE prompt) rendered inside each pod by `qwen_render_task_config`. |
| `tests/test_qwen_common.py` | Unit tests covering `bash -n`, YAML rendering for 35B and all 397B profiles, `task_config.yaml` rendering, topology validation, prefix-scoped purge, ConfigMap packaging, and verl override assembly. |

## Tests

Runs in CI via `ci-python` using the `uni-agent` Python 3.12 environment (which provides `pyyaml`):

```bash
uv run --frozen --python 3.12 --project integrations/uni-agent --extra test --group uni-agent pytest -q examples/Qwen-common/tests
```
