# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for examples/Qwen-common and the 35B / 397B Qwen3.5 recipes."""

from __future__ import annotations

import base64
import gzip
import json
import os
import pathlib
import stat
import subprocess
import tarfile
import textwrap

import pytest
import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
COMMON_DIR = REPO_ROOT / "examples" / "Qwen-common"
LIB_SH = COMMON_DIR / "lib.sh"
RECIPE_35B = REPO_ROOT / "examples" / "Qwen3.5-35B-A3B-verl"
RECIPE_397B = REPO_ROOT / "examples" / "Qwen3.5-397B-A17B-verl"

ALL_SCRIPTS = [
    LIB_SH,
    RECIPE_35B / "deploy.sh",
    RECIPE_35B / "run_fully_async.sh",
    RECIPE_397B / "deploy.sh",
    RECIPE_397B / "run_fully_async.sh",
]

PROFILES_397B = ["35b-easy", "35b-v1", "397b-smoke", "397b-easy", "397b-v1"]


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", "/tmp"),
        "LANG": "C.UTF-8",
    }
    if extra:
        env.update(extra)
    return env


def _run_bash(script: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", "-euo", "pipefail", "-c", script],
        capture_output=True,
        text=True,
        env=_clean_env(env),
        check=False,
    )


def _env_map(container: dict) -> dict[str, str | dict]:
    out: dict[str, str | dict] = {}
    for item in container.get("env", []):
        if "value" in item:
            out[item["name"]] = item["value"]
        elif "valueFrom" in item:
            out[item["name"]] = item["valueFrom"]
    return out


def _assert_no_placeholders(raw: str) -> None:
    for token in (
        "__HEAD_SVC__",
        "__JOB__",
        "__JOB_WORKER__",
        "__JOB_HF_SECRET__",
        "__JOB_SUBSTRATE_SECRET__",
        "__RAY_HEAD_HOST__",
        "__GPU_NODE_SELECTOR__",
        "__GPU_EXTRA_TOLERATIONS__",
        "__PROFILE_ENV_FROM__",
        "__HEAD_EXTRA_ENV__",
        "__WORKER_EXTRA_ENV__",
        "__GPU_EXTRA_ENV__",
        "__CPU_REQUEST__",
        "__MEM_REQUEST__",
        "__EPH_REQUEST__",
        "__RESOURCE_LIMITS__",
        "__DSHM_SIZE__",
        "__WORKER_INDEXED_SPEC__",
        "__ATE_ENV_ENDPOINT__",
        "__ATE_TEMPLATE__",
        "__ACTOR_PREFIX__",
        "__AGENT_MAX_STEPS__",
        "__SANDBOX_START_WAIT_LINE__",
    ):
        assert token not in raw, f"unsubstituted placeholder {token}"


@pytest.mark.parametrize("script_path", ALL_SCRIPTS, ids=lambda p: str(p.relative_to(REPO_ROOT)))
def test_bash_syntax(script_path: pathlib.Path) -> None:
    res = subprocess.run(["bash", "-n", str(script_path)], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_render_35b_defaults_and_special_chars() -> None:
    res = subprocess.run(
        [str(RECIPE_35B / "deploy.sh"), "render"],
        capture_output=True,
        text=True,
        env=_clean_env(
            {
                "GPU_POOL": "a3-ultra:pool&1",
                "GPU_TOLERATIONS": "dedicated=rl:gpu,team=a|b",
                "GPU_POD_ENV": "NCCL_SOCKET_IFNAME=eth0,CUSTOM_VAL=a:b|c&d",
            }
        ),
        check=False,
    )
    assert res.returncode == 0, res.stderr
    _assert_no_placeholders(res.stdout)
    docs = list(yaml.safe_load_all(res.stdout))
    assert len(docs) == 3
    svc, head_job, worker_job = docs

    assert svc["kind"] == "Service"
    assert svc["metadata"]["name"] == "verl-qwen3p5-35b-swe-head"
    assert svc["spec"]["selector"] == {"app": "verl-qwen3p5-35b-swe", "role": "head"}

    assert head_job["metadata"]["name"] == "verl-qwen3p5-35b-swe"
    head_spec = head_job["spec"]["template"]["spec"]
    assert head_spec["nodeSelector"] == {"cloud.google.com/gke-nodepool": "a3-ultra:pool&1"}
    assert {"key": "dedicated", "operator": "Equal", "value": "rl:gpu", "effect": "NoSchedule"} in head_spec[
        "tolerations"
    ]
    assert {"key": "team", "operator": "Equal", "value": "a|b", "effect": "NoSchedule"} in head_spec["tolerations"]

    head_c = head_spec["containers"][0]
    assert "envFrom" not in head_c
    assert head_c["resources"]["requests"] == {
        "cpu": "48",
        "memory": "700Gi",
        "nvidia.com/gpu": 8,
        "ephemeral-storage": "300Gi",
    }
    assert head_c["resources"]["limits"] == {"memory": "1200Gi", "nvidia.com/gpu": 8}
    head_env = _env_map(head_c)
    assert head_env["MODEL_ID"] == "Qwen/Qwen3.5-35B-A3B"
    assert head_env["TRAIN_BATCH"] == "16"
    assert head_env["SESSIONS"] == "128"
    assert head_env["ATE_TEMPLATE"] == "swe-2c6g"
    assert head_env["NCCL_SOCKET_IFNAME"] == "eth0"
    assert head_env["CUSTOM_VAL"] == "a:b|c&d"

    assert worker_job["metadata"]["name"] == "verl-qwen3p5-35b-swe-worker"
    assert "completionMode" not in worker_job["spec"]
    worker_c = worker_job["spec"]["template"]["spec"]["containers"][0]
    worker_env = _env_map(worker_c)
    assert worker_env["ROLE"] == "worker"
    assert worker_env["RAY_HEAD_HOST"] == "verl-qwen3p5-35b-swe-head.default.svc"
    assert worker_env["MODEL_ID"] == "Qwen/Qwen3.5-35B-A3B"
    assert worker_job["spec"]["template"]["spec"]["volumes"][2]["emptyDir"]["sizeLimit"] == "128Gi"


@pytest.mark.parametrize("profile", PROFILES_397B)
def test_render_397b_all_profiles_and_suffix(profile: str) -> None:
    res = subprocess.run(
        [str(RECIPE_397B / "deploy.sh"), "render"],
        capture_output=True,
        text=True,
        env=_clean_env({"PROFILE": profile, "JOB_SUFFIX": "a"}),
        check=False,
    )
    assert res.returncode == 0, res.stderr
    _assert_no_placeholders(res.stdout)
    docs = list(yaml.safe_load_all(res.stdout))
    assert len(docs) == 3
    svc, head_job, worker_job = docs

    assert svc["metadata"]["name"] == "verl-ray-head-a"
    assert head_job["metadata"]["name"] == "verl-qwen3p5-397b-swe-a"
    assert worker_job["metadata"]["name"] == "verl-qwen3p5-397b-swe-a-worker"
    assert worker_job["spec"]["completionMode"] == "Indexed"

    expected_workers = 1 if profile.startswith("35b-") else 15
    assert worker_job["spec"]["completions"] == expected_workers
    assert worker_job["spec"]["parallelism"] == expected_workers

    head_c = head_job["spec"]["template"]["spec"]["containers"][0]
    assert head_c["envFrom"] == [{"configMapRef": {"name": "verl-qwen3p5-397b-swe-a-profile"}}]
    assert head_c["resources"]["requests"]["cpu"] == "64"
    assert head_c["resources"]["limits"] == {"nvidia.com/gpu": 8}
    assert "memory" not in head_c["resources"]["limits"]
    assert _env_map(head_c)["ACTOR_PREFIX"] == "ua-a"

    worker_c = worker_job["spec"]["template"]["spec"]["containers"][0]
    worker_env = _env_map(worker_c)
    assert worker_env["RAY_HEAD_HOST"] == "verl-ray-head-a.default.svc"
    assert worker_env["ACTOR_PREFIX"] == "ua-a"
    assert worker_env["ATE_ENV_ENDPOINT"] == "ate-env-api.ate-env.svc:7777"
    assert worker_job["spec"]["template"]["spec"]["volumes"][2]["emptyDir"]["sizeLimit"] == "256Gi"


def test_render_rejects_bad_profile_and_malformed_kv() -> None:
    bad_prof = subprocess.run(
        [str(RECIPE_397B / "deploy.sh"), "render"],
        capture_output=True,
        text=True,
        env=_clean_env({"PROFILE": "nonexistent"}),
        check=False,
    )
    assert bad_prof.returncode == 2
    assert "no profile" in bad_prof.stdout

    bad_tol = subprocess.run(
        [str(RECIPE_35B / "deploy.sh"), "render"],
        capture_output=True,
        text=True,
        env=_clean_env({"GPU_TOLERATIONS": "missing_equals"}),
        check=False,
    )
    assert bad_tol.returncode != 0
    assert "must be KEY=VALUE" in bad_tol.stderr

    bad_env = subprocess.run(
        [str(RECIPE_397B / "deploy.sh"), "render"],
        capture_output=True,
        text=True,
        env=_clean_env({"PROFILE": "35b-easy", "GPU_POD_ENV": "=no_key"}),
        check=False,
    )
    assert bad_env.returncode != 0
    assert "empty key" in bad_env.stderr


def test_render_task_config_35b_and_397b(tmp_path: pathlib.Path) -> None:
    # 35B: uncompressed images.json, no start_wait_s, max_steps=100, actor_prefix=verl-qwen3p5-35b
    cfg_35b = tmp_path / "cfg35b"
    agent_35b = tmp_path / "agent35b"
    cfg_35b.mkdir()
    (cfg_35b / "task_config.yaml").write_text((COMMON_DIR / "task_config.yaml.tmpl").read_text(), encoding="utf-8")
    (cfg_35b / "images.json").write_text(json.dumps({"img": "ref@sha256:abc"}), encoding="utf-8")

    res = _run_bash(
        f"""
        source "{LIB_SH}"
        ATE_ENV_ENDPOINT="ate-env-api.ate-env.svc:7777"
        ATE_TEMPLATE="swe-2c6g"
        ACTOR_PREFIX="verl-qwen3p5-35b"
        AGENT_MAX_STEPS="100"
        qwen_render_task_config "{cfg_35b}" "{agent_35b}"
        """,
    )
    assert res.returncode == 0, res.stderr
    rendered_raw = (agent_35b / "task_config.yaml").read_text(encoding="utf-8")
    _assert_no_placeholders(rendered_raw)
    tasks = yaml.safe_load(rendered_raw)
    assert [t["name"] for t in tasks] == ["r2e_gym", "swe_bench"]
    kw = tasks[0]["sandbox"]["sandbox_kwargs"]
    assert kw["endpoint"] == "ate-env-api.ate-env.svc:7777"
    assert kw["template"] == "swe-2c6g"
    assert kw["actor_prefix"] == "verl-qwen3p5-35b"
    assert "start_wait_s" not in kw
    assert tasks[0]["agent"]["max_steps"] == 100
    assert json.loads((agent_35b / "images.json").read_text(encoding="utf-8")) == {"img": "ref@sha256:abc"}

    # 397B: gzipped images.json.gz, start_wait_s=1800, max_steps=150, actor_prefix=ua-a
    cfg_397b = tmp_path / "cfg397b"
    agent_397b = tmp_path / "agent397b"
    cfg_397b.mkdir()
    (cfg_397b / "task_config.yaml").write_text((COMMON_DIR / "task_config.yaml.tmpl").read_text(), encoding="utf-8")
    (cfg_397b / "images.json.gz").write_bytes(gzip.compress(json.dumps({"img2": "ref@sha256:def"}).encode("utf-8")))

    res2 = _run_bash(
        f"""
        source "{LIB_SH}"
        ATE_ENV_ENDPOINT="ate-env-api.ate-env.svc:7777"
        ATE_TEMPLATE="swe-1c4g"
        ACTOR_PREFIX="ua-a"
        AGENT_MAX_STEPS="150"
        SANDBOX_START_WAIT_S="1800"
        qwen_render_task_config "{cfg_397b}" "{agent_397b}"
        """,
    )
    assert res2.returncode == 0, res2.stderr
    tasks2 = yaml.safe_load((agent_397b / "task_config.yaml").read_text(encoding="utf-8"))
    kw2 = tasks2[0]["sandbox"]["sandbox_kwargs"]
    assert kw2["start_wait_s"] == 1800
    assert kw2["actor_prefix"] == "ua-a"
    assert tasks2[0]["agent"]["max_steps"] == 150
    assert json.loads((agent_397b / "images.json").read_text(encoding="utf-8")) == {"img2": "ref@sha256:def"}


@pytest.mark.parametrize("profile", PROFILES_397B)
def test_topology_checks_all_profiles_and_35b(profile: str) -> None:
    prof_path = RECIPE_397B / "profiles" / f"{profile}.env"
    res = _run_bash(
        f"""
        source "{LIB_SH}"
        eval "$(qwen_profile_env "{prof_path}")"
        qwen_check_topology
        """
    )
    assert res.returncode == 0, res.stdout + res.stderr


def test_topology_checks_35b_and_error_paths() -> None:
    ok_35b = _run_bash(
        f"""
        source "{LIB_SH}"
        NNODES_TRAIN=1 NNODES_ROLLOUT=1 TRAIN_TP=2 TRAIN_CP=1 TRAIN_PP=1 TRAIN_EP=8
        ROLLOUT_TP=2 ROLLOUT_DP=1 ROLLOUT_EP=1 TRAIN_BATCH=16 MINI_BATCH=8 SYNC_STEP=2
        SESSIONS=128 MASK_UNFINISHED_EPISODE=False
        qwen_check_topology
        """
    )
    assert ok_35b.returncode == 0, ok_35b.stdout + ok_35b.stderr

    bad_batch = _run_bash(
        f"""
        source "{LIB_SH}"
        NNODES_TRAIN=1 NNODES_ROLLOUT=1 TRAIN_TP=2 TRAIN_CP=1 TRAIN_PP=1 TRAIN_EP=8
        ROLLOUT_TP=2 ROLLOUT_DP=1 ROLLOUT_EP=1 TRAIN_BATCH=16 MINI_BATCH=7 SYNC_STEP=2
        SESSIONS=128 MASK_UNFINISHED_EPISODE=False
        qwen_check_topology
        """
    )
    assert bad_batch.returncode == 2
    assert "TRAIN_BATCH must equal SYNC_STEP * MINI_BATCH" in bad_batch.stdout

    bad_ep = _run_bash(
        f"""
        source "{LIB_SH}"
        NNODES_TRAIN=1 NNODES_ROLLOUT=1 TRAIN_TP=2 TRAIN_CP=1 TRAIN_PP=1 TRAIN_EP=16
        ROLLOUT_TP=2 ROLLOUT_DP=1 ROLLOUT_EP=1 TRAIN_BATCH=16 MINI_BATCH=8 SYNC_STEP=2
        SESSIONS=128 MASK_UNFINISHED_EPISODE=False
        qwen_check_topology
        """
    )
    assert bad_ep.returncode == 2
    assert "EP <= 8" in bad_ep.stdout

    warn_sessions = _run_bash(
        f"""
        source "{LIB_SH}"
        NNODES_TRAIN=1 NNODES_ROLLOUT=1 TRAIN_TP=2 TRAIN_CP=1 TRAIN_PP=2 TRAIN_EP=4
        ROLLOUT_TP=2 ROLLOUT_DP=1 ROLLOUT_EP=1 ROLLOUT_MAX_NUM_SEQS=16
        TRAIN_BATCH=16 MINI_BATCH=8 SYNC_STEP=2 SESSIONS=256 MASK_UNFINISHED_EPISODE=False
        qwen_check_topology
        """
    )
    assert warn_sessions.returncode == 0
    assert "WARNING: SESSIONS=256" in warn_sessions.stdout


def test_purge_envs_prefix_isolation(tmp_path: pathlib.Path) -> None:
    log_file = tmp_path / "deletes.log"
    fake_ate = tmp_path / "kubectl-ate"
    fake_ate.write_text(
        textwrap.dedent(
            f"""\
            #!/usr/bin/env bash
            if [[ "$*" == *"get actors"* ]]; then
              cat <<'OUT'
            ATESPACE NAME TEMPLATE STATE
            ate-env ua-0123456789ab swe-1c4g ACTOR_STATE_RUNNING
            ate-env ua-probe-1234abcd swe-1c4g ACTOR_STATE_RUNNING
            ate-env ua-deadbeef0000 swe-1c4g ACTOR_STATE_DELETING
            ate-env ua-a-0123456789ab swe-1c4g ACTOR_STATE_RUNNING
            ate-env verl-qwen3p5-35b-abcdef012345 swe-2c6g ACTOR_STATE_RUNNING
            OUT
              exit 0
            fi
            echo "$*" >> "{log_file}"
            """
        ),
        encoding="utf-8",
    )
    fake_ate.chmod(fake_ate.stat().st_mode | stat.S_IEXEC)

    res = _run_bash(
        f"""
        source "{LIB_SH}"
        KUBE_CONTEXT=test-ctx KUBECTL_ATE="{fake_ate}" qwen_purge_envs ua
        """
    )
    assert res.returncode == 0, res.stderr
    deleted = sorted(log_file.read_text(encoding="utf-8").splitlines())
    assert len(deleted) == 2
    assert any("ua-0123456789ab" in line and "--any-state" not in line for line in deleted)
    assert any("ua-probe-1234abcd" in line and "--any-state" not in line for line in deleted)
    assert not any("ua-a-" in line or "ua-deadbeef0000" in line or "verl-qwen3p5-35b-" in line for line in deleted)

    log_file.unlink()
    res35 = _run_bash(
        f"""
        source "{LIB_SH}"
        KUBE_CONTEXT=test-ctx KUBECTL_ATE="{fake_ate}" PURGE_ANY_STATE=1 qwen_purge_envs verl-qwen3p5-35b
        """
    )
    assert res35.returncode == 0, res35.stderr
    deleted35 = log_file.read_text(encoding="utf-8").splitlines()
    assert len(deleted35) == 1
    assert "verl-qwen3p5-35b-abcdef012345" in deleted35[0]
    assert "--any-state" in deleted35[0]


def test_pack_configmap_bundles_lib_sh_and_templates(tmp_path: pathlib.Path) -> None:
    log_file = tmp_path / "kubectl.log"
    snapshot_dir = tmp_path / "captured"
    snapshot_dir.mkdir()
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_kubectl = fake_bin / "kubectl"
    fake_kubectl.write_text(
        textwrap.dedent(
            f"""\
            #!/usr/bin/env bash
            echo "$*" >> "{log_file}"
            for arg in "$@"; do
              if [[ "$arg" == --from-file=* ]]; then
                kv="${{arg#--from-file=}}"
                key="${{kv%%=*}}"
                src="${{kv#*=}}"
                if [ -f "$src" ]; then
                  cp "$src" "{snapshot_dir}/$key"
                fi
              fi
            done
            """
        ),
        encoding="utf-8",
    )
    fake_kubectl.chmod(fake_kubectl.stat().st_mode | stat.S_IEXEC)
    images = tmp_path / "images.json"
    images.write_text(json.dumps({"a": "b@sha256:123"}), encoding="utf-8")

    def _check_captured_payload(tar_names: tuple[str, ...]) -> None:
        total_encoded = 0
        for p in snapshot_dir.iterdir():
            raw = p.read_bytes()
            if p.name.endswith((".tgz", ".gz")):
                total_encoded += len(base64.b64encode(raw))
            else:
                total_encoded += len(raw)
        # Keep well under Kubernetes' 1 MiB ConfigMap limit (even with base64 overhead)
        # so an 8,101-image images.json.gz fits alongside the client/provider tarballs.
        assert total_encoded < 600_000, f"ConfigMap base payload too large: {total_encoded} bytes"
        for tname in tar_names:
            with tarfile.open(snapshot_dir / tname, "r:gz") as tf:
                members = tf.getnames()
            assert members, f"{tname} is empty"
            assert not any("/tests/" in f"/{m}/" or m.endswith("/tests") for m in members), (
                f"{tname} must not bundle tests/: {members[:10]}"
            )

    env = _clean_env(
        {
            "PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            "KUBE_CONTEXT": "test-ctx",
            "IMAGES_JSON": str(images),
            "HF_TOKEN": "hf_secret_value",
            "SUBSTRATE_ENV_AUTH_TOKEN": "sub_secret_value",
        }
    )
    res = subprocess.run([str(RECIPE_35B / "deploy.sh"), "up"], capture_output=True, text=True, env=env, check=False)
    assert res.returncode == 0, res.stdout + res.stderr
    log_text = log_file.read_text(encoding="utf-8")
    assert "--from-file=lib.sh=" in log_text
    assert "--from-file=run_fully_async.sh=" in log_text
    assert "--from-file=task_config.yaml=" in log_text
    assert "--from-file=ate-env-rl.tgz=" in log_text
    assert "--from-file=images.json=" in log_text
    assert "--server-side --force-conflicts" in log_text
    assert "verl-qwen3p5-35b-swe-hf-token" in log_text
    assert "verl-qwen3p5-35b-swe-substrate-token" in log_text
    assert "hf_secret_value" not in log_text
    assert "sub_secret_value" not in log_text
    _check_captured_payload(("uni-agent-substrate.tgz", "ate-env-rl.tgz"))

    for p in snapshot_dir.iterdir():
        p.unlink()
    log_file.unlink()
    res397 = subprocess.run(
        [str(RECIPE_397B / "deploy.sh"), "up"],
        capture_output=True,
        text=True,
        env={**env, "PROFILE": "35b-easy", "JOB_SUFFIX": "b"},
        check=False,
    )
    assert res397.returncode == 0, res397.stdout + res397.stderr
    log397 = log_file.read_text(encoding="utf-8")
    assert "--from-file=lib.sh=" in log397
    assert "--from-file=images.json.gz=" in log397
    assert "--from-file=ate-client.tgz=" in log397
    assert "--server-side --force-conflicts" in log397
    assert "verl-qwen3p5-397b-swe-b-profile" in log397
    _check_captured_payload(("uni-agent-substrate.tgz", "ate-client.tgz"))


def test_up_cleans_tmpdir_on_success_and_failure(tmp_path: pathlib.Path) -> None:
    isolated_tmp = tmp_path / "tmpdir"
    isolated_tmp.mkdir()
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_kubectl = fake_bin / "kubectl"
    fake_kubectl.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env bash
            if [ "${FAIL_APPLY:-0}" = "1" ] && [[ "$*" == *"apply"* ]]; then
              exit 1
            fi
            """
        ),
        encoding="utf-8",
    )
    fake_kubectl.chmod(fake_kubectl.stat().st_mode | stat.S_IEXEC)
    images = tmp_path / "images.json"
    images.write_text(json.dumps({"a": "b@sha256:123"}), encoding="utf-8")

    base_env = _clean_env(
        {
            "PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            "TMPDIR": str(isolated_tmp),
            "KUBE_CONTEXT": "test-ctx",
            "IMAGES_JSON": str(images),
            "PROFILE": "35b-easy",
        }
    )

    ok = subprocess.run([str(RECIPE_397B / "deploy.sh"), "up"], capture_output=True, text=True, env=base_env, check=False)
    assert ok.returncode == 0, ok.stdout + ok.stderr
    assert list(isolated_tmp.iterdir()) == []

    fail = subprocess.run(
        [str(RECIPE_397B / "deploy.sh"), "up"],
        capture_output=True,
        text=True,
        env={**base_env, "FAIL_APPLY": "1"},
        check=False,
    )
    assert fail.returncode != 0
    assert list(isolated_tmp.iterdir()) == []


def test_build_common_verl_overrides_and_fp8_pp_helpers(tmp_path: pathlib.Path) -> None:
    cfg = tmp_path / "config.json"
    cfg.write_text(
        json.dumps(
            {
                "text_config": {
                    "num_hidden_layers": 60,
                    "layer_types": ["linear_attention", "full_attention"],
                    "mtp_num_hidden_layers": 1,
                },
                "vision_config": {"depth": 1},
            }
        ),
        encoding="utf-8",
    )
    fp8_out = tmp_path / "fp8.txt"

    res = _run_bash(
        f"""
        source "{LIB_SH}"
        ROLLOUT_QUANT=fp8 qwen_build_fp8_overrides "{cfg}" "{fp8_out}"
        TRAIN_PP=8 PP_EDGE_LAYERS="" qwen_build_pp_split_overrides "{cfg}"
        MODEL_ID="Qwen/Qwen3.5-397B-A17B"
        MODEL_PATH="/workspace/models/Qwen3.5-397B-A17B"
        PROMPT_LENGTH=8192 RESPONSE_LENGTH=65536 MAX_MODEL_LEN=73728
        NNODES_TRAIN=8 NNODES_ROLLOUT=8
        TRAIN_TP=2 TRAIN_CP=1 TRAIN_PP=8 TRAIN_EP=8
        ROLLOUT_TP=8 ROLLOUT_N=16 ROLLOUT_HYBRID_FLAGS=1
        TRAIN_BATCH=1024 MINI_BATCH=512 SYNC_STEP=2 VAL_TASKS=20 TOTAL_STEPS=7
        SESSIONS=768 GATEWAYS=8 AGENT_WORKERS=8
        SANDBOX_STARTUP_CONCURRENCY=512 ATE_ENV_IMAGE_DIGESTS=/workspace/agent/images.json
        NCCL_SOCKET_IFNAME="eth0,eth1"
        RAY_EXTRA_OVERRIDES=('+ray_kwargs.ray_init.runtime_env.env_vars.SANDBOX_STARTUP_TIMEOUT="2400"')
        MODEL_EXTRA_OVERRIDES=(actor_rollout_ref.hybrid_engine=False)
        ROLLOUT_EXTRA_OVERRIDES=(actor_rollout_ref.rollout.quantization=fp8 "${{FP8_OVERRIDES[@]}}")
        ACTOR_EXTRA_OVERRIDES=("${{PP_SPLIT[@]}}")
        TRAINER_EXTRA_OVERRIDES=(trainer.log_val_generations=2)
        UPDATE_WEIGHTS_BUCKET_MB=1024 VAL_BEFORE_TRAIN=False
        qwen_build_common_verl_overrides
        printf '%s\\n' "${{OVERRIDES[@]}}"
        """
    )
    assert res.returncode == 0, res.stderr
    lines = res.stdout.splitlines()
    assert "model_engine=megatron" in lines
    assert "actor_rollout_ref.hybrid_engine=False" in lines
    assert "actor_rollout_ref.rollout.quantization=fp8" in lines
    assert "+actor_rollout_ref.rollout.engine_kwargs.vllm.hf_overrides.quantization_config.quant_method=fp8" in lines
    assert "+actor_rollout_ref.actor.megatron.override_transformer_config.num_layers_in_first_pipeline_stage=6" in lines
    assert "+ray_kwargs.ray_init.runtime_env.env_vars.NCCL_SOCKET_IFNAME='eth0,eth1'" in lines
    assert "actor_rollout_ref.rollout.checkpoint_engine.update_weights_bucket_megabytes=1024" in lines
    assert "trainer.val_before_train=False" in lines
    assert "trainer.experiment_name=qwen3.5-397b-a17b-react-substrate" in lines
    assert "trainer.log_val_generations=2" in lines

    bad_pp = _run_bash(
        f"""
        source "{LIB_SH}"
        TRAIN_PP=8 PP_EDGE_LAYERS=4 qwen_build_pp_split_overrides "{cfg}"
        """
    )
    assert bad_pp.returncode != 0
    assert "does not split 60 layers over PP=8" in bad_pp.stderr
