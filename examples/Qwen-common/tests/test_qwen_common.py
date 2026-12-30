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

import gzip
import hashlib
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
K8S_CONFIGMAP_RAW_LIMIT = 1_048_576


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
        "__JOB_IMAGES_CM__",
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
    # GPU_POOL contains ": ", "#", and "}" so dropping yq() breaks YAML parsing.
    res = subprocess.run(
        [str(RECIPE_35B / "deploy.sh"), "render"],
        capture_output=True,
        text=True,
        env=_clean_env(
            {
                "PROFILE_CONFIGMAP": "stray-cm",
                "GPU_POOL": "a: b # }",
                "GPU_TOLERATIONS": "dedicated=rl:gpu, team=a|b",
                "GPU_POD_ENV": "NCCL_SOCKET_IFNAME=eth0, CUSTOM_VAL=a:b|c&d \U0001f680",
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
    assert head_spec["nodeSelector"] == {"cloud.google.com/gke-nodepool": "a: b # }"}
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
    assert head_env["CUSTOM_VAL"] == "a:b|c&d \U0001f680"

    assert worker_job["metadata"]["name"] == "verl-qwen3p5-35b-swe-worker"
    assert "completionMode" not in worker_job["spec"]
    worker_c = worker_job["spec"]["template"]["spec"]["containers"][0]
    assert "envFrom" not in worker_c
    worker_env = _env_map(worker_c)
    assert worker_env["ROLE"] == "worker"
    assert worker_env["RAY_HEAD_HOST"] == "verl-qwen3p5-35b-swe-head.default.svc"
    assert worker_env["MODEL_ID"] == "Qwen/Qwen3.5-35B-A3B"
    vols = {v["name"]: v for v in worker_job["spec"]["template"]["spec"]["volumes"]}
    assert vols["images"]["configMap"]["name"] == "verl-qwen3p5-35b-swe-images"
    assert vols["dshm"]["emptyDir"]["sizeLimit"] == "128Gi"

    # Single-pass placeholder substitution: placeholder token inside a value must stay literal.
    res_tok = subprocess.run(
        [str(RECIPE_35B / "deploy.sh"), "render"],
        capture_output=True,
        text=True,
        env=_clean_env({"GPU_POOL": "__DSHM_SIZE__"}),
        check=False,
    )
    assert res_tok.returncode == 0, res_tok.stderr
    docs_tok = list(yaml.safe_load_all(res_tok.stdout))
    assert docs_tok[1]["spec"]["template"]["spec"]["nodeSelector"] == {
        "cloud.google.com/gke-nodepool": "__DSHM_SIZE__"
    }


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
    vols = {v["name"]: v for v in worker_job["spec"]["template"]["spec"]["volumes"]}
    assert vols["images"]["configMap"]["name"] == "verl-qwen3p5-397b-swe-a-images"
    assert vols["dshm"]["emptyDir"]["sizeLimit"] == "256Gi"


def test_render_rejects_bad_profile_and_malformed_kv(tmp_path: pathlib.Path) -> None:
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

    for bad_val in ("=no_key", " =v"):
        bad_env = subprocess.run(
            [str(RECIPE_397B / "deploy.sh"), "render"],
            capture_output=True,
            text=True,
            env=_clean_env({"PROFILE": "35b-easy", "GPU_POD_ENV": bad_val}),
            check=False,
        )
        assert bad_env.returncode != 0
        assert "empty key" in bad_env.stderr

    # Newline or regex metacharacters in JOB_SUFFIX must be rejected.
    for bad_suffix in ("a\nINJECTED=evil", "v1.0", ".*"):
        bad_sfx = subprocess.run(
            [str(RECIPE_397B / "deploy.sh"), "render"],
            capture_output=True,
            text=True,
            env=_clean_env({"PROFILE": "35b-easy", "JOB_SUFFIX": bad_suffix}),
            check=False,
        )
        assert bad_sfx.returncode == 2
        assert "invalid JOB_SUFFIX" in bad_sfx.stderr

    # Invalid NNODES_TRAIN / NNODES_ROLLOUT (including bash arithmetic command injection).
    marker = tmp_path / "pwned"
    for bad_nodes in ("0", "-1", "abc", f"BASH_VERSINFO[$(touch {marker})]"):
        prof = tmp_path / "bad.env"
        prof.write_text(
            f"NNODES_TRAIN={bad_nodes}\nNNODES_ROLLOUT=2\nMEM_REQUEST=700Gi\nEPH_REQUEST=300Gi\n",
            encoding="utf-8",
        )
        bad_n = subprocess.run(
            [str(RECIPE_397B / "deploy.sh"), "render"],
            capture_output=True,
            text=True,
            env=_clean_env({"PROFILE_FILE": str(prof)}),
            check=False,
        )
        assert bad_n.returncode == 2
        assert not marker.exists()


def test_render_task_config_35b_and_397b(tmp_path: pathlib.Path) -> None:
    # 35B: uncompressed images.json in images_dir, no start_wait_s, max_steps=100.
    cfg_35b = tmp_path / "cfg35b"
    img_35b = tmp_path / "img35b"
    agent_35b = tmp_path / "agent35b"
    cfg_35b.mkdir()
    img_35b.mkdir()
    (cfg_35b / "task_config.yaml").write_text((COMMON_DIR / "task_config.yaml.tmpl").read_text(), encoding="utf-8")
    (img_35b / "images.json").write_text(json.dumps({"img": "ref@sha256:abc"}), encoding="utf-8")

    res = _run_bash(
        f"""
        source "{LIB_SH}"
        ATE_ENV_ENDPOINT="https://__ATE_TEMPLATE__:7777"
        ATE_TEMPLATE="swe-2c6g-\U0001f680"
        ACTOR_PREFIX="verl-qwen3p5-35b"
        AGENT_MAX_STEPS="100"
        qwen_render_task_config "{cfg_35b}" "{agent_35b}" "{img_35b}"
        """,
    )
    assert res.returncode == 0, res.stderr
    rendered_raw = (agent_35b / "task_config.yaml").read_text(encoding="utf-8")
    tasks = yaml.safe_load(rendered_raw)
    assert [t["name"] for t in tasks] == ["r2e_gym", "swe_bench"]
    kw = tasks[0]["sandbox"]["sandbox_kwargs"]
    assert kw["endpoint"] == "https://__ATE_TEMPLATE__:7777"
    assert kw["template"] == "swe-2c6g-\U0001f680"
    assert kw["actor_prefix"] == "verl-qwen3p5-35b"
    assert "start_wait_s" not in kw
    assert tasks[0]["agent"]["max_steps"] == 100
    assert json.loads((agent_35b / "images.json").read_text(encoding="utf-8")) == {"img": "ref@sha256:abc"}

    # 397B: gzipped images.json.gz, start_wait_s=1800, max_steps=150, actor_prefix=ua-a.
    cfg_397b = tmp_path / "cfg397b"
    img_397b = tmp_path / "img397b"
    agent_397b = tmp_path / "agent397b"
    cfg_397b.mkdir()
    img_397b.mkdir()
    (cfg_397b / "task_config.yaml").write_text((COMMON_DIR / "task_config.yaml.tmpl").read_text(), encoding="utf-8")
    (img_397b / "images.json.gz").write_bytes(gzip.compress(json.dumps({"img2": "ref@sha256:def"}).encode("utf-8")))

    res2 = _run_bash(
        f"""
        source "{LIB_SH}"
        ATE_ENV_ENDPOINT="ate-env-api.ate-env.svc:7777"
        ATE_TEMPLATE="swe-1c4g"
        ACTOR_PREFIX="ua-a"
        AGENT_MAX_STEPS="150"
        SANDBOX_START_WAIT_S="1800"
        qwen_render_task_config "{cfg_397b}" "{agent_397b}" "{img_397b}"
        """,
    )
    assert res2.returncode == 0, res2.stderr
    tasks2 = yaml.safe_load((agent_397b / "task_config.yaml").read_text(encoding="utf-8"))
    kw2 = tasks2[0]["sandbox"]["sandbox_kwargs"]
    assert kw2["start_wait_s"] == 1800
    assert kw2["actor_prefix"] == "ua-a"
    assert tasks2[0]["agent"]["max_steps"] == 150
    assert json.loads((agent_397b / "images.json").read_text(encoding="utf-8")) == {"img2": "ref@sha256:def"}

    # Missing both images.json and images.json.gz must fail loudly.
    empty_cfg = tmp_path / "empty_cfg"
    empty_img = tmp_path / "empty_img"
    empty_cfg.mkdir()
    empty_img.mkdir()
    (empty_cfg / "task_config.yaml").write_text((COMMON_DIR / "task_config.yaml.tmpl").read_text(), encoding="utf-8")
    missing = _run_bash(
        f"""
        source "{LIB_SH}"
        ATE_ENV_ENDPOINT="ate-env-api.ate-env.svc:7777"
        ATE_TEMPLATE="swe-1c4g"
        ACTOR_PREFIX="ua"
        qwen_render_task_config "{empty_cfg}" "{tmp_path / 'agent_missing'}" "{empty_img}"
        """
    )
    assert missing.returncode != 0
    assert str(empty_img) in missing.stderr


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

    # 35B must validate topology before installing dependencies.
    src_35b = (RECIPE_35B / "run_fully_async.sh").read_text(encoding="utf-8")
    assert src_35b.index("qwen_check_topology") < src_35b.index("qwen_install_base_deps")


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
            ate-env ua-v1.0-0123456789ab swe-1c4g ACTOR_STATE_RUNNING
            ate-env ua-v1x0-0123456789ab swe-1c4g ACTOR_STATE_RUNNING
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

    # Literal prefix match: regex metacharacters in prefix must not match other actors.
    log_file.unlink()
    res_dot = _run_bash(
        f"""
        source "{LIB_SH}"
        KUBE_CONTEXT=test-ctx KUBECTL_ATE="{fake_ate}" qwen_purge_envs 'ua-v1.0'
        """
    )
    assert res_dot.returncode == 0, res_dot.stderr
    deleted_dot = log_file.read_text(encoding="utf-8").splitlines()
    assert len(deleted_dot) == 1
    assert "ua-v1.0-0123456789ab" in deleted_dot[0]

    log_file.unlink()
    res_star = _run_bash(
        f"""
        source "{LIB_SH}"
        KUBE_CONTEXT=test-ctx KUBECTL_ATE="{fake_ate}" qwen_purge_envs 'ua-.*'
        """
    )
    assert res_star.returncode == 0, res_star.stderr
    assert not log_file.exists()

    # 35B uses --any-state; 397B must ignore ambient PURGE_ANY_STATE=1.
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

    log_file.unlink()
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_kubectl = fake_bin / "kubectl"
    fake_kubectl.write_text("#!/usr/bin/env bash\ncat >/dev/null\n", encoding="utf-8")
    fake_kubectl.chmod(fake_kubectl.stat().st_mode | stat.S_IEXEC)
    images = tmp_path / "images.json"
    images.write_text(json.dumps({"a": "b@sha256:123"}), encoding="utf-8")
    env397 = _clean_env(
        {
            "PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            "KUBE_CONTEXT": "test-ctx",
            "KUBECTL_ATE": str(fake_ate),
            "IMAGES_JSON": str(images),
            "PROFILE": "35b-easy",
            "PURGE_ANY_STATE": "1",
        }
    )
    for subcmd in ("up", "down"):
        if log_file.exists():
            log_file.unlink()
        r = subprocess.run([str(RECIPE_397B / "deploy.sh"), subcmd], capture_output=True, text=True, env=env397, check=False)
        assert r.returncode == 0, r.stdout + r.stderr
        lines = log_file.read_text(encoding="utf-8").splitlines()
        assert lines and all("--any-state" not in line for line in lines)


def test_pack_configmap_bundles_lib_sh_and_templates(tmp_path: pathlib.Path) -> None:
    log_file = tmp_path / "kubectl.log"
    snapshot_dir = tmp_path / "captured"
    snapshot_dir.mkdir()
    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir()
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_kubectl = fake_bin / "kubectl"
    fake_kubectl.write_text(
        textwrap.dedent(
            f"""\
            #!/usr/bin/env bash
            echo "$*" >> "{log_file}"
            if [[ "$*" == *"create configmap "* ]]; then
              cm_name=""
              prev=""
              for arg in "$@"; do
                if [ "$prev" = "configmap" ]; then
                  cm_name="$arg"
                  break
                fi
                prev="$arg"
              done
              mkdir -p "{snapshot_dir}/$cm_name"
              for arg in "$@"; do
                if [[ "$arg" == --from-file=* ]]; then
                  kv="${{arg#--from-file=}}"
                  key="${{kv%%=*}}"
                  src="${{kv#*=}}"
                  if [ -f "$src" ]; then
                    cp "$src" "{snapshot_dir}/$cm_name/$key"
                  fi
                fi
              done
            elif [[ "$*" == *"create secret generic "* ]]; then
              sec_name=""
              prev=""
              for arg in "$@"; do
                if [ "$prev" = "generic" ]; then
                  sec_name="$arg"
                  break
                fi
                prev="$arg"
              done
              cat > "{secrets_dir}/$sec_name"
            elif [[ "$*" == *" -f -"* ]]; then
              cat >/dev/null
            fi
            """
        ),
        encoding="utf-8",
    )
    fake_kubectl.chmod(fake_kubectl.stat().st_mode | stat.S_IEXEC)

    # Build a synthetic 8,121-entry images.json (matching 8,101 R2E-Gym-V1 + 20 SWE-bench val)
    # to prove each ConfigMap stays under Kubernetes' 1 MiB (1,048,576-byte) decoded raw limit.
    big_images = {
        f"docker.io/r2egym/repo-{i}:tag": f"us-docker.pkg.dev/proj/repo/img-{i}@sha256:{hashlib.sha256(str(i).encode()).hexdigest()}"
        for i in range(8121)
    }
    images = tmp_path / "images.json"
    images.write_text(json.dumps(big_images), encoding="utf-8")

    small_images = tmp_path / "small_images.json"
    small_images.write_text(json.dumps({"a": "b@sha256:123"}), encoding="utf-8")

    def _check_captured_cms(main_cm: str, images_cm: str, tar_names: tuple[str, ...]) -> None:
        for cm_name in (main_cm, images_cm):
            cm_path = snapshot_dir / cm_name
            assert cm_path.is_dir(), f"missing ConfigMap {cm_name}"
            raw_total = sum(p.stat().st_size for p in cm_path.iterdir())
            assert raw_total < K8S_CONFIGMAP_RAW_LIMIT, (
                f"ConfigMap {cm_name} exceeds 1 MiB raw limit: {raw_total} bytes"
            )
        for tname in tar_names:
            with tarfile.open(snapshot_dir / main_cm / tname, "r:gz") as tf:
                members = tf.getnames()
            assert members, f"{tname} is empty"
            assert not any("/tests/" in f"/{m}/" or m.endswith("/tests") for m in members), (
                f"{tname} must not bundle tests/: {members[:10]}"
            )

    env = _clean_env(
        {
            "PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            "KUBE_CONTEXT": "test-ctx",
            "IMAGES_JSON": str(small_images),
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
    assert "hf_secret_value" not in log_text
    assert "sub_secret_value" not in log_text
    assert (secrets_dir / "verl-qwen3p5-35b-swe-hf-token").read_text(encoding="utf-8") == "hf_secret_value"
    assert (secrets_dir / "verl-qwen3p5-35b-swe-substrate-token").read_text(encoding="utf-8") == "sub_secret_value"
    _check_captured_cms("verl-qwen3p5-35b-swe", "verl-qwen3p5-35b-swe-images", ("uni-agent-substrate.tgz", "ate-env-rl.tgz"))

    # 397B with 8,121-entry images.json: both ConfigMaps must stay strictly under 1,048,576 raw bytes.
    log_file.unlink()
    res397 = subprocess.run(
        [str(RECIPE_397B / "deploy.sh"), "up"],
        capture_output=True,
        text=True,
        env={**env, "IMAGES_JSON": str(images), "PROFILE": "35b-easy", "JOB_SUFFIX": "b"},
        check=False,
    )
    assert res397.returncode == 0, res397.stdout + res397.stderr
    log397 = log_file.read_text(encoding="utf-8")
    assert "--from-file=lib.sh=" in log397
    assert "--from-file=images.json.gz=" in log397
    assert "--from-file=ate-client.tgz=" in log397
    assert "--server-side --force-conflicts" in log397
    assert "verl-qwen3p5-397b-swe-b-profile" in log397
    assert (secrets_dir / "verl-qwen3p5-397b-swe-b-hf-token").read_text(encoding="utf-8") == "hf_secret_value"
    assert (secrets_dir / "verl-qwen3p5-397b-swe-b-substrate-token").read_text(encoding="utf-8") == "sub_secret_value"
    _check_captured_cms(
        "verl-qwen3p5-397b-swe-b",
        "verl-qwen3p5-397b-swe-b-images",
        ("uni-agent-substrate.tgz", "ate-client.tgz"),
    )


def test_deploy_down_deletes_configmaps_and_secrets(tmp_path: pathlib.Path) -> None:
    log_file = tmp_path / "kubectl.log"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_kubectl = fake_bin / "kubectl"
    fake_kubectl.write_text(f"#!/usr/bin/env bash\necho \"$*\" >> \"{log_file}\"\n", encoding="utf-8")
    fake_kubectl.chmod(fake_kubectl.stat().st_mode | stat.S_IEXEC)
    env = _clean_env(
        {
            "PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            "KUBE_CONTEXT": "test-ctx",
            "PROFILE": "35b-easy",
            "JOB_SUFFIX": "c",
        }
    )
    res35 = subprocess.run([str(RECIPE_35B / "deploy.sh"), "down"], capture_output=True, text=True, env=env, check=False)
    assert res35.returncode == 0, res35.stderr
    t35 = log_file.read_text(encoding="utf-8")
    assert "delete configmap verl-qwen3p5-35b-swe verl-qwen3p5-35b-swe-images" in t35
    assert "delete secret verl-qwen3p5-35b-swe-hf-token verl-qwen3p5-35b-swe-substrate-token" in t35

    log_file.unlink()
    res397 = subprocess.run([str(RECIPE_397B / "deploy.sh"), "down"], capture_output=True, text=True, env=env, check=False)
    assert res397.returncode == 0, res397.stderr
    t397 = log_file.read_text(encoding="utf-8")
    assert "delete configmap verl-qwen3p5-397b-swe-c verl-qwen3p5-397b-swe-c-images verl-qwen3p5-397b-swe-c-profile" in t397
    assert "delete secret verl-qwen3p5-397b-swe-c-hf-token verl-qwen3p5-397b-swe-c-substrate-token" in t397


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
            if [[ "$*" == *" -f -"* ]]; then
              cat >/dev/null
            fi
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


def test_install_base_deps_missing_and_corrupt_tarball(tmp_path: pathlib.Path) -> None:
    cfg = tmp_path / "cfg"
    cfg.mkdir()
    agent = tmp_path / "agent"
    client = tmp_path / "ate-client"
    site_pkgs = tmp_path / "site-packages"
    site_pkgs.mkdir()
    pip_log = tmp_path / "pipq.log"
    after_marker = tmp_path / "after.marker"

    # Missing tarball with ALLOW_UNPINNED_CLIENT_FALLBACK=0 must fail loudly inside
    # qwen_install_bundled_clients before any pip fallback or later step runs.
    missing = _run_bash(
        f"""
        source "{LIB_SH}"
        qwen_pipq() {{ echo "$*" >> "{pip_log}"; }}
        QWEN_CFG_DIR="{cfg}" QWEN_AGENT_DIR="{agent}" QWEN_CLIENT_DIR="{client}" \
          QWEN_SITE_PACKAGES="{site_pkgs}" ALLOW_UNPINNED_CLIENT_FALLBACK=0 \
          qwen_install_bundled_clients
        touch "{after_marker}"
        """
    )
    assert missing.returncode != 0
    assert "missing bundled ate-env-rl client tarball" in missing.stderr
    assert not pip_log.exists(), f"unexpected pipq call: {pip_log.read_text()}"
    assert not after_marker.exists()
    assert not (site_pkgs / "uni_agent_substrate.pth").exists()

    # Corrupt client tarball must fail on tar extraction inside qwen_install_bundled_clients
    # before invoking pip or writing uni_agent_substrate.pth.
    (cfg / "ate-client.tgz").write_bytes(b"not a gzip tarball")
    corrupt = _run_bash(
        f"""
        source "{LIB_SH}"
        qwen_pipq() {{ echo "$*" >> "{pip_log}"; }}
        QWEN_CFG_DIR="{cfg}" QWEN_AGENT_DIR="{agent}" QWEN_CLIENT_DIR="{client}" \
          QWEN_SITE_PACKAGES="{site_pkgs}" ALLOW_UNPINNED_CLIENT_FALLBACK=0 \
          qwen_install_bundled_clients
        touch "{after_marker}"
        """
    )
    assert corrupt.returncode != 0
    assert not pip_log.exists(), f"unexpected pipq call: {pip_log.read_text()}"
    assert not after_marker.exists()
    assert not (site_pkgs / "uni_agent_substrate.pth").exists()

    # Production qwen_install_base_deps must wire through qwen_install_bundled_clients,
    # and 397B must explicitly disable unpinned fallback rather than inheriting from a profile.
    base_deps_fn = _run_bash(f'source "{LIB_SH}"; declare -f qwen_install_base_deps')
    assert base_deps_fn.returncode == 0
    assert "qwen_install_bundled_clients" in base_deps_fn.stdout
    run_397b = (RECIPE_397B / "run_fully_async.sh").read_text()
    assert "ALLOW_UNPINNED_CLIENT_FALLBACK=0 qwen_install_base_deps" in run_397b


def test_dry_run_redacts_auth_token() -> None:
    res = _run_bash(
        f"""
        source "{LIB_SH}"
        MODEL_ID="Qwen/Qwen3.5-35B-A3B"
        MODEL_PATH="/workspace/models/Qwen3.5-35B-A3B"
        PROMPT_LENGTH=8192 RESPONSE_LENGTH=32768 MAX_MODEL_LEN=40960
        TRAIN_TP=2 TRAIN_CP=1 TRAIN_PP=1 TRAIN_EP=8
        ROLLOUT_TP=2 ROLLOUT_N=8 TRAIN_BATCH=16 MINI_BATCH=8 SYNC_STEP=2
        VAL_TASKS=20 TOTAL_STEPS=12 SESSIONS=128 GATEWAYS=2 AGENT_WORKERS=2
        SANDBOX_STARTUP_CONCURRENCY=128 ATE_ENV_IMAGE_DIGESTS=/workspace/agent/images.json
        SUBSTRATE_ENV_AUTH_TOKEN="super-secret-bearer-token"
        VAL_BEFORE_TRAIN=True
        qwen_build_common_verl_overrides
        DRY_RUN=1 DRY_RUN_VERIFY_HYDRA=0 qwen_run_verl_train
        """
    )
    assert res.returncode == 0, res.stderr
    assert "super-secret-bearer-token" not in res.stdout
    assert "SUBSTRATE_ENV_AUTH_TOKEN=<redacted>" in res.stdout
    assert "trainer.val_before_train=True" in res.stdout


def test_probe_ate_env_forwards_endpoint_and_token(tmp_path: pathlib.Path) -> None:
    stub_pkg = tmp_path / "ate_env_rl"
    stub_pkg.mkdir()
    (stub_pkg / "__init__.py").write_text(
        textwrap.dedent(
            """\
            class _Res:
                exit_code = 0
                stdout = "42\\n"
                stderr = ""

            class _Env:
                async def shell(self, cmd, timeout=120):
                    return _Res()
                async def delete(self):
                    return None

            class Client:
                def __init__(self, endpoint, auth_token=None):
                    assert endpoint == "https://ate-env-api.ate-env.svc:7777", endpoint
                    assert auth_token == "tok-123", auth_token
                async def create(self, env_id, template_name=None, rootfs_image=None):
                    assert env_id.startswith("ua-probe-"), env_id
                    assert template_name == "swe-1c4g", template_name
                    return _Env()
                async def close(self):
                    return None
            """
        ),
        encoding="utf-8",
    )
    (stub_pkg / "errors.py").write_text("class EnvError(Exception):\n    pass\n", encoding="utf-8")

    res = _run_bash(
        f"""
        source "{LIB_SH}"
        qwen_probe_ate_env "https://ate-env-api.ate-env.svc:7777" "swe-1c4g" "ua"
        """,
        env={"PYTHONPATH": str(tmp_path), "SUBSTRATE_ENV_AUTH_TOKEN": "tok-123"},
    )
    assert res.returncode == 0, res.stdout + res.stderr
    assert "ate-env-api probe ok: https://ate-env-api.ate-env.svc:7777" in res.stdout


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
