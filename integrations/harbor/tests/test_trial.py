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

"""Harbor's own trial runner on this provider, against the docker-backed fake.

``harbor run`` is driven as a user would, as a subprocess; the fake API runs
in the test's event loop and each environment is a container started from
the task's image, thus ``/logs``, ``/tests`` and ``/app`` are real paths and
the verifier's root-only steps run as the image's root.
"""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import grpc
import pytest
from harbor.models.trial.result import TrialResult

from .conftest import ALPINE, ECHO_TASK, docker_available

pytestmark = pytest.mark.skipif(not docker_available(), reason="needs a docker daemon")

HARBOR = Path(sys.executable).parent / "harbor"


async def run_harbor(addr: str, jobs_dir: Path, agent: str, *extra: str, trials: int = 1, task: Path = ECHO_TASK) -> tuple[list[tuple[dict, Path]], str]:
    jobs_dir.mkdir(parents=True, exist_ok=True)
    cmd = [
        str(HARBOR), "run",
        "-p", str(task),
        "-a", agent,
        "-e", "ate_env_harbor:AteEnvEnvironment",
        "--ek", f"api_url={addr}",
        "--ek", "build=none",
        "-n", "1",
        "--jobs-dir", str(jobs_dir),
        "-q", "-y",
        *extra,
    ]
    env = {**os.environ, "HARBOR_TELEMETRY": "off", "SUBSTRATE_ENV_API": addr}
    proc = await asyncio.create_subprocess_exec(
        *cmd, env=env, cwd=jobs_dir, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    )
    out, _ = await asyncio.wait_for(proc.communicate(), 600)
    text = out.decode(errors="replace")
    # jobs/<job>/result.json is the job's; jobs/<job>/<trial>/result.json the trial's.
    results = sorted(jobs_dir.glob("*/*/result.json"))
    assert len(results) == trials, f"exit {proc.returncode}; output:\n{text}"
    return [(json.loads(r.read_text()), r.parent) for r in results], text


def reward(result: dict) -> set[float]:
    verifier = result.get("verifier_result") or {}
    return set((verifier.get("rewards") or {}).values())


def diagnose(state, text: str) -> str:
    """The harbor output plus the fake's exec log, for an assertion message."""
    lines = [f"{e['env_id']} exit={e['code']} {e['command'][-1][:120]!r}" for e in state.execs[-20:]]
    return text + "\n--- last execs ---\n" + "\n".join(lines)


async def test_oracle_trial_rewards_one(docker_fake, tmp_path):
    [(result, trial_dir)], text = await run_harbor(docker_fake.addr, tmp_path / "jobs", "oracle")
    assert result.get("exception_info") is None, diagnose(docker_fake.state, text)
    assert reward(result) == {1}, diagnose(docker_fake.state, text)
    assert (trial_dir / "verifier" / "reward.txt").read_text().strip() == "1"
    record = json.loads((trial_dir / "ate_env.json").read_text())
    assert record["template"] == "harbor-c1-m512"
    assert record["rootfs_image"] == ALPINE
    assert record["image_user"] == "root"
    state = docker_fake.state
    assert state.creates[0]["rootfs_image"] == ALPINE
    assert state.deletes == [record["id"]]
    assert state.envs == {}
    # Root is the image's user, thus the verifier's root-only steps ran unwrapped.
    assert not any("sudo" in e["command"][-1] or e["command"][-1].startswith("su ") for e in state.execs)


async def test_nop_trial_rewards_zero(docker_fake, tmp_path):
    [(result, _)], text = await run_harbor(docker_fake.addr, tmp_path / "jobs", "nop")
    assert result.get("exception_info") is None, text
    assert reward(result) == {0}, text
    assert docker_fake.state.envs == {}


async def test_concurrent_attempts_share_the_channel(docker_fake, tmp_path):
    results, text = await run_harbor(
        docker_fake.addr, tmp_path / "jobs", "oracle", "-k", "3", "-n", "3", trials=3
    )
    for result, trial_dir in results:
        assert result.get("exception_info") is None, diagnose(docker_fake.state, text)
        assert reward(result) == {1}, diagnose(docker_fake.state, text)
        assert (trial_dir / "ate_env.json").exists()
    state = docker_fake.state
    assert len(state.creates) == 3 and len({c["id"] for c in state.creates}) == 3
    assert sorted(state.deletes) == sorted(c["id"] for c in state.creates)
    assert state.envs == {}


async def test_no_delete_keeps_the_environment_suspended(docker_fake, tmp_path):
    [(result, _)], text = await run_harbor(docker_fake.addr, tmp_path / "jobs", "nop", "--no-delete")
    assert result.get("exception_info") is None, text
    state = docker_fake.state
    assert len(state.suspends) == 1 and state.deletes == []
    assert len(state.envs) == 1  # serve() removes the container at teardown


@pytest.mark.parametrize("shape", ["single-step", "multi-step"])
async def test_failed_restore_after_the_agent_phase_gives_no_reward(docker_fake, tmp_path, shape):
    """HB-45: the change back to the baseline fails, and the verifier does not run its tests.

    A `no-network` task whose agent phase allows pypi.org. The change back
    after the agent phase answers UNAVAILABLE. Harbor records the error and
    runs the verifier without a change, because the verifier phase is the
    baseline: Harbor 0.26 for both shapes, Harbor 0.25 for a step of a
    multi-step task (a single-step trial on 0.25 stops before the verifier).
    The verifier's first exec raises, so test.sh never runs and the trial
    has no reward.
    """
    task = tmp_path / "task"
    shutil.copytree(ECHO_TASK, task)
    toml = task / "task.toml"
    text = toml.read_text().replace("[environment]\n", '[environment]\nnetwork_mode = "no-network"\n')
    phase = '[agent]\nnetwork_mode = "allowlist"\nallowed_hosts = ["pypi.org"]\n'
    if shape == "single-step":
        toml.write_text(text.replace("[agent]\n", phase))
    else:
        step = task / "steps" / "one"
        step.mkdir(parents=True)
        for name in ("instruction.md", "tests", "solution"):
            shutil.move(task / name, step / name)
        toml.write_text(text + '\n[[steps]]\nname = "one"\n\n[steps.' + phase[1:])
    state = docker_fake.state
    state.features = ["rootfs_image", "pty", "egress_policy", "default_egress_policy", "egress_policy_wait"]
    state.egress_set_errors = [None, grpc.StatusCode.UNAVAILABLE]
    [(result, _)], text = await run_harbor(
        docker_fake.addr, tmp_path / "jobs", "oracle", "--ek", "dynamic_network_policy=true", task=task
    )
    sets = [c["policy"] for c in state.egress_calls if c["rpc"] == "set"]
    assert len(sets) == 2 and sets[1].rules == (), diagnose(state, text)
    # A multi-step trial keeps the step's exception and verifier result per step.
    parts = [result, *(result.get("step_results") or [])]
    errors = [p["exception_info"]["exception_message"] for p in parts if p.get("exception_info")]
    assert any("UNAVAILABLE" in e for e in errors), diagnose(state, text)
    assert all(reward(p) == set() for p in parts), diagnose(state, text)
    assert not any("test.sh" in e["command"][-1] for e in state.execs), diagnose(state, text)
    assert state.envs == {}


def _harbor_minor() -> tuple[int, int]:
    parts = importlib.metadata.version("harbor").split(".")
    return (int(parts[0]), int(parts[1]))


@pytest.mark.parametrize(
    ("fault", "want_type"),
    [
        ("crashed", "SandboxStartError"),
        ("unavailable", "SandboxUnavailableError"),
    ],
)
async def test_hb52_trial_lost_sandbox_has_no_valid_reward_on_025(
    docker_fake, tmp_path, fault, want_type
):
    """HB-52: on Harbor 0.25, a trial that hits a lost sandbox has reward_valid=False."""
    if _harbor_minor() != (0, 25):
        pytest.skip("Harbor 0.25-specific behavior")
    state = docker_fake.state
    if fault == "crashed":
        state.crash_on_exec_containing = "solve.sh"
    else:
        state.fail_exec_containing = "solve.sh"
    [(result, _)], text = await run_harbor(docker_fake.addr, tmp_path / "jobs", "oracle")
    exc = result.get("exception_info") or {}
    assert exc.get("exception_type") == want_type, diagnose(state, text)
    assert result.get("verifier_result") is None, diagnose(state, text)
    assert reward(result) == set(), diagnose(state, text)
    assert TrialResult.model_validate(result).reward_valid is False, diagnose(state, text)
    assert not any("test.sh" in e["command"][-1] for e in state.execs), diagnose(state, text)
    assert state.envs == {}, diagnose(state, text)


@pytest.mark.parametrize(
    ("fault", "want_type"),
    [
        ("crashed", "SandboxStartError"),
        ("unavailable", "SandboxUnavailableError"),
    ],
)
async def test_hb52_trial_lost_sandbox_skips_grading_with_override_on_026(
    docker_fake, tmp_path, fault, want_type
):
    """HB-52: on Harbor 0.26, override_error_policy skips grading and sets reward_valid=False."""
    if _harbor_minor() < (0, 26):
        pytest.skip("override_error_policy requires Harbor >= 0.26")
    override_yaml = tmp_path / "override.yaml"
    override_yaml.write_text(
        "override_error_policy:\n"
        "  SandboxStartError:\n"
        "    should_grade: false\n"
        "    has_valid_reward: false\n"
        "  SandboxUnavailableError:\n"
        "    should_grade: false\n"
        "    has_valid_reward: false\n"
    )
    state = docker_fake.state
    if fault == "crashed":
        state.crash_on_exec_containing = "solve.sh"
    else:
        state.fail_exec_containing = "solve.sh"
    [(result, _)], text = await run_harbor(
        docker_fake.addr, tmp_path / "jobs", "oracle", "-c", str(override_yaml)
    )
    exc = result.get("exception_info") or {}
    assert exc.get("exception_type") == want_type, diagnose(state, text)
    assert result.get("verifier_result") is None, diagnose(state, text)
    assert reward(result) == set(), diagnose(state, text)
    assert TrialResult.model_validate(result).reward_valid is False, diagnose(state, text)
    assert result.get("reward_valid") is False, diagnose(state, text)
    assert not any("test.sh" in e["command"][-1] for e in state.execs), diagnose(state, text)
    assert state.envs == {}, diagnose(state, text)
