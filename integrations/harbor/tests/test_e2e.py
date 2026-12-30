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

"""End-to-end tests against a live ate-env deployment.

Skipped unless SUBSTRATE_E2E_API_URL points at a reachable ate-env-api (e.g.
`kubectl port-forward -n ate-env svc/ate-env-api 7777:7777` then
`SUBSTRATE_E2E_API_URL=127.0.0.1:7777 pytest tests/test_e2e.py`).
SUBSTRATE_ENV_AUTH_TOKEN is the caller token when the API requires one.
HB_E2E_TEMPLATE names the fallback base template (default `default-template`);
the class template `harbor-c1-m512` is used when it is registered.
HB_E2E_ATESPACE names the target atespace when set.
HB_E2E_ALLOWED_HOST names the allowed hostname for the HB-47 trial (default
`example.com`).

Runs Harbor's trial runner with the oracle agent:
- `test_oracle_trial_live`: the echo task on the pinned alpine image, with
  `public_policy=allow-all` (HB-39) so the server needs no default policy.
- `test_allowlist_agent_then_no_network_verifier` (HB-47): a single-environment
  task with an `allowlist` agent phase and a `no-network` verifier phase, with
  `dynamic_network_policy=true`. The agent resolves the allowed hostname with
  `getent hosts`, and the verifier requires `getent hosts` to fail for it.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shlex
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from .conftest import ALPINE, ECHO_TASK

API_URL = os.environ.get("SUBSTRATE_E2E_API_URL")
TEMPLATE = os.environ.get("HB_E2E_TEMPLATE", "default-template")
ATESPACE = os.environ.get("HB_E2E_ATESPACE")
ALLOWED_HOST = os.environ.get("HB_E2E_ALLOWED_HOST", "example.com")

# Matches .ko.yaml. Harbor's Docker provider runs commands with `bash -c`, so
# this image lets the same task run on both ate-env and Docker (Harbor 0.25.0
# Docker also needs `--ek auto_mounting=true` so /logs exists before upload).
BASH_IMAGE = "bash:5.3@sha256:61962062d969cb46dfc2bad061d36342406fa485f64f246aa7e95693ca07df1f"

pytestmark = pytest.mark.skipif(
    not API_URL, reason="SUBSTRATE_E2E_API_URL not set; e2e needs a live ate-env-api"
)


def _replace_once(text: str, old: str, new: str) -> str:
    if text.count(old) != 1:
        raise ValueError(f"expected one occurrence of {old!r} in task.toml")
    return text.replace(old, new, 1)


def _write_allowlist_task(task: Path, host: str) -> Path:
    """Copy ECHO_TASK and configure an allowlist agent and no-network verifier."""
    shutil.copytree(ECHO_TASK, task)
    toml = task / "task.toml"
    text = toml.read_text()
    text = _replace_once(text, f'docker_image = "{ALPINE}"', f'docker_image = "{BASH_IMAGE}"')
    text = _replace_once(text, "[environment]\n", '[environment]\nnetwork_mode = "no-network"\n')
    text = _replace_once(
        text,
        "[agent]\n",
        f'[agent]\nnetwork_mode = "allowlist"\nallowed_hosts = [{json.dumps(host)}]\n',
    )
    text = _replace_once(text, "[verifier]\n", '[verifier]\nnetwork_mode = "no-network"\n')
    toml.write_text(text)

    quoted_host = shlex.quote(host)
    solve = task / "solution" / "solve.sh"
    solve.write_text(
        textwrap.dedent(
            f"""\
            #!/bin/sh
            set -e
            getent hosts {quoted_host} > /app/resolved.txt
            cat /app/resolved.txt
            echo hello > /app/out.txt
            """
        )
    )
    solve.chmod(0o755)

    test_sh = task / "tests" / "test.sh"
    test_sh.write_text(
        textwrap.dedent(
            f"""\
            #!/bin/sh
            mkdir -p /logs/verifier
            if ! command -v getent >/dev/null 2>&1; then
              echo "getent missing"
              echo 0 > /logs/verifier/reward.txt
              exit 0
            fi
            if getent hosts {quoted_host}; then
              getent_rc=0
            else
              getent_rc=$?
            fi
            echo "verifier_getent_rc=$getent_rc"
            if [ -f /app/hello.txt ] \\
              && [ "$(cat /app/out.txt 2>/dev/null)" = "hello" ] \\
              && [ -s /app/resolved.txt ] \\
              && [ "$getent_rc" -ne 0 ]; then
              echo 1 > /logs/verifier/reward.txt
            else
              echo 0 > /logs/verifier/reward.txt
            fi
            """
        )
    )
    test_sh.chmod(0o755)
    return task


def _rewards(result: dict) -> set[float]:
    verifier = result.get("verifier_result") or {}
    return set((verifier.get("rewards") or {}).values())


def _trial_diagnostics(trial_dir: Path, text: str) -> str:
    parts = [text]
    for rel in ("trial.log", "agent/oracle.txt", "verifier/test-stdout.txt"):
        path = trial_dir / rel
        if path.is_file():
            parts.append(f"--- {rel} ---\n{path.read_text(errors='replace')}")
    return "\n".join(parts)


async def _run_oracle(task: Path, jobs: Path, *extra: str) -> tuple[dict, Path, str]:
    jobs.mkdir()
    adjacent_harbor = Path(sys.executable).parent / "harbor"
    harbor_bin = (
        str(adjacent_harbor)
        if adjacent_harbor.is_file()
        else (shutil.which("harbor") or str(adjacent_harbor))
    )
    cmd = [
        harbor_bin, "run",
        "-p", str(task), "-a", "oracle",
        "-e", "ate_env_harbor:AteEnvEnvironment",
        "--ek", f"api_url={API_URL}", "--ek", f"template={TEMPLATE}", "--ek", "build=none",
        *extra,
        *(["--ek", f"atespace={ATESPACE}"] if ATESPACE else []),
        "-n", "1", "--jobs-dir", str(jobs), "-q", "-y",
    ]
    env = {**os.environ, "HARBOR_TELEMETRY": "off"}
    proc = await asyncio.create_subprocess_exec(
        *cmd, env=env, cwd=jobs, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), 1200)
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        await proc.wait()
        raise
    text = out.decode(errors="replace")
    assert proc.returncode == 0, f"exit {proc.returncode}; output:\n{text}"
    results = list(jobs.glob("*/*/result.json"))
    assert len(results) == 1, text
    trial_dir = results[0].parent
    return json.loads(results[0].read_text()), trial_dir, _trial_diagnostics(trial_dir, text)


async def test_oracle_trial_live(tmp_path: Path) -> None:
    result, trial_dir, text = await _run_oracle(
        ECHO_TASK, tmp_path / "jobs", "--ek", "public_policy=allow-all"
    )
    assert result.get("exception_info") is None, text
    assert _rewards(result) == {1}, text
    record = json.loads((trial_dir / "ate_env.json").read_text())
    assert record["id"].startswith("hb-")


async def test_allowlist_agent_then_no_network_verifier(tmp_path: Path) -> None:
    """HB-47: allowlist agent then no-network verifier on one environment."""
    task = _write_allowlist_task(tmp_path / "task", ALLOWED_HOST)
    result, trial_dir, text = await _run_oracle(
        task, tmp_path / "jobs", "--ek", "dynamic_network_policy=true"
    )
    assert result.get("exception_info") is None, text
    assert result.get("verifier_environment_mode") == "shared", text
    assert _rewards(result) == {1}, text
    record = json.loads((trial_dir / "ate_env.json").read_text())
    assert record["id"].startswith("hb-")
    assert list(trial_dir.glob("ate_env.verifier.*.json")) == []
