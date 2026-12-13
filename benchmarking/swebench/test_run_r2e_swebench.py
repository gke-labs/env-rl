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

"""Unit tests for the in-cluster Jobs of benchmarking/swebench/run-r2e-swebench.sh.

The script runs `prewarm` in-cluster against fake kubectl, ko and go, and the
tests read the Job manifests the fake kubectl captured (SL-31, SL-32).
"""

from __future__ import annotations

import json
import os
import pathlib
import re
import shutil
import stat
import subprocess

import pytest

SWEBENCH = pathlib.Path(__file__).resolve().parent
COPIED = ("run-r2e-swebench.sh", "bundle-telemetry.sh", "api-tls.sh", "offline-exclusions.txt")

CA_FILE = "/run/servicedns-ca/trust-bundle.pem"
BUNDLE_VOLUME = """\
        - name: servicedns-ca
          projected:
            sources:
              - clusterTrustBundle:
                  signerName: servicedns.podcert.ate.dev/identity
                  labelSelector:
                    matchLabels:
                      podcert.ate.dev/canarying: live
                  path: trust-bundle.pem
"""
BUNDLE_MOUNT = """\
            - name: servicedns-ca
              mountPath: /run/servicedns-ca
              readOnly: true
"""


def _make_executable(path: pathlib.Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _run(tmp_path: pathlib.Path, *flags: str, env: dict[str, str] | None = None) -> tuple[subprocess.CompletedProcess[str], pathlib.Path]:
    """Runs `prewarm` in-cluster in a copy of the scripts; returns the result
    and the directory of the captured Job manifests."""
    sb = tmp_path / "repo" / "benchmarking" / "swebench"
    sb.mkdir(parents=True)
    for name in COPIED:
        shutil.copy2(SWEBENCH / name, sb / name)
    (tmp_path / "repo" / "cmd" / "benchmarking" / "swebench-loader").mkdir(parents=True)
    state = tmp_path / "state"
    state.mkdir()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    work = tmp_path / "work"
    work.mkdir()

    _make_executable(
        bin_dir / "kubectl",
        f"""#!/usr/bin/env bash
args=("$@")
i=0
while (( i < ${{#args[@]}} )); do
  case "${{args[$i]}}" in
    --context|-n) i=$((i + 2)) ;;
    *) break ;;
  esac
done
case "${{args[$i]:-}}" in
  config) echo fake-context ;;
  apply)
    manifest="$(cat)"
    name="$(printf '%s\\n' "$manifest" | awk '/^  name: /{{print $2; exit}}' | tr -d '"')"
    printf '%s\\n' "$manifest" > "{state}/job-${{name}}.yaml"
    ;;
  get)
    if [[ "$*" == *job-name=* ]]; then
      echo fake-pod
    elif [[ "$*" == *exitCode* ]]; then
      echo 0
    elif [[ "$*" == *containerStatuses* ]]; then
      printf 'loader={{"terminated":{{}}}}\\nkeep={{"running":{{}}}}\\n'
    fi
    ;;
  cp)
    dest="${{args[${{#args[@]}}-1]}}"
    [[ "$dest" == *:* ]] || echo '{{}}' > "$dest"
    ;;
esac
exit 0
""",
    )
    _make_executable(bin_dir / "go", "#!/usr/bin/env bash\nexit 0\n")
    _make_executable(bin_dir / "ko", "#!/usr/bin/env bash\necho gcr.io/fake/loader@sha256:abc\n")

    swe = tmp_path / "swe.jsonl"
    swe.write_text('{"instance_id":"a__b-1","image":"img/a:1","repo":"a/b"}\n', encoding="utf-8")
    r2e = tmp_path / "r2e.jsonl"
    r2e.write_text('{"instance_id":"c__d-1","image":"img/c:1","repo":"c/d"}\n', encoding="utf-8")

    run_env = {k: v for k, v in os.environ.items() if k not in ("API_TLS", "API_SERVICE", "NAMESPACE")}
    run_env.update(
        PATH=f"{bin_dir}:{run_env.get('PATH', '')}",
        KO_DOCKER_REPO="gcr.io/fake/repo",
        PYTHON_LOADER_IMAGE="gcr.io/fake/fleet-bench-loader:test",
        TMPDIR=str(tmp_path),
    )
    run_env.update(env or {})
    res = subprocess.run(
        ["bash", str(sb / "run-r2e-swebench.sh"), "prewarm",
         "--swe-dataset", str(swe), "--r2e-dataset", str(r2e), "--images", "1",
         "--artifact-dir", str(work / "art"), *flags],
        cwd=work, env=run_env, capture_output=True, text=True, check=False, timeout=120,
    )
    return res, state


def _jobs(state: pathlib.Path) -> list[str]:
    jobs = sorted(state.glob("job-*.yaml"))
    assert [p.name for p in jobs] == ["job-swebench-loader-r2eswe-pwr.yaml", "job-swebench-loader-r2eswe-pws.yaml"]
    return [p.read_text(encoding="utf-8") for p in jobs]


def _loader(manifest: str) -> str:
    """The loader container of a manifest, up to the keep sidecar."""
    return manifest.split("        - name: loader\n", 1)[1].split("        - name: keep\n", 1)[0]


def _args(manifest: str) -> list[str]:
    m = re.search(r"^          args: (\[.*\])$", manifest, re.MULTILINE)
    assert m, manifest
    return json.loads(m.group(1))


@pytest.mark.parametrize("client", ["go", "python"])
def test_sl31_r2e_jobs_dial_ate_env_api_over_tls_by_default(tmp_path: pathlib.Path, client: str) -> None:
    """SL-31: both shards of a Go and a Python arm dial https:// with the servicedns bundle."""
    res, state = _run(tmp_path, "--client", client, env={"NAMESPACE": "bench", "API_SERVICE": "api-x"})
    assert res.returncode == 0, res.stderr
    for manifest in _jobs(state):
        args = _args(manifest)
        assert BUNDLE_VOLUME in manifest
        assert BUNDLE_MOUNT in _loader(manifest)
        assert "servicedns-ca" not in manifest.split("        - name: keep\n", 1)[1]
        if client == "go":
            assert "-endpoint=https://api-x.bench.svc:7777" in args
            assert f"-tls-ca-file={CA_FILE}" in args
            assert "SUBSTRATE_ENV_TLS_CA_FILE" not in manifest
        else:
            assert "--endpoint=https://api-x.bench.svc:7777" in args
            assert not any("tls" in a for a in args)
            assert f"- name: SUBSTRATE_ENV_TLS_CA_FILE\n              value: \"{CA_FILE}\"\n" in _loader(manifest)


@pytest.mark.parametrize("how", [("--api-tls", "off"), ("--api-tls=off",), ("env",)])
@pytest.mark.parametrize("client", ["go", "python"])
def test_sl32_r2e_api_tls_off_dials_plaintext(tmp_path: pathlib.Path, client: str, how: tuple[str, ...]) -> None:
    """SL-32: --api-tls off (or API_TLS=off) keeps the plaintext address and mounts no bundle."""
    flags = () if how == ("env",) else how
    env = {"API_TLS": "off"} if how == ("env",) else None
    res, state = _run(tmp_path, "--client", client, *flags, env=env)
    assert res.returncode == 0, res.stderr
    for manifest in _jobs(state):
        args = _args(manifest)
        want = "-endpoint=ate-env-api.ate-env.svc:7777" if client == "go" else "--endpoint=ate-env-api.ate-env.svc:7777"
        assert want in args
        assert not any("tls" in a or "https://" in a for a in args)
        assert "servicedns" not in manifest
        assert "SUBSTRATE_ENV_TLS_CA_FILE" not in manifest


def test_sl32_r2e_flag_overrides_env(tmp_path: pathlib.Path) -> None:
    """SL-32: --api-tls podcert wins over API_TLS=off, as the other flags win over their variables."""
    res, state = _run(tmp_path, "--api-tls", "podcert", env={"API_TLS": "off"})
    assert res.returncode == 0, res.stderr
    for manifest in _jobs(state):
        assert "-endpoint=https://ate-env-api.ate-env.svc:7777" in _args(manifest)


@pytest.mark.parametrize("flags, env", [(("--api-tls", "secret"), None), (("--api-tls=PODCERT",), None), ((), {"API_TLS": "on"})])
def test_sl32_r2e_rejects_other_api_tls_values(tmp_path: pathlib.Path, flags: tuple[str, ...], env: dict[str, str] | None) -> None:
    """SL-32: any other value fails before a build or a Job."""
    res, state = _run(tmp_path, *flags, env=env)
    assert res.returncode == 2
    assert "API_TLS must be podcert or off" in res.stderr
    assert not list(state.glob("job-*.yaml"))


def test_sl32_r2e_go_direct_gets_no_bundle(tmp_path: pathlib.Path) -> None:
    """SL-32: a go-direct arm reaches Substrate itself, so it gets neither the bundle nor -tls-ca-file."""
    res, state = _run(tmp_path, "--client", "go-direct", "--control-addr", "api.ate-system.svc:443")
    assert res.returncode == 0, res.stderr
    for manifest in _jobs(state):
        args = _args(manifest)
        assert "-access=direct" in args
        assert not any(a.startswith(("-endpoint", "-tls-")) for a in args)
        assert "servicedns" not in manifest
