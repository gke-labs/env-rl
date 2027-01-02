#!/usr/bin/env python3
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

"""End-to-end integration test pipeline for sandboxenv-rl.

What it does:
  1. Validates Docker daemon access and locates/clones agent-substrate/substrate.
  2. Builds kubectl-ate and ate-env CLI binaries and places them in bin/.
  3. Provisions target cluster (Kind by default with local registry, or reuses existing).
  4. Deploys Agent Substrate control plane components (if provisioning fresh cluster).
  5. Compiles container images (ateworker-gvisor, ate-env-api, ate-env-guest, ate-env-reporter, ate-env) using ko to target registry.
  6. Applies Kubernetes manifests (atespace, access policy, caller auth Secret, WorkerPool, and ate-env-api with metrics
     and its NetworkPolicy, whose API port admits only the namespace ate-env-mh13-probe). ate-env-api keeps the
     manifest's default --api-tls=podcert and serves TLS (CA-19). With TG39_TEMPLATE_GC=1 it also passes
     --api-template-gc-idle=1h and --api-template-gc-failed-idle=20m.
  7. Registers the ActorTemplate (snapshots under the cluster snapshot location) with an environment marker, and waits for its golden snapshot.
     Reads the securityContext back from the live ate-env-api pods (MH-5), and dry-runs the
     ate-env-api and ate-env-reporter Deployments into a fresh namespace under Pod Security
     restricted, failing on any warning (MH-4).
     Probes the NetworkPolicy with curl (MH-13, MH-16). A pod in ate-env-mh13-probe reaches the API port.
     A pod in the API's namespace, and one labeled ate.dev/worker-pool, time out on it. A pod
     reaches the metrics port of CoreDNS, and an ephemeral container in ate-env-api times out on it.
  8. Builds the envd runtime layer (integrations/e2b/layer) and registers the E2B base template with it on the rootfs image.
  9. Forwards a free local port and runs portable smoke test (with the CA-19 TLS check), Python SDK full-stack tests, Go SDK full-stack tests, NeMo Gym provider live test, envd runtime layer live test, swebench-loader Go SDK smoke test, and Harbor provider live trial test.
     Each dials https://127.0.0.1:<port> and trusts the servicedns ClusterTrustBundle for ate-env-api.<namespace>.svc
     (SUBSTRATE_ENV_TLS_CA_FILE, SUBSTRATE_ENV_TLS_SERVER_NAME).
     Then runs the resume tests (RS-30, RS-31): a process survives a suspend, and Go Run and Python shell() return
     the whole output of a command that a second client suspends. With RS32_ROUTE_TIMEOUT=1 it lowers the router's
     --route-timeout to 30s, runs the RS-32 tests, and restores the router.
     Then runs the interactive attach checks (AT-33, AT-34) with bin/ate-env under a PTY: initial size
     (30x100), resize (40x120), exit 7 and restored terminal state, then a session that sets a shell
     variable and prints before SuspendEnvironment, prints the variable once after it, and exits 0.
  10. Grants ate-env-reporter the global viewer role, deploys it and waits for its first snapshot, then runs it on the host with -out-dir for three ticks and accepts the files with TestE2ESnapshotDir.
      Reads the securityContext back from the live ate-env-reporter pod (MH-5).
  11. With TG39_TEMPLATE_GC=1, runs the derived-template GC check (TG-39): creates two environments with
      distinct missing digests in the local registry (one deleted by the caller, one given time_to_live
      with no caller delete), closes the port-forward, confirms the deadline sweep removes the TTL
      environment, and waits one shared window of 20m plus up to 5m30s (plus 60s delete RPC grace)
      until both derived templates, their golden actors, golden tags, and template record ConfigMaps
      are gone.
  12. Redeploys ate-env-api over TLS with an OIDC provider for the cluster's issuer, a policy, and
      --network-policy with --network-policy-kube-api for the cluster API server endpoints. Caller pods in ate-env-ca21 run the ate-env CLI with projected
      ServiceAccount tokens: the bound one creates an environment in the namespace's atespace and gets
      PermissionDenied in another, an unbound one gets PermissionDenied, and another audience Unauthenticated (CA-21).
      The redeploy also has the port proxy and the key Secret of port capabilities. With a token of the bound
      ServiceAccount, test_ca76_kind_oidc_minted_capability mints a capability, echoes over a WebSocket through
      the port proxy, and gets PermissionDenied for a mint in another atespace (CA-76).
      A KEEP_CLUSTER cluster ends with this deployment.

When it runs:
  - CI: .github/workflows/ci.yaml in job `e2e-kind` on PR and push to main.
  - CI: .github/workflows/template-gc-e2e.yaml in job `template-gc-e2e` (weekly, on demand, and on PRs changing that workflow) with TG39_TEMPLATE_GC=1.
  - Wrapped by `make ci-e2e`.
  - Nix app: `nix run .#ci-e2e` (or `nix develop -c ci-e2e`).

How to run:
  - `make ci-e2e` (preferred; auto-selects Nix or Docker)
  - `nix run .#ci-e2e` / `nix develop -c ci-e2e`
  - Direct: `python3 hack/ci/e2e.py`
  Examples:
    make ci-e2e
    KEEP_CLUSTER=1 make ci-e2e
    REUSE_CLUSTER=sbx-e2e-abc123 make ci-e2e
    LOCAL_PORT=18888 REUSE_CLUSTER=sbx-e2e-abc123 make ci-e2e

Prerequisites:
  - Docker daemon running and accessible (socket mounted if inside container).
  - Tools on PATH: go, ko, kind, kubectl, pytest (all provided in nix develop or Dockerfile.ci).
  - Harbor runner: nix (for .#python-env-harbor), HARBOR_PYTEST_BIN, or harbor on PATH.

Environment variables:
  REUSE_CLUSTER                   (unset)             Existing cluster name to run against; never created or deleted
  KEEP_CLUSTER                    0                   Set to 1 to preserve cluster after run completes
  NAMESPACE                       ate-env             Kubernetes namespace for ate-env deployment
  LOCAL_PORT                      (free port)         Local port on host for ate-env-api port-forward (free port by default)
  TEMPLATE_NAME                   default-template    Name of ActorTemplate to register and test
  ATE_ENV_ROOTFS_IMAGE            (target default)    Rootfs image for create-from-image E2E, the envd layer E2E and swebench-loader; empty skips them
  E2B_E2E_MUSL_IMAGE              (target default)    Digest-pinned musl image for the envd layer E2E
  ATE_INGRESS_ALLOWED_SPIFFE_IDS  (auto)              Allowed SPIFFE IDs for router TLS ingress
  PYTEST_BIN                      (auto)              Path to pytest binary or python test runner
  HARBOR_PYTEST_BIN               (auto)              Path to pytest binary with harbor installed (defaults to .#python-env-harbor or host PATH)
  RS32_ROUTE_TIMEOUT              0                   Set to 1 to run RS-32 with the router's --route-timeout lowered to 30s
  TG39_TEMPLATE_GC                0                   Set to 1 to enable template GC (1h idle, 20m failed idle) and run TG-39 (about 26 min)

Outputs / exit codes:
  - Provisions test cluster and Docker containers; publishes images to target registry.
  - Builds binaries into bin/ and generates golden snapshot.
  - Exits with 0 on pipeline success; non-zero if any provisioning, build, or test step fails.
  - Creates a Kind cluster named sbx-e2e-<8 hex> (random, not configurable; KIND_CLUSTER_NAME is
    ignored) and deletes it on completion or error unless KEEP_CLUSTER=1.

Troubleshooting:
  - See docs/chores/troubleshooting.md for common failure modes (inotify limits,
    GoldenActorCrashed, busy ports, and Substrate module resolution).

See also:
  hack/ci/targets.py, hack/ci/test_smoke.py, hack/ci/ensure-substrate.sh,
  clients/python/tests/e2e/test_full_stack.py, clients/go/e2e_test.go,
  integrations/nemo-gym/tests/test_e2e.py, integrations/harbor/tests/test_e2e.py,
  integrations/e2b/tests/test_envd_e2e.py, integrations/e2b/hack/base-template.sh,
  cmd/benchmarking/swebench-loader, Makefile, nix/ci.nix.
"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import contextlib
import errno
import fcntl
import ipaddress
import json
import os
import pty
import re
import select
import shlex
import shutil
import signal
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import termios
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lib
from targets import KindTarget

TEMPLATE_MARKER = "injected"
# The WorkerPool replicas of every `ate-env manifest` render of ate-env-api in
# NAMESPACE, so a later render leaves the pool as it is.
WORKER_REPLICAS = "2"

# EG-29: ate-env-api runs with a default egress policy that allows this name
# and nothing else. It is the allowed name of the egress tests
# (clients/go/e2e_test.go): a cluster name that CoreDNS answers itself, so the
# job needs no DNS outside the cluster. The other e2e tests set a policy of
# their own or do not depend on egress, so the default does not change them.
DEFAULT_EGRESS_HOST = "kubernetes.default.svc.cluster.local"
DEFAULT_EGRESS_POLICY = {
    "rules": [{"tls_passthrough": {"hostnames": [DEFAULT_EGRESS_HOST], "ports": {"numbers": [443]}}}]
}
E2B_TEMPLATE = "e2b-base"
# CA-19: ate-env-api runs with the manifest's default --api-tls=podcert. Its
# certificate names only the Service, so the clients trust the servicedns
# ClusterTrustBundle and expect that name over the port-forward.
SERVICEDNS_SIGNER = "servicedns.podcert.ate.dev/identity"


def api_server_name(ns: str) -> str:
    """The one name on ate-env-api's podcert certificate."""
    return f"ate-env-api.{ns}.svc"


HOSTS_FILE = Path("/etc/hosts")


def _write_hosts(hosts: Path, text: str) -> None:
    """Writes the hosts file in place (Docker bind-mounts /etc/hosts), with
    sudo -n when the file is not writable, as on a GitHub-hosted runner."""
    try:
        hosts.write_text(text)
        return
    except PermissionError as e:
        denied = e
    res = lib.run("sudo", "-n", "tee", str(hosts), input=text, check=False) if shutil.which("sudo") else None
    if res is None or res.returncode != 0:
        why = "no sudo on PATH" if res is None else (res.stderr or "").strip()
        raise RuntimeError(f"CA-19: cannot write {hosts} ({denied}) and sudo -n failed: {why}")


@contextlib.contextmanager
def hosts_entry(name: str, hosts: Path = HOSTS_FILE):
    """Maps name to 127.0.0.1 in hosts within the block and removes the line
    after it, as the E2B integration's README tells users to do: the E2B
    SDK's data plane checks the URL's host against the certificate and
    resolves it with the system resolver. A line that is there already stays."""
    line = f"127.0.0.1 {name}"
    before = hosts.read_text()
    if line in before.splitlines():
        yield
        return
    _write_hosts(hosts, before + ("" if before.endswith("\n") or not before else "\n") + line + "\n")
    try:
        yield
    finally:
        _write_hosts(hosts, "".join(l for l in hosts.read_text().splitlines(keepends=True) if l.rstrip("\n") != line))


def roots_and_bundle(ca_pem: str, out: Path) -> Path:
    """Writes the system roots and ca_pem to out, the SSL_CERT_FILE of the
    E2B README: the variable replaces the whole store of the process."""
    paths = [os.environ.get("NIX_SSL_CERT_FILE"), os.environ.get("SSL_CERT_FILE"), ssl.get_default_verify_paths().cafile]
    roots = next((Path(p).read_text() for p in paths if p and Path(p).is_file()), "")
    out.write_text(roots + ("\n" if roots and not roots.endswith("\n") else "") + ca_pem)
    return out


def servicedns_trust_bundle(target: KindTarget) -> str:
    """The servicedns trust bundle, as the README's port-forward loop writes
    ca.pem."""
    pem = lib.run(
        "kubectl", f"--context={target.context}", "get", "clustertrustbundles",
        "-l", "podcert.ate.dev/canarying=live", "--field-selector", f"spec.signerName={SERVICEDNS_SIGNER}",
        "-o", "jsonpath={range .items[*]}{.spec.trustBundle}{end}",
    ).stdout
    if "-----BEGIN CERTIFICATE-----" not in pem:
        raise RuntimeError(f"CA-19: no live ClusterTrustBundle for {SERVICEDNS_SIGNER}")
    return pem


def locate_substrate(root: Path) -> Path:
    cmd = ["ensure-substrate"] if shutil.which("ensure-substrate") else [str(root / "hack/ci/ensure-substrate.sh")]
    return Path(lib.run(*cmd).stdout.strip()).resolve()


def build_cli_tools(root: Path, sub_dir: Path) -> tuple[Path, Path]:
    lib.step("Building CLI tools (kubectl-ate, ate-env)...")
    ate_ctl = root / "bin/kubectl-ate"
    ate_env = root / "bin/ate-env"
    for d, out, pkg in [(sub_dir, ate_ctl, "./cmd/kubectl-ate"), (root, ate_env, "./cmd/ate-env")]:
        out.parent.mkdir(parents=True, exist_ok=True)
        lib.run("go", "-C", str(d), "build", "-o", str(out), pkg, capture=False)

    os.environ["PATH"] = f"{root / 'bin'}:{sub_dir / 'bin'}:{os.environ.get('PATH', '')}"
    return ate_ctl, ate_env


def build_images(root: Path, sub_dir: Path, target: KindTarget) -> dict[str, str]:
    lib.step("Building container images using ko...")
    imgs: dict[str, str] = {}
    for key, c_dir, pkg in [
        ("worker", sub_dir, "./cmd/ateworker-gvisor"),
        ("api", root, "./cmd/ate-env-api"),
        ("guest", root, "./cmd/ate-env-guest"),
        ("reporter", root, "./cmd/ate-env-reporter"),
        # CA-21: the ate-env CLI in the caller pods.
        ("cli", root, "./cmd/ate-env"),
    ]:
        ko_env = dict(
            os.environ,
            KO_DOCKER_REPO=f"{target.registry}/{pkg.split('/')[-1]}",
            KO_DEFAULTPLATFORMS=target.platform,
        )
        out = lib.run("ko", "build", "--bare", pkg, cwd=str(c_dir), env=ko_env).stdout.strip().splitlines()
        imgs[key] = out[-1].strip()
        lib.step(f"  {key}-image: {imgs[key]}")
    return imgs


def merge_viewer_binding(policy: dict, member: str) -> dict | None:
    """The global access policy with member in its viewer binding, or None
    when it is there already. A policy read back with "bindings": null is a
    policy with no binding."""
    bindings = policy.get("bindings") or []
    policy["bindings"] = bindings
    viewer = next((b for b in bindings if b.get("role") == "viewer"), None)
    if viewer is None:
        bindings.append({"role": "viewer", "members": [member]})
        return policy
    members = viewer.get("members") or []
    viewer["members"] = members
    if member in members:
        return None
    members.append(member)
    return policy


def read_global_policy(target: KindTarget, ctl_str: str) -> dict | None:
    """The control plane's global access policy, or None when it has none.
    Any other failure of the read is an error, not a missing policy."""
    got = lib.run(
        ctl_str, f"--context={target.context}", "get", "access-policy", "--global", "-o", "json",
        check=False, capture=True,
    )
    stderr = got.stderr or ""
    if got.returncode != 0:
        if "no access policy" in stderr or "not found" in stderr.lower():
            return None
        raise RuntimeError(f"reading the global access-policy failed: {stderr}")
    if not got.stdout.strip():
        return None
    try:
        return json.loads(got.stdout)
    except json.JSONDecodeError as e:
        raise RuntimeError(f"the global access-policy is not JSON: {e}: {got.stdout[:200]}") from e


def ensure_global_viewer_binding(target: KindTarget, ctl_str: str, env_str: str, ns: str) -> None:
    """Merge ate-env-api's global viewer binding (ListPlacementDomains, the
    pre-flight's pool listing) into the control plane's global access policy,
    as the README says: read it, add the member, update it; create it from
    the manifest only when there is none, and when that create says the
    policy exists after all, read and update it."""
    lib.step("Ensuring the global viewer binding for ate-env-api in Substrate...")
    manifest = lib.run(env_str, "manifest", "access-policy", "--global", "--namespace", ns, capture=True).stdout
    found = re.search(r"-\s*(user:\S+)", manifest)
    if not found:
        raise RuntimeError(f"no member in the global access-policy manifest:\n{manifest}")
    member = found.group(1)
    policy = read_global_policy(target, ctl_str)
    if policy is None:
        res = lib.run(
            ctl_str, f"--context={target.context}", "create", "access-policy", "--global", "-f", "-",
            input=manifest, check=False, capture=True,
        )
        if res.returncode == 0:
            return
        if "AlreadyExists" not in (res.stderr or ""):
            raise RuntimeError(f"Failed to create the global access-policy: {res.stderr}")
        policy = read_global_policy(target, ctl_str)
        if policy is None:
            raise RuntimeError("the global access-policy exists but cannot be read")
    merged = merge_viewer_binding(policy, member)
    if merged is None:
        return
    lib.run(
        ctl_str, f"--context={target.context}", "update", "access-policy", "--global", "-f", "-",
        input=json.dumps(merged), capture=True,
    )


def deploy_manifests(
    target: KindTarget,
    ate_ctl: Path,
    ate_env: Path,
    ns: str,
    tmpl: str,
    imgs: dict[str, str],
    *,
    template_gc: bool = False,
) -> str:
    ctl_str, env_str = str(ate_ctl), str(ate_env)
    lib.step("Ensuring atespace and access-policy in Substrate...")
    lib.run(ctl_str, f"--context={target.context}", "create", "atespace", ns, check=False)
    pipe_res = lib.pipe(
        [env_str, "manifest", "access-policy", "--namespace", ns],
        [ctl_str, f"--context={target.context}", "apply", "access-policy", "-a", ns, "-f", "-"],
        check=False,
        capture=True,
    )
    if pipe_res.returncode != 0:
        res = lib.pipe(
            [env_str, "manifest", "access-policy", "--namespace", ns],
            [ctl_str, f"--context={target.context}", "create", "access-policy", "-a", ns, "-f", "-"],
            check=False,
            capture=True,
        )
        if res.returncode != 0 and "AlreadyExists" not in (res.stderr or ""):
            raise RuntimeError(f"Failed to create access-policy: {res.stderr}")

    ensure_global_viewer_binding(target, ctl_str, env_str, ns)

    lib.step(f"Ensuring ate-env-api-token secret in namespace {ns}...")
    lib.pipe(
        ["kubectl", "create", "namespace", ns, "--dry-run=client", "-o", "yaml"],
        ["kubectl", f"--context={target.context}", "apply", "-f", "-"],
        check=True,
    )
    tok_res = lib.run(
        "kubectl", f"--context={target.context}", "-n", ns, "get", "secret",
        "ate-env-api-token", "-o", "jsonpath={.data.token}", check=False, capture=True,
    )
    raw_tok = tok_res.stdout.strip() if tok_res.returncode == 0 else ""
    if not raw_tok:
        lib.pipe(
            [env_str, "manifest", "auth-secret", "--namespace", ns],
            ["kubectl", f"--context={target.context}", "apply", "-f", "-"],
            check=True,
        )
        tok_res = lib.run(
            "kubectl", f"--context={target.context}", "-n", ns, "get", "secret",
            "ate-env-api-token", "-o", "jsonpath={.data.token}", check=True, capture=True,
        )
        raw_tok = tok_res.stdout.strip()
    if not raw_tok:
        raise RuntimeError(f"Secret ate-env-api-token in namespace {ns} has no token")
    auth_token = base64.b64decode(raw_tok).decode().strip()
    if not auth_token:
        raise RuntimeError(f"Decoded token from secret ate-env-api-token in namespace {ns} is empty")

    lib.step(f"Applying Kubernetes manifests (namespace/{ns}, WorkerPool, Deployment/ate-env-api)...")
    kube_api = kube_api_endpoints(
        json.loads(
            lib.run(
                "kubectl",
                f"--context={target.context}",
                "-n",
                "default",
                "get",
                "endpointslice",
                "kubernetes",
                "-o",
                "json",
            ).stdout
        )
    )
    with tempfile.TemporaryDirectory() as tmp_dir:
        policy_file = Path(tmp_dir) / "default-egress-policy.json"
        policy_file.write_text(json.dumps(DEFAULT_EGRESS_POLICY))
        lib.pipe(
            [
                env_str,
                "manifest",
                "--namespace",
                ns,
                "--template",
                tmpl,
                "--api-image",
                imgs["api"],
                "--worker-image",
                imgs["worker"],
                "--replicas",
                WORKER_REPLICAS,
                "--metrics-port",
                "9090",
                "--port-proxy-atespaces",
                ns,
                "--environment-metadata",
                *(
                    [
                        f"--api-template-gc-idle={TG39_GC_IDLE}",
                        f"--api-template-gc-failed-idle={TG39_GC_FAILED_IDLE}",
                    ]
                    if template_gc
                    else []
                ),
                "--default-egress-policy-file",
                str(policy_file),
                # CA-19: no --api-tls, so ate-env-api serves TLS with the
                # default podcert certificate.
                # MH-13: the suites run under the NetworkPolicy. They reach
                # the API through kubectl port-forward, which policies do not
                # filter, so they exercise its egress rules.
                "--network-policy",
                "--network-policy-ingress-namespaces",
                MH13_PROBE_NS,
                *[arg for ep in kube_api for arg in ("--network-policy-kube-api", ep)],
            ],
            ["kubectl", f"--context={target.context}", "apply", "-f", "-"],
            check=True,
        )
    for target_deploy in ["deploy/ate-env-api", f"deploy/{tmpl}-workerpool"]:
        lib.run(
            "kubectl",
            f"--context={target.context}",
            "-n",
            ns,
            "rollout",
            "status",
            target_deploy,
            "--timeout=180s",
            capture=False,
        )

    lib.step(f"Cleaning stale templates and registering {tmpl} ActorTemplate in Substrate...")
    delete_templates(target, ate_ctl, ns, tmpl)

    lib.pipe(
        [
            env_str,
            "manifest",
            "template",
            "--atespace",
            ns,
            "--template",
            tmpl,
            "--workerpool",
            f"{tmpl}-workerpool",
            "--guest-image",
            imgs["guest"],
            "--env",
            f"E2E_TEMPLATE_MARKER={TEMPLATE_MARKER}",
        ],
        [ctl_str, f"--context={target.context}", "create", "actor-template", "-f", "-"],
        check=True,
    )

    wait_golden(target, ate_ctl, ns, tmpl)
    return auth_token


def delete_templates(target: KindTarget, ate_ctl: Path, ns: str, tmpl: str) -> None:
    """Deletes the template and the templates derived from it, when they exist."""
    ctl_str = str(ate_ctl)
    list_res = lib.run(
        ctl_str, f"--context={target.context}", "get", "actor-template", "-a", ns, "-o", "json",
        check=True, capture=True,
    )
    templates = json.loads(list_res.stdout or "{}").get("actorTemplates", [])
    derived_re = re.compile(rf"{re.escape(tmpl)}-[0-9a-f]{{12}}")
    for item in templates:
        name = item.get("metadata", {}).get("name")
        if name and (name == tmpl or derived_re.fullmatch(name)):
            lib.run(
                ctl_str, f"--context={target.context}", "delete", "actor-template",
                "-a", ns, name, check=True,
            )


def wait_golden(target: KindTarget, ate_ctl: Path, ns: str, tmpl: str) -> None:
    lib.step(f"Waiting for {tmpl} golden snapshot...")

    def check_golden():
        r = lib.run(
            str(ate_ctl),
            f"--context={target.context}",
            "get",
            "actor-template",
            "-a",
            ns,
            tmpl,
            "-o",
            "json",
            check=False,
        )
        if r.returncode == 0 and r.stdout.strip():
            st = json.loads(r.stdout).get("status", {}).get("goldenSnapshotStatus", {})
            if err := st.get("errorMessage"):
                raise RuntimeError(f"Golden snapshot failed: {err}")
            return st.get("goldenTag", {}).get("name")

    tag = lib.wait_until(check_golden, timeout=180.0, interval=2.0, what=f"{tmpl} golden snapshot")
    lib.step(f"Golden snapshot ready: {tag}")


def register_e2b_template(
    root: Path, target: KindTarget, ate_ctl: Path, ate_env: Path, ns: str, tmpl: str, guest_image: str
) -> None:
    """Builds the envd runtime layer and registers the E2B base template with it."""
    lib.step("Building the envd runtime layer (integrations/e2b/layer)...")
    repo = f"{target.registry}/ate-env-e2b-envd"
    with tempfile.TemporaryDirectory() as tmp_dir:
        metadata = Path(tmp_dir) / "metadata.json"
        lib.run(
            "docker", "buildx", "build", "--platform", target.platform, "--push",
            "--provenance=false", "--metadata-file", str(metadata), "-t", repo,
            str(root / "integrations/e2b/layer"),
            capture=False,
        )
        layer_image = f"{repo}@{json.loads(metadata.read_text())['containerimage.digest']}"
    lib.step(f"  envd-layer-image: {layer_image}")

    lib.step(f"Registering {E2B_TEMPLATE} ActorTemplate in Substrate...")
    delete_templates(target, ate_ctl, ns, E2B_TEMPLATE)
    lib.pipe(
        [
            str(root / "integrations/e2b/hack/base-template.sh"),
            layer_image,
            "--atespace",
            ns,
            "--workerpool",
            f"{tmpl}-workerpool",
            "--guest-image",
            guest_image,
            "--rootfs-image",
            target.rootfs_image,
        ],
        [str(ate_ctl), f"--context={target.context}", "create", "actor-template", "-f", "-"],
        env=dict(os.environ, ATE_ENV=str(ate_env)),
        check=True,
    )
    wait_golden(target, ate_ctl, ns, E2B_TEMPLATE)


REPORTER_NS = "ate-env-reporter"
PSS_NS = "ate-env-pss-restricted"


def deployment_docs(manifest: str) -> list[str]:
    """Returns the Deployment documents of an `ate-env manifest` output."""
    return [d for d in re.split(r"^---$", manifest, flags=re.MULTILINE) if re.search(r"^kind: Deployment$", d, re.MULTILINE)]


def kubectl_warnings(stderr: str) -> list[str]:
    """Returns the warnings kubectl printed: Pod Security admission sends one
    per violation, or a grouped one with a count of other pods."""
    return [line for line in stderr.splitlines() if line.startswith("Warning:")]


def check_mh4_pod_security_restricted(target: KindTarget, ate_env: Path, imgs: dict[str, str]) -> None:
    """MH-4: the ate-env-api and ate-env-reporter Deployments pass the Pod
    Security Standard restricted.

    A server-side dry run of each into a fresh namespace with the restricted
    enforce and warn labels and no pods must print no warning: the namespace
    has no worker pods, so each warning there is about these Deployments. A
    control Deployment without a securityContext runs first and must draw a
    warning.
    """
    lib.step(f"MH-4: dry-running the Deployments into namespace/{PSS_NS} under Pod Security restricted...")
    kctl = ["kubectl", f"--context={target.context}"]
    namespace = {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {
            "name": PSS_NS,
            "labels": {
                "pod-security.kubernetes.io/enforce": "restricted",
                "pod-security.kubernetes.io/warn": "restricted",
            },
        },
    }
    # A rerun on REUSE_CLUSTER can find the last run's namespace still terminating.
    lib.run(*kctl, "wait", "--for=delete", f"namespace/{PSS_NS}", "--timeout=120s", check=False)
    lib.run(*kctl, "apply", "-f", "-", input=json.dumps(namespace))
    try:
        pods = lib.run(*kctl, "-n", PSS_NS, "get", "pods", "-o", "name").stdout.split()
        if pods:
            raise RuntimeError(f"MH-4: namespace/{PSS_NS} is not fresh, it has pods: {pods}")
        rendered = {
            "ate-env-api": lib.run(
                str(ate_env), "manifest", "--namespace", PSS_NS, "--api-image", imgs["api"],
                "--worker-image", imgs["worker"], "--metrics-port", "9090",
            ).stdout,
            "ate-env-reporter": lib.run(
                str(ate_env), "manifest", "reporter", "--namespace", PSS_NS, "--image", imgs["reporter"],
                "--out-dir", "/snap", "--project", "kind", "--cluster", target.cluster_name,
            ).stdout,
        }
        for name, manifest in rendered.items():
            docs = deployment_docs(manifest)
            if len(docs) != 1:
                raise RuntimeError(f"MH-4: {len(docs)} Deployments in the {name} manifest, want 1")
        # Negative control: a Deployment without the context must draw a
        # warning, else the namespace does not check anything.
        control = dry_run_deployment(kctl, MH4_CONTROL, json.dumps(control_deployment(imgs["api"])))
        if not control:
            raise RuntimeError(f"MH-4: the {MH4_CONTROL} Deployment without a securityContext drew no warning in namespace/{PSS_NS}")
        for name, manifest in rendered.items():
            if warnings := dry_run_deployment(kctl, name, deployment_docs(manifest)[0]):
                raise RuntimeError(f"MH-4: the {name} Deployment draws warnings under restricted:\n" + "\n".join(warnings))
    finally:
        lib.run(*kctl, "delete", "namespace", PSS_NS, "--wait=false", check=False)


MH4_CONTROL = "mh4-control"


def control_deployment(image: str) -> dict:
    """Returns a Deployment for PSS_NS with no securityContext, the negative
    control of MH-4."""
    labels = {"app": MH4_CONTROL}
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": MH4_CONTROL, "namespace": PSS_NS},
        "spec": {
            "selector": {"matchLabels": labels},
            "template": {"metadata": {"labels": labels}, "spec": {"containers": [{"name": MH4_CONTROL, "image": image}]}},
        },
    }


def dry_run_deployment(kctl: list[str], name: str, doc: str) -> list[str]:
    """Dry-runs one Deployment in PSS_NS on the server, prints its result line
    and returns the warnings. With -n kubectl rejects a manifest for another
    namespace."""
    res = lib.run(*kctl, "-n", PSS_NS, "apply", "--dry-run=server", "-f", "-", input=doc)
    warnings = kubectl_warnings(res.stderr)
    lib.step(f"  {name}: {res.stdout.strip()}, {len(warnings)} warning(s)")
    for w in warnings:
        lib.step(f"    {w}")
    return warnings


def security_context_problems(pod: dict) -> list[str]:
    """Returns how a live pod differs from the securityContext of MH-1."""
    problems = []
    spec = pod.get("spec", {})
    psc = spec.get("securityContext") or {}
    if psc.get("runAsNonRoot") is not True:
        problems.append("pod runAsNonRoot is not true")
    if (psc.get("seccompProfile") or {}).get("type") != "RuntimeDefault":
        problems.append("pod seccompProfile is not RuntimeDefault")
    if "runAsUser" in psc:
        problems.append("pod sets runAsUser")
    for c in spec.get("containers", []):
        csc = c.get("securityContext") or {}
        name = c.get("name")
        if csc.get("readOnlyRootFilesystem") is not True:
            problems.append(f"container {name} readOnlyRootFilesystem is not true")
        if csc.get("allowPrivilegeEscalation") is not False:
            problems.append(f"container {name} allowPrivilegeEscalation is not false")
        caps = csc.get("capabilities") or {}
        if caps.get("drop") != ["ALL"] or caps.get("add"):
            problems.append(f"container {name} capabilities are {caps}, want drop [ALL] and no add")
        if "runAsUser" in csc:
            problems.append(f"container {name} sets runAsUser")
        if csc.get("runAsNonRoot") is False:
            problems.append(f"container {name} runAsNonRoot is false")
        if "seccompProfile" in csc and (csc["seccompProfile"] or {}).get("type") != "RuntimeDefault":
            problems.append(f"container {name} seccompProfile is not RuntimeDefault")
    return problems


def check_mh5_security_context(target: KindTarget, ns: str, app: str) -> None:
    """MH-5: the live pods of a rolled out Deployment run with the
    securityContext of MH-1."""
    lib.step(f"MH-5: reading the securityContext of the live {app} pods...")
    out = lib.run("kubectl", f"--context={target.context}", "-n", ns, "get", "pods", "-l", f"app={app}", "-o", "json").stdout
    # A failed or evicted pod of an older ReplicaSet can linger on REUSE_CLUSTER.
    pods = [p for p in json.loads(out)["items"] if not p["metadata"].get("deletionTimestamp") and p.get("status", {}).get("phase") == "Running"]
    if not pods:
        raise RuntimeError(f"MH-5: no running {app} pod in namespace/{ns}")
    for pod in pods:
        if problems := security_context_problems(pod):
            raise RuntimeError(f"MH-5: pod {pod['metadata']['name']}: " + "; ".join(problems))


MH13_PROBE_NS = "ate-env-mh13-probe"
# curl exit codes: 0 got an HTTP response, 28 timed out. Any other code (a DNS
# failure, a refused connection) fails the check. Each timeout has a positive
# probe to the same port, so a port that nothing serves fails too. Negative
# probes run CURL_NEGATIVE_ATTEMPTS attempts spaced 5 s apart and require
# CURL_TIMEOUT_TEXT on every attempt, so CNI startup lag or a DNS timeout
# cannot produce a false pass.
CURL_OK, CURL_TIMEOUT = 0, 28
CURL_POSITIVE_ATTEMPTS = 12
CURL_NEGATIVE_ATTEMPTS = 3
CURL_TIMEOUT_TEXT = "Connection timed out"
# Worst-case positive probe loop is 12 * 10 s + 11 * 5 s = 175 s; give 65 s of
# headroom for image pull and container startup.
PROBE_WAIT_TIMEOUT = 240.0
CURL_EXIT = re.compile(r"^curl-exit=(\d+)$", re.MULTILINE)


def format_host_port(host: str, port: int) -> str:
    """Formats host:port, bracketing IPv6 literals."""
    try:
        if isinstance(ipaddress.ip_address(host), ipaddress.IPv6Address):
            return f"[{host}]:{port}"
    except ValueError:
        pass
    return f"{host}:{port}"


def kube_api_endpoints(doc: dict) -> list[str]:
    """Returns IP:port (or [IPv6]:port) TCP endpoints from a Kubernetes
    EndpointSlice or EndpointSliceList."""
    slices = doc.get("items") if "items" in doc else [doc]
    endpoints: list[str] = []
    for sl in slices or []:
        ports = [
            int(p["port"])
            for p in (sl.get("ports") or [])
            if p.get("port") and (p.get("protocol") or "TCP").upper() == "TCP"
        ]
        for ep in sl.get("endpoints") or []:
            for addr in ep.get("addresses") or []:
                for port in ports:
                    hp = format_host_port(addr, port)
                    if hp not in endpoints:
                        endpoints.append(hp)
    if not endpoints:
        raise RuntimeError("MH-13: endpointslice default/kubernetes has no TCP API endpoints")
    return endpoints


def probe_container(name: str, image: str, url: str, want: int, linger: bool) -> dict:
    """Returns a container that fetches url with curl and prints
    curl-exit=<code>. A probe that wants CURL_OK retries up to
    CURL_POSITIVE_ATTEMPTS times, since the network plugin can drop a new pod's
    traffic until it has seen the pod. A probe that wants CURL_TIMEOUT runs
    CURL_NEGATIVE_ATTEMPTS attempts spaced 5 s apart, stopping early on any
    exit other than CURL_TIMEOUT so a CNI startup delay cannot pass for a
    NetworkPolicy block. With linger it then sleeps: Substrate deletes a
    terminated pod labeled ate.dev/worker-pool. It runs as a numeric non-root
    user, so it also starts in a pod with runAsNonRoot. An https url skips
    the certificate check: the probe asks whether the port answers."""
    insecure = "--insecure " if url.startswith("https://") else ""
    curl = f'curl -sS {insecure}-o /dev/null -w "%{{http_code}}\\n" --connect-timeout 5 --max-time 10 {shlex.quote(url)}'
    if want == CURL_OK:
        script = (
            f'for i in $(seq {CURL_POSITIVE_ATTEMPTS}); do {curl}; c=$?; '
            f'[ "$c" = 0 ] && break; [ "$i" = {CURL_POSITIVE_ATTEMPTS} ] || sleep 5; done; echo "curl-exit=$c"'
        )
    else:
        script = (
            f'for i in $(seq {CURL_NEGATIVE_ATTEMPTS}); do {curl}; c=$?; '
            f'[ "$c" = {CURL_TIMEOUT} ] || break; [ "$i" = {CURL_NEGATIVE_ATTEMPTS} ] || sleep 5; done; echo "curl-exit=$c"'
        )
    if linger:
        script += "; sleep 600"
    return {
        "name": name,
        "image": image,
        "command": ["sh", "-c", script],
        "securityContext": {
            "runAsUser": 100,
            "runAsNonRoot": True,
            "allowPrivilegeEscalation": False,
            "capabilities": {"drop": ["ALL"]},
            "seccompProfile": {"type": "RuntimeDefault"},
        },
    }


def probe_pod(name: str, ns: str, image: str, url: str, want: int, labels: dict[str, str] | None = None) -> dict:
    """Returns a Pod that runs probe_container once and lingers."""
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": ns, "labels": {"app": "mh13-probe", **(labels or {})}},
        "spec": {"restartPolicy": "Never", "containers": [probe_container("curl", image, url, want, linger=True)]},
    }


def curl_exit(logs: str) -> int | None:
    """Returns the curl exit code a probe printed, or None before it printed one."""
    m = CURL_EXIT.search(logs)
    return int(m.group(1)) if m else None


def probe_pod_state(kctl: list[str], ns: str, name: str, container: str) -> str:
    """Returns a short summary of pod phase and container state for timeout diagnostics."""
    res = lib.run(*kctl, "-n", ns, "get", "pod", name, "-o", "json", check=False)
    if res.returncode != 0 or not res.stdout.strip():
        return f"pod status unavailable ({res.stderr.strip() or f'exit {res.returncode}'})"
    try:
        status = json.loads(res.stdout).get("status") or {}
    except json.JSONDecodeError:
        return "pod status unreadable"
    phase = status.get("phase") or "Unknown"
    statuses = (status.get("containerStatuses") or []) + (status.get("ephemeralContainerStatuses") or [])
    cstate = next((s.get("state") for s in statuses if s.get("name") == container), None)
    return f"phase={phase}, container {container} state={json.dumps(cstate, sort_keys=True)}"


def add_ephemeral_container(kctl: list[str], ns: str, name: str, container: dict) -> None:
    """Adds container to pod ns/name. A write to the pod between the read and
    the update conflicts, so it tries three times."""
    for attempt in range(3):
        pod = json.loads(lib.run(*kctl, "-n", ns, "get", "pod", name, "-o", "json").stdout)
        pod["spec"].setdefault("ephemeralContainers", []).append(container)
        res = lib.run(
            *kctl, "replace", "--raw", f"/api/v1/namespaces/{ns}/pods/{name}/ephemeralcontainers",
            "-f", "-", input=json.dumps(pod), check=False,
        )
        if res.returncode == 0:
            return
        if attempt == 2 or ("Conflict" not in res.stderr and "modified" not in res.stderr):
            raise RuntimeError(f"MH-13: adding ephemeral container {container['name']} to pod {ns}/{name}: {res.stderr.strip()}")


def running_pod(kctl: list[str], ns: str, selector: str) -> dict:
    """Returns the first running pod (by name) in ns that matches selector and
    has an IP."""
    out = lib.run(*kctl, "-n", ns, "get", "pods", "-l", selector, "-o", "json").stdout
    pods = sorted(
        (p for p in json.loads(out)["items"]
         if not p["metadata"].get("deletionTimestamp") and p.get("status", {}).get("phase") == "Running" and p["status"].get("podIP")),
        key=lambda p: p["metadata"]["name"],
    )
    if not pods:
        raise RuntimeError(f"MH-13: no running pod with {selector} in namespace/{ns}")
    return pods[0]


def check_mh13_network_policy(target: KindTarget, ns: str, image: str) -> None:
    """MH-13 and MH-16: the NetworkPolicy of ate-env-api is enforced in Kind.

    curl probes, each with a positive and a negative side, so a cluster whose
    network plugin does not enforce NetworkPolicy fails the check:
    - ingress (MH-13): a pod in MH13_PROBE_NS connects to the API port of the
      Service ClusterIP; a pod in the API's namespace times out across three
      attempts, and so does a pod in MH13_PROBE_NS labeled ate.dev/worker-pool
      (D9). Using the ClusterIP removes DNS timeouts from the ingress probes.
    - egress (MH-16): a pod in MH13_PROBE_NS reaches the metrics port of a
      CoreDNS pod; an ephemeral container in an API pod times out on it across
      three attempts, because the policy admits egress to any destination only
      on port 53.
    """
    lib.step(f"MH-13: probing the NetworkPolicy of ate-env-api from namespace/{MH13_PROBE_NS} and namespace/{ns}...")
    kctl = ["kubectl", f"--context={target.context}"]
    lib.run(*kctl, "-n", ns, "get", "networkpolicy", "ate-env-api")
    svc = json.loads(lib.run(*kctl, "-n", ns, "get", "service", "ate-env-api", "-o", "json").stdout)
    api_ip = (svc.get("spec") or {}).get("clusterIP") or ""
    if not api_ip or api_ip == "None":
        raise RuntimeError(f"MH-13: service/{ns}/ate-env-api has no ClusterIP")
    source = running_pod(kctl, ns, "app=ate-env-api")
    dest = running_pod(kctl, "kube-system", "k8s-app=kube-dns")
    # The API serves TLS (CA-19). Its certificate names only the Service, and
    # these probes check reachability, so curl skips the certificate check
    # (probe_container).
    api_url = f"https://{format_host_port(api_ip, 7777)}/healthz"
    metrics_url = f"http://{format_host_port(dest['status']['podIP'], 9153)}/metrics"
    # (namespace, pod, container, want, what)
    probes = [
        (MH13_PROBE_NS, "mh13-allowed", "curl", CURL_OK, f"a pod in namespace/{MH13_PROBE_NS} to the API port"),
        (ns, "mh13-other-ns", "curl", CURL_TIMEOUT, f"a pod in namespace/{ns} to the API port"),
        (MH13_PROBE_NS, "mh13-worker-pool", "curl", CURL_TIMEOUT, f"a pod labeled ate.dev/worker-pool in namespace/{MH13_PROBE_NS} to the API port"),
        (MH13_PROBE_NS, "mh13-metrics", "curl", CURL_OK, f"a pod in namespace/{MH13_PROBE_NS} to the metrics port of {dest['metadata']['name']}"),
    ]
    pods = [
        probe_pod("mh13-allowed", MH13_PROBE_NS, image, api_url, CURL_OK),
        probe_pod("mh13-other-ns", ns, image, api_url, CURL_TIMEOUT),
        # Substrate leaves a running pod of an unknown pool alone while no
        # Worker is registered for it.
        probe_pod("mh13-worker-pool", MH13_PROBE_NS, image, api_url, CURL_TIMEOUT, {"ate.dev/worker-pool": "mh13-probe"}),
        probe_pod("mh13-metrics", MH13_PROBE_NS, image, metrics_url, CURL_OK),
    ]
    # A rerun on REUSE_CLUSTER can find the last run's probes, either still
    # terminating or left behind by an aborted run that skipped finally.
    lib.run(*kctl, "-n", ns, "delete", "pod", "mh13-other-ns", "--ignore-not-found", "--wait=true", check=False)
    lib.run(*kctl, "delete", "namespace", MH13_PROBE_NS, "--ignore-not-found", "--wait=false", check=False)
    lib.run(*kctl, "wait", "--for=delete", f"namespace/{MH13_PROBE_NS}", "--timeout=120s", check=False)
    try:
        lib.pipe(["kubectl", "create", "namespace", MH13_PROBE_NS, "--dry-run=client", "-o", "yaml"], [*kctl, "apply", "-f", "-"])
        lib.wait_until(
            lambda: lib.run(*kctl, "-n", MH13_PROBE_NS, "get", "serviceaccount", "default", check=False).returncode == 0,
            timeout=30.0,
            interval=0.5,
            what=f"serviceaccount/default in namespace/{MH13_PROBE_NS}",
        )
        for pod in pods:
            lib.run(*kctl, "apply", "-f", "-", input=json.dumps(pod))
        # Ephemeral containers cannot be removed, so each run adds one with a
        # new name; on REUSE_CLUSTER the terminated ones stay until the pod is
        # replaced. It runs in the source pod's network namespace.
        egress = f"mh13-egress-{os.urandom(3).hex()}"
        add_ephemeral_container(kctl, ns, source["metadata"]["name"], probe_container(egress, image, metrics_url, CURL_TIMEOUT, linger=False))
        probes.append((ns, source["metadata"]["name"], egress, CURL_TIMEOUT, f"ate-env-api pod {source['metadata']['name']} to the metrics port of {dest['metadata']['name']}"))
        failures = []
        for pns, name, container, want, what in probes:
            def printed(pns=pns, name=name, container=container):
                logs = lib.run(*kctl, "-n", pns, "logs", name, "-c", container, check=False).stdout
                return logs.strip() if curl_exit(logs) is not None else None
            try:
                logs = lib.wait_until(printed, timeout=PROBE_WAIT_TIMEOUT, interval=2.0, what=f"MH-13 probe {name}/{container}")
            except TimeoutError as exc:
                detail = probe_pod_state(kctl, pns, name, container)
                raise RuntimeError(f"MH-13: {exc} ({detail})") from exc
            code = curl_exit(logs)
            timeout_count = logs.count(CURL_TIMEOUT_TEXT)
            flat_logs = " ".join(logs.splitlines())
            verdict = "connects" if want == CURL_OK else f"times out ({CURL_NEGATIVE_ATTEMPTS}x {CURL_TIMEOUT_TEXT})"
            lib.step(f"  {what}: curl exit {code} ({flat_logs or 'no output'}), want exit {want} ({verdict})")
            if code != want:
                failures.append(f"{what}: curl exit {code} ({flat_logs}), want {want} ({verdict})")
            elif want == CURL_TIMEOUT and timeout_count < CURL_NEGATIVE_ATTEMPTS:
                failures.append(
                    f"{what}: curl exit {code} had {timeout_count}/{CURL_NEGATIVE_ATTEMPTS} "
                    f"'{CURL_TIMEOUT_TEXT}' messages ({flat_logs}), want {CURL_NEGATIVE_ATTEMPTS}"
                )
        if failures:
            raise RuntimeError(
                "MH-13: the NetworkPolicy of ate-env-api is not enforced as written (does the CNI enforce NetworkPolicy?):\n"
                + "\n".join(failures)
            )
    finally:
        lib.run(*kctl, "-n", ns, "delete", "pod", "mh13-other-ns", "--ignore-not-found", "--wait=false", check=False)
        lib.run(*kctl, "delete", "namespace", MH13_PROBE_NS, "--ignore-not-found", "--wait=false", check=False)


def grant_reporter_viewer(target: KindTarget, ate_ctl: Path, ate_env: Path) -> None:
    """Merges the reporter's member into the global access policy's viewer binding.

    The global policy is one object: a policy that exists is read, extended and
    updated under its uid and version; only a control plane without one gets the
    binding as a new policy.
    """
    ctl = [str(ate_ctl), f"--context={target.context}"]
    wanted = lib.run(str(ate_env), "manifest", "reporter", "--access-policy", "--namespace", REPORTER_NS).stdout
    member = f"user:system:serviceaccount:{REPORTER_NS}:ate-env-reporter"
    # Without a policy kubectl-ate prints nothing to stdout and exits 0.
    got = lib.run(*ctl, "get", "access-policy", "--global", "-o", "json")
    if not got.stdout.strip():
        lib.run(*ctl, "create", "access-policy", "--global", "-f", "-", input=wanted)
        return
    policy = json.loads(got.stdout)
    bindings = policy.setdefault("bindings", [])
    viewer = next((b for b in bindings if b.get("role") == "viewer"), None)
    if viewer is None:
        viewer = {"role": "viewer", "members": []}
        bindings.append(viewer)
    if member in viewer.setdefault("members", []):
        return
    viewer["members"].append(member)
    lib.run(*ctl, "update", "access-policy", "--global", "-f", "-", input=json.dumps(policy))


def run_reporter(root: Path, target: KindTarget, ate_ctl: Path, ate_env: Path, image: str) -> None:
    """FS-14 of the fleet site plan: the reporter against the Kind Substrate.

    In the cluster, the Deployment of `ate-env manifest reporter` turns ready,
    which /readyz allows only after a snapshot was written: the ServiceAccount's
    token, the viewer binding and the ClusterRole all hold. On the host, the
    binary runs with -out-dir under the same ServiceAccount's token, and
    TestE2ESnapshotDir accepts the files.
    """
    lib.step("Granting ate-env-reporter the global viewer role...")
    grant_reporter_viewer(target, ate_ctl, ate_env)

    lib.step("Deploying ate-env-reporter and waiting for its first snapshot...")
    lib.pipe(
        [
            str(ate_env), "manifest", "reporter", "--namespace", REPORTER_NS, "--image", image,
            "--out-dir", "/snap", "--project", "kind", "--cluster", target.cluster_name,
        ],
        ["kubectl", f"--context={target.context}", "apply", "-f", "-"],
        check=True,
    )
    rollout = lib.run(
        "kubectl", f"--context={target.context}", "-n", REPORTER_NS, "rollout", "status",
        "deploy/ate-env-reporter", "--timeout=120s", check=False, capture=False,
    )
    if rollout.returncode != 0:
        lib.run("kubectl", f"--context={target.context}", "-n", REPORTER_NS, "logs", "deploy/ate-env-reporter", "--tail=50", check=False, capture=False)
        raise RuntimeError("ate-env-reporter did not turn ready")

    lib.step("Running ate-env-reporter with -out-dir for three ticks...")
    ctl = [str(ate_ctl), f"--context={target.context}"]
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp = Path(tmp_dir)
        binary, token_file, kubeconfig, out_dir = tmp / "ate-env-reporter", tmp / "token", tmp / "kubeconfig", tmp / "snap"
        # ko built the reporter's image with CGO_ENABLED=0 and -trimpath. The
        # Go build cache is keyed by both, so the same two here make this
        # build a link of the packages ko compiled; without them it compiles
        # all of the reporter's dependencies a second time.
        ko_like = dict(os.environ, CGO_ENABLED="0")
        lib.run(
            "go", "-C", str(root), "build", "-trimpath", "-o", str(binary), "./cmd/ate-env-reporter",
            env=ko_like, capture=False,
        )
        token_file.write_text(
            lib.run(
                "kubectl", f"--context={target.context}", "-n", REPORTER_NS, "create", "token", "ate-env-reporter",
                "--audience", "api.ate-system.svc",
            ).stdout.strip()
        )
        kubeconfig.write_text(
            lib.run("kubectl", "config", "view", "--minify", "--flatten", f"--context={target.context}").stdout
        )
        port = pick_port()
        with lib.port_forward(target.context, "ate-system", "svc/api", port, target_port=443):
            proc = subprocess.Popen(
                [
                    str(binary), "-out-dir", str(out_dir), "-project", "kind", "-cluster", target.cluster_name,
                    "-interval", "5s", "-snapshot-interval", "5s",
                    "-ateapi", f"127.0.0.1:{port}", "-ateapi-token-file", str(token_file),
                    "-health-listen-addr", "127.0.0.1:0",
                ],
                env=dict(os.environ, KUBECONFIG=str(kubeconfig)),
            )
            try:
                kept = out_dir / "v1" / "snapshots" / "kind" / target.cluster_name

                def three_kept():
                    if proc.poll() is not None:
                        raise RuntimeError(f"ate-env-reporter exited early ({proc.returncode})")
                    return kept.is_dir() and len(list(kept.glob("*.json"))) >= 3

                lib.wait_until(three_kept, timeout=60.0, interval=1.0, what="three kept snapshots")
            finally:
                lib.stop_process(proc)
            # The counts are read after the reporter stopped: nothing creates
            # or deletes actors at this point of the pipeline.
            actors = json.loads(lib.run(*ctl, "get", "actor", "-A", "-o", "json").stdout or "{}").get("actors", [])
            workers = json.loads(lib.run(*ctl, "get", "worker", "-o", "json").stdout or "{}").get("workers", [])
        lib.run(
            "go", "-C", str(root), "test", "-trimpath", "-v", "-count=1", "./internal/inventory",
            "-run", "^TestE2ESnapshotDir$",
            env=dict(
                ko_like,
                ATE_ENV_REPORTER_E2E_DIR=str(out_dir),
                ATE_ENV_REPORTER_E2E_PROJECT="kind",
                ATE_ENV_REPORTER_E2E_CLUSTER=target.cluster_name,
                ATE_ENV_REPORTER_E2E_ACTORS=str(len(actors)),
                ATE_ENV_REPORTER_E2E_WORKERS=str(len(workers)),
            ),
            capture=False,
        )


# CA-21 (docs/plans/caller-auth): the last phase redeploys ate-env-api with an
# OIDC provider for the Kind cluster's own issuer and a policy, then caller pods
# in CA21_NS call it with projected ServiceAccount tokens.
CA21_NS = "ate-env-ca21"
CA21_PROVIDER = "cluster"
CA21_AUDIENCE = "ate-env-api"
CA21_BOUND_SA = "ca21-bound"
CA21_UNBOUND_SA = "ca21-unbound"
CA21_OTHER_ATESPACE = "ca21-other"
CA21_TOKEN_PATH = "/var/run/secrets/ca21/token"
CA21_CA_PATH = "/run/servicedns-ca/trust-bundle.pem"
CA21_POD_TIMEOUT = 180.0
# CA-76 (docs/plans/caller-auth/port-capabilities.md): the same phase deploys
# the key Secret of v2 port capabilities and the port proxy, and the bound
# ServiceAccount mints a capability and opens a WebSocket with it.
CA76_SECRET = "ate-env-api-port-capability"
CA76_TEST = "test_ca76_kind_oidc_minted_capability"


def ca21_principal(sa: str) -> str:
    """The principal ate-env-api gives a projected token of sa in CA21_NS."""
    return f"oidc:{CA21_PROVIDER}:system:serviceaccount:{CA21_NS}:{sa}"


def ca21_oidc_config(issuer: str) -> dict:
    """One provider for the cluster's issuer, with the discovery paths that
    make `ate-env manifest` mount the discovery token and kube-root-ca.crt
    (CA-17)."""
    return {
        "jwtProviders": [
            {
                "name": CA21_PROVIDER,
                "issuer": issuer,
                "audiences": [CA21_AUDIENCE],
                "certificateAuthorityFile": "/var/run/secrets/ate-env-oidc/ca.crt",
                "discoveryTokenFile": "/var/run/secrets/ate-env-oidc/token",
            }
        ]
    }


def ca21_policy(ns: str) -> dict:
    """Binds the bound ServiceAccount to the atespace ns alone, and keeps the
    static token on ns. CA21_UNBOUND_SA is in no binding."""
    return {
        "bindings": [
            {"members": [ca21_principal(CA21_BOUND_SA)], "atespaces": [ns]},
            {"members": ["token:static"], "atespaces": [ns]},
        ]
    }


def ca21_caller_pod(name: str, image: str, sa: str, audience: str, args: list[str]) -> dict:
    """A Pod in CA21_NS that runs the ate-env CLI once with args. It reads a
    projected token of sa with audience at CA21_TOKEN_PATH, and the servicedns
    trust bundle at CA21_CA_PATH. It mounts no other ServiceAccount token."""
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": CA21_NS, "labels": {"app": "ca21-caller"}},
        "spec": {
            "restartPolicy": "Never",
            "serviceAccountName": sa,
            "automountServiceAccountToken": False,
            "securityContext": {"runAsNonRoot": True, "seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [
                {
                    "name": "ate-env",
                    "image": image,
                    "args": args,
                    "securityContext": {
                        "readOnlyRootFilesystem": True,
                        "allowPrivilegeEscalation": False,
                        "capabilities": {"drop": ["ALL"]},
                    },
                    "volumeMounts": [
                        {"name": "token", "mountPath": os.path.dirname(CA21_TOKEN_PATH), "readOnly": True},
                        {"name": "servicedns-ca", "mountPath": os.path.dirname(CA21_CA_PATH), "readOnly": True},
                    ],
                }
            ],
            "volumes": [
                {
                    "name": "token",
                    "projected": {
                        "sources": [
                            {
                                "serviceAccountToken": {
                                    "audience": audience,
                                    "expirationSeconds": 600,
                                    "path": os.path.basename(CA21_TOKEN_PATH),
                                }
                            }
                        ]
                    },
                },
                {
                    "name": "servicedns-ca",
                    "projected": {
                        "sources": [
                            {
                                "clusterTrustBundle": {
                                    "signerName": "servicedns.podcert.ate.dev/identity",
                                    "labelSelector": {"matchLabels": {"podcert.ate.dev/canarying": "live"}},
                                    "path": os.path.basename(CA21_CA_PATH),
                                }
                            }
                        ]
                    },
                },
            ],
        },
    }


def ca21_cli_args(ns: str, command: list[str]) -> list[str]:
    """The ate-env CLI arguments of a caller pod: command, then the TLS
    endpoint of the Service, the token file and the trust bundle."""
    return [
        *command,
        "--api", f"https://ate-env-api.{ns}.svc:7777",
        "--auth-token-file", CA21_TOKEN_PATH,
        "--tls-ca-file", CA21_CA_PATH,
    ]


def ca21_failure(what: str, want: list[str] | None, code: int, logs: str) -> str | None:
    """Returns why a caller pod's result is wrong, or None. want None means
    exit 0; a list means a non-zero exit with each string in the logs."""
    flat = " ".join(logs.split())
    if want is None:
        return None if code == 0 else f"{what}: exit {code} ({flat}), want 0"
    if code == 0:
        return f"{what}: exit 0 ({flat}), want an error with {want}"
    missing = [w for w in want if w not in logs]
    return f"{what}: exit {code} ({flat}), missing {missing}" if missing else None


def ca21_pod_result(kctl: list[str], name: str) -> tuple[int, str] | None:
    """Returns the exit code and logs of a terminated caller pod, or None
    while it runs."""
    pod = json.loads(lib.run(*kctl, "-n", CA21_NS, "get", "pod", name, "-o", "json").stdout)
    statuses = (pod.get("status") or {}).get("containerStatuses") or []
    terminated = ((statuses[0].get("state") or {}).get("terminated") if statuses else None)
    if terminated is None:
        return None
    logs = lib.run(*kctl, "-n", CA21_NS, "logs", name, check=False).stdout
    return int(terminated.get("exitCode", -1)), logs


def ca21_run_callers(kctl: list[str], cases: list[tuple[str, dict, list[str] | None, str]]) -> tuple[list[str], dict[str, int]]:
    """Starts each (name, pod, want, what) caller pod, waits for all to
    finish, and returns the failures of ca21_failure and each exit code."""
    for _, pod, _, _ in cases:
        lib.run(*kctl, "apply", "-f", "-", input=json.dumps(pod))
    failures, codes = [], {}
    for name, _, want, what in cases:
        try:
            code, logs = lib.wait_until(
                lambda name=name: ca21_pod_result(kctl, name), timeout=CA21_POD_TIMEOUT, interval=2.0, what=f"CA-21 caller pod {name}"
            )
        except TimeoutError as exc:
            raise RuntimeError(f"CA-21: {exc} ({probe_pod_state(kctl, CA21_NS, name, 'ate-env')})") from exc
        codes[name] = code
        lib.step(f"  {what}: exit {code} ({' '.join(logs.split()) or 'no output'})")
        if failure := ca21_failure(what, want, code, logs):
            failures.append(failure)
    return failures, codes


def ensure_ca76_key_secret(kctl: list[str], ate_env: Path, ns: str) -> None:
    """Creates the Secret CA76_SECRET of `ate-env manifest
    port-capability-secret` in ns unless it exists. Each run of the command
    prints a new key, so a rerun on REUSE_CLUSTER keeps the key that the pods
    mount. After a change of the key file format, delete the Secret by hand:
    kubectl -n <ns> delete secret ate-env-api-port-capability."""
    if lib.run(*kctl, "-n", ns, "get", "secret", CA76_SECRET, check=False).returncode == 0:
        return
    secret = lib.run(str(ate_env), "manifest", "port-capability-secret", "--namespace", ns, "--name", CA76_SECRET).stdout
    lib.run(*kctl, "create", "-f", "-", input=secret)


def check_ca76_minted_capability(root: Path, target: KindTarget, ns: str, tmpl: str, port: int, ca_pem: str) -> None:
    """CA-76: a pod's OIDC principal mints a port capability, in Kind.

    It runs CA76_TEST of test_full_stack.py over a port-forward and TLS as
    run_tests does. Its token is a TokenRequest of CA21_BOUND_SA for
    CA21_AUDIENCE, thus the client calls as the OIDC principal of a pod of
    that ServiceAccount, as ca21-create does in CA-21. The test mints in
    CA21_OTHER_ATESPACE and expects PermissionDenied, then mints for port 8888
    of an environment in ns, echoes a message over a WebSocket through the
    port proxy, and gets 401 with a changed MAC. Its echo server needs
    python3, thus it does not run without a rootfs image, like the
    create-from-image test.
    """
    if not target.rootfs_image:
        lib.step("WARNING: CA-76 NOT RUN: the echo server needs python3 from ATE_ENV_ROOTFS_IMAGE")
        return
    lib.step("CA-76: an OIDC principal mints a port capability and opens a WebSocket with it...")
    kctl = ["kubectl", f"--context={target.context}"]
    token = lib.run(
        *kctl, "-n", CA21_NS, "create", "token", CA21_BOUND_SA, "--audience", CA21_AUDIENCE,
        "--duration", "10m",
    ).stdout.strip()
    with tempfile.TemporaryDirectory() as ca_dir, lib.port_forward(target.context, ns, "svc/ate-env-api", port):
        ca_file = Path(ca_dir) / "ca.pem"
        ca_file.write_text(ca_pem)
        env = dict(
            os.environ,
            NAMESPACE=ns,
            ATE_ENV_API_TARGET=f"https://127.0.0.1:{port}",
            SUBSTRATE_ENV_TLS_CA_FILE=str(ca_file),
            SUBSTRATE_ENV_TLS_SERVER_NAME=api_server_name(ns),
            SUBSTRATE_ENV_AUTH_TOKEN=token,
            ATE_ENV_TEMPLATE=tmpl,
            ATE_ENV_ROOTFS_IMAGE=target.rootfs_image,
            ATE_ENV_CA76_PRINCIPAL=ca21_principal(CA21_BOUND_SA),
            ATE_ENV_CA76_DENIED_ATESPACE=CA21_OTHER_ATESPACE,
            REPO_ROOT=str(root),
        )
        junit = Path(ca_dir) / f"{CA76_TEST}.xml"
        res = lib.run(
            *pytest_cmd(), str(root / "clients/python/tests/e2e/test_full_stack.py"), "-v", "-rs", "-k", CA76_TEST,
            f"--junitxml={junit}", env=env, capture=False, check=False,
        )
        if res.returncode != 0:
            api_logs = lib.run(*kctl, "-n", ns, "logs", "deploy/ate-env-api", "--tail=100", check=False).stdout
            raise RuntimeError(f"CA-76: pytest -k {CA76_TEST} exited {res.returncode}\nate-env-api logs:\n{api_logs}")
        require_ran(junit, CA76_TEST)


def check_ca21_oidc_policy(
    root: Path, target: KindTarget, ate_env: Path, ns: str, tmpl: str, imgs: dict[str, str], port: int, ca_pem: str
) -> None:
    """CA-21: OIDC with the cluster's issuer and a policy, in Kind, then
    CA-76 under the same deployment.

    It redeploys ate-env-api in ns with --api-tls podcert,
    --api-oidc-config-file for the cluster's own issuer,
    --api-authz-policy-file (ca21_policy), --port-proxy-atespaces ns,
    --api-port-capability-secret CA76_SECRET (which it creates first), and
    --network-policy with --network-policy-kube-api for the cluster API
    server endpoints. The render keeps the template, the images and
    WORKER_REPLICAS of deploy_manifests and drops its other flags (metrics,
    environment metadata, template GC, default egress policy,
    --network-policy-ingress-namespaces), which neither check needs. It runs
    after every other check, and a KEEP_CLUSTER cluster ends with this
    deployment.
    Caller pods in CA21_NS run the ate-env CLI against the Service over TLS
    with projected ServiceAccount tokens:
    - the bound ServiceAccount creates an environment in ns, and gets
      PermissionDenied in CA21_OTHER_ATESPACE;
    - an unbound ServiceAccount gets PermissionDenied in ns;
    - a token of the bound ServiceAccount with another audience gets
      Unauthenticated.
    The bound ServiceAccount then deletes its environment when it created one.
    When every caller passed, check_ca76_minted_capability runs before the
    namespace CA21_NS is deleted.
    """
    lib.step("CA-21: redeploying ate-env-api with an OIDC provider for the cluster's issuer and a policy...")
    kctl = ["kubectl", f"--context={target.context}"]
    issuer = json.loads(lib.run(*kctl, "get", "--raw", "/.well-known/openid-configuration").stdout)["issuer"]
    lib.step(f"  cluster issuer: {issuer}")
    kube_api = kube_api_endpoints(
        json.loads(lib.run(*kctl, "-n", "default", "get", "endpointslice", "kubernetes", "-o", "json").stdout)
    )
    with tempfile.TemporaryDirectory() as tmp_dir:
        oidc_file, policy_file = Path(tmp_dir) / "oidc.yaml", Path(tmp_dir) / "policy.yaml"
        # JSON is valid YAML.
        oidc_file.write_text(json.dumps(ca21_oidc_config(issuer)))
        policy_file.write_text(json.dumps(ca21_policy(ns)))
        manifest = lib.run(
            str(ate_env), "manifest", "--namespace", ns, "--template", tmpl,
            "--api-image", imgs["api"], "--worker-image", imgs["worker"], "--replicas", WORKER_REPLICAS,
            "--api-tls", "podcert",
            "--api-oidc-config-file", str(oidc_file),
            "--api-authz-policy-file", str(policy_file),
            "--port-proxy-atespaces", ns,
            "--api-port-capability-secret", CA76_SECRET,
            "--network-policy",
            *[arg for ep in kube_api for arg in ("--network-policy-kube-api", ep)],
        ).stdout
    ensure_ca76_key_secret(kctl, ate_env, ns)
    lib.run(*kctl, "apply", "-f", "-", input=manifest)
    lib.run(*kctl, "-n", ns, "rollout", "status", "deploy/ate-env-api", "--timeout=180s", capture=False)

    env_id = f"ca21-{os.urandom(3).hex()}"
    bound, unbound = ca21_principal(CA21_BOUND_SA), ca21_principal(CA21_UNBOUND_SA)

    def create(atespace: str) -> list[str]:
        return ca21_cli_args(ns, ["create", env_id, "--atespace", atespace, "--template", tmpl, "--template-atespace", ns])

    def denied(principal: str, atespace: str) -> str:
        # The Go client maps PermissionDenied to ErrPermissionDenied, whose
        # text the CLI prints before the server's message (CA-28).
        return f'permission denied: principal "{principal}" may not use atespace "{atespace}"'

    # A rerun on REUSE_CLUSTER can find the last run's namespace terminating.
    lib.run(*kctl, "delete", "namespace", CA21_NS, "--ignore-not-found", "--wait=false", check=False)
    lib.run(*kctl, "wait", "--for=delete", f"namespace/{CA21_NS}", "--timeout=120s", check=False)
    try:
        lib.pipe(["kubectl", "create", "namespace", CA21_NS, "--dry-run=client", "-o", "yaml"], [*kctl, "apply", "-f", "-"])
        for sa in (CA21_BOUND_SA, CA21_UNBOUND_SA):
            lib.run(*kctl, "apply", "-f", "-", input=json.dumps(
                {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": sa, "namespace": CA21_NS}}
            ))
        failures, codes = ca21_run_callers(kctl, [
            ("ca21-create", ca21_caller_pod("ca21-create", imgs["cli"], CA21_BOUND_SA, CA21_AUDIENCE, create(ns)),
             None, f"{bound} creates {env_id} in atespace {ns}"),
            ("ca21-other-atespace", ca21_caller_pod("ca21-other-atespace", imgs["cli"], CA21_BOUND_SA, CA21_AUDIENCE, create(CA21_OTHER_ATESPACE)),
             [denied(bound, CA21_OTHER_ATESPACE)], f"{bound} in atespace {CA21_OTHER_ATESPACE}"),
            ("ca21-unbound", ca21_caller_pod("ca21-unbound", imgs["cli"], CA21_UNBOUND_SA, CA21_AUDIENCE, create(ns)),
             [denied(unbound, ns)], f"{unbound} in atespace {ns}"),
            ("ca21-wrong-audience", ca21_caller_pod("ca21-wrong-audience", imgs["cli"], CA21_BOUND_SA, "not-" + CA21_AUDIENCE, create(ns)),
             ["code = Unauthenticated"], f"{bound} with audience not-{CA21_AUDIENCE}"),
        ])
        # The environment holds a worker of the pool until it is deleted.
        if codes["ca21-create"] == 0:
            failures += ca21_run_callers(kctl, [
                ("ca21-delete", ca21_caller_pod("ca21-delete", imgs["cli"], CA21_BOUND_SA, CA21_AUDIENCE,
                                                ca21_cli_args(ns, ["delete", env_id, "--atespace", ns])),
                 None, f"{bound} deletes {env_id} in atespace {ns}"),
            ])[0]
        if failures:
            # ate-env-api logs why it refused a token, e.g. a failed key fetch.
            api_logs = lib.run(*kctl, "-n", ns, "logs", "deploy/ate-env-api", "--tail=100", check=False).stdout
            raise RuntimeError("CA-21: OIDC callers under the policy:\n" + "\n".join(failures) + "\nate-env-api logs:\n" + api_logs)
        check_ca76_minted_capability(root, target, ns, tmpl, port, ca_pem)
    finally:
        lib.run(*kctl, "delete", "namespace", CA21_NS, "--ignore-not-found", "--wait=false", check=False)


# RS-30 to RS-32 (docs/plans/resumable-exec): a phase after the suites runs
# the resume tests of both SDKs, then, with RS32_ROUTE_TIMEOUT_ENV set, lowers
# the router's --route-timeout and runs the route-timeout tests.
RS_GO_TESTS = "^(TestE2EProcessSurvivesSuspend|TestE2ERunResumesAcrossSuspend)$"
RS32_GO_TEST = "^TestE2ERunResumesAcrossRouteTimeout$"
# The keyword of the Python resume tests in test_full_stack.py, which the
# suite of run_tests leaves to this phase.
RS_PY_TESTS = "resumes_across"
RS_PY_SUSPEND = "test_shell_resumes_across_suspend"
RS32_PY_TEST = "test_shell_resumes_across_route_timeout"
# RS-32 adds two router rollouts and about four minutes of commands, so it is
# opt-in for a local run: set this variable to 1 to run it. The Kind E2E job
# of .github/workflows/ci.yaml sets it.
RS32_ROUTE_TIMEOUT_ENV = "RS32_ROUTE_TIMEOUT"
RS32_ROUTE_TIMEOUT = "30s"
ROUTER_NS = "ate-system"
ROUTER = "atenet-router"


def router_args(deploy: dict) -> tuple[int, list[str]]:
    """Returns the index and the args of the ROUTER container of deploy."""
    for i, c in enumerate(deploy["spec"]["template"]["spec"]["containers"]):
        if c.get("name") == ROUTER:
            return i, list(c.get("args") or [])
    raise RuntimeError(f"RS-32: deploy/{ROUTER} has no container {ROUTER}")


def router_args_patch(deploy: dict, args: list[str]) -> list[dict]:
    """Returns a JSON patch that sets the args of the ROUTER container of
    deploy to args, if the container still has the args read from deploy."""
    i, current = router_args(deploy)
    path = f"/spec/template/spec/containers/{i}/args"
    return [{"op": "test", "path": path, "value": current}, {"op": "add", "path": path, "value": args}]


@contextlib.contextmanager
def router_route_timeout(target: KindTarget, timeout: str):
    """Runs the block with the router's --route-timeout at timeout, as the
    plan's manual run did, and restores the router's args after it. It waits
    for each rollout. A router that already sets --route-timeout fails it,
    since that is what a run killed inside the block leaves on
    REUSE_CLUSTER. On a failure it prints the router's logs before the
    restore replaces its pod."""
    kctl = ["kubectl", f"--context={target.context}", "-n", ROUTER_NS]

    def patch(args: list[str], strict: bool = True) -> list[str]:
        """Sets the args and returns the router pods from before the patch.
        Unless strict, a failed pod list returns none and the patch still runs."""
        deploy = json.loads(lib.run(*kctl, "get", "deploy", ROUTER, "-o", "json").stdout)
        labels = deploy.get("spec", {}).get("selector", {}).get("matchLabels") or {"app": ROUTER}
        selector = ",".join(f"{k}={v}" for k, v in sorted(labels.items()))
        old_pods = lib.run(*kctl, "get", "pods", "-l", selector, "-o", "jsonpath={.items[*].metadata.name}", check=strict).stdout.split()
        lib.run(*kctl, "patch", "deploy", ROUTER, "--type=json", "-p", json.dumps(router_args_patch(deploy, args)))
        return old_pods

    def rollout(old_pods: list[str]) -> None:
        lib.run(*kctl, "rollout", "status", f"deploy/{ROUTER}", "--timeout=300s", capture=False)
        if old_pods:
            # With -router-pool-size > 0, wait for draining router pods to exit
            # so pooled connections do not stay pinned to a terminating pod.
            lib.run(*kctl, "wait", "--for=delete", "--timeout=120s", *[f"pod/{p}" for p in old_pods], capture=False)

    original = router_args(json.loads(lib.run(*kctl, "get", "deploy", ROUTER, "-o", "json").stdout))[1]
    if any(a == "--route-timeout" or a.startswith("--route-timeout=") for a in original):
        raise RuntimeError(f"RS-32: deploy/{ROUTER} already sets --route-timeout ({original}); restore its args first")
    lib.step(f"RS-32: setting --route-timeout={timeout} on deploy/{ROUTER}...")
    old_pods = patch([*original, f"--route-timeout={timeout}"])
    try:
        rollout(old_pods)
        yield
    except BaseException:
        lib.step(f"RS-32: the logs of deploy/{ROUTER} after the failure:")
        lib.run(*kctl, "logs", f"deploy/{ROUTER}", "--all-containers", "--tail=100", check=False, capture=False)
        raise
    finally:
        lib.step(f"RS-32: restoring the args of deploy/{ROUTER}...")
        # After a failed rollout the original pods still run, and the restore
        # keeps them: wait for the deletion of the patched pods only.
        rollout([p for p in patch(original, strict=False) if p not in old_pods])


def check_rs_resumable_exec(
    root: Path, target: KindTarget, ns: str, tmpl: str, port: int, auth_token: str, ca_pem: str
) -> None:
    """RS-30 to RS-32: Run and shell() across a suspend and route timeouts.

    Under the same port-forward and TLS as run_tests, it runs the Go tests
    of RS-30 and RS-31 and the Python test of RS-31. With
    RS32_ROUTE_TIMEOUT_ENV=1 it then lowers the router's --route-timeout to
    RS32_ROUTE_TIMEOUT and runs the Go and Python tests of RS-32, and
    restores the router after them. The logs of ate-env-api, and of the
    router for an RS-32 failure, end the output of a failure.
    """
    lib.step("RS-30, RS-31: running the resume tests across a suspend...")
    endpoint = f"https://127.0.0.1:{port}"
    kctl = ["kubectl", f"--context={target.context}"]
    with tempfile.TemporaryDirectory() as ca_dir, lib.port_forward(target.context, ns, "svc/ate-env-api", port):
        ca_file = Path(ca_dir) / "ca.pem"
        ca_file.write_text(ca_pem)
        test_env = dict(
            os.environ,
            NAMESPACE=ns,
            ATE_ENV_API_TARGET=endpoint,
            ATE_ENV_GUEST_TARGET="",
            SUBSTRATE_ENV_TLS_CA_FILE=str(ca_file),
            SUBSTRATE_ENV_TLS_SERVER_NAME=api_server_name(ns),
            SUBSTRATE_ENV_AUTH_TOKEN=auth_token,
            ATE_ENV_TEMPLATE=tmpl,
            REPO_ROOT=str(root),
        )

        def go_test(run: str, env: dict[str, str]) -> None:
            lib.run("go", "-C", str(root), "test", "-v", "-race", "-count=1", "-timeout", "20m", "./clients/go", "-run", run, env=env, capture=False)

        def py_test(name: str, env: dict[str, str]) -> None:
            # A missing OpenTelemetry SDK skips the span tests and pytest
            # exits 0, so the phase requires that the test ran and passed.
            junit = Path(ca_dir) / f"{name}.xml"
            lib.run(*pytest_cmd(), str(root / "clients/python/tests/e2e/test_full_stack.py"), "-v", "-rs", "-k", name, f"--junitxml={junit}", env=env, capture=False)
            require_ran(junit, name)

        try:
            go_test(RS_GO_TESTS, test_env)
            py_test(RS_PY_SUSPEND, test_env)
            if os.environ.get(RS32_ROUTE_TIMEOUT_ENV) == "1":
                rs32_env = {**test_env, "ATE_ENV_ROUTE_TIMEOUT": RS32_ROUTE_TIMEOUT}
                with router_route_timeout(target, RS32_ROUTE_TIMEOUT):
                    go_test(RS32_GO_TEST, rs32_env)
                    py_test(RS32_PY_TEST, rs32_env)
            else:
                lib.step(f"RS-32: skipped; set {RS32_ROUTE_TIMEOUT_ENV}=1 to run it")
        except RuntimeError:
            lib.step("RS: the logs of ate-env-api after the failure:")
            lib.run(*kctl, "-n", ns, "logs", "deploy/ate-env-api", "--tail=200", check=False, capture=False)
            raise


# AT-33 and AT-34 (docs/plans/interactive-attach): run bin/ate-env <id> attach
# under pty.fork() so the CLI owns the PTY as its controlling terminal and
# TIOCSWINSZ on the master descriptor raises a real SIGWINCH.
AT_INITIAL_SIZE = (30, 100)
AT_RESIZED_SIZE = (40, 120)
# First attach wakes a newly created actor, matching the 180s E2E ready budget.
AT_START_TIMEOUT = 180.0
AT_STEP_TIMEOUT = 60.0
AT_RESUME_TIMEOUT = 180.0
AT_CLI_TIMEOUT = 30.0
AT_POLL_INTERVAL = 0.25
AT_RESUME_POLL_INTERVAL = 0.5
AT_STOP_GRACE = 10.0
AT_HANDSHAKE_TIMEOUT = 10.0
AT_POST_EXIT_DRAIN_TIMEOUT = 0.5
AT_DIAG_OUTPUT_BYTES = 4096
AT_MAX_OUTPUT_BYTES = 1 << 20
# AT-34 sets an unexported shell variable before the suspend and prints its
# value after the resume. A reconnect that starts a fresh shell prints an empty
# value, so the check fails when the original shell state is gone.
AT34_STATE_VALUE = b"KEPT"
AT34_BEFORE_CMD = b"at34_state=KEPT; printf 'AT34_BEFORE_%s\\n' \"$at34_state\"\n"
AT34_BEFORE_MARKER = b"AT34_BEFORE_" + AT34_STATE_VALUE
AT34_AFTER_CMD = b"printf 'AT34_AFTER_%s\\n' \"$at34_state\"\n"
AT34_AFTER_MARKER = b"AT34_AFTER_" + AT34_STATE_VALUE
# Optional leading CSI sequences cover readline bracketed-paste toggles such as
# ESC[?2004l right before a command's output line.
_AT_LINE_PREFIX = rb"(?:^|[\r\n])(?:\x1b\[[0-?]*[ -/]*[@-~])*"
_AT_STTY_SIZE_RE = re.compile(_AT_LINE_PREFIX + rb"(\d+) (\d+)\r?\n")
_AT34_BEFORE_RE = re.compile(_AT_LINE_PREFIX + re.escape(AT34_BEFORE_MARKER) + rb"\r?\n")
# Matches any value, so a lost variable fails with its own message instead of a timeout.
_AT34_AFTER_RE = re.compile(_AT_LINE_PREFIX + rb"AT34_AFTER_([A-Za-z0-9]*)\r?\n")
_AT_WAIT_SLICE = 0.05
_AT_CLEANUP_DRAIN_CHUNK = 65536


def _close_fd(fd: int | None) -> None:
    if fd is not None:
        try:
            os.close(fd)
        except OSError:
            pass


def _set_pty_size(fd: int, rows: int, cols: int) -> None:
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))


def _format_wait_status(status: int | None) -> str:
    if status is None:
        return "still running"
    if os.WIFEXITED(status):
        return f"exit code {os.WEXITSTATUS(status)}"
    if os.WIFSIGNALED(status):
        return f"signal {os.WTERMSIG(status)}"
    return f"raw wait status {status}"


def _poll_fd(fd: int, events: int, timeout: float) -> int:
    poller = select.poll()
    poller.register(fd, events)
    ready = poller.poll(max(0.0, timeout) * 1000.0)
    return ready[0][1] if ready else 0


def _read_pipe_all(fd: int, timeout: float, limit: int = 4096) -> bytes:
    """Reads fd until EOF within timeout seconds."""
    os.set_blocking(fd, False)
    deadline = time.monotonic() + timeout
    data = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(f"timed out reading PTY slave path after {timeout:g}s")
        if not _poll_fd(fd, select.POLLIN, remaining):
            continue
        try:
            chunk = os.read(fd, 256)
        except BlockingIOError:
            continue
        if not chunk:
            return bytes(data)
        data.extend(chunk)
        if len(data) > limit:
            raise RuntimeError(f"PTY slave path exceeded {limit} bytes")


def _exec_pty_child(argv: list[str], env: dict[str, str], info_r: int, info_w: int, go_r: int, go_w: int) -> None:
    """Child side of _open_pty_session. Always calls execve or os._exit."""
    try:
        os.close(info_r)
        os.close(go_w)
        view = memoryview(os.fsencode(os.ttyname(0)))
        while view:
            view = view[os.write(info_w, view):]
        os.close(info_w)
        go = os.read(go_r, 1)
        os.close(go_r)
        if go != b"1":
            os._exit(126)
        os.execve(argv[0], argv, env)
    except BaseException as exc:  # noqa: BLE001 - forked child must exit without unwinding into parent cleanup
        try:
            os.write(2, f"pty child setup/exec failed: {exc}\n".encode("utf-8", "replace"))
        finally:
            os._exit(127)


class _PTYSession:
    """Manages a child started under pty.fork() and its master and slave fds.

    Keeping a non-controlling slave fd open preserves the slave side until final
    termios is read after the child exits. Reads use non-blocking I/O with
    select.poll and waitpid(WNOHANG) so the open slave fd never blocks waiting
    for EIO.
    """

    def __init__(self, pid: int, master_fd: int) -> None:
        self.pid = pid
        self._master_fd: int | None = master_fd
        self._slave_fd: int | None = None
        self.initial_termios: list[Any] | None = None
        self.final_termios: list[Any] | None = None
        self.output = bytearray()
        self.status: int | None = None
        self._eof = False

    def poll(self) -> int | None:
        if self.status is None:
            waited, status = os.waitpid(self.pid, os.WNOHANG)
            if waited != 0:
                self.status = status
        return self.status

    def diagnostics(self) -> str:
        total = len(self.output)
        if total > AT_DIAG_OUTPUT_BYTES:
            omitted = total - AT_DIAG_OUTPUT_BYTES
            tail = bytes(self.output[-AT_DIAG_OUTPUT_BYTES:])
            prefix = f"... ({omitted} earlier bytes omitted) "
        else:
            tail = bytes(self.output)
            prefix = ""
        rendered = repr(tail.decode("utf-8", errors="replace"))
        return f"status: {_format_wait_status(self.status)}, output: {prefix}{rendered}"

    def drain(self, *, enforce_limit: bool = True) -> None:
        """Reads currently available bytes from the PTY master without blocking."""
        if self._master_fd is None or self._eof:
            return
        read_bytes = 0
        while True:
            try:
                chunk = os.read(self._master_fd, 4096)
            except BlockingIOError:
                return
            except OSError as exc:
                if exc.errno == errno.EIO:
                    self._eof = True
                    return
                raise
            if not chunk:
                self._eof = True
                return
            read_bytes += len(chunk)
            if len(self.output) + len(chunk) > AT_MAX_OUTPUT_BYTES:
                keep = max(0, AT_MAX_OUTPUT_BYTES - len(self.output))
                self.output.extend(chunk[:keep])
                if enforce_limit:
                    raise RuntimeError(
                        f"PTY output exceeded {AT_MAX_OUTPUT_BYTES} bytes ({self.diagnostics()})"
                    )
            else:
                self.output.extend(chunk)
            if not enforce_limit and read_bytes >= _AT_CLEANUP_DRAIN_CHUNK:
                return

    def _drain_after_exit(self, *, strict: bool) -> None:
        self.drain(enforce_limit=strict)
        # Wait briefly with the slave fd open so the kernel PTY flip buffer can
        # flush bytes written right before exit before closing triggers EIO.
        if self._master_fd is not None and not self._eof and _poll_fd(self._master_fd, select.POLLIN, _AT_WAIT_SLICE):
            self.drain(enforce_limit=strict)
        if self._slave_fd is not None:
            try:
                if self.final_termios is None:
                    try:
                        self.final_termios = termios.tcgetattr(self._slave_fd)
                    except termios.error as exc:
                        if strict:
                            raise RuntimeError(
                                f"reading final PTY termios failed: {exc} ({self.diagnostics()})"
                            ) from exc
            finally:
                fd, self._slave_fd = self._slave_fd, None
                _close_fd(fd)
        if self._master_fd is None or self._eof:
            return
        deadline = time.monotonic() + AT_POST_EXIT_DRAIN_TIMEOUT
        while not self._eof:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if _poll_fd(self._master_fd, select.POLLIN, remaining):
                self.drain(enforce_limit=strict)

    def _wait_slice(self, remaining: float) -> None:
        wait = min(_AT_WAIT_SLICE, remaining)
        if self._master_fd is not None and not self._eof:
            _poll_fd(self._master_fd, select.POLLIN, wait)
        else:
            time.sleep(wait)

    def require_alive(self, what: str) -> None:
        self.drain()
        if self.poll() is not None:
            self._drain_after_exit(strict=False)
            raise RuntimeError(f"{what} ({self.diagnostics()})")

    def sleep_alive(self, duration: float, *, what: str) -> None:
        deadline = time.monotonic() + duration
        while True:
            self.require_alive(f"{what}: attach exited early")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self._wait_slice(remaining)

    def _wait_for(self, pred: Callable[[], Any], *, timeout: float, what: str) -> Any:
        deadline = time.monotonic() + timeout
        while True:
            self.require_alive(f"{what}: attach exited early")
            if (found := pred()) is not None:
                return found
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"{what}: timed out after {timeout:g}s ({self.diagnostics()})")
            self._wait_slice(remaining)

    def wait_for_output(self, *, timeout: float, what: str) -> None:
        self._wait_for(lambda: True if self.output else None, timeout=timeout, what=what)

    def wait_for_line(self, pattern: re.Pattern[bytes], *, start: int, timeout: float, what: str) -> re.Match[bytes]:
        def find() -> re.Match[bytes] | None:
            # Search the full buffer so ^ matches only byte 0, and step back one
            # byte when start follows a line break so [\r\n] can anchor on it.
            pos = start - 1 if start > 0 and self.output[start - 1] in (10, 13) else start
            return pattern.search(self.output, pos)

        return self._wait_for(find, timeout=timeout, what=what)

    def resize(self, rows: int, cols: int) -> None:
        if self._master_fd is None:
            raise RuntimeError(f"PTY master is closed ({self.diagnostics()})")
        _set_pty_size(self._master_fd, rows, cols)

    def send(self, data: bytes, *, timeout: float, what: str) -> None:
        if self._master_fd is None:
            raise RuntimeError(f"{what}: PTY master is closed ({self.diagnostics()})")
        deadline = time.monotonic() + timeout
        view = memoryview(data)
        while view:
            self.require_alive(f"{what}: attach exited before input was sent")
            try:
                written = os.write(self._master_fd, view)
            except BlockingIOError:
                written = 0
            except OSError as exc:
                if exc.errno == errno.EIO:
                    self.poll()
                    self._drain_after_exit(strict=False)
                    raise RuntimeError(f"{what}: PTY write failed with EIO ({self.diagnostics()})") from exc
                raise
            if written > 0:
                view = view[written:]
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"{what}: timed out writing to PTY after {timeout:g}s ({self.diagnostics()})")
            events = select.POLLOUT | (0 if self._eof else select.POLLIN)
            _poll_fd(self._master_fd, events, min(_AT_WAIT_SLICE, remaining))

    def wait_exit(self, *, timeout: float, what: str) -> int:
        deadline = time.monotonic() + timeout
        while True:
            self.drain()
            if (status := self.poll()) is not None:
                self._drain_after_exit(strict=True)
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(
                    f"{what}: timed out waiting for attach to exit after {timeout:g}s ({self.diagnostics()})"
                )
            self._wait_slice(remaining)

    def _signal_group(self, sig: int) -> None:
        try:
            os.killpg(self.pid, sig)
        except ProcessLookupError:
            try:
                os.kill(self.pid, sig)
            except ProcessLookupError:
                pass

    def _stop_child(self) -> None:
        try:
            self._signal_group(signal.SIGTERM)
            deadline = time.monotonic() + AT_STOP_GRACE
            while self.poll() is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                wait = min(_AT_WAIT_SLICE, remaining)
                if self._master_fd is not None and not self._eof:
                    if _poll_fd(self._master_fd, select.POLLIN, wait):
                        try:
                            self.drain(enforce_limit=False)
                        except OSError:
                            self._eof = True
                else:
                    time.sleep(wait)
        finally:
            if self.poll() is None:
                self._signal_group(signal.SIGKILL)
                _, self.status = os.waitpid(self.pid, 0)

    def close(self) -> None:
        try:
            if self.poll() is None:
                self._stop_child()
        finally:
            slave_fd, self._slave_fd = self._slave_fd, None
            master_fd, self._master_fd = self._master_fd, None
            _close_fd(slave_fd)
            _close_fd(master_fd)


@contextlib.contextmanager
def _open_pty_session(argv: list[str], env: dict[str, str], rows: int, cols: int):
    """Starts argv under pty.fork() at (rows, cols) and yields a _PTYSession.

    The child sends its slave path and waits on a pipe before execve. The parent
    opens a non-controlling slave fd, sets TIOCSWINSZ, and saves initial termios
    before releasing the child, avoiding a race with ate-env reading the size or
    entering raw mode.
    """
    info_r = info_w = go_r = go_w = None
    session: _PTYSession | None = None
    try:
        info_r, info_w = os.pipe()
        go_r, go_w = os.pipe()
        pid, master_fd = pty.fork()
        if pid == 0:
            _exec_pty_child(argv, env, info_r, info_w, go_r, go_w)
        session = _PTYSession(pid, master_fd)
        os.set_inheritable(master_fd, False)
        os.set_blocking(master_fd, False)
        fd, info_w = info_w, None
        _close_fd(fd)
        fd, go_r = go_r, None
        _close_fd(fd)
        slave_path = _read_pipe_all(info_r, AT_HANDSHAKE_TIMEOUT)
        fd, info_r = info_r, None
        _close_fd(fd)
        if not slave_path:
            session.poll()
            session.drain(enforce_limit=False)
            raise RuntimeError(f"PTY child did not report a slave path ({session.diagnostics()})")
        session._slave_fd = os.open(slave_path, os.O_RDWR | os.O_NOCTTY)
        _set_pty_size(master_fd, rows, cols)
        try:
            session.initial_termios = termios.tcgetattr(session._slave_fd)
        except termios.error as exc:
            raise RuntimeError(f"reading initial PTY termios failed: {exc}") from exc
        try:
            os.write(go_w, b"1")
        except BrokenPipeError as exc:
            session.poll()
            session.drain(enforce_limit=False)
            raise RuntimeError(f"PTY child exited before exec ({session.diagnostics()})") from exc
        fd, go_w = go_w, None
        _close_fd(fd)
        yield session
    finally:
        for fd in (info_r, info_w, go_r, go_w):
            _close_fd(fd)
        if session is not None:
            session.close()


def _require_exit_code(session: _PTYSession, status: int, want: int, label: str) -> None:
    if not os.WIFEXITED(status) or os.WEXITSTATUS(status) != want:
        raise RuntimeError(
            f"{label}: attach ended with {_format_wait_status(status)}, want exit code {want} ({session.diagnostics()})"
        )


def _require_marker_once(session: _PTYSession, marker: bytes, label: str) -> None:
    count = session.output.count(marker)
    if count != 1:
        raise RuntimeError(
            f"{label}: marker {marker.decode()} appeared {count} times, want 1 ({session.diagnostics()})"
        )


def _check_at33_pty_session(attach_argv: list[str], cli_env: dict[str, str]) -> None:
    """AT-33: checks initial 30x100 size, SIGWINCH resize to 40x120, exit 7,
    and restored PTY termios."""
    init_rows, init_cols = AT_INITIAL_SIZE
    new_rows, new_cols = AT_RESIZED_SIZE
    want_init = f"{init_rows} {init_cols}"
    want_new = f"{new_rows} {new_cols}"
    lib.step(f"  AT-33: attach at {want_init}, resize to {want_new}, exit 7, check termios...")
    with _open_pty_session(attach_argv, cli_env, init_rows, init_cols) as session:
        # Wait for the shell prompt so ate-env has entered raw mode before input.
        session.wait_for_output(timeout=AT_START_TIMEOUT, what="AT-33: initial shell output")
        session.drain()
        mark = len(session.output)
        session.send(b"stty size\n", timeout=AT_STEP_TIMEOUT, what="AT-33: initial stty size")
        match = session.wait_for_line(
            _AT_STTY_SIZE_RE, start=mark, timeout=AT_STEP_TIMEOUT, what="AT-33: initial stty size"
        )
        got_init = f"{match.group(1).decode()} {match.group(2).decode()}"
        if got_init != want_init:
            raise RuntimeError(
                f"AT-33: initial stty size printed {got_init!r}, want {want_init!r} ({session.diagnostics()})"
            )

        session.resize(new_rows, new_cols)
        deadline = time.monotonic() + AT_STEP_TIMEOUT
        last_size = got_init

        def remaining_or_fail() -> float:
            rem = deadline - time.monotonic()
            if rem <= 0:
                raise RuntimeError(
                    f"AT-33: stty size stayed {last_size!r}, want {want_new!r} "
                    f"within {AT_STEP_TIMEOUT:g}s ({session.diagnostics()})"
                )
            return rem

        while True:
            remaining = remaining_or_fail()
            session.drain()
            mark = len(session.output)
            what = f"AT-33: stty size after resize to {want_new} within {AT_STEP_TIMEOUT:g}s (last {last_size!r})"
            session.send(b"stty size\n", timeout=remaining, what=what)
            match = session.wait_for_line(_AT_STTY_SIZE_RE, start=mark, timeout=remaining_or_fail(), what=what)
            last_size = f"{match.group(1).decode()} {match.group(2).decode()}"
            if last_size == want_new:
                break
            pause = min(AT_POLL_INTERVAL, max(0.0, deadline - time.monotonic()))
            if pause > 0:
                session.sleep_alive(pause, what=what)

        session.send(b"exit 7\n", timeout=AT_STEP_TIMEOUT, what="AT-33: exit 7")
        status = session.wait_exit(timeout=AT_STEP_TIMEOUT, what="AT-33: exit 7")
        _require_exit_code(session, status, 7, "AT-33")
        if session.final_termios != session.initial_termios:
            raise RuntimeError(
                f"AT-33: PTY termios changed: before={session.initial_termios!r}, "
                f"after={session.final_termios!r} ({session.diagnostics()})"
            )
    lib.step(f"  AT-33: passed (stty size {want_init} -> {want_new}, exit 7, termios restored)")


def _env_status(
    ate_env: Path, env_id: str, endpoint: str, ns: str, cli_env: dict[str, str], *, timeout: float
) -> tuple[str, str]:
    res = lib.run(
        str(ate_env), "get", env_id, "--json", "--api", endpoint, "--atespace", ns, env=cli_env, timeout=timeout
    )
    try:
        doc = json.loads(res.stdout)
        if not isinstance(doc, dict):
            raise TypeError(f"got {type(doc).__name__}, want object")
    except (json.JSONDecodeError, TypeError) as exc:
        raise RuntimeError(f"AT-34: ate-env get {env_id} --json is invalid JSON: {exc}: {res.stdout[:200]!r}") from exc
    return str(doc.get("status") or ""), str(doc.get("crash_reason") or "")


def _wait_for_attach_resume(
    session: _PTYSession, ate_env: Path, env_id: str, endpoint: str, ns: str, cli_env: dict[str, str]
) -> list[str]:
    """Waits until the environment returns to RUNNING after a durable suspend.

    GetEnvironment reads the control plane without waking the actor. Because
    ate-env suspend commits SUSPENDED before returning, RUNNING shows that
    Attach started a StreamProcessOutput reopen that woke the actor (RS-J).
    Within the 4-minute output window, that reopen follows a resumable output
    failure that already dropped the pre-suspend input stream (AT-38). RUNNING
    does not prove the reopened output stream has settled, so a second resumable
    failure during the next send can still drop that input stream.
    """
    deadline = time.monotonic() + AT_RESUME_TIMEOUT
    seen: list[str] = []

    def remaining_or_fail() -> float:
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise RuntimeError(
                f"AT-34: environment {env_id} did not return to ENVIRONMENT_STATUS_RUNNING "
                f"within {AT_RESUME_TIMEOUT:g}s after SuspendEnvironment (statuses {seen}, {session.diagnostics()})"
            )
        return rem

    while True:
        session.require_alive("AT-34: attach exited while waiting for resume after SuspendEnvironment")
        remaining = remaining_or_fail()
        try:
            status, crash_reason = _env_status(
                ate_env, env_id, endpoint, ns, cli_env, timeout=min(AT_CLI_TIMEOUT, remaining)
            )
        except RuntimeError as exc:
            session.poll()
            session.drain(enforce_limit=False)
            raise RuntimeError(f"{exc} (statuses {seen}, {session.diagnostics()})") from exc
        if not seen or seen[-1] != status:
            seen.append(status)
        session.require_alive("AT-34: attach exited while waiting for resume after SuspendEnvironment")
        if status == "ENVIRONMENT_STATUS_RUNNING":
            return seen
        if status in ("ENVIRONMENT_STATUS_CRASHED", "ENVIRONMENT_STATUS_DELETING"):
            detail = f" ({crash_reason})" if crash_reason else ""
            raise RuntimeError(
                f"AT-34: environment {env_id} became {status}{detail} after SuspendEnvironment "
                f"(statuses {seen}, {session.diagnostics()})"
            )
        session.sleep_alive(
            min(AT_RESUME_POLL_INTERVAL, remaining_or_fail()),
            what="AT-34: waiting for resume after SuspendEnvironment",
        )


def _check_at34_suspend_session(
    ate_env: Path, env_id: str, endpoint: str, ns: str, attach_argv: list[str], cli_env: dict[str, str]
) -> None:
    """AT-34: checks output before SuspendEnvironment, survival across suspend,
    single-copy output after resume of a shell variable set before the suspend,
    and exit 0."""
    rows, cols = AT_INITIAL_SIZE
    lib.step("  AT-34: attach across SuspendEnvironment, print once after resume, exit 0...")
    with _open_pty_session(attach_argv, cli_env, rows, cols) as session:
        session.wait_for_output(timeout=AT_START_TIMEOUT, what="AT-34: initial shell output")
        session.drain()
        before_mark = len(session.output)
        session.send(AT34_BEFORE_CMD, timeout=AT_STEP_TIMEOUT, what="AT-34: command before suspend")
        session.wait_for_line(
            _AT34_BEFORE_RE, start=before_mark, timeout=AT_STEP_TIMEOUT, what="AT-34: output before suspend"
        )
        session.require_alive("AT-34: attach exited before SuspendEnvironment")

        try:
            lib.run(
                str(ate_env), "suspend", env_id, "--api", endpoint, "--atespace", ns,
                env=cli_env, timeout=AT_RESUME_TIMEOUT,
            )
        except RuntimeError as exc:
            session.poll()
            session.drain(enforce_limit=False)
            raise RuntimeError(f"AT-34: {exc} ({session.diagnostics()})") from exc
        session.require_alive("AT-34: attach exited during SuspendEnvironment")
        seen = _wait_for_attach_resume(session, ate_env, env_id, endpoint, ns, cli_env)
        lib.step(f"  AT-34: statuses after suspend: {' -> '.join(seen)}")

        session.drain()
        after_mark = len(session.output)
        session.send(AT34_AFTER_CMD, timeout=AT_STEP_TIMEOUT, what="AT-34: command after suspend")
        after = session.wait_for_line(
            _AT34_AFTER_RE, start=after_mark, timeout=AT_STEP_TIMEOUT, what="AT-34: output after suspend"
        )
        if after.group(1) != AT34_STATE_VALUE:
            raise RuntimeError(
                f"AT-34: shell state lost across SuspendEnvironment: printed "
                f"AT34_AFTER_{after.group(1).decode()}, want {AT34_AFTER_MARKER.decode()}; "
                f"attach reached a new shell ({session.diagnostics()})"
            )
        _require_marker_once(session, AT34_AFTER_MARKER, "AT-34")

        session.send(b"exit 0\n", timeout=AT_STEP_TIMEOUT, what="AT-34: exit 0")
        status = session.wait_exit(timeout=AT_STEP_TIMEOUT, what="AT-34: exit 0")
        _require_exit_code(session, status, 0, "AT-34")
        _require_marker_once(session, AT34_BEFORE_MARKER, "AT-34")
        _require_marker_once(session, AT34_AFTER_MARKER, "AT-34")
    lib.step("  AT-34: passed (before and after markers printed once, shell state kept, exit 0)")


def check_at_attach(
    target: KindTarget, ate_env: Path, ns: str, tmpl: str, port: int, auth_token: str, ca_pem: str
) -> None:
    """AT-33 and AT-34: interactive attach over TLS under a real PTY.

    Creates one environment in ns, runs the AT-33 size/resize/exit/termios step
    and the AT-34 suspend/resume step with bin/ate-env <id> attach, and deletes
    the environment in finally. Prints ate-env-api logs on RuntimeError.
    """
    lib.step("AT-33, AT-34: running interactive attach checks under a PTY...")
    endpoint = f"https://127.0.0.1:{port}"
    kctl = ["kubectl", f"--context={target.context}"]
    env_id = f"at-attach-{os.urandom(3).hex()}"
    attach_argv = [str(ate_env), env_id, "attach", "--api", endpoint, "--atespace", ns]
    with tempfile.TemporaryDirectory() as ca_dir, lib.port_forward(target.context, ns, "svc/ate-env-api", port):
        ca_file = Path(ca_dir) / "ca.pem"
        ca_file.write_text(ca_pem)
        cli_env = dict(
            os.environ,
            SUBSTRATE_ENV_API=endpoint,
            SUBSTRATE_ENV_TLS_CA_FILE=str(ca_file),
            SUBSTRATE_ENV_TLS_SERVER_NAME=api_server_name(ns),
            SUBSTRATE_ENV_AUTH_TOKEN=auth_token,
        )
        # ate-env refuses both SUBSTRATE_ENV_AUTH_TOKEN and
        # SUBSTRATE_ENV_AUTH_TOKEN_FILE when neither flag is set.
        cli_env.pop("SUBSTRATE_ENV_AUTH_TOKEN_FILE", None)

        try:
            lib.run(
                str(ate_env), "create", env_id, "--api", endpoint, "--atespace", ns, "--template", tmpl,
                env=cli_env, timeout=AT_STEP_TIMEOUT,
            )
            passed = False
            try:
                _check_at33_pty_session(attach_argv, cli_env)
                _check_at34_suspend_session(ate_env, env_id, endpoint, ns, attach_argv, cli_env)
                passed = True
            finally:
                delete_err = ""
                try:
                    deleted = lib.run(
                        str(ate_env), "delete", env_id, "--api", endpoint, "--atespace", ns,
                        env=cli_env, check=False, timeout=AT_STEP_TIMEOUT,
                    )
                    if deleted.returncode != 0:
                        delete_err = f"exit {deleted.returncode}: {(deleted.stderr or '').strip()}"
                except (RuntimeError, OSError, UnicodeDecodeError) as exc:
                    delete_err = str(exc)
                if delete_err:
                    if passed:
                        raise RuntimeError(f"AT: deleting {env_id} failed ({delete_err})")
                    lib.step(f"WARNING: AT: deleting {env_id} failed ({delete_err})")
        except RuntimeError:
            lib.step("AT: the logs of ate-env-api after the failure:")
            try:
                lib.run(
                    *kctl, "-n", ns, "logs", "deploy/ate-env-api", "--tail=200",
                    check=False, capture=False, timeout=AT_CLI_TIMEOUT,
                )
            except (RuntimeError, OSError, UnicodeDecodeError) as exc:
                lib.step(f"WARNING: AT: reading ate-env-api logs failed: {exc}")
            raise


# TG-39 (docs/plans/ate-env-api/template-gc.md): opt-in check that two
# missing-digest CreateEnvironment calls (one deleted by the caller, one removed
# by the deadline sweep via time_to_live) leave no derived template, golden
# actor, golden tag, or template record after one shared wait of F (20m) plus
# up to one jittered sweep interval (5m30s). The scheduled workflow
# .github/workflows/template-gc-e2e.yaml sets TG39_TEMPLATE_GC=1.
TG39_TEMPLATE_GC_ENV = "TG39_TEMPLATE_GC"
TG39_GC_IDLE = "1h"
TG39_GC_FAILED_IDLE = "20m"
TG39_FAILED_IDLE_SECONDS = 20 * 60.0
# Matches envstore.TemplateSweepInterval (5m) + TemplateSweepJitter (30s).
TG39_MAX_SWEEP_INTERVAL_SECONDS = 5 * 60.0 + 30.0
# Practical single-sweep slack on Kind (equal to one templateGCDeleteTimeout in
# internal/apiservice/templatesweep.go; processBatch runs deletes sequentially,
# each capped at 60s) for normal RPC completion and one poll when a sweep
# starts near F + 5m30s. The heartbeat check still requires the sweep to start
# within F + 5m30s, and 60s stays well below a second sweep interval (4m30s).
TG39_SWEEP_GRACE_SECONDS = 60.0
# Covers minor host-to-container clock drift and RFC 3339 sub-second truncation
# on single-node Kind (narrower than template-gc.md's 30s multi-replica bound).
# Because observed_utc is recorded after each snapshot, a deletion in the last
# poll interval before F can land after the premature-delete cutoff.
TG39_CLOCK_SKEW_SECONDS = 5.0
# Matches envstore.TemplateEpochStaleAfter (3 * 5m).
TG39_EPOCH_STALE_SECONDS = 15 * 60.0
# Covers one worst-case create (60s) plus one snapshot (4 * 30s) so case (b)'s
# actor and deadline ConfigMap remain observable right after create, while the
# 30s deadline sweep (envstore.SweepInterval) still removes it well before F.
TG39_ENV_TTL_SECONDS = 180
TG39_TTL_WAIT_TIMEOUT = 420.0
TG39_GOLDEN_OBSERVE_TIMEOUT = 300.0
TG39_SETUP_TIMEOUT = 60.0
TG39_POLL_INTERVAL = 15.0
# Reduces kubectl-ate port-forward churn once both golden actors have failed,
# switching back to TG39_POLL_INTERVAL 30s before the earliest F boundary.
TG39_IDLE_POLL_INTERVAL = 60.0
TG39_IDLE_POLL_LEAD_SECONDS = 30.0
TG39_RETRY_INTERVAL = 5.0
TG39_PROGRESS_LOG_INTERVAL = 60.0
TG39_RPC_TIMEOUT = 60.0
TG39_CMD_TIMEOUT = 30.0
TG39_MAX_POLL_ERRORS = 5
TG39_EPOCH_CONFIGMAP = "ate-env-template-gc"
TG39_TEMPLATE_LABEL = "ate-env.dev/template-atespace"
TG39_ENV_LABEL = "ate-env.dev/atespace"
TG39_DEADLINE_LABEL = "ate-env.dev/deadline"
# Matches internal/apiservice/pullcheck.go (AE-44) for a missing digest,
# omitting NAME_UNKNOWN because build_images already pushed ate-env-guest.
_TG39_MISSING_DIGEST_RE = re.compile(r"MANIFEST_UNKNOWN|(?i:\b(?:status code:?|http)\s+404\b)")
_TG39_LOG_FLAGS = ("--all-pods", "--all-containers", "--ignore-errors", "--pod-running-timeout=5s")

# bin/ate-env create has no time_to_live flag, so both CreateEnvironment calls
# run through ate_env_rl.Client in a short-lived subprocess. The request rides
# on stdin and TLS/auth settings ride in the child environment, keeping e2e.py
# stdlib-only and keeping the bearer token out of argv.
#
# ALREADY_EXISTS exits with _TG39_CREATE_ALREADY_EXISTS_EXIT. CreateEnvironment
# returns it only when Substrate refused the actor create because the id is
# taken, or when it already deleted the actor it created (egress policy
# rollback), so no actor of this run is left and cleanup must not delete the
# id. Every other failure, including a timeout, may have left an actor.
_TG39_CREATE_ALREADY_EXISTS_EXIT = 3
_TG39_CREATE_ENV_PY = """\
import asyncio
import json
import sys

import grpc
from ate_env_rl import Client, RpcError


async def main() -> int:
    req = json.loads(sys.stdin.read())
    async with Client(req["endpoint"]) as client:
        try:
            env = await client.create(
                req["id"],
                atespace=req["atespace"],
                template_name=req["template"],
                template_atespace=req["atespace"],
                rootfs_image=req["rootfs_image"],
                time_to_live=req["time_to_live"],
            )
        except RpcError as exc:
            if exc.code != grpc.StatusCode.ALREADY_EXISTS:
                raise
            print(f"ALREADY_EXISTS: {exc}", file=sys.stderr)
            return 3
    print(json.dumps({"id": env.id, "atespace": env.atespace}))
    return 0


sys.exit(asyncio.run(main()))
"""


class _TG39PollError(RuntimeError):
    """Raised when reading one TG-39 cluster snapshot fails."""


@dataclass
class _TG39Snapshot:
    templates: dict[str, dict[str, Any]]
    actors: dict[str, dict[str, Any]]
    tags: dict[str, dict[str, Any]]
    configmaps: dict[str, dict[str, Any]]
    observed_utc: datetime
    started_utc: datetime | None = None


@dataclass
class _TG39Case:
    label: str
    env_id: str
    image: str
    template: str
    record_name: str
    env_record_name: str
    uid: str = ""
    create_time: datetime | None = None
    last_used: datetime | None = None
    effective_last_use: datetime | None = None
    create_started_utc: datetime | None = None
    create_finished_utc: datetime | None = None
    create_refused: bool = False
    created_mono: float = 0.0
    expire_time: datetime | None = None
    caller_deleted: bool = False
    env_gone_at: datetime | None = None
    golden_seen: bool = False
    golden_state: str = ""
    golden_crash: str = ""
    golden_error: str = ""
    cleared_at: datetime | None = None

    @property
    def failed_ready(self) -> bool:
        return self.golden_seen and self.golden_state == "ACTOR_STATE_CRASHED" and bool(self.golden_error)

    def eligible_at(self) -> datetime:
        assert self.effective_last_use is not None
        return self.effective_last_use + timedelta(seconds=TG39_FAILED_IDLE_SECONDS)

    def deadline_at(self) -> datetime:
        return self.eligible_at() + timedelta(seconds=TG39_MAX_SWEEP_INTERVAL_SECONDS + TG39_SWEEP_GRACE_SECONDS)


def _tg39_utc_now() -> datetime:
    return datetime.fromtimestamp(time.time(), tz=UTC)


def _tg39_fmt_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _tg39_parse_rfc3339(raw: Any, what: str) -> datetime:
    """Parses an RFC 3339 timestamp (including Go's RFC3339Nano) into UTC."""
    if not isinstance(raw, str) or not raw.strip():
        raise RuntimeError(f"TG-39: {what} is missing or empty ({raw!r})")
    try:
        dt = datetime.fromisoformat(raw.strip())
    except ValueError as exc:
        raise RuntimeError(f"TG-39: {what} is invalid RFC 3339 ({raw!r}): {exc}") from exc
    if dt.tzinfo is None:
        raise RuntimeError(f"TG-39: {what} lacks a timezone offset ({raw!r})")
    return dt.astimezone(UTC)


def _tg39_require_in_window(dt: datetime, low: datetime, high: datetime, what: str) -> None:
    skew = timedelta(seconds=TG39_CLOCK_SKEW_SECONDS)
    if dt < low - skew or dt > high + skew:
        raise RuntimeError(
            f"TG-39: {what} {_tg39_fmt_utc(dt)} is outside expected window "
            f"[{_tg39_fmt_utc(low - skew)}, {_tg39_fmt_utc(high + skew)}]"
        )


def _tg39_python_bin() -> str:
    """Returns the Python next to PYTEST_BIN when set, else sys.executable."""
    if raw := os.environ.get("PYTEST_BIN"):
        cand = Path(raw).expanduser()
        resolved = cand if cand.is_file() else Path(shutil.which(raw) or "")
        if resolved.is_file():
            for bin_dir in _candidate_bin_dirs(resolved):
                for name in ("python3", "python"):
                    py = bin_dir / name
                    if py.is_file() and os.access(py, os.X_OK):
                        return str(py)
    return sys.executable


def _tg39_make_case(label: str, prefix: str, run_id: str, registry: str, ns: str, tmpl: str) -> _TG39Case:
    """Builds a TG-39 case with a missing digest in the local ate-env-guest repo."""
    digest = f"{prefix}{run_id}{'0' * (64 - len(prefix) - len(run_id))}"
    derived = f"{tmpl}-{digest[:12]}"
    env_id = f"tg39-{prefix[:1]}-{run_id}"
    return _TG39Case(
        label=label,
        env_id=env_id,
        image=f"{registry}/ate-env-guest@sha256:{digest}",
        template=derived,
        record_name=f"ate-env-tmpl.{ns}.{derived}",
        env_record_name=f"ate-env.{ns}.{env_id}",
    )


def _tg39_parse_list(stdout: str, key: str, what: str, *, require_key: bool = False) -> dict[str, dict[str, Any]]:
    if not stdout.strip():
        raise _TG39PollError(f"{what} returned empty output")
    try:
        doc = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise _TG39PollError(f"{what} returned invalid JSON: {exc}: {stdout[:200]!r}") from exc
    if not isinstance(doc, dict):
        raise _TG39PollError(f"{what} returned {type(doc).__name__}, want JSON object")
    if key not in doc:
        # protojson emits {} for an empty list; reject unknown keys so a
        # renamed field never reads as an empty list.
        if require_key or doc:
            raise _TG39PollError(f"{what} JSON lacks {key!r} (keys={sorted(doc)})")
        return {}
    raw_items = [] if doc[key] is None else doc[key]
    if not isinstance(raw_items, list):
        raise _TG39PollError(f"{what} field {key!r} is {type(raw_items).__name__}, want list")
    by_name: dict[str, dict[str, Any]] = {}
    for item in raw_items:
        meta = item.get("metadata") if isinstance(item, dict) else None
        name = meta.get("name") if isinstance(meta, dict) else None
        if not isinstance(name, str) or not name:
            raise _TG39PollError(f"{what} contains an entry without metadata.name")
        by_name[name] = item
    return by_name


def _read_tg39_snapshot(target: KindTarget, ate_ctl: Path, ns: str) -> _TG39Snapshot:
    """Reads templates, actors, tags, and ConfigMaps without a long port-forward."""
    started_utc = _tg39_utc_now()
    ctl = [str(ate_ctl), f"--context={target.context}"]
    kctl = ["kubectl", f"--context={target.context}", "-n", ns]
    queries = (
        ("templates", [*ctl, "get", "actor-template", "-a", ns, "-o", "json"], "actorTemplates", False),
        ("actors", [*ctl, "get", "actor", "-a", ns, "-o", "json"], "actors", False),
        ("tags", [*ctl, "get", "tag", "-a", ns, "-o", "json"], "tags", False),
        ("configmaps", [*kctl, "get", "configmap", "-o", "json"], "items", True),
    )
    parsed: dict[str, dict[str, dict[str, Any]]] = {}
    for field_name, cmd, key, require_key in queries:
        what = f"TG-39 {field_name} list"
        try:
            res = lib.run(*cmd, capture=True, check=True, timeout=TG39_CMD_TIMEOUT)
        except (RuntimeError, OSError, UnicodeDecodeError) as exc:
            raise _TG39PollError(f"{what} failed: {exc}") from exc
        parsed[field_name] = _tg39_parse_list(res.stdout or "", key, what, require_key=require_key)
    return _TG39Snapshot(
        templates=parsed["templates"],
        actors=parsed["actors"],
        tags=parsed["tags"],
        configmaps=parsed["configmaps"],
        observed_utc=_tg39_utc_now(),
        started_utc=started_utc,
    )


def _tg39_parse_epoch(snap: _TG39Snapshot) -> tuple[datetime, datetime]:
    cm = snap.configmaps.get(TG39_EPOCH_CONFIGMAP)
    if cm is None:
        raise RuntimeError(f"TG-39: epoch ConfigMap {TG39_EPOCH_CONFIGMAP} is missing")
    data = cm.get("data") or {}
    enabled_since = _tg39_parse_rfc3339(data.get("enabled_since"), f"{TG39_EPOCH_CONFIGMAP}.data.enabled_since")
    heartbeat = _tg39_parse_rfc3339(data.get("heartbeat"), f"{TG39_EPOCH_CONFIGMAP}.data.heartbeat")
    latest = snap.observed_utc + timedelta(seconds=TG39_CLOCK_SKEW_SECONDS)
    for field_name, dt in (("enabled_since", enabled_since), ("heartbeat", heartbeat)):
        if dt > latest:
            raise RuntimeError(
                f"TG-39: {TG39_EPOCH_CONFIGMAP}.data.{field_name} {_tg39_fmt_utc(dt)} "
                f"is in the future (observed {_tg39_fmt_utc(snap.observed_utc)})"
            )
    return enabled_since, heartbeat


def _tg39_check_epoch(
    snap: _TG39Snapshot, expected_enabled_since: datetime, last_heartbeat: datetime | None
) -> datetime:
    enabled_since, heartbeat = _tg39_parse_epoch(snap)
    if enabled_since != expected_enabled_since:
        raise RuntimeError(
            f"TG-39: epoch {TG39_EPOCH_CONFIGMAP} enabled_since changed from "
            f"{_tg39_fmt_utc(expected_enabled_since)} to {_tg39_fmt_utc(enabled_since)}"
        )
    age = (snap.observed_utc - heartbeat).total_seconds()
    if age > TG39_EPOCH_STALE_SECONDS:
        raise RuntimeError(
            f"TG-39: epoch {TG39_EPOCH_CONFIGMAP} heartbeat {_tg39_fmt_utc(heartbeat)} "
            f"went stale ({age:.1f}s old, limit {TG39_EPOCH_STALE_SECONDS:g}s)"
        )
    if last_heartbeat is not None and heartbeat < last_heartbeat:
        raise RuntimeError(
            f"TG-39: epoch {TG39_EPOCH_CONFIGMAP} heartbeat moved backward from "
            f"{_tg39_fmt_utc(last_heartbeat)} to {_tg39_fmt_utc(heartbeat)}"
        )
    if last_heartbeat is not None and heartbeat > last_heartbeat:
        lib.step(
            f"  TG-39: sweep heartbeat updated to {_tg39_fmt_utc(heartbeat)} "
            f"(enabled_since={_tg39_fmt_utc(enabled_since)})"
        )
    return heartbeat


def _tg39_poll(
    target: KindTarget,
    ate_ctl: Path,
    ns: str,
    *,
    what: str,
    remaining_fn: Callable[[], float],
    check: Callable[[_TG39Snapshot], tuple[bool, str, float]],
    initial_snap: _TG39Snapshot | None = None,
    sleep_first: bool = False,
) -> _TG39Snapshot:
    """Polls snapshots until check returns done or remaining_fn() reaches zero.

    remaining_fn() is read again after a pending check, since check can
    extend it, so a poll after the deadline times out only when no budget is
    left.

    Allows up to TG39_MAX_POLL_ERRORS - 1 consecutive transient snapshot
    errors, including a short retry at the deadline so one transient error does
    not abort an otherwise complete wait.
    """
    if sleep_first and (remaining := remaining_fn()) > 0:
        time.sleep(min(TG39_POLL_INTERVAL, remaining))
    consecutive_errors = 0
    pending_snap = initial_snap
    while True:
        expired = remaining_fn() <= 0
        if pending_snap is not None:
            snap, pending_snap = pending_snap, None
        else:
            try:
                snap = _read_tg39_snapshot(target, ate_ctl, ns)
            except _TG39PollError as exc:
                consecutive_errors += 1
                if consecutive_errors >= TG39_MAX_POLL_ERRORS:
                    if expired:
                        raise RuntimeError(f"TG-39: timed out waiting for {what}; last poll error: {exc}") from exc
                    raise RuntimeError(
                        f"TG-39: {consecutive_errors} consecutive poll errors while waiting for {what}; "
                        f"last error: {exc}"
                    ) from exc
                lib.step(
                    f"WARNING: TG-39: transient poll error ({consecutive_errors}/{TG39_MAX_POLL_ERRORS}) "
                    f"during {what}: {exc}"
                )
                remaining = remaining_fn()
                time.sleep(min(TG39_POLL_INTERVAL, remaining) if remaining > 0 else TG39_RETRY_INTERVAL)
                continue
            consecutive_errors = 0
        done, reason, interval = check(snap)
        if done:
            return snap
        # check can extend the deadline (a case cleared, so a later case's
        # deadline applies): time out only when no budget is left after it.
        if expired and remaining_fn() <= 0:
            raise RuntimeError(f"TG-39: timed out waiting for {what}: {reason}")
        if (remaining := remaining_fn()) > 0:
            time.sleep(min(interval, remaining))


def _tg39_create_env(
    endpoint: str,
    ns: str,
    tmpl: str,
    case: _TG39Case,
    cli_env: dict[str, str],
    *,
    time_to_live: int | None,
) -> None:
    payload = json.dumps({
        "endpoint": endpoint,
        "id": case.env_id,
        "atespace": ns,
        "template": tmpl,
        "rootfs_image": case.image,
        "time_to_live": time_to_live,
    })
    case.create_started_utc = _tg39_utc_now()
    res = lib.run(
        _tg39_python_bin(), "-c", _TG39_CREATE_ENV_PY,
        input=payload, env=cli_env, capture=True, check=False, timeout=TG39_RPC_TIMEOUT,
    )
    case.create_finished_utc = _tg39_utc_now()
    case.created_mono = time.monotonic()
    stderr = (res.stderr or "").strip()
    if res.returncode == _TG39_CREATE_ALREADY_EXISTS_EXIT:
        case.create_refused = True
        raise RuntimeError(
            f"TG-39: CreateEnvironment for {case.env_id} was refused with ALREADY_EXISTS; "
            f"the actor with this id is not this run's, so cleanup leaves it: {stderr}"
        )
    if res.returncode != 0:
        raise RuntimeError(f"TG-39: CreateEnvironment for {case.env_id} failed (exit {res.returncode}): {stderr}")
    try:
        doc = json.loads(res.stdout)
        if not isinstance(doc, dict):
            raise TypeError(f"got {type(doc).__name__}, want object")
    except (json.JSONDecodeError, TypeError) as exc:
        raise RuntimeError(f"TG-39: CreateEnvironment for {case.env_id} printed invalid JSON: {exc}") from exc
    if doc.get("id") != case.env_id or doc.get("atespace") != ns:
        raise RuntimeError(f"TG-39: CreateEnvironment returned {doc!r}, want id={case.env_id!r} atespace={ns!r}")


def _tg39_verify_case_created(case: _TG39Case, snap: _TG39Snapshot, enabled_since: datetime) -> None:
    assert case.create_started_utc is not None and case.create_finished_utc is not None
    tmpl_doc = snap.templates.get(case.template)
    if tmpl_doc is None:
        raise RuntimeError(f"TG-39: {case.label} derived template {case.template} was not created")
    meta = tmpl_doc.get("metadata") or {}
    uid = meta.get("uid")
    if not isinstance(uid, str) or not uid:
        raise RuntimeError(f"TG-39: {case.label} derived template {case.template} has no uid")
    case.uid = uid
    case.create_time = _tg39_parse_rfc3339(meta.get("createTime"), f"template {case.template} metadata.createTime")
    _tg39_require_in_window(
        case.create_time, case.create_started_utc, case.create_finished_utc,
        f"template {case.template} metadata.createTime",
    )

    rec_doc = snap.configmaps.get(case.record_name)
    if rec_doc is None:
        raise RuntimeError(f"TG-39: {case.label} template record ConfigMap {case.record_name} is missing")
    data = rec_doc.get("data") or {}
    if data.get("uid") != uid:
        raise RuntimeError(
            f"TG-39: {case.label} template record {case.record_name} has uid {data.get('uid')!r}, want {uid!r}"
        )
    case.last_used = _tg39_parse_rfc3339(data.get("last_used"), f"{case.record_name}.data.last_used")
    _tg39_require_in_window(
        case.last_used, case.create_started_utc, case.create_finished_utc,
        f"{case.record_name}.data.last_used",
    )
    case.effective_last_use = max(case.last_used, enabled_since)
    lib.step(
        f"  TG-39: {case.label} ready: env={case.env_id} template={case.template} uid={case.uid} "
        f"create_time={_tg39_fmt_utc(case.create_time)} last_used={_tg39_fmt_utc(case.last_used)} "
        f"enabled_since={_tg39_fmt_utc(enabled_since)} "
        f"effective_last_use={_tg39_fmt_utc(case.effective_last_use)} "
        f"eligible_at={_tg39_fmt_utc(case.eligible_at())} deadline={_tg39_fmt_utc(case.deadline_at())}"
    )


def _tg39_observe_case(case: _TG39Case, snap: _TG39Snapshot, now_mono: float) -> None:
    """Tracks golden-actor failure and rejects drift, stuck bakes, or early GC."""
    assert case.effective_last_use is not None
    observed = snap.observed_utc
    observed_text = _tg39_fmt_utc(observed)

    golden_doc = snap.actors.get(case.uid)
    if golden_doc is not None:
        status = golden_doc.get("status") or {}
        state = str(status.get("state") or "")
        crash_msg = str((status.get("crash") or {}).get("message") or "")
        if not case.golden_seen or state != case.golden_state or crash_msg != case.golden_crash:
            case.golden_seen, case.golden_state, case.golden_crash = True, state, crash_msg
            crash_part = f" crash={crash_msg!r}" if crash_msg else ""
            lib.step(
                f"  TG-39: {case.label} golden actor {case.uid} observed at "
                f"{observed_text}: state={state or '(unset)'}{crash_part}"
            )

    tmpl_doc = snap.templates.get(case.template)
    if tmpl_doc is not None:
        uid = (tmpl_doc.get("metadata") or {}).get("uid")
        if uid != case.uid:
            raise RuntimeError(f"TG-39: {case.label} template {case.template} changed uid from {case.uid!r} to {uid!r}")
        golden_status = (tmpl_doc.get("status") or {}).get("goldenSnapshotStatus") or {}
        if golden_tag := (golden_status.get("goldenTag") or {}).get("name"):
            raise RuntimeError(
                f"TG-39: {case.label} missing-digest template {case.template} "
                f"built unexpected golden tag {golden_tag!r}"
            )
        err_msg = str(golden_status.get("errorMessage") or "")
        if err_msg and err_msg != case.golden_error:
            case.golden_error = err_msg
            lib.step(
                f"  TG-39: {case.label} template {case.template} entered failed mode at "
                f"{observed_text}: errorMessage={err_msg!r}"
            )
            if not (_TG39_MISSING_DIGEST_RE.search(err_msg) or _TG39_MISSING_DIGEST_RE.search(case.golden_crash)):
                raise RuntimeError(
                    f"TG-39: {case.label} template {case.template} failed without a missing-digest error "
                    f"(errorMessage={err_msg!r}, crash={case.golden_crash!r})"
                )

    rec_doc = snap.configmaps.get(case.record_name)
    rec_data = (rec_doc.get("data") or {}) if rec_doc is not None else {}
    if rec_doc is not None:
        if rec_data.get("uid") != case.uid:
            raise RuntimeError(
                f"TG-39: {case.label} template record {case.record_name} changed uid "
                f"from {case.uid!r} to {rec_data.get('uid')!r}"
            )
        if rec_data.get("gc") == "failed":
            raise RuntimeError(
                f"TG-39: {case.label} template record {case.record_name} marked gc=failed "
                f"(delete_failures={rec_data.get('delete_failures')!r})"
            )

    if observed < case.eligible_at() - timedelta(seconds=TG39_CLOCK_SKEW_SECONDS):
        age = (observed - case.effective_last_use).total_seconds()
        ctx = (
            f"at {observed_text} ({age:.1f}s after effective_last_use "
            f"{_tg39_fmt_utc(case.effective_last_use)}, before F={TG39_GC_FAILED_IDLE})"
        )
        if tmpl_doc is None:
            raise RuntimeError(f"TG-39: {case.label} template {case.template} deleted prematurely {ctx}")
        if delete_time := (tmpl_doc.get("metadata") or {}).get("deleteTime"):
            raise RuntimeError(
                f"TG-39: {case.label} template {case.template} got deleteTime={delete_time!r} prematurely {ctx}"
            )
        if rec_doc is None:
            raise RuntimeError(f"TG-39: {case.label} template record {case.record_name} deleted prematurely {ctx}")
        if rec_data.get("gc") == "deleting":
            raise RuntimeError(
                f"TG-39: {case.label} template record {case.record_name} marked gc=deleting prematurely {ctx}"
            )
        if case.golden_seen and golden_doc is None:
            raise RuntimeError(f"TG-39: {case.label} golden actor {case.uid} deleted prematurely {ctx}")

    if not case.failed_ready and now_mono - case.created_mono >= TG39_GOLDEN_OBSERVE_TIMEOUT:
        if not case.golden_seen:
            raise RuntimeError(
                f"TG-39: {case.label} golden actor {case.uid} was never observed "
                f"within {TG39_GOLDEN_OBSERVE_TIMEOUT:g}s of create"
            )
        raise RuntimeError(
            f"TG-39: {case.label} template {case.template} did not enter failed mode "
            f"within {TG39_GOLDEN_OBSERVE_TIMEOUT:g}s (golden_state={case.golden_state or '(unset)'}, "
            f"errorMessage={case.golden_error!r}, crash={case.golden_crash!r})"
        )


def _tg39_case_leftovers(case: _TG39Case, snap: _TG39Snapshot) -> list[str]:
    checks = (
        (case.template in snap.templates, f"template {case.template}"),
        (case.uid in snap.actors, f"golden actor {case.uid}"),
        (case.uid in snap.tags, f"golden tag {case.uid}"),
        (case.record_name in snap.configmaps, f"template record {case.record_name}"),
        (case.env_id in snap.actors, f"environment actor {case.env_id}"),
        (case.env_record_name in snap.configmaps, f"environment record {case.env_record_name}"),
    )
    return [desc for present, desc in checks if present]


def check_tg39_template_gc_ttl_no_delete(
    target: KindTarget,
    ate_ctl: Path,
    ns: str,
    case: _TG39Case,
    initial_snap: _TG39Snapshot,
    *,
    expected_enabled_since: datetime,
    other_cases: tuple[_TG39Case, ...] = (),
) -> _TG39Snapshot:
    """TG-39 case (b): verifies the TTL environment expires with no caller delete.

    Confirms case's environment actor and deadline ConfigMap exist with an
    expire_time matching TG39_ENV_TTL_SECONDS, then polls via kubectl-ate and
    kubectl until the deadline sweep removes the actor within
    TG39_TTL_WAIT_TIMEOUT. It never calls delete on the environment, and it
    observes case (and any other_cases) for golden failure and premature GC
    before the shared GC wait in check_tg39_template_gc.
    """
    if case.caller_deleted:
        raise RuntimeError(f"TG-39: {case.label} environment {case.env_id} must not be deleted by the caller")
    assert case.create_started_utc is not None and case.create_finished_utc is not None
    actor_doc = initial_snap.actors.get(case.env_id)
    if actor_doc is None:
        raise RuntimeError(f"TG-39: {case.label} environment actor {case.env_id} was missing after create")
    actor_uid = (actor_doc.get("metadata") or {}).get("uid")
    if not isinstance(actor_uid, str) or not actor_uid:
        raise RuntimeError(f"TG-39: {case.label} environment actor {case.env_id} has no uid")
    env_cm = initial_snap.configmaps.get(case.env_record_name)
    if env_cm is None:
        raise RuntimeError(f"TG-39: {case.label} deadline ConfigMap {case.env_record_name} is missing after create")
    env_data = env_cm.get("data") or {}
    if env_data.get("uid") != actor_uid:
        raise RuntimeError(
            f"TG-39: {case.label} deadline ConfigMap {case.env_record_name} has uid "
            f"{env_data.get('uid')!r}, want {actor_uid!r}"
        )
    case.expire_time = _tg39_parse_rfc3339(env_data.get("expire_time"), f"{case.env_record_name}.data.expire_time")
    ttl = timedelta(seconds=TG39_ENV_TTL_SECONDS)
    _tg39_require_in_window(
        case.expire_time, case.create_started_utc + ttl, case.create_finished_utc + ttl,
        f"{case.env_record_name}.data.expire_time",
    )
    last_heartbeat = _tg39_check_epoch(initial_snap, expected_enabled_since, None)
    now_mono = time.monotonic()
    for watched in (case, *other_cases):
        _tg39_observe_case(watched, initial_snap, now_mono)
    lib.step(
        f"  TG-39: {case.label} waiting for deadline sweep to remove {case.env_id} "
        f"(actor_uid={actor_uid}, expire_time={_tg39_fmt_utc(case.expire_time)}, no caller delete)..."
    )

    deadline_mono = case.created_mono + TG39_TTL_WAIT_TIMEOUT

    def check_expired(snap: _TG39Snapshot) -> tuple[bool, str, float]:
        nonlocal last_heartbeat
        last_heartbeat = _tg39_check_epoch(snap, expected_enabled_since, last_heartbeat)
        cur_mono = time.monotonic()
        for watched in (case, *other_cases):
            _tg39_observe_case(watched, snap, cur_mono)
        cur_actor = snap.actors.get(case.env_id)
        if cur_actor is None:
            assert case.expire_time is not None
            if snap.observed_utc < case.expire_time - timedelta(seconds=TG39_CLOCK_SKEW_SECONDS):
                raise RuntimeError(
                    f"TG-39: {case.label} environment {case.env_id} disappeared at "
                    f"{_tg39_fmt_utc(snap.observed_utc)}, before expire_time {_tg39_fmt_utc(case.expire_time)}"
                )
            case.env_gone_at = snap.observed_utc
            lib.step(
                f"  TG-39: {case.label} environment {case.env_id} removed by deadline sweep at "
                f"{_tg39_fmt_utc(snap.observed_utc)} (expire_time={_tg39_fmt_utc(case.expire_time)})"
            )
            return True, "", TG39_POLL_INTERVAL
        cur_cm = snap.configmaps.get(case.env_record_name) or {}
        labels = (cur_cm.get("metadata") or {}).get("labels") or {}
        if labels.get(TG39_DEADLINE_LABEL) == "failed":
            raise RuntimeError(
                f"TG-39: {case.label} deadline sweep gave up on {case.env_id} ({TG39_DEADLINE_LABEL}=failed)"
            )
        state = str((cur_actor.get("status") or {}).get("state") or "(unset)")
        return False, f"environment actor {case.env_id} still exists (state={state})", TG39_POLL_INTERVAL

    return _tg39_poll(
        target, ate_ctl, ns,
        what=f"deadline sweep to remove {case.env_id}",
        remaining_fn=lambda: deadline_mono - time.monotonic(),
        check=check_expired,
        sleep_first=True,
    )


def _tg39_wait_for_shared_gc(
    target: KindTarget,
    ate_ctl: Path,
    ns: str,
    cases: tuple[_TG39Case, ...],
    initial_snap: _TG39Snapshot,
    *,
    expected_enabled_since: datetime,
    initial_heartbeat: datetime,
) -> _TG39Snapshot:
    """Runs one shared wait until every TG-39 case has no leftovers."""
    last_heartbeat = _tg39_check_epoch(initial_snap, expected_enabled_since, None)
    last_progress_mono = time.monotonic()

    def remaining_seconds() -> float:
        next_deadline = min(c.deadline_at() for c in cases if c.cleared_at is None)
        return (next_deadline - _tg39_utc_now()).total_seconds()

    def check_gc(snap: _TG39Snapshot) -> tuple[bool, str, float]:
        nonlocal last_heartbeat, last_progress_mono
        last_heartbeat = _tg39_check_epoch(snap, expected_enabled_since, last_heartbeat)
        now_mono = time.monotonic()
        poll_started = snap.started_utc or snap.observed_utc
        pending: list[tuple[_TG39Case, list[str]]] = []
        overdue: list[str] = []
        for case in cases:
            _tg39_observe_case(case, snap, now_mono)
            leftovers = _tg39_case_leftovers(case, snap)
            if not leftovers:
                if case.cleared_at is None:
                    assert case.effective_last_use is not None
                    # TouchEpoch runs before ListAllActorTemplates in SweepTemplates.
                    min_hb = case.eligible_at() - timedelta(seconds=TG39_SWEEP_GRACE_SECONDS)
                    max_hb = case.eligible_at() + timedelta(
                        seconds=TG39_MAX_SWEEP_INTERVAL_SECONDS + TG39_CLOCK_SKEW_SECONDS
                    )
                    if last_heartbeat <= initial_heartbeat or last_heartbeat < min_hb or last_heartbeat > max_hb:
                        raise RuntimeError(
                            f"TG-39: {case.label} cleared with sweep heartbeat {_tg39_fmt_utc(last_heartbeat)} "
                            f"outside expected sweep window (initial={_tg39_fmt_utc(initial_heartbeat)}, "
                            f"window=[{_tg39_fmt_utc(min_hb)}, {_tg39_fmt_utc(max_hb)}])"
                        )
                    case.cleared_at = snap.observed_utc
                    elapsed = (snap.observed_utc - case.effective_last_use).total_seconds()
                    past_f = elapsed - TG39_FAILED_IDLE_SECONDS
                    lib.step(
                        f"  TG-39: {case.label} cleared at {_tg39_fmt_utc(snap.observed_utc)} "
                        f"(elapsed={elapsed:.1f}s, past_F={past_f:.1f}s, "
                        f"heartbeat={_tg39_fmt_utc(last_heartbeat)}, golden_state={case.golden_state})"
                    )
                continue
            case.cleared_at = None
            pending.append((case, leftovers))
            if poll_started >= case.deadline_at():
                overdue.append(f"{case.label} (deadline={_tg39_fmt_utc(case.deadline_at())}, leftovers={leftovers})")

        if not pending:
            return True, "", TG39_POLL_INTERVAL
        if overdue:
            raise RuntimeError(
                f"TG-39: timed out waiting for template GC cleanup at "
                f"{_tg39_fmt_utc(snap.observed_utc)}: " + "; ".join(overdue)
            )
        if now_mono - last_progress_mono >= TG39_PROGRESS_LOG_INTERVAL:
            last_progress_mono = now_mono
            parts = []
            for case, leftovers in pending:
                assert case.effective_last_use is not None
                age = (snap.observed_utc - case.effective_last_use).total_seconds()
                parts.append(
                    f"{case.label}: age={age:.0f}s failed={case.failed_ready} "
                    f"golden={case.golden_state or 'waiting'} left={len(leftovers)}"
                )
            lib.step(f"  TG-39: waiting at {_tg39_fmt_utc(snap.observed_utc)} ({', '.join(parts)})")

        interval = TG39_POLL_INTERVAL
        if all(c.failed_ready for c, _ in pending):
            lead = min(c.eligible_at() for c, _ in pending) - timedelta(seconds=TG39_IDLE_POLL_LEAD_SECONDS)
            until_lead = (lead - _tg39_utc_now()).total_seconds()
            if until_lead > TG39_POLL_INTERVAL:
                interval = min(TG39_IDLE_POLL_INTERVAL, until_lead)
        summary = "; ".join(f"{c.label}: {lo}" for c, lo in pending)
        return False, summary, interval

    return _tg39_poll(
        target, ate_ctl, ns,
        what="template GC cleanup",
        remaining_fn=remaining_seconds,
        check=check_gc,
        initial_snap=initial_snap,
    )


def _tg39_verify_sweep_logs(
    target: KindTarget, ns: str, cases: tuple[_TG39Case, ...], since_utc: datetime
) -> None:
    """Confirms ate-env-api logged the template GC deletion of each case."""
    since = (since_utc - timedelta(seconds=TG39_CLOCK_SKEW_SECONDS)).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    base_cmd = [
        "kubectl", f"--context={target.context}", "-n", ns,
        "logs", "deploy/ate-env-api", *_TG39_LOG_FLAGS, f"--since-time={since}",
    ]
    last_err = ""
    log_text = ""
    for attempt in range(1, TG39_MAX_POLL_ERRORS + 1):
        try:
            res = lib.run(*base_cmd, capture=True, check=True, timeout=TG39_CMD_TIMEOUT)
            log_text = res.stdout or ""
            break
        except (RuntimeError, OSError, UnicodeDecodeError) as exc:
            last_err = str(exc)
            if attempt == TG39_MAX_POLL_ERRORS:
                raise RuntimeError(f"TG-39: reading ate-env-api logs failed after {attempt} tries: {last_err}") from exc
            time.sleep(TG39_RETRY_INTERVAL)

    def missing_cases(lines: list[str]) -> list[str]:
        return [
            c.template for c in cases
            if not any(
                "template GC: deleted derived template" in line
                and f"template={c.template}" in line
                and f"uid={c.uid}" in line
                and "reason=failed" in line
                for line in lines
            )
        ]

    lines = log_text.splitlines()
    if missing_cases(lines):
        # Also inspect previous logs in case ate-env-api restarted after deleting.
        try:
            prev = lib.run(*base_cmd, "--previous", capture=True, check=False, timeout=TG39_CMD_TIMEOUT)
            if prev.returncode == 0 and prev.stdout:
                lines.extend(prev.stdout.splitlines())
        except (RuntimeError, OSError, UnicodeDecodeError) as exc:
            lib.step(f"WARNING: TG-39: reading previous ate-env-api logs failed: {exc}")

    for line in lines:
        if "template GC" in line or "deadline sweep" in line:
            lib.step(f"  TG-39 api log: {line}")
    if missing := missing_cases(lines):
        raise RuntimeError(
            f"TG-39: ate-env-api logs lack 'template GC: deleted derived template' (reason=failed) for {missing}"
        )


def _dump_tg39_diagnostics(target: KindTarget, ate_ctl: Path, ns: str) -> None:
    """Prints time-bounded cluster state and ate-env-api logs after a TG-39 failure."""
    ctl = [str(ate_ctl), f"--context={target.context}"]
    kctl = ["kubectl", f"--context={target.context}", "-n", ns]
    log_cmd = [*kctl, "logs", "deploy/ate-env-api", *_TG39_LOG_FLAGS, "--tail=300"]
    commands = (
        ("pods", [*kctl, "get", "pods", "-o", "wide"]),
        ("actor-templates", [*ctl, "get", "actor-template", "-a", ns, "-o", "json"]),
        ("actors", [*ctl, "get", "actor", "-a", ns, "-o", "json"]),
        ("tags", [*ctl, "get", "tag", "-a", ns, "-o", "json"]),
        ("epoch ConfigMap", [*kctl, "get", "configmap", TG39_EPOCH_CONFIGMAP, "--ignore-not-found", "-o", "json"]),
        ("template record ConfigMaps", [*kctl, "get", "configmap", "-l", TG39_TEMPLATE_LABEL, "-o", "json"]),
        ("environment ConfigMaps", [*kctl, "get", "configmap", "-l", TG39_ENV_LABEL, "-o", "json"]),
        ("ate-env-api logs", log_cmd),
        ("ate-env-api previous logs", [*log_cmd, "--previous"]),
    )
    lib.step("TG-39: diagnostics after failure:")
    for label, cmd in commands:
        lib.step(f"  TG-39 diag: {label}")
        try:
            lib.run(*cmd, check=False, capture=False, timeout=TG39_CMD_TIMEOUT)
        except (RuntimeError, OSError, UnicodeDecodeError) as exc:
            lib.step(f"WARNING: TG-39: reading {label} failed: {exc}")


def _cleanup_tg39_leftovers(target: KindTarget, ate_ctl: Path, ns: str, created_cases: list[_TG39Case]) -> None:
    """Best-effort removal of leftover environment actors after a TG-39 failure.

    Skips a case whose create was refused with ALREADY_EXISTS: the actor with
    its id is not this run's. A timed-out or otherwise failed create may have
    created the actor, so it is deleted.
    """
    ctl = [str(ate_ctl), f"--context={target.context}"]
    for case in created_cases:
        if case.env_gone_at is not None or case.create_refused:
            continue
        try:
            res = lib.run(*ctl, "delete", "actor", "-a", ns, case.env_id, check=False, capture=True, timeout=TG39_CMD_TIMEOUT)
            if res.returncode != 0:
                stderr = (res.stderr or "").strip()
                if "notfound" not in stderr.lower() and "not found" not in stderr.lower():
                    lib.step(f"WARNING: TG-39: cleanup delete of {case.env_id} failed (exit {res.returncode}): {stderr}")
        except (RuntimeError, OSError, UnicodeDecodeError) as exc:
            lib.step(f"WARNING: TG-39: cleanup delete of {case.env_id} failed: {exc}")


def check_tg39_template_gc(
    root: Path,
    target: KindTarget,
    ate_ctl: Path,
    ate_env: Path,
    ns: str,
    tmpl: str,
    port: int,
    auth_token: str,
    ca_pem: str,
) -> None:
    """TG-39: missing-digest derived templates and golden actors are collected.

    Runs case (a) (caller-deleted environment) and case (b) (time_to_live
    environment with no caller delete, verified by
    check_tg39_template_gc_ttl_no_delete) together against distinct missing
    digests in the local registry. Opens a short-lived port-forward only for the
    initial create and delete RPCs, then polls via kubectl-ate and kubectl over
    one shared wait of F (20m) plus up to one jittered sweep interval (5m30s)
    and TG39_SWEEP_GRACE_SECONDS (60s), each case to its own deadline.

    Fails before any create when a case's template, environment actor, or
    environment record already exists. After a failure, cleanup deletes the
    environment of each case this run may have created, but not one whose
    create was refused with ALREADY_EXISTS.
    """
    lib.step(
        f"TG-39: checking derived-template GC (idle={TG39_GC_IDLE}, "
        f"failed_idle={TG39_GC_FAILED_IDLE}, ttl={TG39_ENV_TTL_SECONDS}s)..."
    )
    run_id = os.urandom(4).hex()
    del_case = _tg39_make_case("caller-delete", "a390", run_id, target.registry, ns, tmpl)
    ttl_case = _tg39_make_case("ttl-no-delete", "b390", run_id, target.registry, ns, tmpl)
    cases = (del_case, ttl_case)
    created_cases: list[_TG39Case] = []
    passed = False
    started_mono = time.monotonic()
    started_utc = _tg39_utc_now()

    try:
        max_initial_age = TG39_MAX_SWEEP_INTERVAL_SECONDS + TG39_SWEEP_GRACE_SECONDS

        def check_fresh_epoch(snap: _TG39Snapshot) -> tuple[bool, str, float]:
            if TG39_EPOCH_CONFIGMAP not in snap.configmaps:
                return False, f"epoch ConfigMap {TG39_EPOCH_CONFIGMAP} does not exist yet", TG39_POLL_INTERVAL
            _, hb = _tg39_parse_epoch(snap)
            age = (snap.observed_utc - hb).total_seconds()
            if age > max_initial_age:
                return False, f"epoch heartbeat {_tg39_fmt_utc(hb)} is stale ({age:.1f}s old)", TG39_POLL_INTERVAL
            return True, "", TG39_POLL_INTERVAL

        epoch_deadline = time.monotonic() + TG39_SETUP_TIMEOUT
        pre_snap = _tg39_poll(
            target, ate_ctl, ns,
            what=f"fresh epoch ConfigMap {TG39_EPOCH_CONFIGMAP}",
            remaining_fn=lambda: epoch_deadline - time.monotonic(),
            check=check_fresh_epoch,
        )
        enabled_since, initial_heartbeat = _tg39_parse_epoch(pre_snap)
        lib.step(
            f"  TG-39: epoch {TG39_EPOCH_CONFIGMAP} ready: "
            f"enabled_since={_tg39_fmt_utc(enabled_since)} heartbeat={_tg39_fmt_utc(initial_heartbeat)}"
        )
        # A collision fails before any create, so cleanup never deletes an
        # actor that is not this run's.
        for case in cases:
            if case.template in pre_snap.templates:
                raise RuntimeError(f"TG-39: derived template {case.template} already exists before create")
            if case.env_id in pre_snap.actors:
                raise RuntimeError(f"TG-39: environment actor {case.env_id} already exists before create")
            if case.env_record_name in pre_snap.configmaps:
                raise RuntimeError(
                    f"TG-39: environment record ConfigMap {case.env_record_name} already exists before create"
                )

        endpoint = f"https://127.0.0.1:{port}"
        with tempfile.TemporaryDirectory() as ca_dir, lib.port_forward(target.context, ns, "svc/ate-env-api", port):
            ca_file = Path(ca_dir) / "ca.pem"
            ca_file.write_text(ca_pem)
            cli_env = dict(
                os.environ,
                SUBSTRATE_ENV_API=endpoint,
                SUBSTRATE_ENV_TLS_CA_FILE=str(ca_file),
                SUBSTRATE_ENV_TLS_SERVER_NAME=api_server_name(ns),
                SUBSTRATE_ENV_AUTH_TOKEN=auth_token,
                REPO_ROOT=str(root),
            )
            # Both ate-env and ate_env_rl.Client refuse having both
            # SUBSTRATE_ENV_AUTH_TOKEN and SUBSTRATE_ENV_AUTH_TOKEN_FILE set.
            cli_env.pop("SUBSTRATE_ENV_AUTH_TOKEN_FILE", None)

            lib.step(f"  TG-39: creating {del_case.label} {del_case.env_id} ({del_case.image})...")
            created_cases.append(del_case)
            _tg39_create_env(endpoint, ns, tmpl, del_case, cli_env, time_to_live=None)
            lib.step(f"  TG-39: deleting {del_case.label} {del_case.env_id} (caller delete)...")
            lib.run(
                str(ate_env), "delete", del_case.env_id, "--api", endpoint, "--atespace", ns,
                env=cli_env, timeout=TG39_RPC_TIMEOUT,
            )
            del_case.caller_deleted = True

            lib.step(
                f"  TG-39: creating {ttl_case.label} {ttl_case.env_id} "
                f"({ttl_case.image}, time_to_live={TG39_ENV_TTL_SECONDS}s)..."
            )
            created_cases.append(ttl_case)
            _tg39_create_env(endpoint, ns, tmpl, ttl_case, cli_env, time_to_live=TG39_ENV_TTL_SECONDS)

        init_deadline = time.monotonic() + TG39_SETUP_TIMEOUT
        initial_snap = _tg39_poll(
            target, ate_ctl, ns,
            what="initial post-create snapshot",
            remaining_fn=lambda: init_deadline - time.monotonic(),
            check=lambda _snap: (True, "", TG39_POLL_INTERVAL),
        )
        _tg39_check_epoch(initial_snap, enabled_since, initial_heartbeat)
        for case in cases:
            _tg39_verify_case_created(case, initial_snap, enabled_since)
        if del_case.uid == ttl_case.uid:
            raise RuntimeError(f"TG-39: both derived templates share uid {del_case.uid!r}")
        if del_case.env_id in initial_snap.actors:
            raise RuntimeError(
                f"TG-39: {del_case.label} environment actor {del_case.env_id} still exists after caller delete"
            )
        del_case.env_gone_at = initial_snap.observed_utc

        after_ttl_snap = check_tg39_template_gc_ttl_no_delete(
            target, ate_ctl, ns, ttl_case, initial_snap,
            expected_enabled_since=enabled_since,
            other_cases=(del_case,),
        )
        final_snap = _tg39_wait_for_shared_gc(
            target, ate_ctl, ns, cases, after_ttl_snap,
            expected_enabled_since=enabled_since,
            initial_heartbeat=initial_heartbeat,
        )
        if tmpl not in final_snap.templates:
            raise RuntimeError(f"TG-39: base template {tmpl} is missing after template GC")

        _tg39_verify_sweep_logs(target, ns, cases, started_utc)
        total = time.monotonic() - started_mono
        lib.step(f"  TG-39: passed in {total:.1f}s (both cases collected in failed mode)")
        passed = True
    except (RuntimeError, TimeoutError, OSError, UnicodeDecodeError):
        _dump_tg39_diagnostics(target, ate_ctl, ns)
        raise
    finally:
        if not passed:
            _cleanup_tg39_leftovers(target, ate_ctl, ns, created_cases)


def require_ran(junit: Path, name: str) -> None:
    """Fails unless the JUnit report of a pytest run has at least one test
    and no skipped one."""
    suites = ET.parse(junit).getroot()
    tests = skipped = 0
    for suite in suites.iter("testsuite"):
        tests += int(suite.get("tests", 0))
        skipped += int(suite.get("skipped", 0))
    if tests == 0 or skipped:
        raise RuntimeError(f"pytest -k {name} ran {tests} tests and skipped {skipped}; want each to run")


def pick_port() -> int:
    if raw := os.environ.get("LOCAL_PORT"):
        port = int(raw)
        if lib.port_open("127.0.0.1", port):
            raise RuntimeError(
                f"LOCAL_PORT={port} is already in use on 127.0.0.1. "
                "Stop the existing listener or unset LOCAL_PORT to let e2e.py pick a free port."
            )
        return port
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _candidate_bin_dirs(binary: Path) -> list[Path]:
    return list(dict.fromkeys((binary.absolute().parent, binary.resolve().parent)))


def resolve_harbor_runner(root: Path) -> tuple[list[str], str]:
    if hb_pytest := os.environ.get("HARBOR_PYTEST_BIN"):
        cand = Path(hb_pytest).expanduser()
        resolved = cand if cand.is_file() else Path(shutil.which(hb_pytest) or "")
        if not resolved.is_file():
            raise RuntimeError(f"HARBOR_PYTEST_BIN={hb_pytest} was not found")
        candidate_dirs = _candidate_bin_dirs(resolved)
        for parent_dir in candidate_dirs:
            if (parent_dir / "harbor").is_file():
                return [str(resolved.absolute())], str(parent_dir)
        searched = ", ".join(str(d) for d in candidate_dirs)
        raise RuntimeError(f"harbor binary not found alongside HARBOR_PYTEST_BIN in {searched}")
    if shutil.which("nix"):
        out_paths = (
            lib.run(
                "nix", "build", "--no-link", "--print-out-paths", ".#python-env-harbor",
                cwd=str(root),
            ).stdout.strip().splitlines()
        )
        harbor_env = Path(out_paths[-1])
        return [str(harbor_env / "bin/pytest")], str(harbor_env / "bin")
    if harbor_bin := shutil.which("harbor"):
        candidate_dirs = _candidate_bin_dirs(Path(harbor_bin))
        for harbor_dir in candidate_dirs:
            if (harbor_dir / "pytest").is_file():
                return [str(harbor_dir / "pytest")], str(harbor_dir)
        for harbor_dir in candidate_dirs:
            if (harbor_dir / "python").is_file():
                return [str(harbor_dir / "python"), "-m", "pytest"], str(harbor_dir)
        searched = ", ".join(str(d) for d in candidate_dirs)
        raise RuntimeError(f"Neither pytest nor python found alongside harbor in {searched}")
    raise RuntimeError(
        "Harbor live E2E requires Nix (.#python-env-harbor), HARBOR_PYTEST_BIN, or harbor on PATH"
    )


def pytest_cmd() -> list[str]:
    """The pytest of PYTEST_BIN, else of PATH, else of this Python."""
    if pytest_bin := os.environ.get("PYTEST_BIN") or shutil.which("pytest"):
        return [pytest_bin]
    return [sys.executable, "-m", "pytest"]


def run_tests(
    root: Path,
    target: KindTarget,
    ate_env: Path,
    ns: str,
    tmpl: str,
    port: int,
    auth_token: str,
    ca_pem: str,
    harbor_py: list[str],
    harbor_bin_dir: str,
) -> None:
    lib.step(f"Running test suites under port-forward on 127.0.0.1:{port} over TLS...")
    # CA-19: every suite dials https:// with the servicedns trust bundle and
    # the Service's name from SUBSTRATE_ENV_TLS_*, which the Python client,
    # the CLI, the integrations and clients/go/e2e_test.go read.
    endpoint = f"https://127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as ca_dir, lib.port_forward(target.context, ns, "svc/ate-env-api", port):
        ca_file = Path(ca_dir) / "ca.pem"
        ca_file.write_text(ca_pem)
        test_env = dict(
            os.environ,
            KUBECTL_CONTEXT=target.context,
            NAMESPACE=ns,
            LOCAL_PORT=str(port),
            ATE_ENV_API_TARGET=endpoint,
            SUBSTRATE_ENV_API=endpoint,
            SUBSTRATE_ENV_TLS_CA_FILE=str(ca_file),
            SUBSTRATE_ENV_TLS_SERVER_NAME=api_server_name(ns),
            ATE_ENV_EXPECT_TLS="1",
            ATE_ENV_TEMPLATE=tmpl,
            ATE_ENV_BIN=str(ate_env),
            ATE_ENV_ROOTFS_IMAGE=target.rootfs_image or "",
            SUBSTRATE_ENV_AUTH_TOKEN=auth_token,
            ATE_ENV_EXPECT_METRICS="1",
            ATE_ENV_EXPECTED_MARKER=TEMPLATE_MARKER,
            ATE_ENV_EXPECT_PORT_PROXY_ALLOWLIST="1",
            ATE_ENV_DEFAULT_EGRESS_HOST=DEFAULT_EGRESS_HOST,
            # Editable .pth files in nix/python.nix:65 resolve workspace packages from
            # $REPO_ROOT at run time, and only pureEnvSetup exports it.
            REPO_ROOT=str(root),
        )
        py = pytest_cmd()
        lib.step("Running portable smoke test (9 subtests)...")
        lib.run(*py, str(root / "hack/ci/test_smoke.py"), "-v", env=test_env, capture=False)
        lib.step("Running live Python SDK integration tests...")
        # The resume tests run in check_rs_resumable_exec.
        lib.run(
            *py, str(root / "clients/python/tests/e2e/test_full_stack.py"), "-v", "-k", f"not {RS_PY_TESTS}",
            env=test_env, capture=False,
        )
        lib.step("Running live Go SDK integration tests...")
        lib.run(
            "go",
            "-C",
            str(root),
            "test",
            "-v",
            "-race",
            "-count=1",
            "-timeout",
            "20m",
            "./clients/go",
            "-run",
            # EG-17, EG-18, EG-29 and EG-47: DNS through the sandbox's relay
            # under an egress policy, after a change of it, under the server's
            # default, and after a change with wait_for_enforcement
            # (docs/plans/egress-policy).
            "^(TestE2EFullStack|TestEG17E2EEgressPolicyDNS|TestEG18E2ESetEgressPolicyLive|TestEG29E2EDefaultEgressPolicyDNS|TestEG47E2EWaitThenCheckDNS)$",
            env={**test_env, "ATE_ENV_GUEST_TARGET": ""},
            capture=False,
        )

        lib.step("Running NeMo Gym provider live E2E tests...")
        lib.run(
            *py,
            str(root / "integrations/nemo-gym/tests/test_e2e.py"),
            "-k",
            "test_full_lifecycle or test_pause_policy_parks_and_the_next_command_wakes"
            " or test_a_background_service_outlives_its_command",
            "-v",
            env={
                **test_env,
                "SUBSTRATE_E2E_API_URL": endpoint,
                "SUBSTRATE_E2E_TEMPLATE": tmpl,
                "SUBSTRATE_E2E_ATESPACE": ns,
            },
            capture=False,
        )

        if target.rootfs_image:
            lib.step("Running envd runtime layer live E2E tests...")
            lib.run(
                *py,
                str(root / "integrations/e2b/tests/test_envd_e2e.py"),
                "-v",
                env={
                    **test_env,
                    "SUBSTRATE_E2E_API_URL": endpoint,
                    "E2B_E2E_TEMPLATE": E2B_TEMPLATE,
                    "E2B_E2E_ATESPACE": ns,
                    "E2B_E2E_MUSL_IMAGE": target.musl_image,
                    "E2B_E2E_NONROOT_IMAGE": target.nonroot_image,
                },
                capture=False,
            )

            lib.step("Running E2B Sandbox class live E2E tests...")
            # The class needs the e2b SDK: the pytest of .#python-env-e2b (nix/python.nix),
            # E2B_PYTEST_BIN, or the pytest of this run when it has e2b installed.
            e2b_py = [os.environ["E2B_PYTEST_BIN"]] if os.environ.get("E2B_PYTEST_BIN") else py
            if not os.environ.get("E2B_PYTEST_BIN") and shutil.which("nix"):
                e2b_env = lib.run(
                    "nix", "build", "--no-link", "--print-out-paths", ".#python-env-e2b",
                    cwd=str(root),
                ).stdout.strip().splitlines()[-1]
                e2b_py = [f"{e2b_env}/bin/pytest"]
            # The SDK's own data plane reads none of SUBSTRATE_ENV_TLS_*: as
            # the E2B README says, it dials the Service's name, which the
            # hosts file maps to the port-forward, and trusts SSL_CERT_FILE
            # (NIX_SSL_CERT_FILE first in the Nix shell).
            roots = roots_and_bundle(ca_pem, Path(ca_dir) / "roots-and-cluster.pem")
            with hosts_entry(api_server_name(ns)):
                lib.run(
                    *e2b_py,
                    str(root / "integrations/e2b/tests/test_sandbox_e2e.py"),
                    "-v",
                    env={
                        **test_env,
                        "SUBSTRATE_E2E_API_URL": f"https://{api_server_name(ns)}:{port}",
                        "SSL_CERT_FILE": str(roots),
                        "NIX_SSL_CERT_FILE": str(roots),
                        "E2B_E2E_TEMPLATE": E2B_TEMPLATE,
                        "E2B_E2E_ATESPACE": ns,
                        "E2B_E2E_MUSL_IMAGE": target.musl_image,
                        "E2B_E2E_NONROOT_IMAGE": target.nonroot_image,
                    },
                    capture=False,
                )

            lib.step("Running swebench-loader Go SDK live smoke test...")
            with tempfile.TemporaryDirectory() as tmp_dir:
                tmp_path = Path(tmp_dir)
                manifest = tmp_path / "manifest.jsonl"
                manifest.write_text(
                    json.dumps(
                        {
                            "instance_id": "smoke-cmd-1",
                            "kind": "command",
                            "command": "echo swebench-live-ok",
                            "expected_stdout": "swebench-live-ok",
                            "image": target.rootfs_image,
                        }
                    )
                    + "\n"
                )
                events_jsonl = tmp_path / "events.jsonl"
                summary_json = tmp_path / "summary.json"
                loader_bin = tmp_path / "swebench-loader"
                lib.run(
                    "go", "-C", str(root), "build", "-o", str(loader_bin),
                    "./cmd/benchmarking/swebench-loader",
                    capture=False,
                )
                lib.run(
                    str(loader_bin),
                    "run",
                    "-dataset",
                    str(manifest),
                    "-endpoint",
                    endpoint,
                    "-tls-ca-file",
                    str(ca_file),
                    "-tls-server-name",
                    api_server_name(ns),
                    "-atespace",
                    ns,
                    "-base-template",
                    tmpl,
                    "-mode",
                    "eval",
                    "-images",
                    "1",
                    "-tasks-per-image",
                    "1",
                    "-width",
                    "1",
                    "-connections",
                    "1",
                    "-out",
                    str(events_jsonl),
                    env=test_env,
                    capture=False,
                )
                lib.run(
                    str(loader_bin),
                    "report",
                    str(events_jsonl),
                    "-json",
                    str(summary_json),
                    env=test_env,
                    capture=False,
                )
                summary = json.loads(summary_json.read_text())
                if (
                    summary.get("tasks") != 1
                    or summary.get("failed") != 0
                    or summary.get("rewarded") != 1
                ):
                    raise RuntimeError(f"swebench-loader run failed: {summary}")

        lib.step("Running Harbor provider live trial E2E tests...")
        harbor_path = f"{harbor_bin_dir}:{test_env.get('PATH', '')}"
        lib.run(
            *harbor_py,
            str(root / "integrations/harbor/tests/test_e2e.py"),
            "-v",
            env={
                **test_env,
                "SUBSTRATE_E2E_API_URL": endpoint,
                "HB_E2E_TEMPLATE": tmpl,
                "HB_E2E_ATESPACE": ns,
                "HB_E2E_ALLOWED_HOST": DEFAULT_EGRESS_HOST,
                "PATH": harbor_path,
            },
            capture=False,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="End-to-end integration test pipeline for sandboxenv-rl on Kind.")
    parser.parse_args()

    if lib.run("docker", "info", check=False).returncode != 0:
        sys.exit("ERROR: Docker daemon is not running or accessible.")

    root = Path(__file__).resolve().parent.parent.parent
    sub_dir = locate_substrate(root)

    ns = os.environ.get("NAMESPACE", "ate-env")
    port = pick_port()
    tmpl = os.environ.get("TEMPLATE_NAME", "default-template")
    tg39 = os.environ.get(TG39_TEMPLATE_GC_ENV) == "1"

    harbor_future: concurrent.futures.Future[tuple[list[str], str]] | None = None
    executor: concurrent.futures.ThreadPoolExecutor | None = None
    harbor_py: list[str] = []
    harbor_bin_dir = ""

    if not os.environ.get("HARBOR_PYTEST_BIN") and shutil.which("nix"):
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        harbor_future = executor.submit(resolve_harbor_runner, root)
    else:
        harbor_py, harbor_bin_dir = resolve_harbor_runner(root)

    target = KindTarget(sub_dir=sub_dir, namespace=ns)

    try:
        target.provision()
        ate_ctl, ate_env = build_cli_tools(root, sub_dir)
        imgs = build_images(root, sub_dir, target)
        auth_token = deploy_manifests(target, ate_ctl, ate_env, ns, tmpl, imgs, template_gc=tg39)
        ca_pem = servicedns_trust_bundle(target)
        check_mh5_security_context(target, ns, "ate-env-api")
        check_mh13_network_policy(target, ns, target.nonroot_image)
        check_mh4_pod_security_restricted(target, ate_env, imgs)
        if target.rootfs_image:
            register_e2b_template(root, target, ate_ctl, ate_env, ns, tmpl, imgs["guest"])
        if harbor_future is not None:
            harbor_py, harbor_bin_dir = harbor_future.result()
        if executor is not None:
            # Join the worker thread before check_at_attach calls pty.fork().
            executor.shutdown(wait=True)
            executor = None
        run_tests(root, target, ate_env, ns, tmpl, port, auth_token, ca_pem, harbor_py, harbor_bin_dir)
        check_rs_resumable_exec(root, target, ns, tmpl, port, auth_token, ca_pem)
        check_at_attach(target, ate_env, ns, tmpl, port, auth_token, ca_pem)
        run_reporter(root, target, ate_ctl, ate_env, imgs["reporter"])
        check_mh5_security_context(target, REPORTER_NS, "ate-env-reporter")
        if tg39:
            check_tg39_template_gc(root, target, ate_ctl, ate_env, ns, tmpl, port, auth_token, ca_pem)
        else:
            lib.step(f"TG-39: skipped; set {TG39_TEMPLATE_GC_ENV}=1 to run it")
        # Last: it redeploys ate-env-api with OIDC, --network-policy, and --network-policy-kube-api.
        check_ca21_oidc_policy(root, target, ate_env, ns, tmpl, imgs, port, ca_pem)
        lib.step("PASS: E2E Kind pipeline succeeded!")
    finally:
        try:
            if executor is not None:
                executor.shutdown(wait=True)
        finally:
            target.teardown()


if __name__ == "__main__":
    main()
