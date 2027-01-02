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

"""Unit tests for the helpers of hack/ci/e2e.py, without a cluster: the
global viewer binding (the pure merge, and the read and the ensure over a
scripted lib.run), the manifest hardening checks MH-4, MH-5, MH-13 and MH-16,
the TLS plumbing of CA-19, the OIDC and policy check CA-21, the minted
capability check CA-76, the resume phase RS-30 to RS-32, the interactive
attach checks AT-33 and AT-34, and the template GC check TG-39."""

import contextlib
import fcntl
import inspect
import json
import os
import re
import subprocess
import sys
import textwrap
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import e2e
from e2e import ensure_global_viewer_binding, merge_viewer_binding, read_global_policy

MEMBER = "user:system:serviceaccount:ate-env:ate-env-api"


def test_null_bindings_get_a_viewer_binding():
    policy = {"metadata": {"name": "default"}, "bindings": None}
    merged = merge_viewer_binding(policy, MEMBER)
    assert merged is not None
    assert merged["bindings"] == [{"role": "viewer", "members": [MEMBER]}]


def test_an_owner_only_policy_gains_the_viewer_binding():
    policy = {"bindings": [{"role": "owner", "members": ["user:alice"]}]}
    merged = merge_viewer_binding(policy, MEMBER)
    assert merged is not None
    assert merged["bindings"][1] == {"role": "viewer", "members": [MEMBER]}
    assert merged["bindings"][0] == {"role": "owner", "members": ["user:alice"]}


def test_a_member_already_bound_needs_no_update():
    policy = {"bindings": [{"role": "viewer", "members": ["user:bob", MEMBER]}]}
    assert merge_viewer_binding(policy, MEMBER) is None


def test_a_viewer_binding_without_members_gets_the_member():
    policy = {"bindings": [{"role": "viewer", "members": None}]}
    merged = merge_viewer_binding(policy, MEMBER)
    assert merged is not None and merged["bindings"][0]["members"] == [MEMBER]


TARGET = SimpleNamespace(context="kind-test")
MANIFEST = f"apiVersion: v1\nbindings:\n- role: viewer\n  members:\n  - {MEMBER}\n"


class _Script:
    """Stands in for lib.run: answers each kubectl-ate or ate-env call from a
    table keyed by the verb, and records the calls."""

    def __init__(self, answers: dict[str, list[tuple[int, str, str]]]):
        self.answers = {k: list(v) for k, v in answers.items()}
        self.calls: list[tuple[str, str | None]] = []

    def __call__(self, *argv, input=None, check=True, capture=True, **_kw):
        verb = next(a for a in argv if a in ("manifest", "get", "create", "update"))
        self.calls.append((verb, input))
        code, out, err = self.answers[verb].pop(0)
        if check and code != 0:
            raise RuntimeError(f"Command failed ({code}): {err}")
        return subprocess.CompletedProcess(list(argv), code, stdout=out, stderr=err)

    def verbs(self) -> list[str]:
        return [v for v, _ in self.calls]


@pytest.fixture
def script(monkeypatch):
    def install(answers):
        s = _Script(answers)
        monkeypatch.setattr(e2e.lib, "run", s)
        monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
        return s

    return install


def test_read_takes_a_missing_policy_for_none_and_any_other_failure_for_an_error(script):
    script({"get": [(1, "", "Error: no access policy is set")]})
    assert read_global_policy(TARGET, "kubectl-ate") is None
    script({"get": [(1, "", "rpc error: code = NotFound desc = policy not found")]})
    assert read_global_policy(TARGET, "kubectl-ate") is None
    script({"get": [(0, "  \n", "")]})
    assert read_global_policy(TARGET, "kubectl-ate") is None
    # A transport failure is not "no policy": creating over it would replace
    # the cluster's bindings.
    script({"get": [(1, "", "rpc error: code = Unavailable desc = connection refused")]})
    with pytest.raises(RuntimeError, match="reading the global access-policy failed"):
        read_global_policy(TARGET, "kubectl-ate")
    script({"get": [(0, "<html>", "")]})
    with pytest.raises(RuntimeError, match="is not JSON"):
        read_global_policy(TARGET, "kubectl-ate")


def test_ensure_creates_the_policy_from_the_manifest_when_there_is_none(script):
    s = script({
        "manifest": [(0, MANIFEST, "")],
        "get": [(1, "", "no access policy")],
        "create": [(0, "", "")],
    })
    ensure_global_viewer_binding(TARGET, "kubectl-ate", "ate-env", "ate-env")
    assert s.verbs() == ["manifest", "get", "create"]
    assert s.calls[2][1] == MANIFEST


def test_ensure_reads_and_updates_when_the_create_finds_the_policy_exists(script):
    existing = {"bindings": [{"role": "owner", "members": ["user:alice"]}]}
    s = script({
        "manifest": [(0, MANIFEST, "")],
        "get": [(1, "", "no access policy"), (0, json.dumps(existing), "")],
        "create": [(1, "", "rpc error: code = AlreadyExists desc = policy exists")],
        "update": [(0, "", "")],
    })
    ensure_global_viewer_binding(TARGET, "kubectl-ate", "ate-env", "ate-env")
    assert s.verbs() == ["manifest", "get", "create", "get", "update"]
    sent = json.loads(s.calls[4][1])
    assert sent["bindings"] == [
        {"role": "owner", "members": ["user:alice"]},
        {"role": "viewer", "members": [MEMBER]},
    ]


def test_ensure_updates_an_existing_policy_and_leaves_a_bound_member_alone(script):
    s = script({
        "manifest": [(0, MANIFEST, "")],
        "get": [(0, json.dumps({"bindings": [{"role": "viewer", "members": ["user:bob"]}]}), "")],
        "update": [(0, "", "")],
    })
    ensure_global_viewer_binding(TARGET, "kubectl-ate", "ate-env", "ate-env")
    assert s.verbs() == ["manifest", "get", "update"]
    assert json.loads(s.calls[2][1])["bindings"][0]["members"] == ["user:bob", MEMBER]
    s = script({
        "manifest": [(0, MANIFEST, "")],
        "get": [(0, json.dumps({"bindings": [{"role": "viewer", "members": [MEMBER]}]}), "")],
    })
    ensure_global_viewer_binding(TARGET, "kubectl-ate", "ate-env", "ate-env")
    assert s.verbs() == ["manifest", "get"], "a bound member needs no update"


def test_ensure_fails_on_a_read_error_a_create_error_and_a_manifest_without_a_member(script):
    s = script({
        "manifest": [(0, MANIFEST, "")],
        "get": [(1, "", "rpc error: code = Unavailable desc = connection refused")],
    })
    with pytest.raises(RuntimeError, match="reading the global access-policy failed"):
        ensure_global_viewer_binding(TARGET, "kubectl-ate", "ate-env", "ate-env")
    assert "create" not in s.verbs(), "a failed read must not lead to a create"
    script({
        "manifest": [(0, MANIFEST, "")],
        "get": [(1, "", "no access policy")],
        "create": [(1, "", "rpc error: code = PermissionDenied desc = no")],
    })
    with pytest.raises(RuntimeError, match="Failed to create the global access-policy"):
        ensure_global_viewer_binding(TARGET, "kubectl-ate", "ate-env", "ate-env")
    script({"manifest": [(0, "bindings: []\n", "")]})
    with pytest.raises(RuntimeError, match="no member in the global access-policy manifest"):
        ensure_global_viewer_binding(TARGET, "kubectl-ate", "ate-env", "ate-env")


# MH-4 and MH-5 of the manifest hardening plan: the parsing and the checks
# that hack/ci/e2e.py runs against the Kind cluster.

RESTRICTED_POD = {
    "metadata": {"name": "ate-env-api-0"},
    "spec": {
        "securityContext": {"runAsNonRoot": True, "seccompProfile": {"type": "RuntimeDefault"}},
        "containers": [{
            "name": "ate-env-api",
            "securityContext": {
                "readOnlyRootFilesystem": True,
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
            },
        }],
    },
}


def _mutated(path: list, value) -> dict:
    pod = json.loads(json.dumps(RESTRICTED_POD))
    node = pod
    for key in path[:-1]:
        node = node[key]
    if value is None:
        del node[path[-1]]
    else:
        node[path[-1]] = value
    return pod


def test_mh5_a_restricted_pod_has_no_problems():
    assert e2e.security_context_problems(RESTRICTED_POD) == []
    # A container may repeat the pod's settings.
    same = _mutated(["spec", "containers", 0, "securityContext", "runAsNonRoot"], True)
    same["spec"]["containers"][0]["securityContext"]["seccompProfile"] = {"type": "RuntimeDefault"}
    assert e2e.security_context_problems(same) == []


@pytest.mark.parametrize("path,value,want", [
    (["spec", "securityContext", "runAsNonRoot"], None, "runAsNonRoot"),
    (["spec", "securityContext", "seccompProfile"], {"type": "Unconfined"}, "seccompProfile"),
    (["spec", "securityContext", "runAsUser"], 0, "pod sets runAsUser"),
    (["spec", "containers", 0, "securityContext", "readOnlyRootFilesystem"], False, "readOnlyRootFilesystem"),
    (["spec", "containers", 0, "securityContext", "allowPrivilegeEscalation"], None, "allowPrivilegeEscalation"),
    (["spec", "containers", 0, "securityContext", "capabilities"], {"drop": ["ALL"], "add": ["NET_RAW"]}, "capabilities"),
    (["spec", "containers", 0, "securityContext", "capabilities"], {"drop": ["NET_RAW"]}, "capabilities"),
    (["spec", "containers", 0, "securityContext", "runAsUser"], 65532, "container ate-env-api sets runAsUser"),
    (["spec", "containers", 0, "securityContext"], None, "readOnlyRootFilesystem"),
    (["spec", "containers", 0, "securityContext", "runAsNonRoot"], False, "container ate-env-api runAsNonRoot is false"),
    (["spec", "containers", 0, "securityContext", "seccompProfile"], {"type": "Unconfined"}, "container ate-env-api seccompProfile"),
])
def test_mh5_each_difference_is_a_problem(path, value, want):
    problems = e2e.security_context_problems(_mutated(path, value))
    assert any(want in p for p in problems), problems


def test_mh4_deployment_docs_takes_only_the_deployments():
    manifest = "apiVersion: v1\nkind: Namespace\n---\napiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: a\n---\nkind: Service\n"
    assert e2e.deployment_docs(manifest) == ["\napiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: a\n"]


def test_mh4_any_warning_counts_also_a_grouped_one():
    stderr = (
        "deployment.apps/ate-env-api created (server dry run)\n"
        'Warning: would violate PodSecurity "restricted:latest": runAsNonRoot != true\n'
        'Warning: existing pods in namespace "x" violate the new PodSecurity enforce level "restricted:latest"\n'
        "Warning: ate-env-api-0 (and 2 other pods): runAsNonRoot != true\n"
    )
    assert len(e2e.kubectl_warnings(stderr)) == 3
    assert e2e.kubectl_warnings("deployment.apps/ate-env-api created (server dry run)\n") == []


CONTROL_WARNING = 'Warning: would violate PodSecurity "restricted:latest": allowPrivilegeEscalation != false\n'


class _Kubectl:
    """Stands in for lib.run in the MH-4 check: renders one Deployment per
    manifest and answers the dry run with the stderr it is given, and the
    dry run of the control Deployment with control_stderr."""

    def __init__(self, dry_run_stderr: str, pods: str = "", control_stderr: str = CONTROL_WARNING):
        self.dry_run_stderr, self.pods, self.control_stderr = dry_run_stderr, pods, control_stderr
        self.calls: list[tuple] = []

    def __call__(self, *argv, input=None, check=True, **_kw):
        self.calls.append((argv, input))
        out, err = "", ""
        if "manifest" in argv:
            out = "kind: Namespace\n---\nkind: Deployment\nmetadata:\n  name: x\n"
        elif "get" in argv:
            out = self.pods
        elif "--dry-run=server" in argv:
            out = "deployment.apps/x created (server dry run)\n"
            err = self.control_stderr if e2e.MH4_CONTROL in input else self.dry_run_stderr
        return subprocess.CompletedProcess(list(argv), 0, stdout=out, stderr=err)


def _run_mh4(monkeypatch, fake: _Kubectl, steps: list | None = None):
    monkeypatch.setattr(e2e.lib, "run", fake)
    monkeypatch.setattr(e2e.lib, "step", lambda msg: (steps if steps is not None else []).append(msg))
    target = SimpleNamespace(context="kind-test", cluster_name="test")
    e2e.check_mh4_pod_security_restricted(target, Path("ate-env"), {"api": "a", "worker": "w", "reporter": "r"})


def test_mh4_passes_without_warnings_and_labels_and_deletes_the_namespace(monkeypatch):
    fake = _Kubectl("")
    steps: list[str] = []
    _run_mh4(monkeypatch, fake, steps)
    assert fake.calls[0][0][2:4] == ("wait", "--for=delete")
    ns = json.loads(fake.calls[1][1])
    assert ns["metadata"]["labels"] == {
        "pod-security.kubernetes.io/enforce": "restricted",
        "pod-security.kubernetes.io/warn": "restricted",
    }
    dry_runs = [c for c in fake.calls if "--dry-run=server" in c[0]]
    assert len(dry_runs) == 3 and all("kind: Deployment" in c[1] or '"kind": "Deployment"' in c[1] for c in dry_runs)
    # The control runs first, and each render and dry run names the namespace.
    renders = [c[0] for c in fake.calls if "manifest" in c[0]]
    assert len(renders) == 2 and all(r[r.index("--namespace") + 1] == e2e.PSS_NS for r in renders)
    assert e2e.MH4_CONTROL in dry_runs[0][1]
    assert all(c[0][2:4] == ("-n", e2e.PSS_NS) for c in dry_runs)
    # Each dry run prints its result line.
    results = [s for s in steps if "(server dry run)" in s]
    assert [s.split(":")[0].strip() for s in results] == [e2e.MH4_CONTROL, "ate-env-api", "ate-env-reporter"]
    assert "1 warning(s)" in results[0] and all("0 warning(s)" in s for s in results[1:])
    assert fake.calls[-1][0][2:4] == ("delete", "namespace")


def test_mh4_control_names_the_namespace_and_has_no_security_context():
    dep = e2e.control_deployment("img")
    assert dep["metadata"]["namespace"] == e2e.PSS_NS
    pod = dep["spec"]["template"]["spec"]
    assert "securityContext" not in pod and all("securityContext" not in c for c in pod["containers"])


def test_mh4_fails_when_the_control_draws_no_warning(monkeypatch):
    fake = _Kubectl("", control_stderr="")
    with pytest.raises(RuntimeError, match="MH-4: the mh4-control Deployment"):
        _run_mh4(monkeypatch, fake)
    assert fake.calls[-1][0][2:4] == ("delete", "namespace")


def test_mh4_fails_on_a_warning(monkeypatch):
    fake = _Kubectl('Warning: would violate PodSecurity "restricted:latest": runAsNonRoot != true\n')
    with pytest.raises(RuntimeError, match="MH-4"):
        _run_mh4(monkeypatch, fake)
    assert fake.calls[-1][0][2:4] == ("delete", "namespace")


def test_mh4_fails_on_a_namespace_with_pods(monkeypatch):
    with pytest.raises(RuntimeError, match="not fresh"):
        _run_mh4(monkeypatch, _Kubectl("", pods="pod/worker-0\n"))


def test_mh5_reads_only_running_pods(monkeypatch):
    running = dict(json.loads(json.dumps(RESTRICTED_POD)), status={"phase": "Running"})
    evicted = _mutated(["spec", "securityContext"], None)
    evicted["status"] = {"phase": "Failed"}
    pods = {"items": [running, evicted]}
    monkeypatch.setattr(e2e.lib, "run", lambda *a, **k: subprocess.CompletedProcess(list(a), 0, stdout=json.dumps(pods), stderr=""))
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
    target = SimpleNamespace(context="kind-test")
    e2e.check_mh5_security_context(target, "ate-env", "ate-env-api")
    pods["items"] = [dict(_mutated(["spec", "securityContext"], None), status={"phase": "Running"})]
    with pytest.raises(RuntimeError, match="MH-5: pod ate-env-api-0"):
        e2e.check_mh5_security_context(target, "ate-env", "ate-env-api")
    pods["items"] = [evicted]
    with pytest.raises(RuntimeError, match="no running"):
        e2e.check_mh5_security_context(target, "ate-env", "ate-env-api")


class _ProbeKubectl:
    """Stands in for lib.run in the MH-13/MH-16 check: one ate-env-api Service
    with a ClusterIP, one running ate-env-api pod, one CoreDNS pod, and each
    probe prints its log lines and curl exit code on its second log read."""

    def __init__(
        self,
        codes: dict[str, int],
        pods: int = 1,
        conflicts: int = 0,
        api_ip: str = "10.96.0.10",
        dns_ip: str = "10.0.0.5",
        sa_delay: int = 1,
        log_overrides: dict[str, str] | None = None,
        pod_status_override: dict[str, dict] | None = None,
    ):
        self.codes, self.pods, self.conflicts = codes, pods, conflicts
        self.api_ip, self.dns_ip = api_ip, dns_ip
        self.sa_delay = sa_delay
        self.log_overrides = log_overrides or {}
        self.pod_status_override = pod_status_override or {}
        self.calls: list[tuple] = []
        self.egress = ""
        self.reads: dict[str, int] = {}

    def _pod(self, name: str, ip: str = "10.0.0.9") -> dict:
        status = self.pod_status_override.get(name, {"phase": "Running", "podIP": ip})
        return {
            "metadata": {"name": name},
            "spec": {"containers": [{"name": "ate-env-api"}]},
            "status": status,
        }

    def __call__(self, *argv, input=None, check=True, **_kw):
        self.calls.append((argv, input))
        out = ""
        if "serviceaccount" in argv:
            if self.sa_delay > 0:
                self.sa_delay -= 1
                return subprocess.CompletedProcess(list(argv), 1, stdout="", stderr='serviceaccounts "default" not found')
            return subprocess.CompletedProcess(list(argv), 0, stdout="NAME      SECRETS   AGE\ndefault   0         1s\n", stderr="")
        if "service" in argv and "ate-env-api" in argv:
            out = json.dumps({"spec": {"clusterIP": self.api_ip}})
        elif "replace" in argv:
            if self.conflicts:
                self.conflicts -= 1
                err = 'Operation cannot be fulfilled on pods "ate-env-api-0": the object has been modified'
                return subprocess.CompletedProcess(list(argv), 1, stdout="", stderr=err)
            self.egress = json.loads(input)["spec"]["ephemeralContainers"][-1]["name"]
        elif "logs" in argv:
            name, container = argv[argv.index("logs") + 1], argv[argv.index("-c") + 1]
            key = "egress" if container == self.egress else name
            self.reads[key] = self.reads.get(key, 0) + 1
            if self.reads[key] > 1:
                if key in self.log_overrides:
                    out = self.log_overrides[key]
                elif self.codes[key] == e2e.CURL_TIMEOUT:
                    line = "curl: (28) Connection timed out after 5001 milliseconds\n000\n"
                    out = line * e2e.CURL_NEGATIVE_ATTEMPTS + f"curl-exit={self.codes[key]}\n"
                else:
                    out = f"200\ncurl-exit={self.codes[key]}\n"
        elif argv[2:6] == ("-n", "ate-env", "get", "pods"):
            out = json.dumps({"items": [self._pod(f"ate-env-api-{i}") for i in range(self.pods)]})
        elif argv[2:6] == ("-n", "kube-system", "get", "pods"):
            assert argv[argv.index("-l") + 1] == "k8s-app=kube-dns"
            out = json.dumps({"items": [self._pod("coredns-1", self.dns_ip), dict(self._pod("coredns-0", "10.0.0.3"), status={"phase": "Pending"})]})
        elif "get" in argv and "pod" in argv:
            out = json.dumps(self._pod(argv[argv.index("pod") + 1]))
        return subprocess.CompletedProcess(list(argv), 0, stdout=out, stderr="")


ENFORCED = {"mh13-allowed": 0, "mh13-other-ns": 28, "mh13-worker-pool": 28, "mh13-metrics": 0, "egress": 28}


def _run_mh13(monkeypatch, fake: _ProbeKubectl):
    monkeypatch.setattr(e2e.lib, "run", fake)
    monkeypatch.setattr(e2e.lib, "pipe", lambda *a, **k: subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
    monkeypatch.setattr(e2e.lib.time, "sleep", lambda *_a: None)
    e2e.check_mh13_network_policy(SimpleNamespace(context="kind-test"), "ate-env", "curl-img")


def _applied(fake: _ProbeKubectl) -> dict[str, dict]:
    return {json.loads(i)["metadata"]["name"]: json.loads(i) for a, i in fake.calls if "apply" in a and i}


def test_mh13_passes_when_the_policy_is_enforced(monkeypatch):
    fake = _ProbeKubectl(ENFORCED)
    _run_mh13(monkeypatch, fake)
    argvs = [a for a, _ in fake.calls]
    # NetworkPolicy existence check runs first.
    assert argvs[0][2:] == ("-n", "ate-env", "get", "networkpolicy", "ate-env-api")
    # Pre-run REUSE_CLUSTER cleanup deletes pod, deletes namespace, then waits for delete.
    del_pod_idx = next(i for i, a in enumerate(argvs) if a[2:6] == ("-n", "ate-env", "delete", "pod") and "--wait=true" in a)
    del_ns_idx = next(i for i, a in enumerate(argvs) if a[2:5] == ("delete", "namespace", e2e.MH13_PROBE_NS) and i < len(argvs) - 2)
    wait_ns_idx = next(i for i, a in enumerate(argvs) if a[2:5] == ("wait", "--for=delete", f"namespace/{e2e.MH13_PROBE_NS}"))
    sa_idxs = [i for i, a in enumerate(argvs) if a[2:6] == ("-n", e2e.MH13_PROBE_NS, "get", "serviceaccount")]
    first_apply_idx = next(i for i, a in enumerate(argvs) if "apply" in a)
    assert del_pod_idx < del_ns_idx < wait_ns_idx < sa_idxs[0] < sa_idxs[-1] < first_apply_idx
    assert len(sa_idxs) == 2

    pods = _applied(fake)
    assert {n: p["metadata"]["namespace"] for n, p in pods.items()} == {
        "mh13-allowed": e2e.MH13_PROBE_NS,
        "mh13-other-ns": "ate-env",
        "mh13-worker-pool": e2e.MH13_PROBE_NS,
        "mh13-metrics": e2e.MH13_PROBE_NS,
    }
    assert "ate.dev/worker-pool" in pods["mh13-worker-pool"]["metadata"]["labels"]
    assert all("ate.dev/worker-pool" not in p["metadata"]["labels"] for n, p in pods.items() if n != "mh13-worker-pool")
    script = lambda p: p["spec"]["containers"][0]["command"][-1]
    url = lambda s: re.search(r"--connect-timeout 5 --max-time 10 (\S+);", s).group(1)
    api_url = "https://10.96.0.10:7777/healthz"
    assert url(script(pods["mh13-allowed"])) == url(script(pods["mh13-other-ns"])) == url(script(pods["mh13-worker-pool"])) == api_url
    # CA-19: the API serves TLS for the Service's name, so the API probes skip
    # the certificate check and the metrics probes stay plain HTTP.
    assert all("--insecure " in script(pods[n]) for n in ("mh13-allowed", "mh13-other-ns", "mh13-worker-pool"))
    assert "--insecure" not in script(pods["mh13-metrics"])
    # Positive probes retry 12 times; negative probes run 3 attempts 5 s apart.
    assert "seq 12" in script(pods["mh13-allowed"]) and "seq 12" in script(pods["mh13-metrics"])
    assert "seq 3" in script(pods["mh13-other-ns"]) and "sleep 5" in script(pods["mh13-other-ns"])
    assert "seq 3" in script(pods["mh13-worker-pool"]) and "sleep 5" in script(pods["mh13-worker-pool"])
    assert url(script(pods["mh13-metrics"])) == "http://10.0.0.5:9153/metrics"
    # Every probe uses --connect-timeout 5 and valid POSIX sh syntax.
    for p in pods.values():
        assert "--connect-timeout 5 " in script(p)
        assert subprocess.run(["sh", "-n", "-c", script(p)], check=False).returncode == 0
    # The ephemeral container goes into the API pod, to the same URL, with 3 attempts and no linger.
    replace = next(c for c in fake.calls if "replace" in c[0])
    assert replace[0][replace[0].index("--raw") + 1] == "/api/v1/namespaces/ate-env/pods/ate-env-api-0/ephemeralcontainers"
    eph = json.loads(replace[1])["spec"]["ephemeralContainers"][-1]
    eph_script = eph["command"][-1]
    assert url(eph_script) == "http://10.0.0.5:9153/metrics"
    assert "seq 3" in eph_script and "sleep 5" in eph_script and "sleep 600" not in eph_script
    assert subprocess.run(["sh", "-n", "-c", eph_script], check=False).returncode == 0
    # Every probe pod lingers, so Substrate never deletes the worker-pool one.
    assert all(script(p).endswith("; sleep 600") for p in pods.values())
    assert eph["securityContext"]["runAsUser"] == 100 and eph["securityContext"]["runAsNonRoot"] is True
    # Finally deletes both mh13-other-ns and the probe namespace.
    assert argvs[-2][2:7] == ("-n", "ate-env", "delete", "pod", "mh13-other-ns")
    assert argvs[-1][2:5] == ("delete", "namespace", e2e.MH13_PROBE_NS)


def test_mh13_brackets_and_quotes_ipv6_urls(monkeypatch):
    fake = _ProbeKubectl(ENFORCED, api_ip="fd00:10:96::10", dns_ip="fd00:10:244::5")
    _run_mh13(monkeypatch, fake)
    pods = _applied(fake)
    for name in ("mh13-allowed", "mh13-other-ns", "mh13-worker-pool"):
        s = pods[name]["spec"]["containers"][0]["command"][-1]
        assert "'https://[fd00:10:96::10]:7777/healthz'" in s
        assert subprocess.run(["sh", "-n", "-c", s], check=False).returncode == 0
    assert "'http://[fd00:10:244::5]:9153/metrics'" in pods["mh13-metrics"]["spec"]["containers"][0]["command"][-1]
    replace = next(c for c in fake.calls if "replace" in c[0])
    eph_script = json.loads(replace[1])["spec"]["ephemeralContainers"][-1]["command"][-1]
    assert "'http://[fd00:10:244::5]:9153/metrics'" in eph_script


@pytest.mark.parametrize("probe", ["mh13-other-ns", "mh13-worker-pool", "egress"])
def test_mh13_fails_when_negative_timeout_is_not_connect_timeout(monkeypatch, probe):
    # Exit 28 from a DNS timeout ("Resolving timed out") or fewer than 3
    # "Connection timed out" lines must not pass as NetworkPolicy enforcement.
    dns_timeout = "curl: (28) Resolving timed out after 5000 milliseconds\n000\n" * 3 + "curl-exit=28\n"
    with pytest.raises(RuntimeError, match="Connection timed out"):
        _run_mh13(monkeypatch, _ProbeKubectl(ENFORCED, log_overrides={probe: dns_timeout}))
    only_two = "curl: (28) Connection timed out after 5000 milliseconds\n000\n" * 2 + "curl-exit=28\n"
    with pytest.raises(RuntimeError, match="2/3 'Connection timed out'"):
        _run_mh13(monkeypatch, _ProbeKubectl(ENFORCED, log_overrides={probe: only_two}))


@pytest.mark.parametrize("probe", ["mh13-other-ns", "mh13-worker-pool", "egress"])
def test_mh13_fails_when_a_negative_probe_connects(monkeypatch, probe):
    fake = _ProbeKubectl(dict(ENFORCED, **{probe: 0}))
    with pytest.raises(RuntimeError, match="MH-13.*\n.*curl exit 0"):
        _run_mh13(monkeypatch, fake)
    assert fake.calls[-2][0][2:7] == ("-n", "ate-env", "delete", "pod", "mh13-other-ns")
    assert fake.calls[-1][0][2:5] == ("delete", "namespace", e2e.MH13_PROBE_NS)


def test_mh13_fails_on_a_cluster_that_does_not_enforce(monkeypatch):
    fake = _ProbeKubectl(dict.fromkeys(ENFORCED, 0))
    with pytest.raises(RuntimeError) as err:
        _run_mh13(monkeypatch, fake)
    msg = str(err.value)
    assert "does the CNI enforce NetworkPolicy" in msg
    assert all(w in msg for w in ("namespace/ate-env to the API port", "ate.dev/worker-pool", "ate-env-api pod ate-env-api-0"))


@pytest.mark.parametrize("probe,code", [("mh13-allowed", 28), ("mh13-metrics", 7), ("mh13-other-ns", 6), ("egress", 7)])
def test_mh13_fails_on_any_other_exit_code(monkeypatch, probe, code):
    # A DNS failure (6) or a refused connection (7) is neither outcome.
    with pytest.raises(RuntimeError, match=f"curl exit {code}"):
        _run_mh13(monkeypatch, _ProbeKubectl(dict(ENFORCED, **{probe: code})))


def test_mh13_timeout_includes_pod_phase_and_container_state(monkeypatch):
    pod_status = {
        "phase": "Pending",
        "containerStatuses": [{"name": "curl", "state": {"waiting": {"reason": "ImagePullBackOff"}}}],
    }
    fake = _ProbeKubectl(ENFORCED, pod_status_override={"mh13-allowed": pod_status})
    monkeypatch.setattr(e2e.lib, "run", fake)
    monkeypatch.setattr(e2e.lib, "pipe", lambda *a, **k: subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)

    real_wait = e2e.lib.wait_until
    seen_timeouts: list[float] = []

    def wait_or_timeout(pred, timeout=30.0, interval=0.5, what="condition"):
        if "MH-13 probe" in what:
            seen_timeouts.append(timeout)
            raise TimeoutError(f"Timed out waiting for {what} after {timeout}s")
        return real_wait(pred, timeout=timeout, interval=0.0, what=what)

    monkeypatch.setattr(e2e.lib, "wait_until", wait_or_timeout)
    with pytest.raises(RuntimeError, match="phase=Pending.*ImagePullBackOff"):
        e2e.check_mh13_network_policy(SimpleNamespace(context="kind-test"), "ate-env", "curl-img")
    assert seen_timeouts == [e2e.PROBE_WAIT_TIMEOUT] and e2e.PROBE_WAIT_TIMEOUT > 180.0
    assert fake.calls[-2][0][2:7] == ("-n", "ate-env", "delete", "pod", "mh13-other-ns")
    assert fake.calls[-1][0][2:5] == ("delete", "namespace", e2e.MH13_PROBE_NS)


def test_mh13_retries_a_conflicting_ephemeral_container_update(monkeypatch):
    fake = _ProbeKubectl(ENFORCED, conflicts=2)
    _run_mh13(monkeypatch, fake)
    assert sum("replace" in c[0] for c in fake.calls) == 3
    with pytest.raises(RuntimeError, match="adding ephemeral container"):
        _run_mh13(monkeypatch, _ProbeKubectl(ENFORCED, conflicts=3))


def test_mh13_needs_a_running_api_pod(monkeypatch):
    with pytest.raises(RuntimeError, match="no running pod with app=ate-env-api"):
        _run_mh13(monkeypatch, _ProbeKubectl(ENFORCED, pods=0))


def test_mh13_kube_api_endpoints_handles_ipv4_ipv6_and_empty():
    v4 = {"endpoints": [{"addresses": ["172.18.0.2"]}], "ports": [{"name": "https", "port": 6443, "protocol": "TCP"}]}
    assert e2e.kube_api_endpoints(v4) == ["172.18.0.2:6443"]
    v6 = {"endpoints": [{"addresses": ["fc00:f853:ccd:e793::2"]}], "ports": [{"port": 6443}]}
    assert e2e.kube_api_endpoints(v6) == ["[fc00:f853:ccd:e793::2]:6443"]
    with pytest.raises(RuntimeError, match="no TCP API endpoints"):
        e2e.kube_api_endpoints({"endpoints": [], "ports": []})


def test_mh13_deploy_manifests_passes_network_policy_and_kube_api_flags(monkeypatch):
    piped: list[list[str]] = []

    def fake_run(*argv, **_kw):
        out = ""
        if "get" in argv and "secret" in argv:
            out = "dG9rZW4="  # base64("token")
        elif "get" in argv and "endpointslice" in argv:
            out = json.dumps({
                "endpoints": [{"addresses": ["172.18.0.2"]}],
                "ports": [{"name": "https", "port": 6443, "protocol": "TCP"}],
            })
        elif "get" in argv and "actor-template" in argv:
            out = json.dumps({"actorTemplates": []})
        return subprocess.CompletedProcess(list(argv), 0, stdout=out, stderr="")

    def fake_pipe(p_argv, c_argv, **_kw):
        piped.append(list(p_argv))
        return subprocess.CompletedProcess(list(c_argv), 0, stdout="", stderr="")

    monkeypatch.setattr(e2e.lib, "run", fake_run)
    monkeypatch.setattr(e2e.lib, "pipe", fake_pipe)
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
    monkeypatch.setattr(e2e, "ensure_global_viewer_binding", lambda *_a, **_k: None)
    monkeypatch.setattr(e2e, "wait_golden", lambda *_a, **_k: None)

    target = SimpleNamespace(context="kind-test")
    tok = e2e.deploy_manifests(
        target,
        Path("kubectl-ate"),
        Path("ate-env"),
        "ate-env",
        "default-template",
        {"api": "api:img", "worker": "worker:img", "guest": "guest:img"},
    )
    assert tok == "token"
    manifest_cmd = next(c for c in piped if c[:2] == ["ate-env", "manifest"] and "--api-image" in c)
    assert "--environment-metadata" in manifest_cmd
    assert "--network-policy" in manifest_cmd
    assert manifest_cmd[manifest_cmd.index("--network-policy-ingress-namespaces") + 1] == e2e.MH13_PROBE_NS
    assert manifest_cmd[manifest_cmd.index("--network-policy-kube-api") + 1] == "172.18.0.2:6443"
    # CA-19: the manifest defaults decide TLS.
    assert not any(a.startswith(("--api-tls", "--api-router-tls")) for a in manifest_cmd)


def test_ca19_servicedns_trust_bundle(monkeypatch):
    calls = []
    pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
    out = {"bundle": pem}

    def fake_run(*argv, **_kw):
        calls.append(argv)
        return subprocess.CompletedProcess(list(argv), 0, stdout=out["bundle"], stderr="")

    monkeypatch.setattr(e2e.lib, "run", fake_run)
    target = SimpleNamespace(context="kind-test")
    assert e2e.servicedns_trust_bundle(target) == pem
    argv = calls[0]
    assert argv[:4] == ("kubectl", "--context=kind-test", "get", "clustertrustbundles")
    assert argv[argv.index("--field-selector") + 1] == "spec.signerName=servicedns.podcert.ate.dev/identity"
    assert argv[argv.index("-l") + 1] == "podcert.ate.dev/canarying=live"
    out["bundle"] = ""
    with pytest.raises(RuntimeError, match="CA-19"):
        e2e.servicedns_trust_bundle(target)


def test_ca19_run_tests_dial_tls(monkeypatch, tmp_path):
    """CA-19: every suite of run_tests gets an https:// endpoint, the trust
    bundle and the Service's name, and swebench-loader gets them as flags."""
    sys_roots = tmp_path / "system-roots.pem"
    sys_roots_pem = "-----BEGIN CERTIFICATE-----\nSYSROOT\n-----END CERTIFICATE-----\n"
    sys_roots.write_text(sys_roots_pem)
    monkeypatch.delenv("NIX_SSL_CERT_FILE", raising=False)
    monkeypatch.setenv("SSL_CERT_FILE", str(sys_roots))

    pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
    runs = []

    def fake_run(*argv, env=None, **_kw):
        argv = [str(a) for a in argv]
        if env is not None:
            ca_file = env.get("SUBSTRATE_ENV_TLS_CA_FILE")
            runs.append((argv, env, Path(ca_file).read_text() if ca_file else None))
            if any("test_sandbox_e2e.py" in a for a in argv):
                combined = Path(env["SSL_CERT_FILE"]).read_text()
                assert combined.startswith(sys_roots_pem)
                assert combined.endswith(pem)
        if "report" in argv:
            Path(argv[argv.index("-json") + 1]).write_text(json.dumps({"tasks": 1, "failed": 0, "rewarded": 1}))
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    @contextlib.contextmanager
    def fake_forward(context, ns, svc, port, target_port=7777):
        assert (context, ns, svc, port) == ("kind-test", "team-a", "svc/ate-env-api", 18080)
        yield f"127.0.0.1:{port}"

    hosts = []

    @contextlib.contextmanager
    def fake_hosts(name):
        hosts.append(name)
        yield

    monkeypatch.setattr(e2e.lib, "run", fake_run)
    monkeypatch.setattr(e2e.lib, "port_forward", fake_forward)
    monkeypatch.setattr(e2e, "hosts_entry", fake_hosts)
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
    monkeypatch.delenv("E2B_PYTEST_BIN", raising=False)
    monkeypatch.setattr(e2e.shutil, "which", lambda name: f"/bin/{name}" if name == "pytest" else None)
    target = SimpleNamespace(context="kind-test", rootfs_image="img@sha256:1", musl_image="m", nonroot_image="n")
    e2e.run_tests(tmp_path, target, Path("ate-env"), "team-a", "tmpl", 18080, "tok", pem, ["pytest"], "/bin")

    endpoint = "https://127.0.0.1:18080"
    ran = " ".join(" ".join(argv) for argv, _, _ in runs)
    for suite in ("hack/ci/test_smoke.py", "tests/e2e/test_full_stack.py", "./clients/go",
                  "nemo-gym/tests/test_e2e.py", "e2b/tests/test_envd_e2e.py",
                  "e2b/tests/test_sandbox_e2e.py", "harbor/tests/test_e2e.py"):
        assert suite in ran, suite
    sandbox = "e2b/tests/test_sandbox_e2e.py"
    for argv, env, ca in runs:
        assert env["SUBSTRATE_ENV_API"] == env["ATE_ENV_API_TARGET"] == endpoint, argv
        assert env["SUBSTRATE_ENV_TLS_SERVER_NAME"] == "ate-env-api.team-a.svc", argv
        assert ca == pem, argv
        if not any(sandbox in a for a in argv):
            assert env.get("SUBSTRATE_E2E_API_URL", endpoint) == endpoint, argv
    # The smoke test run must require TLS so test_ca19_tls_static_token cannot skip silently.
    _, smoke_env, _ = next(r for r in runs if any("hack/ci/test_smoke.py" in a for a in r[0]))
    assert smoke_env["ATE_ENV_EXPECT_TLS"] == "1"
    # The resume tests of test_full_stack.py run in check_rs_resumable_exec.
    full_stack, _, _ = next(r for r in runs if any("tests/e2e/test_full_stack.py" in a for a in r[0]))
    assert full_stack[full_stack.index("-k") + 1] == f"not {e2e.RS_PY_TESTS}"
    # The E2B SDK's data plane dials the Service's name, mapped in the hosts
    # file, and trusts SSL_CERT_FILE with the bundle (the E2B README).
    _, env, _ = next(r for r in runs if any(sandbox in a for a in r[0]))
    assert env["SUBSTRATE_E2E_API_URL"] == "https://ate-env-api.team-a.svc:18080"
    assert env["SSL_CERT_FILE"] == env["NIX_SSL_CERT_FILE"]
    assert hosts == ["ate-env-api.team-a.svc"]
    # The Harbor HB-47 trial resolves a cluster-local name so Kind needs no external DNS.
    _, harbor_env, _ = next(r for r in runs if any("harbor/tests/test_e2e.py" in a for a in r[0]))
    assert harbor_env["HB_E2E_ALLOWED_HOST"] == e2e.DEFAULT_EGRESS_HOST
    loader = next(argv for argv, _, _ in runs if "run" in argv and "-endpoint" in argv)
    assert loader[loader.index("-endpoint") + 1] == endpoint
    assert loader[loader.index("-tls-server-name") + 1] == "ate-env-api.team-a.svc"
    assert loader[loader.index("-tls-ca-file") + 1] == runs[0][1]["SUBSTRATE_ENV_TLS_CA_FILE"]


def test_mh13_curl_exit_reads_the_printed_code():
    assert e2e.curl_exit("") is None
    assert e2e.curl_exit("curl: (28) Connection timed out\n000\ncurl-exit=28\n") == 28
    assert e2e.curl_exit("200\ncurl-exit=0") == 0
    assert e2e.curl_exit("xcurl-exit=0\n") is None


ISSUER = "https://kubernetes.default.svc.cluster.local"
CA21_IMGS = {"api": "api:img", "worker": "worker:img", "cli": "cli:img"}
CA21_OK = {
    "ca21-create": (0, ""),
    # The output of the ate-env CLI in the live run.
    "ca21-other-atespace": (1, 'ate-env: env: permission denied: principal "oidc:cluster:system:serviceaccount:ate-env-ca21:ca21-bound" may not use atespace "ca21-other"\n'),
    "ca21-unbound": (1, 'ate-env: env: permission denied: principal "oidc:cluster:system:serviceaccount:ate-env-ca21:ca21-unbound" may not use atespace "ate-env"\n'),
    "ca21-wrong-audience": (1, "ate-env: env: rpc error: code = Unauthenticated desc = missing or invalid bearer token\n"),
    "ca21-delete": (0, ""),
}


class _CA21Kubectl:
    """Scripts lib.run for check_ca21_oidc_policy: the issuer, the manifest
    render, the key Secret of CA-76 (missing unless secret_exists), and a
    terminated caller pod per name with results[name]."""

    def __init__(self, results: dict[str, tuple[int, str]], secret_exists: bool = False):
        self.results = results
        self.secret_exists = secret_exists
        self.calls: list[tuple[tuple[str, ...], str | None]] = []
        self.files: dict[str, str] = {}
        self.ca76: list[tuple] = []

    def __call__(self, *argv, input=None, **_kw):
        argv = tuple(str(a) for a in argv)
        self.calls.append((argv, input))
        out = ""
        if argv[-1] == "/.well-known/openid-configuration":
            out = json.dumps({"issuer": ISSUER, "jwks_uri": "https://172.18.0.2:6443/openid/v1/jwks"})
        elif "get" in argv and "endpointslice" in argv:
            out = json.dumps({
                "endpoints": [{"addresses": ["172.18.0.2"]}],
                "ports": [{"name": "https", "port": 6443, "protocol": "TCP"}],
            })
        elif argv[:3] == ("ate-env", "manifest", "port-capability-secret"):
            out = "key-secret"
        elif argv[:2] == ("ate-env", "manifest"):
            for flag in ("--api-oidc-config-file", "--api-authz-policy-file"):
                self.files[flag] = Path(argv[argv.index(flag) + 1]).read_text()
            out = "rendered-manifest"
        elif "logs" in argv and "deploy/ate-env-api" in argv:
            out = "apiservice: OIDC provider \"cluster\": refreshing keys: x\n"
        elif "logs" in argv:
            out = self.results[argv[-1]][1]
        elif "get" in argv and "pod" in argv:
            code = self.results[argv[argv.index("pod") + 1]][0]
            out = json.dumps({"status": {"containerStatuses": [{"state": {"terminated": {"exitCode": code}}}]}})
        elif "get" in argv and "secret" in argv:
            return subprocess.CompletedProcess(list(argv), 0 if self.secret_exists else 1, stdout="", stderr="NotFound")
        return subprocess.CompletedProcess(list(argv), 0, stdout=out, stderr="")

    def pods(self) -> dict[str, dict]:
        return {
            json.loads(i)["metadata"]["name"]: json.loads(i)
            for a, i in self.calls
            if "apply" in a and i and '"kind": "Pod"' in i
        }


def _run_ca21(monkeypatch, fake: _CA21Kubectl):
    monkeypatch.setattr(e2e.lib, "run", fake)
    monkeypatch.setattr(e2e.lib, "pipe", lambda *a, **k: subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
    monkeypatch.setattr(e2e.lib.time, "sleep", lambda *_a: None)

    def ca76(*args):
        fake.ca76.append(args)
        fake.calls.append((("check_ca76_minted_capability",), None))

    monkeypatch.setattr(e2e, "check_ca76_minted_capability", ca76)
    e2e.check_ca21_oidc_policy(
        Path("/repo"), SimpleNamespace(context="kind-test"), Path("ate-env"), "ate-env", "default-template", CA21_IMGS, 17777, "ca-pem"
    )


def test_ca21_passes_and_deploys_oidc_with_network_policy(monkeypatch):
    fake = _CA21Kubectl(CA21_OK)
    _run_ca21(monkeypatch, fake)
    argvs = [a for a, _ in fake.calls]
    manifest = next(a for a in argvs if a[:2] == ("ate-env", "manifest"))
    assert manifest[manifest.index("--api-tls") + 1] == "podcert"
    assert manifest[manifest.index("--replicas") + 1] == e2e.WORKER_REPLICAS
    assert "--network-policy" in manifest
    assert manifest[manifest.index("--network-policy-kube-api") + 1] == "172.18.0.2:6443"
    # The OIDC provider is the cluster's issuer, with the manifest's discovery paths (CA-17).
    oidc = json.loads(fake.files["--api-oidc-config-file"])
    assert oidc == e2e.ca21_oidc_config(ISSUER)
    assert oidc["jwtProviders"][0]["discoveryTokenFile"] == "/var/run/secrets/ate-env-oidc/token"
    assert oidc["jwtProviders"][0]["certificateAuthorityFile"] == "/var/run/secrets/ate-env-oidc/ca.crt"
    assert json.loads(fake.files["--api-authz-policy-file"]) == {
        "bindings": [
            {"members": ["oidc:cluster:system:serviceaccount:ate-env-ca21:ca21-bound"], "atespaces": ["ate-env"]},
            {"members": ["token:static"], "atespaces": ["ate-env"]},
        ]
    }
    # The NetworkPolicy is updated by the applied manifest rather than deleted.
    assert not any("delete" in a and "networkpolicy" in a for a in argvs)
    apply_manifest = next(i for i, (a, inp) in enumerate(fake.calls) if "apply" in a and inp == "rendered-manifest")
    rollout = argvs.index(("kubectl", "--context=kind-test", "-n", "ate-env", "rollout", "status", "deploy/ate-env-api", "--timeout=180s"))
    first_pod = next(i for i, (a, inp) in enumerate(fake.calls) if "apply" in a and inp and '"kind": "Pod"' in inp)
    assert apply_manifest < rollout < first_pod

    pods = fake.pods()
    assert list(pods) == ["ca21-create", "ca21-other-atespace", "ca21-unbound", "ca21-wrong-audience", "ca21-delete"]
    sa = {n: p["spec"]["serviceAccountName"] for n, p in pods.items()}
    assert sa == {
        "ca21-create": "ca21-bound",
        "ca21-other-atespace": "ca21-bound",
        "ca21-unbound": "ca21-unbound",
        "ca21-wrong-audience": "ca21-bound",
        "ca21-delete": "ca21-bound",
    }
    audience = lambda p: p["spec"]["volumes"][0]["projected"]["sources"][0]["serviceAccountToken"]["audience"]
    assert {n: audience(p) for n, p in pods.items()} == {
        "ca21-create": "ate-env-api",
        "ca21-other-atespace": "ate-env-api",
        "ca21-unbound": "ate-env-api",
        "ca21-wrong-audience": "not-ate-env-api",
        "ca21-delete": "ate-env-api",
    }
    args = {n: p["spec"]["containers"][0]["args"] for n, p in pods.items()}
    flag = lambda n, f: args[n][args[n].index(f) + 1]
    assert {n: flag(n, "--atespace") for n in pods} == {
        "ca21-create": "ate-env",
        "ca21-other-atespace": "ca21-other",
        "ca21-unbound": "ate-env",
        "ca21-wrong-audience": "ate-env",
        "ca21-delete": "ate-env",
    }
    env_id = args["ca21-create"][1]
    assert args["ca21-create"][0] == "create" and args["ca21-delete"][:2] == ["delete", env_id]
    for n in pods:
        assert flag(n, "--api") == "https://ate-env-api.ate-env.svc:7777"
        assert flag(n, "--auth-token-file") == e2e.CA21_TOKEN_PATH
        assert flag(n, "--tls-ca-file") == e2e.CA21_CA_PATH
        assert pods[n]["spec"]["containers"][0]["image"] == "cli:img"
        assert pods[n]["metadata"]["namespace"] == e2e.CA21_NS
    # The namespace goes at the end.
    assert argvs[-1][2:5] == ("delete", "namespace", e2e.CA21_NS)


def test_ca76_phase_deploys_the_key_secret_and_the_port_proxy_and_runs_the_test(monkeypatch):
    fake = _CA21Kubectl(CA21_OK)
    _run_ca21(monkeypatch, fake)
    argvs = [a for a, _ in fake.calls]
    manifest = next(a for a in argvs if a[:2] == ("ate-env", "manifest") and a[2] != "port-capability-secret")
    assert manifest[manifest.index("--port-proxy-atespaces") + 1] == "ate-env"
    assert manifest[manifest.index("--api-port-capability-secret") + 1] == e2e.CA76_SECRET
    # The Secret is created before the deployment that mounts it.
    gen = argvs.index(("ate-env", "manifest", "port-capability-secret", "--namespace", "ate-env", "--name", e2e.CA76_SECRET))
    create = next(i for i, (a, inp) in enumerate(fake.calls) if a[-3:] == ("create", "-f", "-") and inp == "key-secret")
    apply_manifest = next(i for i, (a, inp) in enumerate(fake.calls) if "apply" in a and inp == "rendered-manifest")
    assert gen < create < apply_manifest
    # CA-76 runs once after the delete pod of CA-21 and before the namespace
    # of its ServiceAccount goes.
    assert fake.ca76 == [(Path("/repo"), SimpleNamespace(context="kind-test"), "ate-env", "default-template", 17777, "ca-pem")]
    ca76 = argvs.index(("check_ca76_minted_capability",))
    delete_pod = max(i for i, (a, inp) in enumerate(fake.calls) if inp and '"name": "ca21-delete"' in inp)
    assert delete_pod < ca76 < len(argvs) - 1
    assert argvs[-1][2:5] == ("delete", "namespace", e2e.CA21_NS)


def test_ca76_keeps_an_existing_key_secret(monkeypatch):
    fake = _CA21Kubectl(CA21_OK, secret_exists=True)
    _run_ca21(monkeypatch, fake)
    argvs = [a for a, _ in fake.calls]
    assert not any(a[:3] == ("ate-env", "manifest", "port-capability-secret") for a in argvs)
    assert not any(a[-3:] == ("create", "-f", "-") for a in argvs)


def _run_ca76(monkeypatch, tmp_path, *, rootfs_image="py@sha256:abc", tests=1, skipped=0, code=0, steps=None):
    """Runs check_ca76_minted_capability over a scripted lib.run, whose
    pytest writes a JUnit report of tests and skipped and exits code. Returns
    the calls as (argv, env), and appends each lib.step to steps."""
    calls = []
    steps = [] if steps is None else steps

    def run(*argv, env=None, **_kw):
        argv = tuple(str(a) for a in argv)
        calls.append((argv, env))
        out = ""
        if "token" in argv:
            out = "oidc-token\n"
        elif "logs" in argv:
            out = "api log line\n"
        elif argv[0] == "pytest":
            junit = next(a.split("=", 1)[1] for a in argv if a.startswith("--junitxml="))
            Path(junit).write_text(f'<testsuites><testsuite tests="{tests}" skipped="{skipped}"/></testsuites>')
            return subprocess.CompletedProcess(list(argv), code, stdout=None, stderr=None)
        return subprocess.CompletedProcess(list(argv), 0, stdout=out, stderr="")

    monkeypatch.setattr(e2e.lib, "run", run)
    monkeypatch.setattr(e2e.lib, "step", lambda msg, *_a, **_k: steps.append(msg))
    monkeypatch.setattr(e2e.lib, "port_forward", lambda *a, **k: contextlib.nullcontext())
    monkeypatch.setattr(e2e, "pytest_cmd", lambda: ["pytest"])
    target = SimpleNamespace(context="kind-test", rootfs_image=rootfs_image)
    e2e.check_ca76_minted_capability(tmp_path, target, "ate-env", "default-template", 17777, "ca-pem")
    return calls


def test_ca76_runs_the_test_with_a_token_of_the_bound_pod(monkeypatch, tmp_path):
    calls = _run_ca76(monkeypatch, tmp_path)
    token = calls[0][0]
    flag = lambda f: token[token.index(f) + 1]
    assert token[:6] == ("kubectl", "--context=kind-test", "-n", e2e.CA21_NS, "create", "token")
    assert token[6] == e2e.CA21_BOUND_SA
    assert flag("--audience") == e2e.CA21_AUDIENCE
    assert "--bound-object-name" not in token
    argv, env = calls[1]
    assert argv[0] == "pytest" and argv[1] == str(tmp_path / "clients/python/tests/e2e/test_full_stack.py")
    assert argv[argv.index("-k") + 1] == e2e.CA76_TEST == "test_ca76_kind_oidc_minted_capability"
    assert env["SUBSTRATE_ENV_AUTH_TOKEN"] == "oidc-token"
    assert env["ATE_ENV_CA76_PRINCIPAL"] == "oidc:cluster:system:serviceaccount:ate-env-ca21:ca21-bound"
    assert env["ATE_ENV_CA76_DENIED_ATESPACE"] == e2e.CA21_OTHER_ATESPACE
    assert env["ATE_ENV_API_TARGET"] == "https://127.0.0.1:17777"
    assert env["SUBSTRATE_ENV_TLS_SERVER_NAME"] == e2e.api_server_name("ate-env")
    assert env["ATE_ENV_ROOTFS_IMAGE"] == "py@sha256:abc" and env["ATE_ENV_TEMPLATE"] == "default-template"
    assert len(calls) == 2


@pytest.mark.parametrize(
    "result, want",
    [
        ({"code": 1}, "exited 1\nate-env-api logs:\napi log line"),
        ({"skipped": 1}, "ran 1 tests and skipped 1"),
        ({"tests": 0}, "ran 0 tests"),
    ],
)
def test_ca76_fails_on_a_failed_or_skipped_test(monkeypatch, tmp_path, result, want):
    steps = []
    with pytest.raises(RuntimeError, match=want) as exc:
        _run_ca76(monkeypatch, tmp_path, steps=steps, **result)
    # The token is a credential: it is in no step and in no error.
    assert "oidc-token" not in str(exc.value) + "".join(steps)


def test_ca76_does_not_run_without_a_rootfs_image(monkeypatch, tmp_path):
    steps = []
    assert _run_ca76(monkeypatch, tmp_path, rootfs_image=None, steps=steps) == []
    assert steps == ["WARNING: CA-76 NOT RUN: the echo server needs python3 from ATE_ENV_ROOTFS_IMAGE"]


def test_ca21_caller_pod_mounts_only_the_projected_token_and_the_trust_bundle():
    pod = e2e.ca21_caller_pod("p", "cli:img", "ca21-bound", "ate-env-api", ["server-info"])
    spec = pod["spec"]
    assert spec["automountServiceAccountToken"] is False
    mounts = {m["name"]: m["mountPath"] for m in spec["containers"][0]["volumeMounts"]}
    assert mounts == {"token": "/var/run/secrets/ca21", "servicedns-ca": "/run/servicedns-ca"}
    token = spec["volumes"][0]["projected"]["sources"][0]["serviceAccountToken"]
    assert token == {"audience": "ate-env-api", "expirationSeconds": 600, "path": "token"}
    bundle = spec["volumes"][1]["projected"]["sources"][0]["clusterTrustBundle"]
    assert bundle["signerName"] == "servicedns.podcert.ate.dev/identity" and bundle["path"] == "trust-bundle.pem"


@pytest.mark.parametrize(
    "name, result, want",
    [
        ("ca21-create", (1, "ate-env: env: permission denied: x\n"), "want 0"),
        ("ca21-other-atespace", (0, ""), "want an error"),
        ("ca21-other-atespace", (1, "ate-env: env: rpc error: code = Unauthenticated desc = x\n"), "missing"),
        # Denied in the other atespace, the bound principal's own: a policy bound to "*" would not say this.
        ("ca21-other-atespace", (1, 'ate-env: env: permission denied: principal "oidc:cluster:system:serviceaccount:ate-env-ca21:ca21-bound" may not use atespace "ate-env"\n'), "missing"),
        ("ca21-unbound", (1, 'ate-env: env: permission denied: principal "token:static" may not use atespace "ate-env"\n'), "missing"),
        ("ca21-wrong-audience", (0, ""), "want an error"),
        ("ca21-wrong-audience", (1, "ate-env: env: permission denied: x\n"), "missing"),
    ],
)
def test_ca21_fails_on_a_wrong_result(monkeypatch, name, result, want):
    fake = _CA21Kubectl({**CA21_OK, name: result})
    with pytest.raises(RuntimeError, match=f"CA-21: OIDC callers under the policy:\n.*{want}(.|\n)*ate-env-api logs:"):
        _run_ca21(monkeypatch, fake)
    # The delete pod runs whenever the create passed; the namespace still goes.
    assert ("ca21-delete" in fake.pods()) == (name != "ca21-create")
    assert fake.ca76 == []
    assert [a for a, _ in fake.calls][-1][2:5] == ("delete", "namespace", e2e.CA21_NS)


def test_ca21_fails_when_the_delete_fails(monkeypatch):
    fake = _CA21Kubectl({**CA21_OK, "ca21-delete": (1, "ate-env: env: not found: x\n")})
    with pytest.raises(RuntimeError, match="deletes .* want 0"):
        _run_ca21(monkeypatch, fake)


def test_ca21_failure_reads_exit_code_and_logs():
    assert e2e.ca21_failure("w", None, 0, "") is None
    assert e2e.ca21_failure("w", None, 1, "boom\n") == "w: exit 1 (boom), want 0"
    assert e2e.ca21_failure("w", ["A", "B"], 1, "A B") is None
    assert e2e.ca21_failure("w", ["A", "B"], 1, "A") == "w: exit 1 (A), missing ['B']"
    assert e2e.ca21_failure("w", ["A"], 0, "A") == "w: exit 0 (A), want an error with ['A']"


def test_ca19_hosts_entry_adds_and_removes_the_line(tmp_path):
    hosts = tmp_path / "hosts"
    hosts.write_text("127.0.0.1 localhost")
    with e2e.hosts_entry("ate-env-api.ns.svc", hosts):
        assert hosts.read_text() == "127.0.0.1 localhost\n127.0.0.1 ate-env-api.ns.svc\n"
    assert hosts.read_text() == "127.0.0.1 localhost\n"
    # A line that is there already stays after the block.
    hosts.write_text("127.0.0.1 ate-env-api.ns.svc\n")
    with e2e.hosts_entry("ate-env-api.ns.svc", hosts):
        pass
    assert hosts.read_text() == "127.0.0.1 ate-env-api.ns.svc\n"


def test_ca19_hosts_entry_uses_sudo_and_fails_loudly(monkeypatch, tmp_path):
    hosts = tmp_path / "hosts"
    hosts.write_text("")
    real_write = Path.write_text

    def denied(self, *a, **k):
        if self == hosts:
            raise PermissionError("denied")
        return real_write(self, *a, **k)

    calls = []

    def fake_run(*argv, input=None, check=True, **_kw):
        calls.append(argv)
        real_write(hosts, input)
        return subprocess.CompletedProcess(list(argv), 0, stdout="", stderr="")

    monkeypatch.setattr(Path, "write_text", denied)
    monkeypatch.setattr(e2e.lib, "run", fake_run)
    monkeypatch.setattr(e2e.shutil, "which", lambda name: "/usr/bin/sudo")
    with e2e.hosts_entry("ate-env-api.ns.svc", hosts):
        assert "127.0.0.1 ate-env-api.ns.svc" in hosts.read_text()
    assert hosts.read_text() == ""
    assert calls[0][:4] == ("sudo", "-n", "tee", str(hosts))

    monkeypatch.setattr(e2e.lib, "run", lambda *a, **k: subprocess.CompletedProcess(list(a), 1, stdout="", stderr="a password is required"))
    with pytest.raises(RuntimeError, match="password is required"), e2e.hosts_entry("ate-env-api.ns.svc", hosts):
        pass
    monkeypatch.setattr(e2e.shutil, "which", lambda name: None)
    with pytest.raises(RuntimeError, match="no sudo"), e2e.hosts_entry("ate-env-api.ns.svc", hosts):
        pass


def test_ca19_smoke_default_tls_preserves_preset_env(monkeypatch, tmp_path, capsys):
    import test_smoke as smoke

    pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
    deploy_res = {"returncode": 0, "stdout": "-tls-cert-file=/run/tls/tls.crt -tls-key-file=/run/tls/tls.key", "stderr": ""}
    bundle_calls = []

    def fake_run(*argv, **_kw):
        return subprocess.CompletedProcess(
            list(argv), deploy_res["returncode"], stdout=deploy_res["stdout"], stderr=deploy_res["stderr"]
        )

    def fake_bundle(target):
        bundle_calls.append(target.context)
        return pem

    monkeypatch.setattr(smoke.lib, "run", fake_run)
    monkeypatch.setattr(e2e, "servicedns_trust_bundle", fake_bundle)
    monkeypatch.setenv("KUBECTL_CONTEXT", "kind-test")
    monkeypatch.setenv("NAMESPACE", "team-a")

    # Plaintext deployment: returns bare host:port without touching TLS vars.
    deploy_res.update(returncode=0, stdout="-insecure-plaintext", stderr="")
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_CA_FILE", raising=False)
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_SERVER_NAME", raising=False)
    assert smoke._default_tls(monkeypatch, tmp_path / "plain", 17777) == "127.0.0.1:17777"
    assert "SUBSTRATE_ENV_TLS_CA_FILE" not in os.environ
    assert "SUBSTRATE_ENV_TLS_SERVER_NAME" not in os.environ
    assert bundle_calls == []
    assert capsys.readouterr().err == ""

    # Failing kubectl lookup: falls back to plaintext and prints the reason to stderr.
    deploy_res.update(returncode=1, stdout="", stderr='deployments.apps "ate-env-api" not found')
    assert smoke._default_tls(monkeypatch, tmp_path / "err", 17777) == "127.0.0.1:17777"
    assert 'deployments.apps "ate-env-api" not found' in capsys.readouterr().err
    assert bundle_calls == []

    # TLS deployment with no pre-set TLS vars: populates both from servicedns.
    deploy_res.update(returncode=0, stdout="-tls-cert-file=/run/tls/tls.crt", stderr="")
    d1 = tmp_path / "defaults"
    d1.mkdir()
    assert smoke._default_tls(monkeypatch, d1, 17777) == "https://127.0.0.1:17777"
    assert Path(os.environ["SUBSTRATE_ENV_TLS_CA_FILE"]).read_text() == pem
    assert os.environ["SUBSTRATE_ENV_TLS_SERVER_NAME"] == "ate-env-api.team-a.svc"
    assert bundle_calls == ["kind-test"]

    # TLS deployment (--api-tls=secret) with both pre-set: keeps both and skips cluster bundle lookup.
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", "/custom/ca.pem")
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", "api.custom.example")
    d2 = tmp_path / "preset-both"
    d2.mkdir()
    assert smoke._default_tls(monkeypatch, d2, 18888) == "https://127.0.0.1:18888"
    assert os.environ["SUBSTRATE_ENV_TLS_CA_FILE"] == "/custom/ca.pem"
    assert os.environ["SUBSTRATE_ENV_TLS_SERVER_NAME"] == "api.custom.example"
    assert bundle_calls == ["kind-test"]

    # Pre-set CA only: preserves CA (no bundle fetch) and defaults server name.
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_SERVER_NAME")
    d3 = tmp_path / "preset-ca"
    d3.mkdir()
    assert smoke._default_tls(monkeypatch, d3, 18888) == "https://127.0.0.1:18888"
    assert os.environ["SUBSTRATE_ENV_TLS_CA_FILE"] == "/custom/ca.pem"
    assert os.environ["SUBSTRATE_ENV_TLS_SERVER_NAME"] == "ate-env-api.team-a.svc"
    assert bundle_calls == ["kind-test"]

    # Pre-set server name only: preserves server name and fetches servicedns bundle.
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_CA_FILE")
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", "api.custom.example")
    d4 = tmp_path / "preset-name"
    d4.mkdir()
    assert smoke._default_tls(monkeypatch, d4, 18888) == "https://127.0.0.1:18888"
    assert Path(os.environ["SUBSTRATE_ENV_TLS_CA_FILE"]).read_text() == pem
    assert os.environ["SUBSTRATE_ENV_TLS_SERVER_NAME"] == "api.custom.example"
    assert bundle_calls == ["kind-test", "kind-test"]


@pytest.mark.parametrize(
    "addr, want",
    [
        ("127.0.0.1:17777", ("", "127.0.0.1", 17777)),
        ("https://127.0.0.1:17777", ("https://", "127.0.0.1", 17777)),
        ("https://ate-env-api.ate-env.svc", ("https://", "ate-env-api.ate-env.svc", 443)),
        ("https://ate-env-api.ate-env.svc/", ("https://", "ate-env-api.ate-env.svc", 443)),
        ("http://ate-env-api.ate-env.svc", ("http://", "ate-env-api.ate-env.svc", 80)),
        ("ate-env-api.ate-env.svc", ("", "ate-env-api.ate-env.svc", 80)),
        ("https://[::1]", ("https://", "::1", 443)),
        ("[::1]:17777", ("", "::1", 17777)),
    ],
)
def test_ca19_smoke_parse_api_addr(addr, want):
    import test_smoke as smoke

    assert smoke._parse_api_addr(addr) == want


@pytest.mark.parametrize("addr", ["dns:///host:7777", "ftp://host:7777"])
def test_ca19_smoke_parse_api_addr_rejects_other_schemes(addr):
    import test_smoke as smoke

    with pytest.raises(ValueError, match="unsupported API address scheme"):
        smoke._parse_api_addr(addr)


def test_ca19_roots_and_bundle_keeps_system_roots(monkeypatch, tmp_path):
    """CA-19: roots_and_bundle concatenates the system roots and the servicedns
    bundle so SSL_CERT_FILE still trusts public HTTPS endpoints."""
    nix_roots = tmp_path / "nix-roots.pem"
    nix_roots.write_text("-----BEGIN CERTIFICATE-----\nNIX\n-----END CERTIFICATE-----")
    ssl_roots = tmp_path / "ssl-roots.pem"
    ssl_roots.write_text("-----BEGIN CERTIFICATE-----\nSSL\n-----END CERTIFICATE-----\n")
    default_roots = tmp_path / "default-roots.pem"
    default_roots.write_text("-----BEGIN CERTIFICATE-----\nDEF\n-----END CERTIFICATE-----\n")
    bundle = "-----BEGIN CERTIFICATE-----\nSERVICEDNS\n-----END CERTIFICATE-----\n"

    monkeypatch.setenv("NIX_SSL_CERT_FILE", str(nix_roots))
    monkeypatch.setenv("SSL_CERT_FILE", str(ssl_roots))
    out1 = e2e.roots_and_bundle(bundle, tmp_path / "out1.pem")
    assert out1.read_text() == "-----BEGIN CERTIFICATE-----\nNIX\n-----END CERTIFICATE-----\n" + bundle

    monkeypatch.delenv("NIX_SSL_CERT_FILE")
    out2 = e2e.roots_and_bundle(bundle, tmp_path / "out2.pem")
    assert out2.read_text() == ssl_roots.read_text() + bundle

    monkeypatch.delenv("SSL_CERT_FILE")
    monkeypatch.setattr(e2e.ssl, "get_default_verify_paths", lambda: SimpleNamespace(cafile=str(default_roots)))
    out3 = e2e.roots_and_bundle(bundle, tmp_path / "out3.pem")
    assert out3.read_text() == default_roots.read_text() + bundle


def _router_deploy(args: list[str]) -> dict:
    return {
        "spec": {
            "selector": {"matchLabels": {"tier": "ingress", "app": "router-label"}},
            "template": {"spec": {"containers": [{"name": "envoy", "args": ["-c", "x"]}, {"name": "atenet-router", "args": list(args)}]}},
        }
    }


def test_rs32_router_args_patch_tests_and_sets_the_router_container():
    """RS-32: the patch names the router's container by index and fails on
    the server when its args changed since the read."""
    deploy = _router_deploy(["router"])
    path = "/spec/template/spec/containers/1/args"
    assert e2e.router_args_patch(deploy, ["router", "--route-timeout=30s"]) == [
        {"op": "test", "path": path, "value": ["router"]},
        {"op": "add", "path": path, "value": ["router", "--route-timeout=30s"]},
    ]
    with pytest.raises(RuntimeError, match="no container atenet-router"):
        e2e.router_args({"spec": {"template": {"spec": {"containers": [{"name": "envoy"}]}}}})


class _RSKubectl:
    """Scripted lib.run for check_rs_resumable_exec: the router Deployment
    with args that patches change, the test runs, and the logs. The first
    command that contains fail fails. A pytest run writes a JUnit report with
    one test, skipped when skip names it. Each pod list takes the next entry of
    router_pods, and None fails it."""

    def __init__(
        self,
        fail: str | None = None,
        args: list[str] | None = None,
        skip: str | None = None,
        router_pods: list[list[str] | None] | None = None,
    ):
        self.args = args or ["router", "--mode=ingress"]
        self.patched: list[list[str]] = []
        self.calls: list[tuple[list[str], dict | None]] = []
        self.fail = fail
        self.skip = skip
        self.router_pods = list(router_pods or [])

    def __call__(self, *argv, env=None, check=True, **_kw):
        argv = [str(a) for a in argv]
        self.calls.append((argv, env))
        out = ""
        if argv[:1] == ["kubectl"] and "get" in argv and "deploy" in argv:
            out = json.dumps(_router_deploy(self.args))
        elif argv[:1] == ["kubectl"] and "get" in argv and "pods" in argv:
            pods = self.router_pods.pop(0) if self.router_pods else []
            if pods is None:
                if check:
                    raise RuntimeError(f"Command failed: {' '.join(argv)}")
                return subprocess.CompletedProcess(argv, 1, stdout="", stderr="")
            out = " ".join(pods)
        elif argv[:1] == ["kubectl"] and "patch" in argv:
            test, add = json.loads(argv[argv.index("-p") + 1])
            assert test["value"] == self.args
            self.args = add["value"]
            self.patched.append(self.args)
        elif self.fail and any(self.fail in a for a in argv):
            self.fail = None
            raise RuntimeError(f"Command failed: {' '.join(argv)}")
        elif junit := next((a.removeprefix("--junitxml=") for a in argv if a.startswith("--junitxml=")), None):
            skipped = int(bool(self.skip) and self.skip in argv)
            Path(junit).write_text(f'<testsuites><testsuite name="pytest" tests="1" skipped="{skipped}"/></testsuites>')
        return subprocess.CompletedProcess(argv, 0, stdout=out, stderr="")

    def runs(self, what: str) -> list[tuple[list[str], dict | None]]:
        return [(a, e) for a, e in self.calls if any(what in x for x in a)]


def _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32: bool):
    @contextlib.contextmanager
    def fake_forward(context, ns, svc, port, target_port=7777):
        assert (context, ns, svc, port) == ("kind-test", "team-a", "svc/ate-env-api", 18080)
        yield f"127.0.0.1:{port}"

    monkeypatch.setattr(e2e.lib, "run", kubectl)
    monkeypatch.setattr(e2e.lib, "port_forward", fake_forward)
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
    monkeypatch.setattr(e2e.shutil, "which", lambda name: f"/bin/{name}" if name == "pytest" else None)
    monkeypatch.delenv("PYTEST_BIN", raising=False)
    if rs32:
        monkeypatch.setenv("RS32_ROUTE_TIMEOUT", "1")
    else:
        monkeypatch.delenv("RS32_ROUTE_TIMEOUT", raising=False)
    target = SimpleNamespace(context="kind-test")
    e2e.check_rs_resumable_exec(tmp_path, target, "team-a", "tmpl", 18080, "tok", "PEM")


def test_rs_phase_runs_the_resume_tests_over_tls_and_restores_the_router(monkeypatch, tmp_path):
    """RS-30 to RS-32: the phase runs the Go and Python resume tests over the
    TLS port-forward, then the RS-32 tests with the router's --route-timeout
    at 30s, and gives the router its args back."""
    kubectl = _RSKubectl()
    _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=True)
    tests = [(a, e) for a, e in kubectl.calls if e is not None]
    assert [next(x for x in a if x.startswith(("^", "test_"))) for a, _ in tests] == [
        e2e.RS_GO_TESTS, e2e.RS_PY_SUSPEND, e2e.RS32_GO_TEST, e2e.RS32_PY_TEST,
    ]
    for argv, env in tests:
        assert env["ATE_ENV_API_TARGET"] == "https://127.0.0.1:18080", argv
        assert env["SUBSTRATE_ENV_TLS_SERVER_NAME"] == "ate-env-api.team-a.svc", argv
        assert env["SUBSTRATE_ENV_AUTH_TOKEN"] == "tok", argv
        assert ("ATE_ENV_ROUTE_TIMEOUT" in env) == any("RouteTimeout" in a or "route_timeout" in a for a in argv), argv
    patches = kubectl.runs("--type=json")
    assert len(patches) == 2
    names = [a for a, _ in kubectl.calls]
    assert names.index(patches[0][0]) < names.index(tests[2][0]) < names.index(tests[3][0]) < names.index(patches[1][0])
    assert kubectl.patched[0] == ["router", "--mode=ingress", "--route-timeout=30s"]
    assert kubectl.args == ["router", "--mode=ingress"]
    assert len(kubectl.runs("rollout")) == 2


def test_rs_phase_fails_when_a_python_test_skips(monkeypatch, tmp_path):
    """RS-31: a Python resume test that skips (no OpenTelemetry SDK for its
    span) fails the phase, though pytest exits 0."""
    kubectl = _RSKubectl(skip=e2e.RS_PY_SUSPEND)
    with pytest.raises(RuntimeError, match="skipped 1"):
        _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=False)
    assert kubectl.runs("deploy/ate-env-api")


def test_rs_go_test_patterns_name_tests_that_exist():
    """RS-30 to RS-32: each name in the phase's -run patterns is a test of
    clients/go/resume_e2e_test.go, since go test exits 0 when -run matches
    nothing."""
    src = (Path(__file__).resolve().parents[2] / "clients/go/resume_e2e_test.go").read_text()
    names = [n for p in (e2e.RS_GO_TESTS, e2e.RS32_GO_TEST) for n in p.strip("^$()").split("|")]
    assert len(names) == 3
    for name in names:
        assert re.search(rf"^func {name}\(t \*testing\.T\)", src, re.MULTILINE), name


def test_rs_python_test_names_exist():
    """RS-31, RS-32: the phase's -k names are tests of test_full_stack.py."""
    src = (Path(__file__).resolve().parents[2] / "clients/python/tests/e2e/test_full_stack.py").read_text()
    for name in (e2e.RS_PY_SUSPEND, e2e.RS32_PY_TEST):
        assert re.search(rf"^(async )?def {name}\(", src, re.MULTILINE), name


def test_rs_phase_skips_rs32_without_the_variable(monkeypatch, tmp_path):
    """RS-32 is opt-in: without RS32_ROUTE_TIMEOUT=1 the phase runs the RS-30
    and RS-31 tests and leaves the router alone."""
    kubectl = _RSKubectl()
    _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=False)
    assert not kubectl.runs("patch") and not kubectl.runs("RouteTimeout") and not kubectl.runs("route_timeout")
    assert len(kubectl.runs(e2e.RS_GO_TESTS)) == len(kubectl.runs(e2e.RS_PY_SUSPEND)) == 1


def test_rs_phase_restores_the_router_and_prints_logs_on_a_failure(monkeypatch, tmp_path):
    kubectl = _RSKubectl(fail=e2e.RS32_GO_TEST)
    with pytest.raises(RuntimeError, match="RouteTimeout"):
        _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=True)
    assert kubectl.args == ["router", "--mode=ingress"]
    assert not kubectl.runs(e2e.RS32_PY_TEST)
    names = [a for a, _ in kubectl.calls]
    router_logs = next(a for a in names if "logs" in a and "deploy/atenet-router" in a)
    # The router's logs come from the pod that served the failed test, before
    # the restore replaces it.
    assert names.index(router_logs) < names.index(kubectl.runs("--type=json")[1][0])
    assert kubectl.runs("deploy/ate-env-api")


def test_rs32_restores_the_router_when_its_rollout_fails(monkeypatch, tmp_path):
    """RS-32: a rollout that fails after the patch still gets the args back."""
    kubectl = _RSKubectl(fail="rollout")
    with pytest.raises(RuntimeError, match="rollout"):
        _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=True)
    assert kubectl.args == ["router", "--mode=ingress"]
    assert not kubectl.runs(e2e.RS32_GO_TEST)


def test_rs32_refuses_a_router_that_sets_a_route_timeout(monkeypatch, tmp_path):
    """RS-32: a router left with --route-timeout by a killed run fails the
    phase, since restoring those args would keep the lowered timeout."""
    kubectl = _RSKubectl(args=["router", "--route-timeout=30s"])
    with pytest.raises(RuntimeError, match="already sets --route-timeout"):
        _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=True)
    assert not kubectl.runs("--type=json")


def test_rs32_waits_for_old_router_pods_to_delete_on_patch_and_restore(monkeypatch, tmp_path):
    """RS-32: waits for pre-rollout router pods to delete after rollout status
    on both patch and restore so pooled connections do not stay on draining pods."""
    kubectl = _RSKubectl(router_pods=[["atenet-router-old-1"], ["atenet-router-patched-1"]])
    _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=True)
    waits = kubectl.runs("--for=delete")
    assert len(waits) == 2
    assert "pod/atenet-router-old-1" in waits[0][0]
    assert "pod/atenet-router-patched-1" in waits[1][0]
    names = [a for a, _ in kubectl.calls]
    rollouts = kubectl.runs("rollout")
    tests = [(a, e) for a, e in kubectl.calls if e is not None]
    assert names.index(rollouts[0][0]) < names.index(waits[0][0]) < names.index(tests[2][0])
    # The two rollout commands are equal, thus index() finds the first only.
    rollout_idx = [i for i, a in enumerate(names) if "rollout" in a]
    assert len(rollout_idx) == len(rollouts) == 2
    assert rollout_idx[1] < names.index(waits[1][0])
    pod_lists = [a for a in names if "get" in a and "pods" in a]
    assert [a[a.index("-l") + 1] for a in pod_lists] == ["app=router-label,tier=ingress"] * 2


def test_rs32_restore_waits_for_the_patched_pods_only_after_a_failed_rollout(monkeypatch, tmp_path):
    """RS-32: after a failed rollout the original pod still runs and the
    restore keeps it, thus the restore waits for the patched pod only."""
    kubectl = _RSKubectl(fail="rollout", router_pods=[["old-1"], ["old-1", "patched-1"]])
    with pytest.raises(RuntimeError, match="rollout"):
        _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=True)
    assert kubectl.args == ["router", "--mode=ingress"]
    (wait,) = kubectl.runs("--for=delete")
    assert [a for a in wait[0] if a.startswith("pod/")] == ["pod/patched-1"]


def test_rs32_restores_the_router_when_the_pod_list_fails(monkeypatch, tmp_path):
    """RS-32: a failed pod list on the restore does not keep the lowered
    route timeout, and a failed one before the first patch ends the phase."""
    kubectl = _RSKubectl(router_pods=[["old-1"], None])
    _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=True)
    assert kubectl.args == ["router", "--mode=ingress"]
    assert len(kubectl.runs("--for=delete")) == 1

    kubectl = _RSKubectl(router_pods=[None])
    with pytest.raises(RuntimeError, match="pods"):
        _run_rs_phase(monkeypatch, tmp_path, kubectl, rs32=True)
    assert not kubectl.runs("--type=json")


# AT-33 and AT-34 (docs/plans/interactive-attach): real pty.fork() sessions
# against a fake ate-env script, with lib.run and lib.port_forward scripted.

_FAKE_ATTACH_PY = textwrap.dedent(
    """\
    import fcntl
    import json
    import os
    import resource
    import select
    import signal
    import struct
    import sys
    import termios
    import time
    import tty
    from pathlib import Path

    def read_winsz():
        rows, cols, _, _ = struct.unpack("HHHH", fcntl.ioctl(0, termios.TIOCGWINSZ, b"\\0" * 8))
        return [rows, cols]

    def write_all(data: bytes):
        view = memoryview(data)
        while view:
            view = view[os.write(1, view):]

    state_dir = Path(os.environ["FAKE_AT_DIR"])
    mode = os.environ.get("FAKE_AT_MODE", "ok")
    if mode == "hang_sigterm":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)

    # Read initial size right away, before registering SIGWINCH or entering raw mode.
    size = read_winsz()
    pending = None
    delay_left = 0
    winch_count = 0

    def on_winch(_signum, _frame):
        global size, pending, delay_left, winch_count
        winch_count += 1
        if mode == "ignore_winch":
            return
        if mode == "delay_winch":
            pending = read_winsz()
            delay_left = 2
            return
        size = read_winsz()

    signal.signal(signal.SIGWINCH, on_winch)

    # Record PID, argv, and selected env vars for parent assertions.
    with (state_dir / "pids").open("a", encoding="utf-8") as fh:
        fh.write(f"{os.getpid()}\\n")
    ca_path = os.environ.get("SUBSTRATE_ENV_TLS_CA_FILE")
    record = {
        "pid": os.getpid(),
        "ppid": os.getppid(),
        "argv": sys.argv[1:],
        "init_size": list(size),
        "api": os.environ.get("SUBSTRATE_ENV_API"),
        "ca_pem": Path(ca_path).read_text() if ca_path and Path(ca_path).is_file() else None,
        "server_name": os.environ.get("SUBSTRATE_ENV_TLS_SERVER_NAME"),
        "token": os.environ.get("SUBSTRATE_ENV_AUTH_TOKEN"),
        "has_token_file": "SUBSTRATE_ENV_AUTH_TOKEN_FILE" in os.environ,
    }
    with (state_dir / "sessions.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\\n")

    old_termios = termios.tcgetattr(0)
    tty.setraw(0)

    def restore():
        termios.tcsetattr(0, termios.TCSANOW, old_termios)

    if mode == "flood":
        while True:
            write_all(b"Z" * 1024)

    if mode == "long_output_fail":
        write_all(b"A" * 5000 + b"TAIL_MARKER\\r\\n")
        restore()
        os._exit(2)

    write_all(b"\\x1b[?2004hfake# ")
    if mode in ("hang_cmd", "hang_sigterm"):
        while True:
            time.sleep(1.0)

    exit_flag = state_dir / "exit_now"
    # Unexported shell variables. drop_state_on_resume loses them once the
    # environment has resumed, as a reconnect to a fresh shell would.
    shell_vars = {}
    buf = bytearray()
    while True:
        if exit_flag.exists():
            write_all(b"ate-env: session dropped\\r\\n")
            restore()
            os._exit(1)
        ready, _, _ = select.select([0], [], [], 0.02)
        if not ready:
            continue
        chunk = os.read(0, 1024)
        if not chunk:
            restore()
            os._exit(0)
        buf.extend(chunk)
        while b"\\n" in buf:
            raw_line, _, rest = buf.partition(b"\\n")
            buf = bytearray(rest)
            line = raw_line.rstrip(b"\\r").decode("utf-8", "replace")
            # Echo the typed line as a remote PTY shell does.
            write_all(raw_line + b"\\r\\n")
            if line == "stty size":
                if mode == "wrong_init_size":
                    write_all(b"24 80\\r\\n")
                elif mode == "csi_no_cr":
                    write_all(f"\\x1b[?2004l{size[0]} {size[1]}\\r\\n".encode())
                else:
                    if pending is not None:
                        if delay_left > 0:
                            delay_left -= 1
                        else:
                            size = pending
                            pending = None
                    write_all(f"\\x1b[?2004l\\r{size[0]} {size[1]}\\r\\n".encode())
            elif line == "at34_state=KEPT; printf 'AT34_BEFORE_%s\\\\n' \\"$at34_state\\"":
                shell_vars["at34_state"] = "KEPT"
                if mode != "echo_only":
                    write_all(b"\\x1b[?2004l\\rAT34_BEFORE_KEPT\\r\\n")
            elif line == "printf 'AT34_AFTER_%s\\\\n' \\"$at34_state\\"":
                if mode == "drop_state_on_resume" and (state_dir / "resumed").exists():
                    shell_vars.clear()
                value = shell_vars.get("at34_state", "")
                (state_dir / "after_seen.json").write_text(
                    json.dumps({
                        "suspended": (state_dir / "suspended").exists(),
                        "resumed": (state_dir / "resumed").exists(),
                    }),
                    encoding="utf-8",
                )
                out = f"AT34_AFTER_{value}\\r\\n".encode()
                if mode == "dup_after_immediate":
                    write_all(out + out)
                else:
                    write_all(b"\\x1b[?2004l\\r" + out)
            elif line.startswith("exit "):
                code = int(line.split()[1])
                if mode == "hang_exit":
                    while True:
                        time.sleep(1.0)
                if mode == "dup_after_late":
                    write_all(b"AT34_AFTER_KEPT\\r\\n")
                elif mode == "dup_before":
                    write_all(b"AT34_BEFORE_KEPT\\r\\n")
                if mode != "leave_raw":
                    restore()
                if mode == "wrong_exit":
                    os._exit(0 if code != 0 else 1)
                if mode == "signal_exit":
                    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
                    os.chdir(state_dir)
                    os.kill(os.getpid(), signal.SIGBUS)
                    time.sleep(5.0)
                (state_dir / f"winch_{os.getpid()}").write_text(str(winch_count), encoding="utf-8")
                os._exit(code)
            write_all(b"fake# ")
    """
)


def _write_fake_attach(tmp_path: Path) -> tuple[Path, Path]:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    script = tmp_path / "fake_attach.py"
    script.write_text(_FAKE_ATTACH_PY, encoding="utf-8")
    wrapper = tmp_path / "ate-env"
    # Invoke through /bin/sh to avoid shebang length limits, and pass -S to
    # skip site/.pth startup overhead under parallel pytest runs.
    wrapper.write_text('#!/bin/sh\nexec "$FAKE_AT_PYTHON" -S "$FAKE_AT_SCRIPT" "$@"\n', encoding="utf-8")
    wrapper.chmod(0o755)
    return wrapper, state_dir


def _open_fds() -> set[int]:
    fd_dir = next((p for p in (Path("/proc/self/fd"), Path("/dev/fd")) if p.is_dir()), None)
    if fd_dir is None:
        return set()
    # Filter after listdir closes its own opendir descriptor.
    live: set[int] = set()
    for name in os.listdir(fd_dir):
        fd = int(name)
        try:
            fcntl.fcntl(fd, fcntl.F_GETFD)
        except OSError:
            continue
        live.add(fd)
    return live


def _assert_children_reaped(state_dir: Path, *, min_count: int = 1) -> list[int]:
    pid_file = state_dir / "pids"
    pids = [int(line) for line in pid_file.read_text().splitlines() if line.strip()] if pid_file.exists() else []
    assert len(pids) >= min_count, f"expected at least {min_count} fake attach PIDs, got {pids}"
    sessions_file = state_dir / "sessions.jsonl"
    ppids = {
        rec["pid"]: rec["ppid"]
        for rec in (json.loads(line) for line in sessions_file.read_text().splitlines())
    } if sessions_file.exists() else {}
    for pid in pids:
        assert ppids.get(pid) == os.getpid(), f"pid {pid} was not a direct child (ppid={ppids.get(pid)})"
        with pytest.raises(ChildProcessError):
            os.waitpid(pid, os.WNOHANG)
    return pids


def _wait_for_zombie(pid: int, timeout: float = 2.0) -> None:
    """Waits until pid exits without reaping it."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            info = os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        except ChildProcessError:
            return
        if info is not None:
            return
        time.sleep(0.01)
    raise AssertionError(f"pid {pid} did not exit within {timeout}s")


class _ATRunner:
    """Scripts lib.run for check_at_attach and records calls and steps."""

    def __init__(
        self,
        state_dir: Path,
        *,
        statuses: list[str] | None = None,
        crash_reason: str = "",
        get_raw: str | None = None,
        fail_create: bool = False,
        fail_suspend: bool = False,
        fail_delete: bool = False,
        timeout_delete: bool = False,
        timeout_logs: bool = False,
        exit_on: str | None = None,
    ) -> None:
        self.state_dir = state_dir
        self.statuses = list(
            statuses
            if statuses is not None
            else ["ENVIRONMENT_STATUS_SUSPENDED", "ENVIRONMENT_STATUS_RESUMING", "ENVIRONMENT_STATUS_RUNNING"]
        )
        self.crash_reason = crash_reason
        self.get_raw = get_raw
        self.fail_create = fail_create
        self.fail_suspend = fail_suspend
        self.fail_delete = fail_delete
        self.timeout_delete = timeout_delete
        self.timeout_logs = timeout_logs
        self.exit_on = exit_on
        self.calls: list[tuple[list[str], dict[str, str] | None]] = []
        self.timeouts: list[float | None] = []
        self.steps: list[str] = []

    def _trigger_exit(self) -> None:
        (self.state_dir / "exit_now").write_text("1", encoding="utf-8")
        pid = int((self.state_dir / "pids").read_text().splitlines()[-1])
        _wait_for_zombie(pid)

    def __call__(self, *argv, env=None, check=True, timeout=None, **_kw):
        cmd = [str(a) for a in argv]
        self.calls.append((cmd, env))
        self.timeouts.append(timeout)
        if cmd[0] == "kubectl":
            if self.timeout_logs:
                raise RuntimeError("Command timed out after 30s: kubectl logs")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        verb = cmd[1]
        if verb == "create" and self.fail_create:
            raise RuntimeError("Command failed (1): create boom")
        if verb == "suspend":
            if self.fail_suspend:
                raise RuntimeError("Command failed (1): suspend boom")
            (self.state_dir / "suspended").write_text("1", encoding="utf-8")
            if self.exit_on == "suspend":
                self._trigger_exit()
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if verb == "get":
            if self.exit_on == "resume":
                self._trigger_exit()
            if self.get_raw is not None:
                return subprocess.CompletedProcess(cmd, 0, stdout=self.get_raw, stderr="")
            status = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
            if status == "ENVIRONMENT_STATUS_RUNNING":
                (self.state_dir / "resumed").write_text("1", encoding="utf-8")
            body = json.dumps({"status": status, "crash_reason": self.crash_reason})
            return subprocess.CompletedProcess(cmd, 0, stdout=body, stderr="")
        if verb == "delete" and self.timeout_delete:
            raise RuntimeError("Command timed out after 5s: ate-env delete")
        if verb == "delete" and self.fail_delete:
            if check:
                raise RuntimeError("Command failed (1): delete boom")
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="delete boom")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    def verbs(self) -> list[str]:
        return ["kubectl-logs" if c[0] == "kubectl" and "logs" in c else c[1] for c, _ in self.calls]


def _setup_at(
    monkeypatch,
    tmp_path: Path,
    *,
    mode: str = "ok",
    start_timeout: float = 5.0,
    step_timeout: float = 5.0,
    resume_timeout: float = 5.0,
    poll_interval: float = 0.02,
    stop_grace: float = 2.0,
    **runner_kw,
) -> tuple[Path, Path, _ATRunner]:
    wrapper, state_dir = _write_fake_attach(tmp_path)
    runner = _ATRunner(state_dir, **runner_kw)

    @contextlib.contextmanager
    def fake_forward(context, ns, svc, port, target_port=7777):
        assert (context, ns, svc, port) == ("kind-test", "team-a", "svc/ate-env-api", 18080)
        yield f"127.0.0.1:{port}"

    monkeypatch.setenv("FAKE_AT_PYTHON", sys.executable)
    monkeypatch.setenv("FAKE_AT_SCRIPT", str(tmp_path / "fake_attach.py"))
    monkeypatch.setenv("FAKE_AT_DIR", str(state_dir))
    monkeypatch.setenv("FAKE_AT_MODE", mode)
    monkeypatch.setattr(e2e.lib, "run", runner)
    monkeypatch.setattr(e2e.lib, "port_forward", fake_forward)
    monkeypatch.setattr(e2e.lib, "step", lambda msg, *_a, **_k: runner.steps.append(msg))
    monkeypatch.setattr(e2e, "AT_START_TIMEOUT", start_timeout)
    monkeypatch.setattr(e2e, "AT_STEP_TIMEOUT", step_timeout)
    monkeypatch.setattr(e2e, "AT_RESUME_TIMEOUT", resume_timeout)
    monkeypatch.setattr(e2e, "AT_POLL_INTERVAL", poll_interval)
    monkeypatch.setattr(e2e, "AT_RESUME_POLL_INTERVAL", poll_interval)
    monkeypatch.setattr(e2e, "AT_STOP_GRACE", stop_grace)
    return wrapper, state_dir, runner


def _run_at(wrapper: Path, *, token: str = "secret-at-token", ca_pem: str = "PEM-BUNDLE") -> None:
    e2e.check_at_attach(SimpleNamespace(context="kind-test"), wrapper, "team-a", "tmpl", 18080, token, ca_pem)


@pytest.mark.parametrize("mode", ["delay_winch", "csi_no_cr"])
def test_at33_and_at34_check_at_attach_passes_over_tls_and_cleans_up(monkeypatch, tmp_path, mode):
    """AT-33 and AT-34: runs both steps under real pty.fork() with TLS and auth
    env, strips SUBSTRATE_ENV_AUTH_TOKEN_FILE, delivers a real SIGWINCH, waits
    for resume after suspend, deletes the environment, and leaks no fds."""
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", "/stale/token")
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, mode=mode)
    fds_before = _open_fds()
    _run_at(wrapper)
    assert _open_fds() == fds_before

    pids = _assert_children_reaped(state_dir, min_count=2)
    assert len(pids) == 2
    assert int((state_dir / f"winch_{pids[0]}").read_text()) >= 1

    assert runner.verbs() == ["create", "suspend", "get", "get", "get", "delete"]
    assert runner.timeouts[0] == 5.0 and runner.timeouts[1] == 5.0 and runner.timeouts[-1] == 5.0
    assert all(t is not None and 0 < t <= 5.0 for t in runner.timeouts[2:5])
    endpoint = "https://127.0.0.1:18080"
    create_cmd, create_env = runner.calls[0]
    env_id = create_cmd[2]
    assert env_id.startswith("at-attach-")
    assert create_cmd == [str(wrapper), "create", env_id, "--api", endpoint, "--atespace", "team-a", "--template", "tmpl"]
    assert runner.calls[1][0] == [str(wrapper), "suspend", env_id, "--api", endpoint, "--atespace", "team-a"]
    assert runner.calls[2][0] == [str(wrapper), "get", env_id, "--json", "--api", endpoint, "--atespace", "team-a"]
    assert runner.calls[-1][0] == [str(wrapper), "delete", env_id, "--api", endpoint, "--atespace", "team-a"]
    assert create_env is not None
    assert "SUBSTRATE_ENV_AUTH_TOKEN_FILE" not in create_env

    sessions = [json.loads(line) for line in (state_dir / "sessions.jsonl").read_text().splitlines()]
    assert len(sessions) == 2
    for rec in sessions:
        assert rec["argv"] == [env_id, "attach", "--api", endpoint, "--atespace", "team-a"]
        assert rec["init_size"] == [30, 100]
        assert rec["api"] == endpoint
        assert rec["ca_pem"] == "PEM-BUNDLE"
        assert rec["server_name"] == "ate-env-api.team-a.svc"
        assert rec["token"] == "secret-at-token"
        assert rec["has_token_file"] is False
        assert "secret-at-token" not in rec["argv"]

    assert json.loads((state_dir / "after_seen.json").read_text()) == {"suspended": True, "resumed": True}
    assert any(
        "ENVIRONMENT_STATUS_SUSPENDED -> ENVIRONMENT_STATUS_RESUMING -> ENVIRONMENT_STATUS_RUNNING" in s
        for s in runner.steps
    )
    assert "secret-at-token" not in "".join(runner.steps)


def test_at33_fails_on_wrong_initial_size(monkeypatch, tmp_path):
    """AT-33: fails immediately when initial stty size differs from 30 100."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, mode="wrong_init_size")
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=r"AT-33: initial stty size printed '24 80', want '30 100'"):
        _run_at(wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert runner.verbs() == ["create", "delete", "kubectl-logs"]


def test_at33_fails_when_resize_is_ignored(monkeypatch, tmp_path):
    """AT-33: fails when stty size stays 30 100 after TIOCSWINSZ to 40x120."""
    wrapper, state_dir, runner = _setup_at(
        monkeypatch, tmp_path, mode="ignore_winch", step_timeout=0.8, poll_interval=0.05
    )
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=r"AT-33:.*40 120"):
        _run_at(wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert runner.verbs() == ["create", "delete", "kubectl-logs"]


@pytest.mark.parametrize(
    "mode, want",
    [
        ("wrong_exit", r"AT-33: attach ended with exit code 0, want exit code 7"),
        ("signal_exit", r"AT-33: attach ended with signal \d+, want exit code 7"),
    ],
)
def test_at33_fails_on_wrong_exit_code_or_signal(monkeypatch, tmp_path, mode, want):
    """AT-33: rejects a wrong exit code and a signal death (including SIGBUS)."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, mode=mode)
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=want):
        _run_at(wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert runner.verbs() == ["create", "delete", "kubectl-logs"]


def test_at33_fails_when_termios_is_not_restored(monkeypatch, tmp_path):
    """AT-33: detects a PTY left in raw mode after attach exits 7."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, mode="leave_raw")
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=r"AT-33: PTY termios changed: before=.*, after=.*"):
        _run_at(wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert runner.verbs() == ["create", "delete", "kubectl-logs"]


@pytest.mark.parametrize(
    "mode, want",
    [
        ("hang_cmd", r"AT-33: initial stty size: timed out.*status: still running"),
        ("hang_sigterm", r"AT-33: initial stty size: timed out.*status: still running"),
        ("hang_exit", r"AT-33: exit 7: timed out waiting for attach to exit.*status: still running"),
    ],
)
def test_at33_timeout_kills_and_reaps_child_and_closes_fds(monkeypatch, tmp_path, mode, want):
    """AT-33: timeouts terminate (or SIGKILL) and reap the child and close fds."""
    wrapper, state_dir, runner = _setup_at(
        monkeypatch, tmp_path, mode=mode, step_timeout=0.8, stop_grace=0.15
    )
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=want):
        _run_at(wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert runner.verbs() == ["create", "delete", "kubectl-logs"]


def test_at33_bounds_diagnostics_and_output_limit(monkeypatch, tmp_path):
    """AT-33: truncates long PTY output in errors and rejects runaway output."""
    wrapper, state_dir, _ = _setup_at(monkeypatch, tmp_path, mode="long_output_fail")
    fds_before = _open_fds()
    with pytest.raises(RuntimeError) as exc_info:
        _run_at(wrapper)
    msg = str(exc_info.value)
    assert "earlier bytes omitted" in msg
    assert "TAIL_MARKER" in msg
    assert "exit code 2" in msg
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)

    flood_dir = tmp_path / "flood"
    flood_dir.mkdir()
    wrapper2, state_dir2, _ = _setup_at(monkeypatch, flood_dir, mode="flood", stop_grace=0.2)
    monkeypatch.setattr(e2e, "AT_MAX_OUTPUT_BYTES", 8192)
    with pytest.raises(RuntimeError, match=r"PTY output exceeded 8192 bytes"):
        _run_at(wrapper2)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir2)


def test_at33_create_delete_and_exec_errors(monkeypatch, tmp_path):
    """AT-33: skips delete on create failure, warns without masking on cleanup
    failure or timeout, fails on happy-path delete error, and reports missing
    binary execve failure with exit code 127."""
    wrapper, _, runner = _setup_at(monkeypatch, tmp_path, fail_create=True)
    with pytest.raises(RuntimeError, match="create boom"):
        _run_at(wrapper)
    assert runner.verbs() == ["create", "kubectl-logs"]
    assert runner.timeouts == [5.0, e2e.AT_CLI_TIMEOUT]

    del_dir = tmp_path / "del"
    del_dir.mkdir()
    wrapper2, state_dir2, runner2 = _setup_at(monkeypatch, del_dir, mode="wrong_init_size", fail_delete=True)
    with pytest.raises(RuntimeError, match="initial stty size printed '24 80'"):
        _run_at(wrapper2)
    _assert_children_reaped(state_dir2)
    assert any("WARNING: AT: deleting" in s and "delete boom" in s for s in runner2.steps)

    to_dir = tmp_path / "timeout"
    to_dir.mkdir()
    wrapper3, state_dir3, runner3 = _setup_at(
        monkeypatch, to_dir, mode="wrong_init_size", timeout_delete=True, timeout_logs=True
    )
    with pytest.raises(RuntimeError, match="initial stty size printed '24 80'"):
        _run_at(wrapper3)
    _assert_children_reaped(state_dir3)
    assert any("WARNING: AT: deleting" in s and "timed out" in s for s in runner3.steps)
    assert any("WARNING: AT: reading ate-env-api logs failed" in s for s in runner3.steps)

    happy_dir = tmp_path / "happy-del"
    happy_dir.mkdir()
    wrapper4, state_dir4, runner4 = _setup_at(monkeypatch, happy_dir, fail_delete=True)
    with pytest.raises(RuntimeError, match=r"AT: deleting at-attach-.* failed \(exit 1: delete boom\)"):
        _run_at(wrapper4)
    _assert_children_reaped(state_dir4, min_count=2)
    assert runner4.verbs()[-2:] == ["delete", "kubectl-logs"]

    missing = tmp_path / "does-not-exist"
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=r"exit code 127.*pty child setup/exec failed"):
        _run_at(missing)
    assert _open_fds() == fds_before


def test_at33_main_runs_check_at_attach_after_rs_and_before_ca21(monkeypatch):
    """AT-33 and AT-34: main() joins the harbor executor before check_at_attach
    and runs check_at_attach between check_rs_resumable_exec and run_reporter."""
    order: list[str] = []

    class _FakeFuture:
        def result(self):
            order.append("harbor_result")
            return ["pytest"], "/bin"

    class _FakeExecutor:
        def __init__(self, max_workers):
            assert max_workers == 1

        def submit(self, *_a):
            return _FakeFuture()

        def shutdown(self, wait=True):
            assert wait is True
            order.append("executor_shutdown")

    class _FakeTarget:
        rootfs_image = None
        nonroot_image = "curl"

        def __init__(self, **_kw):
            pass

        def provision(self):
            order.append("provision")

        def teardown(self):
            order.append("teardown")

    monkeypatch.setattr(sys, "argv", ["e2e.py"])
    monkeypatch.delenv("HARBOR_PYTEST_BIN", raising=False)
    monkeypatch.delenv("TG39_TEMPLATE_GC", raising=False)
    monkeypatch.setattr(e2e.shutil, "which", lambda name: "/bin/nix" if name == "nix" else None)
    monkeypatch.setattr(e2e.concurrent.futures, "ThreadPoolExecutor", _FakeExecutor)
    monkeypatch.setattr(e2e, "KindTarget", _FakeTarget)
    monkeypatch.setattr(e2e.lib, "run", lambda *a, **k: subprocess.CompletedProcess(list(a), 0, "", ""))
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
    monkeypatch.setattr(e2e, "locate_substrate", lambda _r: Path("/sub"))
    monkeypatch.setattr(e2e, "pick_port", lambda: 18080)
    monkeypatch.setattr(e2e, "build_cli_tools", lambda *_a: (Path("/bin/kubectl-ate"), Path("/bin/ate-env")))
    monkeypatch.setattr(e2e, "build_images", lambda *_a: {"reporter": "rep", "guest": "g"})
    monkeypatch.setattr(e2e, "deploy_manifests", lambda *_a, **_kw: "tok")
    monkeypatch.setattr(e2e, "servicedns_trust_bundle", lambda *_a: "pem")
    at_calls: list[tuple] = []
    for name in (
        "check_mh5_security_context",
        "check_mh13_network_policy",
        "check_mh4_pod_security_restricted",
        "run_tests",
        "check_rs_resumable_exec",
        "run_reporter",
        "check_ca21_oidc_policy",
    ):
        monkeypatch.setattr(e2e, name, lambda *_a, _n=name: order.append(_n))

    def record_at(*args):
        order.append("check_at_attach")
        at_calls.append(args)

    monkeypatch.setattr(e2e, "check_at_attach", record_at)
    monkeypatch.setenv("NAMESPACE", "team-a")
    monkeypatch.setenv("TEMPLATE_NAME", "tmpl")

    e2e.main()
    assert len(at_calls) == 1
    assert isinstance(at_calls[0][0], _FakeTarget)
    assert at_calls[0][1:] == (Path("/bin/ate-env"), "team-a", "tmpl", 18080, "tok", "pem")
    assert order.count("executor_shutdown") == 1
    assert (
        order.index("harbor_result")
        < order.index("executor_shutdown")
        < order.index("check_rs_resumable_exec")
        < order.index("check_at_attach")
        < order.index("run_reporter")
        < order.index("check_ca21_oidc_policy")
        < order.index("teardown")
    )


def _run_at34_only(monkeypatch, wrapper: Path) -> None:
    monkeypatch.setattr(e2e, "_check_at33_pty_session", lambda *_a: None)
    _run_at(wrapper)


def test_at34_passes_when_environment_is_already_running_after_suspend(monkeypatch, tmp_path):
    """AT-34: accepts a fast resume where the first get after suspend already
    reports ENVIRONMENT_STATUS_RUNNING."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, statuses=["ENVIRONMENT_STATUS_RUNNING"])
    fds_before = _open_fds()
    _run_at34_only(monkeypatch, wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert runner.verbs() == ["create", "suspend", "get", "delete"]
    assert json.loads((state_dir / "after_seen.json").read_text()) == {"suspended": True, "resumed": True}


@pytest.mark.parametrize(
    "mode, marker",
    [
        ("dup_after_immediate", "AT34_AFTER_KEPT"),
        ("dup_after_late", "AT34_AFTER_KEPT"),
        ("dup_before", "AT34_BEFORE_KEPT"),
    ],
)
def test_at34_fails_on_duplicate_output(monkeypatch, tmp_path, mode, marker):
    """AT-34: rejects duplicate markers arriving immediately, at exit, or replayed."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, mode=mode)
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=rf"AT-34: marker {marker} appeared 2 times, want 1"):
        _run_at34_only(monkeypatch, wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert "delete" in runner.verbs() and runner.verbs()[-1] == "kubectl-logs"


def test_at34_fails_when_shell_state_is_lost_on_resume(monkeypatch, tmp_path):
    """AT-34: fails when the shell after the resume lacks the variable set
    before the suspend, even though the CLI stays alive and each marker line
    prints once."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, mode="drop_state_on_resume")
    fds_before = _open_fds()
    with pytest.raises(
        RuntimeError,
        match=r"AT-34: shell state lost across SuspendEnvironment: printed AT34_AFTER_, want AT34_AFTER_KEPT",
    ):
        _run_at34_only(monkeypatch, wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert json.loads((state_dir / "after_seen.json").read_text()) == {"suspended": True, "resumed": True}
    assert "delete" in runner.verbs() and runner.verbs()[-1] == "kubectl-logs"


def test_at34_echoed_command_does_not_match_marker(monkeypatch, tmp_path):
    """AT-34: echoed printf command lines cannot satisfy the marker wait."""
    assert e2e.AT34_BEFORE_MARKER not in e2e.AT34_BEFORE_CMD
    assert e2e.AT34_AFTER_MARKER not in e2e.AT34_AFTER_CMD
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, mode="echo_only", step_timeout=0.8)
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=r"AT-34: output before suspend: timed out") as exc_info:
        _run_at34_only(monkeypatch, wrapper)
    assert "AT34_BEFORE_%s" in str(exc_info.value)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert "suspend" not in runner.verbs()
    assert runner.verbs() == ["create", "delete", "kubectl-logs"]


@pytest.mark.parametrize(
    "exit_on, want",
    [
        ("suspend", r"AT-34: attach exited during SuspendEnvironment.*exit code 1.*session dropped"),
        ("resume", r"AT-34: attach exited while waiting for resume after SuspendEnvironment.*exit code 1"),
    ],
)
def test_at34_fails_when_attach_exits_during_suspend_or_resume(monkeypatch, tmp_path, exit_on, want):
    """AT-34: fails when attach exits during SuspendEnvironment or resume wait."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, exit_on=exit_on)
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=want):
        _run_at34_only(monkeypatch, wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert not (state_dir / "after_seen.json").exists()
    assert "delete" in runner.verbs() and runner.verbs()[-1] == "kubectl-logs"


@pytest.mark.parametrize(
    "kw, want",
    [
        ({"fail_suspend": True}, r"suspend boom"),
        (
            {"statuses": ["ENVIRONMENT_STATUS_SUSPENDED", "ENVIRONMENT_STATUS_CRASHED"], "crash_reason": "oom"},
            r"AT-34: environment .* became ENVIRONMENT_STATUS_CRASHED \(oom\)",
        ),
        (
            {"statuses": ["ENVIRONMENT_STATUS_DELETING"]},
            r"AT-34: environment .* became ENVIRONMENT_STATUS_DELETING",
        ),
        (
            {"statuses": ["ENVIRONMENT_STATUS_SUSPENDED"], "resume_timeout": 0.1},
            r"AT-34: environment .* did not return to ENVIRONMENT_STATUS_RUNNING",
        ),
        ({"get_raw": "{bad"}, r"AT-34: ate-env get .* is invalid JSON"),
        ({"get_raw": "[]"}, r"AT-34: ate-env get .* is invalid JSON: got list, want object"),
    ],
)
def test_at34_fails_on_suspend_or_resume_error(monkeypatch, tmp_path, kw, want):
    """AT-34: fails loudly on suspend failure, crash, resume timeout, or bad JSON."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, **kw)
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=want) as exc_info:
        _run_at34_only(monkeypatch, wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert "delete" in runner.verbs() and runner.verbs()[-1] == "kubectl-logs"
    assert "secret-at-token" not in str(exc_info.value) + "".join(runner.steps)


@pytest.mark.parametrize(
    "mode, want",
    [
        ("wrong_exit", r"AT-34: attach ended with exit code 1, want exit code 0"),
        ("signal_exit", r"AT-34: attach ended with signal \d+, want exit code 0"),
    ],
)
def test_at34_fails_on_wrong_exit_code_or_signal(monkeypatch, tmp_path, mode, want):
    """AT-34: rejects a nonzero exit code or signal death after exit 0."""
    wrapper, state_dir, runner = _setup_at(monkeypatch, tmp_path, mode=mode)
    fds_before = _open_fds()
    with pytest.raises(RuntimeError, match=want):
        _run_at34_only(monkeypatch, wrapper)
    assert _open_fds() == fds_before
    _assert_children_reaped(state_dir)
    assert "delete" in runner.verbs() and runner.verbs()[-1] == "kubectl-logs"


# TG-39 (docs/plans/ate-env-api/template-gc.md): scheduled Kind E2E check for
# missing-digest derived templates (caller-deleted and TTL-expired) sharing one
# wait, with a fake clock and scripted lib.run.

_TG39_BASE_EPOCH = datetime(2026, 12, 27, 1, 0, 0, tzinfo=UTC)
_TG39_TOKEN = "secret-tg39-token"
_TG39_PEM = "-----BEGIN CERTIFICATE-----\nTG39\n-----END CERTIFICATE-----\n"


def _tg39_rfc3339_nano(dt: datetime, *, nanos: str = "123456789") -> str:
    base = dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{base}.{nanos}Z" if nanos else f"{base}Z"


class _TG39Clock:
    """Keeps time.time, time.monotonic, and time.sleep aligned in TG-39 tests."""

    def __init__(self, start: datetime = _TG39_BASE_EPOCH) -> None:
        self.start = start
        self.offset = 0.0
        self.sleeps: list[float] = []
        self.port_forward_open = False
        self.slept_with_port_forward = False

    def now_dt(self) -> datetime:
        return self.start + timedelta(seconds=self.offset)

    def time(self) -> float:
        return self.now_dt().timestamp()

    def monotonic(self) -> float:
        return 1000.0 + self.offset

    def sleep(self, seconds: float) -> None:
        assert seconds >= 0
        if self.port_forward_open:
            self.slept_with_port_forward = True
        self.sleeps.append(seconds)
        self.offset += seconds


@dataclass
class _TG39Cluster:
    """Simulates kubectl-ate, kubectl, ate-env, and the create-env subprocess."""

    clock: _TG39Clock
    ns: str = "team-a"
    tmpl: str = "tmpl"
    mode: str = "failed"
    golden_error_text: str = "GoldenActorCrashed: golden actor crashed before its snapshot was taken: MANIFEST_UNKNOWN"
    golden_crash_text: str = "MANIFEST_UNKNOWN"
    epoch_enabled_offset: float = -300.0
    epoch_heartbeat_offset: float = -60.0
    epoch_missing: bool = False
    epoch_delete_at: float | None = None
    epoch_reset_at: float | None = None
    freeze_heartbeat_at: float | None = None
    backward_heartbeat_at: float | None = None
    heartbeat_override_at_gc: float | None = None
    preexisting_prefix: str | None = None
    preexisting_actors: tuple[str, ...] = ()
    preexisting_configmaps: tuple[str, ...] = ()
    last_used_offset: float = 0.0
    create_time_offset: float = 0.0
    omit_create_time: bool = False
    expire_time_offset: float = 0.0
    create_gap: float = 1.0
    golden_appear_at: float | None = 10.0
    golden_fail_at: float = 75.0
    ttl_expire_at: float | None = 210.0
    ttl_deadline_failed_at: float | None = None
    gc_at: float | None = 1380.0
    gc_at_by_label: dict[str, float | None] = field(default_factory=dict)
    omit_template: str | None = None
    empty_uid: bool = False
    duplicate_uid: bool = False
    omit_record: bool = False
    record_uid_mismatch: bool = False
    replace_record_uid_at: float | None = None
    keep_del_env_after_delete: bool = False
    omit_ttl_env: bool = False
    empty_ttl_actor_uid: bool = False
    omit_ttl_cm: bool = False
    omit_ttl_expire_time: bool = False
    ttl_cm_uid_mismatch: bool = False
    ttl_cm_null_labels: bool = False
    unexpected_golden_tag_at: float | None = None
    delete_time_at: float | None = None
    gc_deleting_at: float | None = None
    drop_record_at: float | None = None
    drop_golden_at: float | None = None
    replace_uid_at: float | None = None
    gc_failed_at: float | None = None
    keep_leftover: tuple[str, str] | None = None
    reappear_a_at: float | None = None
    drop_base_at: float | None = None
    fail_create_a: bool = False
    fail_create_b: bool = False
    create_already_exists: str | None = None
    bad_create_response: str | None = None
    omit_delete_log: str | None = None
    delete_log_in_previous: bool = False
    log_failures: int = 0
    poll_faults: list[tuple[float, str, str]] = field(default_factory=list)
    fail_diag_and_cleanup: bool = False
    fail_all_polls_after: float | None = None

    calls: list[dict] = field(default_factory=list, init=False)
    steps: list[str] = field(default_factory=list, init=False)
    created: dict[str, dict] = field(default_factory=dict, init=False)
    deleted_by_cli: set[str] = field(default_factory=set, init=False)
    port_forward_opens: int = field(default=0, init=False)
    polled_with_port_forward: bool = field(default=False, init=False)
    seen_ca_pems: list[str] = field(default_factory=list, init=False)

    def _is_gc_done(self, label: str) -> bool:
        t = self.gc_at_by_label.get(label, self.gc_at)
        return t is not None and self.clock.offset >= t

    def _maybe_fault(self, kind: str, cmd: list[str], capture: bool):
        if not capture:
            return None
        if self.fail_all_polls_after is not None and self.clock.offset >= self.fail_all_polls_after:
            raise RuntimeError(f"Command failed (1): persistent {kind} outage")
        for idx, (min_t, target_kind, fault) in enumerate(self.poll_faults):
            if self.clock.offset >= min_t and target_kind == kind:
                self.poll_faults.pop(idx)
                if fault == "error":
                    raise RuntimeError(f"Command failed (1): transient {kind} reset")
                return subprocess.CompletedProcess(cmd, 0, stdout=fault, stderr="")
        return None

    def _templates_json(self) -> str:
        t = self.clock.offset
        items = []
        if self.drop_base_at is None or t < self.drop_base_at:
            items.append({"metadata": {"name": self.tmpl, "uid": "uid-base"}})
        if self.preexisting_prefix is not None:
            items.append({"metadata": {"name": f"{self.tmpl}-{self.preexisting_prefix}", "uid": "uid-old"}})
        for label, info in self.created.items():
            if self.omit_template == label:
                continue
            reappeared = label == "a" and self.reappear_a_at is not None and t >= self.reappear_a_at
            if self._is_gc_done(label) and self.keep_leftover != (label, "template") and not reappeared:
                continue
            uid = "" if (self.empty_uid and label == "a") else info["uid"]
            if self.replace_uid_at is not None and t >= self.replace_uid_at and label == "a":
                uid = "uid-replaced"
            meta: dict = {"name": info["template"], "uid": uid}
            if not (self.omit_create_time and label == "a"):
                meta["createTime"] = _tg39_rfc3339_nano(info["create_time"])
            if self.delete_time_at is not None and t >= self.delete_time_at and label == "a":
                meta["deleteTime"] = _tg39_rfc3339_nano(self.clock.now_dt())
            golden: dict = {}
            if self.unexpected_golden_tag_at is not None and t >= self.unexpected_golden_tag_at and label == "a":
                golden["goldenTag"] = {"name": info["uid"]}
            elif self.mode == "failed" and t >= self.golden_fail_at:
                golden["errorMessage"] = self.golden_error_text
            items.append({"metadata": meta, "status": {"goldenSnapshotStatus": golden}})
        return json.dumps({"actorTemplates": items} if items else {})

    def _actors_json(self) -> str:
        t = self.clock.offset
        items = [{"metadata": {"name": name, "uid": f"uid-{name}"}} for name in self.preexisting_actors]
        for label, info in self.created.items():
            if label == "a":
                present = info["id"] not in self.deleted_by_cli or self.keep_del_env_after_delete
            else:
                present = not self.omit_ttl_env and (self.ttl_expire_at is None or t < self.ttl_expire_at)
            if self._is_gc_done(label) and self.keep_leftover == (label, "env"):
                present = True
            if present:
                actor_uid = "" if (self.empty_ttl_actor_uid and label == "b") else info["actor_uid"]
                items.append({
                    "metadata": {"name": info["id"], "uid": actor_uid},
                    "status": {"state": "ACTOR_STATE_SUSPENDED"},
                })
            if self.golden_appear_at is not None and t >= self.golden_appear_at:
                if self.drop_golden_at is not None and t >= self.drop_golden_at and label == "a":
                    continue
                if self._is_gc_done(label) and self.keep_leftover != (label, "golden_actor"):
                    continue
                if self.mode == "failed" and t >= self.golden_fail_at:
                    status = {"state": "ACTOR_STATE_CRASHED", "crash": {"message": self.golden_crash_text}}
                else:
                    status = {"state": "ACTOR_STATE_SUSPENDED"}
                items.append({"metadata": {"name": info["uid"], "uid": f"actor-{info['uid']}"}, "status": status})
        return json.dumps({"actors": items} if items else {})

    def _tags_json(self) -> str:
        items = [
            {"metadata": {"name": info["uid"], "uid": f"tag-{info['uid']}"}}
            for label, info in self.created.items()
            if self._is_gc_done(label) and self.keep_leftover == (label, "golden_tag")
        ]
        return json.dumps({"tags": items} if items else {})

    def _heartbeat_offset(self, t: float) -> float:
        hb_off = self.epoch_heartbeat_offset
        if hb_off > -(e2e.TG39_MAX_SWEEP_INTERVAL_SECONDS + e2e.TG39_SWEEP_GRACE_SECONDS) and t >= 300.0:
            hb_off = (t // 300.0) * 300.0
        if self.freeze_heartbeat_at is not None and t >= self.freeze_heartbeat_at:
            hb_off = min(hb_off, self.freeze_heartbeat_at)
        if self.backward_heartbeat_at is not None and t >= self.backward_heartbeat_at:
            hb_off = 100.0
        if self.heartbeat_override_at_gc is not None and self.gc_at is not None and t >= self.gc_at:
            hb_off = self.heartbeat_override_at_gc
        return hb_off

    def _configmaps_json(self) -> str:
        t = self.clock.offset
        items = []
        if not self.epoch_missing and (self.epoch_delete_at is None or t < self.epoch_delete_at):
            en_off = self.epoch_reset_at if (self.epoch_reset_at is not None and t >= self.epoch_reset_at) else self.epoch_enabled_offset
            items.append({
                "metadata": {"name": e2e.TG39_EPOCH_CONFIGMAP},
                "data": {
                    "enabled_since": _tg39_rfc3339_nano(self.clock.start + timedelta(seconds=en_off)),
                    "heartbeat": _tg39_rfc3339_nano(self.clock.start + timedelta(seconds=self._heartbeat_offset(t))),
                },
            })
        items.extend({"metadata": {"name": name}, "data": {}} for name in self.preexisting_configmaps)
        for label, info in self.created.items():
            if not (self.omit_record and label == "a"):
                dropped = self.drop_record_at is not None and t >= self.drop_record_at and label == "a"
                gc_gone = self._is_gc_done(label) and self.keep_leftover != (label, "record")
                if not dropped and not gc_gone:
                    rec_uid = "wrong-uid" if (self.record_uid_mismatch and label == "a") else info["uid"]
                    if self.replace_record_uid_at is not None and t >= self.replace_record_uid_at and label == "a":
                        rec_uid = "drifted-uid"
                    data = {"uid": rec_uid, "last_used": _tg39_rfc3339_nano(info["last_used"])}
                    if self.gc_deleting_at is not None and t >= self.gc_deleting_at and label == "a":
                        data["gc"] = "deleting"
                    if self.gc_failed_at is not None and t >= self.gc_failed_at and label == "a":
                        data["gc"] = "failed"
                        data["delete_failures"] = "5"
                    items.append({
                        "metadata": {
                            "name": f"ate-env-tmpl.{self.ns}.{info['template']}",
                            "labels": {e2e.TG39_TEMPLATE_LABEL: self.ns},
                        },
                        "data": data,
                    })
            if label == "b" and not self.omit_ttl_cm:
                env_cm_present = self.ttl_expire_at is None or t < self.ttl_expire_at
                if self._is_gc_done(label) and self.keep_leftover == ("b", "env_record"):
                    env_cm_present = True
                if env_cm_present:
                    labels: dict[str, str] | None = {e2e.TG39_ENV_LABEL: self.ns, e2e.TG39_DEADLINE_LABEL: "true"}
                    if self.ttl_cm_null_labels:
                        labels = None
                    elif self.ttl_deadline_failed_at is not None and t >= self.ttl_deadline_failed_at:
                        labels[e2e.TG39_DEADLINE_LABEL] = "failed"
                    data = {"uid": "other-actor-uid" if self.ttl_cm_uid_mismatch else info["actor_uid"]}
                    if not self.omit_ttl_expire_time:
                        data["expire_time"] = _tg39_rfc3339_nano(info["expire_time"])
                    items.append({
                        "metadata": {"name": f"ate-env.{self.ns}.{info['id']}", "labels": labels},
                        "data": data,
                    })
        return json.dumps({"items": items})

    def _delete_log_lines(self) -> str:
        lines = [
            "unrelated startup line",
            "environment store: the deadline sweep deleted 1 environments, error: <nil>",
        ]
        for label, info in self.created.items():
            if self.omit_delete_log == label:
                continue
            lines.append(
                f"INFO template GC: deleted derived template atespace={self.ns} "
                f"template={info['template']} uid={info['uid']} reason=failed"
            )
        return "\n".join(lines) + "\n"

    def __call__(self, *argv, input=None, env=None, capture=True, check=True, timeout=None, **_kw):
        cmd = [str(a) for a in argv]
        self.calls.append({
            "cmd": cmd,
            "input": input,
            "env": env,
            "capture": capture,
            "timeout": timeout,
            "t": self.clock.offset,
            "pf_open": self.clock.port_forward_open,
        })
        if cmd[:2] == [sys.executable, "-c"]:
            assert self.clock.port_forward_open
            req = json.loads(input)
            self.seen_ca_pems.append(Path(env["SUBSTRATE_ENV_TLS_CA_FILE"]).read_text())
            label = "a" if req["time_to_live"] is None else "b"
            if (label == "a" and self.fail_create_a) or (label == "b" and self.fail_create_b):
                self.created[label] = {"id": req["id"], "req": req}
                raise RuntimeError("Command timed out after 60s: create")
            if label == self.create_already_exists:
                # Like lib.run: a nonzero exit raises only with check=True.
                stderr = f"ALREADY_EXISTS: actor {req['id']} already exists"
                if check:
                    raise RuntimeError(f"Command failed (3): create\n{stderr}")
                return subprocess.CompletedProcess(cmd, 3, stdout="", stderr=stderr)
            if label == "b":
                self.clock.offset += self.create_gap
            digest = req["rootfs_image"].split("@sha256:", 1)[1]
            now = self.clock.now_dt()
            uid = "uid-shared" if self.duplicate_uid else f"uid-{label}"
            self.created[label] = {
                "id": req["id"],
                "req": req,
                "digest": digest,
                "template": f"{req['template']}-{digest[:12]}",
                "uid": uid,
                "actor_uid": f"env-uid-{label}",
                "last_used": now + timedelta(seconds=self.last_used_offset),
                "create_time": now + timedelta(seconds=self.create_time_offset),
                "expire_time": now + timedelta(seconds=(req["time_to_live"] or 0) + self.expire_time_offset),
            }
            if self.bad_create_response is not None and label == "a":
                return subprocess.CompletedProcess(cmd, 0, stdout=self.bad_create_response, stderr="")
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"id": req["id"], "atespace": req["atespace"]}), stderr=""
            )
        if cmd[0] == "/bin/ate-env" and cmd[1] == "delete":
            assert self.clock.port_forward_open
            self.deleted_by_cli.add(cmd[2])
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if not capture and self.fail_diag_and_cleanup:
            raise RuntimeError("Command timed out after 30s: diag")
        if cmd[0] == "/bin/kubectl-ate" and cmd[2:4] == ["delete", "actor"]:
            if self.fail_diag_and_cleanup:
                raise RuntimeError("Command timed out after 30s: cleanup")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if cmd[0] == "kubectl" and "logs" in cmd:
            if not capture:
                return subprocess.CompletedProcess(cmd, 0, stdout=None, stderr=None)
            if "--previous" in cmd:
                out = self._delete_log_lines() if self.delete_log_in_previous else ""
                return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")
            if self.log_failures > 0:
                self.log_failures -= 1
                raise RuntimeError("Command failed (1): transient logs error")
            out = "" if self.delete_log_in_previous else self._delete_log_lines()
            return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")
        if cmd[0] == "kubectl" and "get" in cmd and "pods" in cmd and not capture:
            return subprocess.CompletedProcess(cmd, 0, stdout=None, stderr=None)
        if capture and self.clock.port_forward_open:
            self.polled_with_port_forward = True
        for kind, match, builder in (
            ("templates", cmd[0] == "/bin/kubectl-ate" and cmd[2:4] == ["get", "actor-template"], self._templates_json),
            ("actors", cmd[0] == "/bin/kubectl-ate" and cmd[2:4] == ["get", "actor"], self._actors_json),
            ("tags", cmd[0] == "/bin/kubectl-ate" and cmd[2:4] == ["get", "tag"], self._tags_json),
            ("configmaps", cmd[0] == "kubectl" and "get" in cmd and "configmap" in cmd, self._configmaps_json),
        ):
            if match:
                if (fault := self._maybe_fault(kind, cmd, capture)) is not None:
                    return fault
                return subprocess.CompletedProcess(cmd, 0, stdout=builder() if capture else None, stderr="")
        raise AssertionError(f"unexpected command: {cmd}")

    def diag_calls(self) -> list[list[str]]:
        return [c["cmd"] for c in self.calls if not c["capture"]]


def _assert_tg39_diagnostics_dumped(cluster: _TG39Cluster) -> None:
    diags = cluster.diag_calls()
    assert any("pods" in c and "wide" in c for c in diags)
    assert any("actor-template" in c for c in diags)
    assert any("actor" in c for c in diags)
    assert any("tag" in c for c in diags)
    assert any(e2e.TG39_EPOCH_CONFIGMAP in c for c in diags)
    assert any(e2e.TG39_TEMPLATE_LABEL in c for c in diags)
    assert any(e2e.TG39_ENV_LABEL in c for c in diags)
    assert any("logs" in c and "deploy/ate-env-api" in c and "--tail=300" in c and "--previous" not in c for c in diags)
    assert any("logs" in c and "--previous" in c and "--pod-running-timeout=5s" in c for c in diags)


def _setup_tg39(monkeypatch, **cluster_kw) -> tuple[_TG39Clock, _TG39Cluster]:
    clock = _TG39Clock()
    cluster = _TG39Cluster(clock, **cluster_kw)

    @contextlib.contextmanager
    def fake_forward(context, ns, svc, port, target_port=7777):
        assert (context, ns, svc, port, target_port) == ("kind-test", "team-a", "svc/ate-env-api", 18080, 7777)
        cluster.port_forward_opens += 1
        clock.port_forward_open = True
        try:
            yield f"127.0.0.1:{port}"
        finally:
            clock.port_forward_open = False

    monkeypatch.delenv("PYTEST_BIN", raising=False)
    monkeypatch.setattr(e2e.time, "time", clock.time)
    monkeypatch.setattr(e2e.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(e2e.time, "sleep", clock.sleep)
    monkeypatch.setattr(e2e.lib, "run", cluster)
    monkeypatch.setattr(e2e.lib, "port_forward", fake_forward)
    monkeypatch.setattr(e2e.lib, "step", lambda msg, *_a, **_k: cluster.steps.append(msg))
    return clock, cluster


def _run_tg39(tmp_path: Path) -> None:
    target = SimpleNamespace(context="kind-test", registry="localhost:5001")
    e2e.check_tg39_template_gc(
        tmp_path, target, Path("/bin/kubectl-ate"), Path("/bin/ate-env"),
        "team-a", "tmpl", 18080, _TG39_TOKEN, _TG39_PEM,
    )


@pytest.mark.parametrize("template_gc", [None, False, True])
def test_tg39_deploy_manifests_flags(monkeypatch, template_gc):
    """TG-39: deploy_manifests omits template GC flags by default and adds 1h
    idle and 20m failed idle alongside --environment-metadata when enabled."""
    piped: list[list[str]] = []
    global_viewer_calls: list[tuple] = []

    def fake_run(*argv, **_kw):
        out = ""
        if "get" in argv and "secret" in argv:
            out = "dG9rZW4="
        elif "get" in argv and "endpointslice" in argv:
            out = json.dumps({"endpoints": [{"addresses": ["172.18.0.2"]}], "ports": [{"port": 6443}]})
        elif "get" in argv and "actor-template" in argv:
            out = json.dumps({"actorTemplates": []})
        return subprocess.CompletedProcess(list(argv), 0, stdout=out, stderr="")

    def fake_pipe(p_argv, c_argv, **_kw):
        piped.append(list(p_argv))
        return subprocess.CompletedProcess(list(c_argv), 0, stdout="", stderr="")

    monkeypatch.setattr(e2e.lib, "run", fake_run)
    monkeypatch.setattr(e2e.lib, "pipe", fake_pipe)
    monkeypatch.setattr(e2e.lib, "step", lambda *_a, **_k: None)
    monkeypatch.setattr(e2e, "ensure_global_viewer_binding", lambda *a: global_viewer_calls.append(a))
    monkeypatch.setattr(e2e, "wait_golden", lambda *_a, **_k: None)

    kwargs = {} if template_gc is None else {"template_gc": template_gc}
    e2e.deploy_manifests(
        SimpleNamespace(context="kind-test"), Path("kubectl-ate"), Path("ate-env"),
        "ate-env", "default-template",
        {"api": "api:img", "worker": "worker:img", "guest": "guest:img"},
        **kwargs,
    )
    manifest_cmd = next(c for c in piped if c[:2] == ["ate-env", "manifest"] and "--api-image" in c)
    assert "--environment-metadata" in manifest_cmd
    assert ["ate-env", "manifest", "access-policy", "--namespace", "ate-env"] in piped
    assert len(global_viewer_calls) == 1
    gc_flags = [a for a in manifest_cmd if a.startswith("--api-template-gc-")]
    want = ["--api-template-gc-idle=1h", "--api-template-gc-failed-idle=20m"] if template_gc is True else []
    assert gc_flags == want


@pytest.mark.parametrize("env_val, expect_run", [(None, False), ("0", False), ("1", True)])
def test_tg39_main_skips_by_default_and_runs_before_ca21_when_enabled(monkeypatch, env_val, expect_run):
    """TG-39: main() enables template GC and runs check_tg39_template_gc only
    when TG39_TEMPLATE_GC=1, after run_reporter and before CA-21 redeploys."""
    order: list[str] = []
    steps: list[str] = []
    deploy_kwargs: list[dict] = []
    tg39_calls: list[tuple] = []

    class _FakeTarget:
        rootfs_image = None
        nonroot_image = "curl"

        def __init__(self, **_kw):
            pass

        def provision(self):
            order.append("provision")

        def teardown(self):
            order.append("teardown")

    monkeypatch.setattr(sys, "argv", ["e2e.py"])
    monkeypatch.setenv("HARBOR_PYTEST_BIN", "/bin/pytest")
    if env_val is None:
        monkeypatch.delenv("TG39_TEMPLATE_GC", raising=False)
    else:
        monkeypatch.setenv("TG39_TEMPLATE_GC", env_val)
    monkeypatch.setattr(e2e, "resolve_harbor_runner", lambda _r: (["pytest"], "/bin"))
    monkeypatch.setattr(e2e, "KindTarget", _FakeTarget)
    monkeypatch.setattr(e2e.lib, "run", lambda *a, **k: subprocess.CompletedProcess(list(a), 0, "", ""))
    monkeypatch.setattr(e2e.lib, "step", lambda msg, *_a, **_k: steps.append(msg))
    monkeypatch.setattr(e2e, "locate_substrate", lambda _r: Path("/sub"))
    monkeypatch.setattr(e2e, "pick_port", lambda: 18080)
    monkeypatch.setattr(e2e, "build_cli_tools", lambda *_a: (Path("/bin/kubectl-ate"), Path("/bin/ate-env")))
    monkeypatch.setattr(e2e, "build_images", lambda *_a: {"reporter": "rep", "guest": "g"})
    monkeypatch.setattr(e2e, "servicedns_trust_bundle", lambda *_a: "pem")
    monkeypatch.setattr(e2e, "deploy_manifests", lambda *_a, **kw: (deploy_kwargs.append(kw), "tok")[1])
    for name in (
        "check_mh5_security_context",
        "check_mh13_network_policy",
        "check_mh4_pod_security_restricted",
        "run_tests",
        "check_rs_resumable_exec",
        "check_at_attach",
        "run_reporter",
        "check_ca21_oidc_policy",
    ):
        monkeypatch.setattr(e2e, name, lambda *_a, _n=name: order.append(_n))
    monkeypatch.setattr(
        e2e, "check_tg39_template_gc", lambda *a: (order.append("check_tg39_template_gc"), tg39_calls.append(a))
    )
    monkeypatch.setenv("NAMESPACE", "team-a")
    monkeypatch.setenv("TEMPLATE_NAME", "tmpl")

    e2e.main()
    assert deploy_kwargs == [{"template_gc": expect_run}]
    if expect_run:
        assert len(tg39_calls) == 1
        assert tg39_calls[0][2:] == (
            Path("/bin/kubectl-ate"), Path("/bin/ate-env"), "team-a", "tmpl", 18080, "tok", "pem"
        )
        assert order.index("run_reporter") < order.index("check_tg39_template_gc") < order.index("check_ca21_oidc_policy")
    else:
        assert tg39_calls == []
        assert any("TG-39: skipped; set TG39_TEMPLATE_GC=1" in s for s in steps)


@pytest.mark.parametrize("ttl", [None, 180])
def test_tg39_create_env_script_calls_client_with_and_without_ttl(monkeypatch, tmp_path, ttl):
    """TG-39: _tg39_create_env matches ate_env_rl.Client.create's signature,
    honors PYTEST_BIN, and keeps the bearer token out of argv and stdin."""
    from ate_env_rl import Client as RealClient

    stub_dir = tmp_path / "stub"
    stub_dir.mkdir()
    record_file = tmp_path / "call.json"
    (stub_dir / "ate_env_rl.py").write_text(
        textwrap.dedent(
            """\
            import json, os
            from pathlib import Path
            from types import SimpleNamespace

            class RpcError(Exception):
                pass

            class Client:
                def __init__(self, endpoint):
                    self.endpoint = endpoint
                async def __aenter__(self):
                    return self
                async def __aexit__(self, *_a):
                    data = json.loads(Path(os.environ["FAKE_RECORD"]).read_text())
                    data["closed"] = True
                    Path(os.environ["FAKE_RECORD"]).write_text(json.dumps(data))
                async def create(self, env_id, **kwargs):
                    Path(os.environ["FAKE_RECORD"]).write_text(json.dumps({
                        "endpoint": self.endpoint,
                        "id": env_id,
                        "kwargs": kwargs,
                        "token": os.environ.get("SUBSTRATE_ENV_AUTH_TOKEN"),
                    }))
                    return SimpleNamespace(id=env_id, atespace=kwargs["atespace"])
            """
        ),
        encoding="utf-8",
    )
    venv_bin = tmp_path / "venv" / "bin"
    venv_bin.mkdir(parents=True)
    fake_pytest = venv_bin / "pytest"
    fake_pytest.write_text("#!/bin/sh\n", encoding="utf-8")
    fake_py = venv_bin / "python3"
    fake_py.symlink_to(sys.executable)
    monkeypatch.setenv("PYTEST_BIN", str(fake_pytest))

    real_run = e2e.lib.run
    seen: list[tuple[list[str], str | None]] = []

    def spy_run(*argv, **kw):
        seen.append(([str(a) for a in argv], kw.get("input")))
        return real_run(*argv, **kw)

    monkeypatch.setattr(e2e.lib, "run", spy_run)
    case = e2e._tg39_make_case("test", "a390", "01234567", "localhost:5001", "team-a", "tmpl")
    cli_env = dict(os.environ, PYTHONPATH=str(stub_dir), FAKE_RECORD=str(record_file), SUBSTRATE_ENV_AUTH_TOKEN=_TG39_TOKEN)
    e2e._tg39_create_env("https://127.0.0.1:18080", "team-a", "tmpl", case, cli_env, time_to_live=ttl)

    assert len(seen) == 1
    argv, stdin_text = seen[0]
    assert argv[0] == str(fake_py)
    assert _TG39_TOKEN not in " ".join(argv)
    assert _TG39_TOKEN not in (stdin_text or "")
    rec = json.loads(record_file.read_text(encoding="utf-8"))
    assert rec["endpoint"] == "https://127.0.0.1:18080"
    assert rec["id"] == case.env_id
    assert rec["kwargs"] == {
        "atespace": "team-a",
        "template_name": "tmpl",
        "template_atespace": "team-a",
        "rootfs_image": case.image,
        "time_to_live": ttl,
    }
    inspect.signature(RealClient.create).bind(None, rec["id"], **rec["kwargs"])
    assert hasattr(RealClient, "__aenter__") and hasattr(RealClient, "__aexit__")
    assert rec["token"] == _TG39_TOKEN
    assert rec["closed"] is True


@pytest.mark.parametrize("code, refused", [("ALREADY_EXISTS", True), ("UNAVAILABLE", False)])
def test_tg39_create_env_script_reports_already_exists_as_refusal(monkeypatch, tmp_path, code, refused):
    """TG-39: the create subprocess turns RpcError(ALREADY_EXISTS) into a
    refusal that marks the case so cleanup skips it; any other RPC error stays
    an uncertain failure that keeps cleanup."""
    import grpc
    from ate_env_rl import RpcError as RealRpcError

    assert RealRpcError("x", grpc.StatusCode.ALREADY_EXISTS).code == grpc.StatusCode.ALREADY_EXISTS
    stub_dir = tmp_path / "stub"
    stub_dir.mkdir()
    (stub_dir / "ate_env_rl.py").write_text(
        textwrap.dedent(
            """\
            import os
            import grpc

            class RpcError(Exception):
                def __init__(self, message, code=None):
                    super().__init__(message)
                    self.code = code

            class Client:
                def __init__(self, endpoint):
                    pass
                async def __aenter__(self):
                    return self
                async def __aexit__(self, *_a):
                    pass
                async def create(self, env_id, **kwargs):
                    raise RpcError(f"actor {env_id} exists", grpc.StatusCode[os.environ["FAKE_CODE"]])
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.delenv("PYTEST_BIN", raising=False)
    case = e2e._tg39_make_case("test", "a390", "01234567", "localhost:5001", "team-a", "tmpl")
    cli_env = dict(os.environ, PYTHONPATH=str(stub_dir), FAKE_CODE=code)
    want = "was refused with ALREADY_EXISTS" if refused else r"failed \(exit 1\)"
    with pytest.raises(RuntimeError, match=want):
        e2e._tg39_create_env("https://127.0.0.1:18080", "team-a", "tmpl", case, cli_env, time_to_live=None)
    assert case.create_refused is refused


@pytest.mark.parametrize(
    "err_text, crash_text, null_labels",
    [
        ("GoldenActorCrashed: MANIFEST_UNKNOWN: manifest unknown", "MANIFEST_UNKNOWN", False),
        ("GoldenActorCrashed: pull failed with HTTP 404", "", True),
    ],
)
def test_tg39_passes_both_cases_with_one_shared_wait(monkeypatch, tmp_path, err_text, crash_text, null_labels):
    """TG-39: runs caller-delete and TTL-no-delete together with distinct
    missing digests, closes port-forward before polling, never deletes case (b),
    and shares one wait below 2 * F."""
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", "/stale/token")
    clock, cluster = _setup_tg39(
        monkeypatch, gc_at=1380.0, golden_error_text=err_text,
        golden_crash_text=crash_text, ttl_cm_null_labels=null_labels,
    )
    ttl_fn_calls: list[str] = []
    real_ttl_fn = e2e.check_tg39_template_gc_ttl_no_delete

    def spy_ttl_fn(*args, **kwargs):
        ttl_fn_calls.append(args[3].env_id)
        return real_ttl_fn(*args, **kwargs)

    monkeypatch.setattr(e2e, "check_tg39_template_gc_ttl_no_delete", spy_ttl_fn)
    _run_tg39(tmp_path)

    a, b = cluster.created["a"], cluster.created["b"]
    assert re.fullmatch(r"[0-9a-f]{64}", a["digest"]) and re.fullmatch(r"[0-9a-f]{64}", b["digest"])
    assert a["digest"] != b["digest"] and a["digest"][:12] != b["digest"][:12] and a["template"] != b["template"]
    assert a["req"]["rootfs_image"].startswith("localhost:5001/ate-env-guest@sha256:")
    assert b["req"]["rootfs_image"].startswith("localhost:5001/ate-env-guest@sha256:")
    assert a["req"]["time_to_live"] is None
    assert b["req"]["time_to_live"] == e2e.TG39_ENV_TTL_SECONDS
    assert ttl_fn_calls == [b["id"]]

    # Case (a) is deleted once by the caller; case (b) is never deleted.
    assert cluster.deleted_by_cli == {a["id"]}
    assert not any("delete" in c["cmd"] and b["id"] in c["cmd"] for c in cluster.calls)

    # One short-lived port-forward, closed before any poll or sleep.
    assert cluster.port_forward_opens == 1
    assert not cluster.polled_with_port_forward
    assert not clock.slept_with_port_forward
    assert cluster.seen_ca_pems == [_TG39_PEM, _TG39_PEM]

    # Both cases share one wait, using the 60s idle interval in the quiet middle
    # and sleeping before the first TTL re-poll (no duplicate poll at t=1.0).
    assert 1380.0 <= clock.offset <= 1380.0 + e2e.TG39_POLL_INTERVAL
    assert clock.offset < 2 * e2e.TG39_FAILED_IDLE_SECONDS
    assert e2e.TG39_IDLE_POLL_INTERVAL in clock.sleeps
    tmpl_poll_times = [c["t"] for c in cluster.calls if c["capture"] and c["cmd"][2:4] == ["get", "actor-template"]]
    assert tmpl_poll_times.count(1.0) == 1

    # Bounded timeouts, TLS/auth env, no token leaks, no failure diagnostics.
    assert all(c["timeout"] is not None and c["timeout"] > 0 for c in cluster.calls)
    for c in cluster.calls:
        assert _TG39_TOKEN not in " ".join(c["cmd"])
        assert _TG39_TOKEN not in (c["input"] or "")
        if c["env"] is not None:
            assert c["env"]["SUBSTRATE_ENV_AUTH_TOKEN"] == _TG39_TOKEN
            assert "SUBSTRATE_ENV_AUTH_TOKEN_FILE" not in c["env"]
            assert c["env"]["SUBSTRATE_ENV_TLS_SERVER_NAME"] == "ate-env-api.team-a.svc"
            assert c["env"]["REPO_ROOT"] == str(tmp_path)
    joined_steps = "\n".join(cluster.steps)
    assert _TG39_TOKEN not in joined_steps
    assert "both cases collected in failed mode" in joined_steps
    assert f"template={a['template']} uid={a['uid']} reason=failed" in joined_steps
    assert f"template={b['template']} uid={b['uid']} reason=failed" in joined_steps
    assert "unrelated startup line" not in joined_steps
    assert "sweep heartbeat updated" in joined_steps
    assert cluster.diag_calls() == []


def test_tg39_effective_last_use_and_timestamp_bounds(monkeypatch, tmp_path):
    """TG-39: effective_last_use takes max(last_used, enabled_since), and
    failed-mode deadline ignores create_time within the create window."""
    case = e2e._tg39_make_case("caller-delete", "a390", "01234567", "localhost:5001", "team-a", "tmpl")
    case.create_started_utc = _TG39_BASE_EPOCH
    case.create_finished_utc = _TG39_BASE_EPOCH + timedelta(seconds=10)
    last_used = _TG39_BASE_EPOCH + timedelta(seconds=1)
    enabled_since = _TG39_BASE_EPOCH + timedelta(seconds=4)
    create_time = _TG39_BASE_EPOCH + timedelta(seconds=9)
    snap = e2e._TG39Snapshot(
        templates={case.template: {"metadata": {"name": case.template, "uid": "u1", "createTime": _tg39_rfc3339_nano(create_time, nanos="")}}},
        actors={},
        tags={},
        configmaps={case.record_name: {"data": {"uid": "u1", "last_used": _tg39_rfc3339_nano(last_used, nanos="")}}},
        observed_utc=_TG39_BASE_EPOCH + timedelta(seconds=10),
    )
    e2e._tg39_verify_case_created(case, snap, enabled_since)
    assert case.effective_last_use == enabled_since
    assert case.eligible_at() == enabled_since + timedelta(seconds=e2e.TG39_FAILED_IDLE_SECONDS)
    assert case.deadline_at() == case.eligible_at() + timedelta(
        seconds=e2e.TG39_MAX_SWEEP_INTERVAL_SECONDS + e2e.TG39_SWEEP_GRACE_SECONDS
    )

    # Deletion in the 60s RPC grace passes when the sweep heartbeat started
    # within F + 5m30s, and fails when the heartbeat started after F + 5m30s.
    _setup_tg39(monkeypatch, gc_at=1560.0, heartbeat_override_at_gc=1525.0)
    _run_tg39(tmp_path)

    _, cluster = _setup_tg39(monkeypatch, gc_at=1560.0, heartbeat_override_at_gc=1550.0)
    with pytest.raises(RuntimeError, match="outside expected sweep window"):
        _run_tg39(tmp_path)
    _assert_tg39_diagnostics_dumped(cluster)


@pytest.mark.parametrize(
    "kw, want",
    [
        ({"epoch_missing": True}, r"epoch ConfigMap ate-env-template-gc does not exist yet"),
        ({"epoch_heartbeat_offset": -500.0}, r"epoch heartbeat .* is stale"),
        ({"epoch_enabled_offset": 100.0}, r"enabled_since .* is in the future"),
        ({"preexisting_prefix": "a390deadbeef"}, r"already exists before create"),
        ({"omit_template": "a"}, r"caller-delete derived template .* was not created"),
        ({"omit_template": "b"}, r"ttl-no-delete derived template .* was not created"),
        ({"empty_uid": True}, r"derived template .* has no uid"),
        ({"duplicate_uid": True}, r"both derived templates share uid"),
        ({"omit_create_time": True}, r"metadata\.createTime is missing or empty"),
        ({"create_time_offset": 100.0}, r"metadata\.createTime .* outside expected window"),
        ({"last_used_offset": -100.0}, r"last_used .* outside expected window"),
        ({"last_used_offset": 100.0}, r"last_used .* outside expected window"),
        ({"omit_record": True}, r"template record ConfigMap .* is missing"),
        ({"record_uid_mismatch": True}, r"template record .* has uid 'wrong-uid'"),
        ({"keep_del_env_after_delete": True}, r"still exists after caller delete"),
        ({"omit_ttl_env": True}, r"environment actor .* was missing after create"),
        ({"empty_ttl_actor_uid": True}, r"environment actor .* has no uid"),
        ({"omit_ttl_cm": True}, r"deadline ConfigMap .* is missing after create"),
        ({"omit_ttl_expire_time": True}, r"expire_time is missing or empty"),
        ({"expire_time_offset": -60.0}, r"expire_time .* outside expected window"),
        ({"expire_time_offset": 60.0}, r"expire_time .* outside expected window"),
        ({"ttl_cm_uid_mismatch": True}, r"deadline ConfigMap .* has uid 'other-actor-uid'"),
        ({"golden_appear_at": None}, r"golden actor .* was never observed"),
        ({"mode": "stuck"}, r"did not enter failed mode"),
        (
            {"golden_error_text": "GoldenActorCrashed: NAME_UNKNOWN", "golden_crash_text": "NAME_UNKNOWN"},
            r"failed without a missing-digest error",
        ),
        (
            {"golden_error_text": "GoldenActorCrashed: connection refused", "golden_crash_text": "dial tcp"},
            r"failed without a missing-digest error",
        ),
        ({"unexpected_golden_tag_at": 60.0}, r"built unexpected golden tag"),
        ({"bad_create_response": '{"id": "wrong", "atespace": "team-a"}'}, r"CreateEnvironment returned"),
        ({"bad_create_response": "{bad"}, r"printed invalid JSON"),
        ({"bad_create_response": "[]"}, r"printed invalid JSON"),
    ],
)
def test_tg39_fails_when_setup_preconditions_missing(monkeypatch, tmp_path, kw, want):
    """TG-39: rejects missing, unbounded, or non-missing-digest state with diagnostics."""
    monkeypatch.setattr(e2e.os, "urandom", lambda n: bytes.fromhex("deadbeef")[:n])
    _, cluster = _setup_tg39(monkeypatch, **kw)
    with pytest.raises(RuntimeError, match=want) as exc_info:
        _run_tg39(tmp_path)
    assert _TG39_TOKEN not in str(exc_info.value)
    _assert_tg39_diagnostics_dumped(cluster)


@pytest.mark.parametrize(
    "kw, want",
    [
        ({"gc_at_by_label": {"a": 1100.0}}, r"caller-delete template .* deleted prematurely"),
        ({"gc_at_by_label": {"b": 1100.0}}, r"ttl-no-delete template .* deleted prematurely"),
        ({"gc_at_by_label": {"b": 60.0}}, r"ttl-no-delete template .* deleted prematurely"),
        ({"delete_time_at": 600.0}, r"got deleteTime=.* prematurely"),
        ({"gc_deleting_at": 600.0}, r"marked gc=deleting prematurely"),
        ({"drop_record_at": 600.0}, r"template record .* deleted prematurely"),
        ({"drop_golden_at": 600.0}, r"golden actor .* deleted prematurely"),
        # Case (a) golden actor disappears during case (b)'s TTL wait.
        ({"golden_appear_at": 20.0, "drop_golden_at": 80.0}, r"caller-delete golden actor .* deleted prematurely"),
        ({"replace_uid_at": 600.0}, r"changed uid from 'uid-a' to 'uid-replaced'"),
        ({"replace_record_uid_at": 600.0}, r"template record .* changed uid from 'uid-a' to 'drifted-uid'"),
        ({"ttl_expire_at": 60.0}, r"disappeared at .*, before expire_time"),
        ({"epoch_reset_at": 600.0}, r"enabled_since changed from"),
        ({"epoch_delete_at": 600.0}, r"epoch ConfigMap ate-env-template-gc is missing"),
        ({"freeze_heartbeat_at": 0.0}, r"heartbeat .* went stale"),
        ({"backward_heartbeat_at": 600.0}, r"heartbeat moved backward"),
        ({"gc_failed_at": 1260.0}, r"marked gc=failed"),
    ],
)
def test_tg39_fails_on_premature_deletion_or_state_drift(monkeypatch, tmp_path, kw, want):
    """TG-39: fails loudly with diagnostics on premature removal, uid change,
    epoch reset/loss/stale/backward heartbeat, or gc=failed."""
    _, cluster = _setup_tg39(monkeypatch, **kw)
    with pytest.raises(RuntimeError, match=want):
        _run_tg39(tmp_path)
    _assert_tg39_diagnostics_dumped(cluster)


@pytest.mark.parametrize(
    "label, kind, want",
    [
        ("a", "template", r"caller-delete .*template tmpl-"),
        ("b", "template", r"ttl-no-delete .*template tmpl-"),
        ("a", "golden_actor", r"caller-delete .*golden actor uid-a"),
        ("b", "golden_actor", r"ttl-no-delete .*golden actor uid-b"),
        ("a", "golden_tag", r"caller-delete .*golden tag uid-a"),
        ("b", "record", r"ttl-no-delete .*template record ate-env-tmpl\.team-a\."),
        ("a", "env", r"caller-delete .*environment actor tg39-a-"),
        ("b", "env", r"ttl-no-delete .*environment actor tg39-b-"),
        ("b", "env_record", r"ttl-no-delete .*environment record ate-env\.team-a\."),
    ],
)
def test_tg39_fails_on_leftover_after_deadline(monkeypatch, tmp_path, label, kind, want):
    """TG-39: fails at F + 5m30s + 60s when any template, golden actor, golden
    tag, template record, or environment actor/record remains."""
    clock, cluster = _setup_tg39(monkeypatch, keep_leftover=(label, kind))
    with pytest.raises(RuntimeError, match=want):
        _run_tg39(tmp_path)
    expected_window = (
        e2e.TG39_FAILED_IDLE_SECONDS + e2e.TG39_MAX_SWEEP_INTERVAL_SECONDS + e2e.TG39_SWEEP_GRACE_SECONDS
    )
    assert expected_window <= clock.offset <= expected_window + 2.0
    _assert_tg39_diagnostics_dumped(cluster)
    b_id = cluster.created["b"]["id"]
    assert not any("delete" in c["cmd"] and b_id in c["cmd"] for c in cluster.calls)


def test_tg39_fails_on_reappear_base_loss_and_missing_attribution(monkeypatch, tmp_path):
    """TG-39: rejects a cleared template that reappears, a deleted base
    template, and missing sweep deletion logs (checking --previous on restart)."""
    # Case (a) clears at 1300s, then reappears at 1350s before case (b) clears at 1400s.
    _, c1 = _setup_tg39(monkeypatch, gc_at_by_label={"a": 1300.0, "b": 1400.0}, reappear_a_at=1350.0)
    with pytest.raises(RuntimeError, match=r"caller-delete .*template tmpl-"):
        _run_tg39(tmp_path)
    _assert_tg39_diagnostics_dumped(c1)

    _, c2 = _setup_tg39(monkeypatch, drop_base_at=1380.0)
    with pytest.raises(RuntimeError, match=r"base template tmpl is missing"):
        _run_tg39(tmp_path)
    _assert_tg39_diagnostics_dumped(c2)

    # Missing attribution line fails; logs found in --previous or after transient retry pass.
    _, c3 = _setup_tg39(monkeypatch, omit_delete_log="b")
    with pytest.raises(RuntimeError, match=r"logs lack 'template GC: deleted derived template'"):
        _run_tg39(tmp_path)
    _assert_tg39_diagnostics_dumped(c3)

    _setup_tg39(monkeypatch, delete_log_in_previous=True, log_failures=2)
    _run_tg39(tmp_path)

    _, c4 = _setup_tg39(monkeypatch, log_failures=e2e.TG39_MAX_POLL_ERRORS)
    with pytest.raises(RuntimeError, match=r"reading ate-env-api logs failed after 5 tries"):
        _run_tg39(tmp_path)
    _assert_tg39_diagnostics_dumped(c4)


def test_tg39_ttl_no_delete_contract_and_cleanup(monkeypatch, tmp_path):
    """TG-39: check_tg39_template_gc_ttl_no_delete rejects caller-deleted
    cases, fails fast on deadline=failed or TTL timeout (before F), and cleans
    up unconfirmed actors after dumping diagnostics."""
    case = e2e._tg39_make_case("ttl-no-delete", "b390", "01234567", "localhost:5001", "team-a", "tmpl")
    case.caller_deleted = True
    empty_snap = e2e._TG39Snapshot({}, {}, {}, {}, _TG39_BASE_EPOCH)
    with pytest.raises(RuntimeError, match="must not be deleted by the caller"):
        e2e.check_tg39_template_gc_ttl_no_delete(
            SimpleNamespace(context="kind-test"), Path("/bin/kubectl-ate"), "team-a",
            case, empty_snap, expected_enabled_since=_TG39_BASE_EPOCH,
        )

    clock, cluster = _setup_tg39(monkeypatch, ttl_expire_at=None)
    with pytest.raises(RuntimeError, match=r"timed out waiting for deadline sweep to remove tg39-b-"):
        _run_tg39(tmp_path)
    assert e2e.TG39_TTL_WAIT_TIMEOUT <= clock.offset <= e2e.TG39_TTL_WAIT_TIMEOUT + 2.0
    assert clock.offset < e2e.TG39_FAILED_IDLE_SECONDS
    _assert_tg39_diagnostics_dumped(cluster)
    b_id = cluster.created["b"]["id"]
    assert b_id not in cluster.deleted_by_cli
    last_diag_idx = max(i for i, c in enumerate(cluster.calls) if not c["capture"])
    cleanup_idxs = [
        i for i, c in enumerate(cluster.calls)
        if c["cmd"][:4] == ["/bin/kubectl-ate", "--context=kind-test", "delete", "actor"] and b_id in c["cmd"]
    ]
    assert len(cleanup_idxs) == 1 and cleanup_idxs[0] > last_diag_idx

    clock2, cluster2 = _setup_tg39(monkeypatch, ttl_expire_at=None, ttl_deadline_failed_at=200.0)
    with pytest.raises(RuntimeError, match=r"ate-env\.dev/deadline=failed"):
        _run_tg39(tmp_path)
    assert clock2.offset < 200.0 + e2e.TG39_POLL_INTERVAL + 2.0
    _assert_tg39_diagnostics_dumped(cluster2)

    # Timed-out create and lingering caller-deleted actor both get cleanup deletes.
    _, c_timeout = _setup_tg39(monkeypatch, fail_create_a=True)
    with pytest.raises(RuntimeError, match="timed out after 60s: create"):
        _run_tg39(tmp_path)
    a_id = c_timeout.created["a"]["id"]
    assert any(c["cmd"][2:4] == ["delete", "actor"] and a_id in c["cmd"] for c in c_timeout.calls)

    _, c_linger = _setup_tg39(monkeypatch, keep_del_env_after_delete=True)
    with pytest.raises(RuntimeError, match="still exists after caller delete"):
        _run_tg39(tmp_path)
    a_id = c_linger.created["a"]["id"]
    assert any(c["cmd"][2:4] == ["delete", "actor"] and a_id in c["cmd"] for c in c_linger.calls)


def _tg39_cleanup_deletes(cluster: _TG39Cluster) -> list[str]:
    return [
        c["cmd"][-1] for c in cluster.calls
        if c["cmd"][:4] == ["/bin/kubectl-ate", "--context=kind-test", "delete", "actor"]
    ]


@pytest.mark.parametrize(
    "kw, want",
    [
        ({"preexisting_actors": ("tg39-a-deadbeef",)}, r"environment actor tg39-a-deadbeef already exists before create"),
        ({"preexisting_actors": ("tg39-b-deadbeef",)}, r"environment actor tg39-b-deadbeef already exists before create"),
        (
            {"preexisting_configmaps": ("ate-env.team-a.tg39-b-deadbeef",)},
            r"environment record ConfigMap ate-env\.team-a\.tg39-b-deadbeef already exists before create",
        ),
    ],
)
def test_tg39_preflight_rejects_existing_environment_ids(monkeypatch, tmp_path, kw, want):
    """TG-39: an actor or environment record that already uses a case's id
    fails before any create, and cleanup deletes nothing that is not this run's."""
    monkeypatch.setattr(e2e.os, "urandom", lambda n: bytes.fromhex("deadbeef")[:n])
    _, cluster = _setup_tg39(monkeypatch, **kw)
    with pytest.raises(RuntimeError, match=want):
        _run_tg39(tmp_path)
    assert cluster.created == {}
    assert cluster.port_forward_opens == 0
    assert _tg39_cleanup_deletes(cluster) == []
    _assert_tg39_diagnostics_dumped(cluster)


@pytest.mark.parametrize(
    "kw, refused, cleaned",
    [
        # A refused create of case (a) leaves the actor with its id alone.
        ({"create_already_exists": "a"}, "tg39-a-deadbeef", []),
        # A refused create of case (b) leaves its id alone; case (a) was
        # created by this run and is not confirmed gone yet, so it is deleted.
        ({"create_already_exists": "b"}, "tg39-b-deadbeef", ["tg39-a-deadbeef"]),
        # A timed-out create may have created the actor, so it is deleted.
        ({"fail_create_a": True}, None, ["tg39-a-deadbeef"]),
        ({"fail_create_b": True}, None, ["tg39-a-deadbeef", "tg39-b-deadbeef"]),
    ],
)
def test_tg39_cleanup_skips_ids_refused_with_already_exists(monkeypatch, tmp_path, kw, refused, cleaned):
    """TG-39: a create refused with ALREADY_EXISTS raises, and cleanup issues
    no delete for that id, while a timed-out create keeps its cleanup delete."""
    monkeypatch.setattr(e2e.os, "urandom", lambda n: bytes.fromhex("deadbeef")[:n])
    _, cluster = _setup_tg39(monkeypatch, **kw)
    want = rf"CreateEnvironment for {refused} was refused with ALREADY_EXISTS" if refused else r"timed out after 60s: create"
    with pytest.raises(RuntimeError, match=want):
        _run_tg39(tmp_path)
    assert _tg39_cleanup_deletes(cluster) == cleaned
    _assert_tg39_diagnostics_dumped(cluster)


def test_tg39_staggered_deadlines_wait_for_each_case(monkeypatch, tmp_path):
    """TG-39: when case (a) clears just before its deadline, case (b) keeps
    polling until its own later deadline instead of timing out on (a)'s, and
    still fails when it misses its own."""
    staggered = {"create_gap": 10.0, "gc_at": 1530.0, "heartbeat_override_at_gc": 1530.0}
    clock, cluster = _setup_tg39(monkeypatch, **staggered, gc_at_by_label={"a": 1586.0, "b": 1592.0})
    _run_tg39(tmp_path)
    # (b)'s deadline is about 1600.1s; its last poll may land on it.
    assert 1592.0 <= clock.offset <= 1600.0 + 1.0
    assert any("ttl-no-delete cleared at" in s for s in cluster.steps)

    clock2, cluster2 = _setup_tg39(monkeypatch, **staggered, gc_at_by_label={"a": 1586.0, "b": None})
    with pytest.raises(RuntimeError, match=r"timed out waiting for template GC cleanup.*ttl-no-delete") as exc_info:
        _run_tg39(tmp_path)
    assert "caller-delete (deadline" not in str(exc_info.value)
    assert 1600.0 <= clock2.offset <= 1600.0 + 2.0
    _assert_tg39_diagnostics_dumped(cluster2)


def test_tg39_transient_poll_errors_vs_persistent_and_timeout(monkeypatch, tmp_path):
    """TG-39: tolerates up to 4 consecutive poll errors (resetting on success
    and retrying once at the deadline), fails on 5 consecutive errors, and
    keeps the original error when diagnostics and cleanup time out."""
    faults = [
        (250.0, "templates", "error"),
        (250.0, "templates", "   "),
        (250.0, "actors", "{bad"),
        (250.0, "configmaps", "{}"),
        (600.0, "templates", '{"actor_templates": []}'),
        (600.0, "tags", "[]"),
        (600.0, "actors", '{"actors": [{}]}'),
        (600.0, "configmaps", "error"),
    ]
    _, cluster = _setup_tg39(monkeypatch, poll_faults=faults)
    _run_tg39(tmp_path)
    assert sum("transient poll error" in s for s in cluster.steps) == 8

    # One transient error right at the deadline recovers when GC finished.
    _setup_tg39(
        monkeypatch, gc_at=1590.0, heartbeat_override_at_gc=1525.0,
        poll_faults=[(1590.0, "templates", "error")],
    )
    _run_tg39(tmp_path)

    five = [(250.0, "templates", "error")] * e2e.TG39_MAX_POLL_ERRORS
    _, cluster2 = _setup_tg39(monkeypatch, poll_faults=five)
    with pytest.raises(RuntimeError, match=r"5 consecutive poll errors"):
        _run_tg39(tmp_path)
    _assert_tg39_diagnostics_dumped(cluster2)

    _, cluster3 = _setup_tg39(monkeypatch, gc_at=None, fail_all_polls_after=1580.0)
    with pytest.raises(RuntimeError, match=r"timed out waiting for template GC cleanup; last poll error"):
        _run_tg39(tmp_path)
    _assert_tg39_diagnostics_dumped(cluster3)

    _, cluster4 = _setup_tg39(monkeypatch, ttl_expire_at=None, fail_diag_and_cleanup=True)
    with pytest.raises(RuntimeError, match=r"timed out waiting for deadline sweep"):
        _run_tg39(tmp_path)
    assert any("WARNING: TG-39: reading ate-env-api logs failed" in s for s in cluster4.steps)
    assert any("WARNING: TG-39: cleanup delete of tg39-b-" in s for s in cluster4.steps)


def test_tg39_parse_rfc3339_rejects_naive_and_invalid():
    """TG-39: _tg39_parse_rfc3339 handles RFC3339Nano and rejects naive times."""
    assert e2e._tg39_parse_rfc3339("2026-12-27T01:02:03.123456789Z", "t") == datetime(
        2026, 12, 27, 1, 2, 3, 123456, tzinfo=UTC
    )
    assert e2e._tg39_parse_rfc3339("2026-12-27T01:02:03.5Z", "t") == datetime(
        2026, 12, 27, 1, 2, 3, 500000, tzinfo=UTC
    )
    with pytest.raises(RuntimeError, match="lacks a timezone offset"):
        e2e._tg39_parse_rfc3339("2026-12-27T01:02:03", "t")
    with pytest.raises(RuntimeError, match="invalid RFC 3339"):
        e2e._tg39_parse_rfc3339("not-a-time", "t")


def test_tg39_workflow_and_ci_compat_wiring(tmp_path):
    """TG-39: the scheduled workflow sets TG39_TEMPLATE_GC=1 and ci-compat.sh
    forwards TG39_TEMPLATE_GC only when set in --docker-socket mode."""
    repo = Path(__file__).resolve().parents[2]
    wf = (repo / ".github/workflows/template-gc-e2e.yaml").read_text(encoding="utf-8")
    pr_paths = re.search(r"(?m)^  pull_request:\n    paths:\n((?:      - .+\n)+)", wf)
    assert pr_paths is not None
    assert [line.strip()[2:] for line in pr_paths.group(1).splitlines()] == [
        ".github/workflows/template-gc-e2e.yaml"
    ]
    assert re.search(r'(?m)^    - cron: "0 8 \* \* 1"$', wf)
    assert re.search(r"(?m)^  workflow_dispatch:$", wf)
    assert re.search(r"(?m)^permissions:\n  contents: read$", wf)
    assert re.search(r"(?m)^          persist-credentials: false$", wf)
    assert re.search(r"(?m)^          mode: restore$", wf)
    assert not re.search(r"(?m)^\s+mode: save$", wf)
    assert re.search(r"(?m)^    timeout-minutes: 75$", wf)
    assert re.search(r'(?m)^          TG39_TEMPLATE_GC: "1"$', wf)
    assert re.search(r"(?m)^        run: ci-e2e$", wf)

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    args_log = tmp_path / "docker.args"
    fake_docker = fake_bin / "docker"
    fake_docker.write_text(
        '#!/bin/sh\nif [ "$1" = "run" ]; then printf "%s\\n" "$@" > "$FAKE_DOCKER_LOG"; fi\n',
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    base_env = dict(
        os.environ,
        PATH=f"{fake_bin}:{os.environ['PATH']}",
        CI_RUNNER="docker",
        KUBECONFIG="/nonexistent/kubeconfig",
        FAKE_DOCKER_LOG=str(args_log),
    )
    base_env.pop("TG39_TEMPLATE_GC", None)
    script = str(repo / "hack/ci-compat.sh")

    subprocess.run([script, "--docker-socket", "ci-e2e"], env=base_env, check=True, capture_output=True)
    assert not any(line.startswith("TG39_TEMPLATE_GC=") for line in args_log.read_text().splitlines())

    subprocess.run(
        [script, "--host-network", "smoke"],
        env={**base_env, "TG39_TEMPLATE_GC": "1"},
        check=True,
        capture_output=True,
    )
    assert not any(line.startswith("TG39_TEMPLATE_GC=") for line in args_log.read_text().splitlines())

    subprocess.run(
        [script, "--docker-socket", "ci-e2e"],
        env={**base_env, "TG39_TEMPLATE_GC": "1"},
        check=True,
        capture_output=True,
    )
    lines = args_log.read_text().splitlines()
    idx = lines.index("TG39_TEMPLATE_GC=1")
    assert lines[idx - 1] == "-e"
