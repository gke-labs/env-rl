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
the TLS plumbing of CA-19, the OIDC and policy check CA-21, and the minted
capability check CA-76."""

import contextlib
import json
import os
import re
import subprocess
import sys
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


def test_ca21_passes_and_deploys_oidc_without_the_network_policy(monkeypatch):
    fake = _CA21Kubectl(CA21_OK)
    _run_ca21(monkeypatch, fake)
    argvs = [a for a, _ in fake.calls]
    manifest = next(a for a in argvs if a[:2] == ("ate-env", "manifest"))
    assert manifest[manifest.index("--api-tls") + 1] == "podcert"
    assert manifest[manifest.index("--replicas") + 1] == e2e.WORKER_REPLICAS
    assert not any(a.startswith("--network-policy") for a in manifest)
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
    # The NetworkPolicy goes before the OIDC deployment is applied and rolled out.
    del_np = argvs.index(("kubectl", "--context=kind-test", "-n", "ate-env", "delete", "networkpolicy", "ate-env-api", "--ignore-not-found"))
    apply_manifest = next(i for i, (a, inp) in enumerate(fake.calls) if "apply" in a and inp == "rendered-manifest")
    rollout = argvs.index(("kubectl", "--context=kind-test", "-n", "ate-env", "rollout", "status", "deploy/ate-env-api", "--timeout=180s"))
    first_pod = next(i for i, (a, inp) in enumerate(fake.calls) if "apply" in a and inp and '"kind": "Pod"' in inp)
    assert del_np < apply_manifest < rollout < first_pod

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
    return {"spec": {"template": {"spec": {"containers": [{"name": "envoy", "args": ["-c", "x"]}, {"name": "atenet-router", "args": list(args)}]}}}}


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
    one test, skipped when skip names it."""

    def __init__(self, fail: str | None = None, args: list[str] | None = None, skip: str | None = None):
        self.args = args or ["router", "--mode=ingress"]
        self.patched: list[list[str]] = []
        self.calls: list[tuple[list[str], dict | None]] = []
        self.fail = fail
        self.skip = skip

    def __call__(self, *argv, env=None, check=True, **_kw):
        argv = [str(a) for a in argv]
        self.calls.append((argv, env))
        out = ""
        if argv[:1] == ["kubectl"] and "get" in argv and "deploy" in argv:
            out = json.dumps(_router_deploy(self.args))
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
