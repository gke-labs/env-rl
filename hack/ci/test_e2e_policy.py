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
scripted lib.run), and the manifest hardening checks MH-4 and MH-5."""

import json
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
    """Stands in for lib.run in the MH-13 check: one running ate-env-api pod
    and one CoreDNS pod, and each probe prints the curl exit code codes gives
    for its pod name ("egress" for the ephemeral container) on its second
    read of the logs."""

    def __init__(self, codes: dict[str, int], pods: int = 1, conflicts: int = 0):
        self.codes, self.pods, self.conflicts = codes, pods, conflicts
        self.calls: list[tuple] = []
        self.egress = ""
        self.reads: dict[str, int] = {}

    def _pod(self, name: str, ip: str = "10.0.0.9") -> dict:
        return {
            "metadata": {"name": name},
            "spec": {"containers": [{"name": "ate-env-api"}]},
            "status": {"phase": "Running", "podIP": ip},
        }

    def __call__(self, *argv, input=None, check=True, **_kw):
        self.calls.append((argv, input))
        out = ""
        if "replace" in argv:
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
                out = f"200\ncurl-exit={self.codes[key]}\n"
        elif argv[2:6] == ("-n", "ate-env", "get", "pods"):
            out = json.dumps({"items": [self._pod(f"ate-env-api-{i}") for i in range(self.pods)]})
        elif argv[2:6] == ("-n", "kube-system", "get", "pods"):
            assert argv[argv.index("-l") + 1] == "k8s-app=kube-dns"
            out = json.dumps({"items": [self._pod("coredns-1", "10.0.0.5"), dict(self._pod("coredns-0", "10.0.0.3"), status={"phase": "Pending"})]})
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
    pods = _applied(fake)
    assert {n: p["metadata"]["namespace"] for n, p in pods.items()} == {
        "mh13-allowed": e2e.MH13_PROBE_NS,
        "mh13-other-ns": "ate-env",
        "mh13-worker-pool": e2e.MH13_PROBE_NS,
        "mh13-metrics": e2e.MH13_PROBE_NS,
    }
    assert "ate.dev/worker-pool" in pods["mh13-worker-pool"]["metadata"]["labels"]
    assert all("ate.dev/worker-pool" not in p["metadata"]["labels"] for n, p in pods.items() if n != "mh13-worker-pool")
    url = lambda p: re.search(r"--max-time 10 (\S+);", p["spec"]["containers"][0]["command"][-1]).group(1)
    api_url = "http://ate-env-api.ate-env.svc:7777/healthz"
    assert url(pods["mh13-allowed"]) == url(pods["mh13-other-ns"]) == url(pods["mh13-worker-pool"]) == api_url
    # Only the probes that must connect retry.
    script = lambda p: p["spec"]["containers"][0]["command"][-1]
    assert "seq 12" in script(pods["mh13-allowed"]) and "seq 12" in script(pods["mh13-metrics"])
    assert "seq 12" not in script(pods["mh13-other-ns"]) and "seq 12" not in script(pods["mh13-worker-pool"])
    assert url(pods["mh13-metrics"]) == "http://10.0.0.5:9153/metrics"
    # The ephemeral container goes into the API pod, to the same URL.
    replace = next(c for c in fake.calls if "replace" in c[0])
    assert replace[0][replace[0].index("--raw") + 1] == "/api/v1/namespaces/ate-env/pods/ate-env-api-0/ephemeralcontainers"
    eph = json.loads(replace[1])["spec"]["ephemeralContainers"][-1]
    assert "http://10.0.0.5:9153/metrics;" in eph["command"][-1] and "sleep" not in eph["command"][-1] and "seq" not in eph["command"][-1]
    # Every probe pod lingers, so Substrate never deletes the worker-pool one.
    assert all(p["spec"]["containers"][0]["command"][-1].endswith("; sleep 600") for p in pods.values())
    assert eph["securityContext"]["runAsUser"] == 100 and eph["securityContext"]["runAsNonRoot"] is True
    assert fake.calls[-1][0][2:4] == ("delete", "namespace")


@pytest.mark.parametrize("probe", ["mh13-other-ns", "mh13-worker-pool", "egress"])
def test_mh13_fails_when_a_negative_probe_connects(monkeypatch, probe):
    fake = _ProbeKubectl(dict(ENFORCED, **{probe: 0}))
    with pytest.raises(RuntimeError, match="MH-13.*\n.*curl exit 0"):
        _run_mh13(monkeypatch, fake)
    assert fake.calls[-1][0][2:4] == ("delete", "namespace")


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


def test_mh13_retries_a_conflicting_ephemeral_container_update(monkeypatch):
    fake = _ProbeKubectl(ENFORCED, conflicts=2)
    _run_mh13(monkeypatch, fake)
    assert sum("replace" in c[0] for c in fake.calls) == 3
    with pytest.raises(RuntimeError, match="adding ephemeral container"):
        _run_mh13(monkeypatch, _ProbeKubectl(ENFORCED, conflicts=3))


def test_mh13_needs_a_running_api_pod(monkeypatch):
    with pytest.raises(RuntimeError, match="no running pod with app=ate-env-api"):
        _run_mh13(monkeypatch, _ProbeKubectl(ENFORCED, pods=0))


def test_mh13_curl_exit_reads_the_printed_code():
    assert e2e.curl_exit("") is None
    assert e2e.curl_exit("curl: (28) Connection timed out\n000\ncurl-exit=28\n") == 28
    assert e2e.curl_exit("200\ncurl-exit=0") == 0
    assert e2e.curl_exit("xcurl-exit=0\n") is None
