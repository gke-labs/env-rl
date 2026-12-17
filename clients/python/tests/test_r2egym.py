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

"""The R2E-Gym adapter against a stand-in for R2E-Gym (installed into
sys.modules, as agent-sandbox-rl's adapter tests do) and a scripted fleet
handle. R2E-Gym itself is not on PyPI, so nothing here imports it."""

from __future__ import annotations

import dataclasses
import io
import os
import subprocess
import sys
import tarfile
import threading
import types
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st

import ate_env_rl.adapters
import ate_env_rl.adapters.r2egym as adapter
from ate_env_rl import (
    CommandExecutionError,
    CommandStartError,
    CommandTimeoutError,
    ExecResult,
    InfrastructureError,
    SandboxLostError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
    Task,
)
from ate_env_rl.errors import START_FAILURE_CRASHED, START_FAILURE_NO_CAPACITY
from ate_env_rl.types import EgressPolicy, EgressRule, HttpsRule


class _ExecResult:
    def __init__(self, exit_code, stdout="", stderr="", timed_out=False):
        self.exit_code, self.stdout, self.stderr, self.timed_out = exit_code, stdout, stderr, timed_out


class _Handle:
    """A fleet handle: exec is scripted by command substring, write_file records."""

    def __init__(self, sandbox_id="sb-1", with_ds=True, image="example.com/task@sha256:" + "c" * 64):
        meta = {"repo": "django/django"}
        if with_ds:
            meta["ds"] = {"instance_id": "x", "docker_image": image, "repo": "django/django"}
        self.sandbox_id = sandbox_id
        self.task = Task(id="x", image=image, metadata=meta)
        self.execs: list[tuple[str, str, float | None]] = []
        self.envs: list[dict | None] = []
        self.phases: list[str | None] = []
        self.files: dict[str, bytes] = {}
        self.write_calls: int = 0
        self.replies: dict[str, _ExecResult | ExecResult | BaseException] = {}
        self.write_error: BaseException | None = None

    def exec(self, command, cwd="", env=None, timeout_s=None, check=True, phase=None):
        # Mirrors SandboxHandle.exec: with check=True a timeout or a non-zero
        # exit raises instead of returning the result.
        self.execs.append((command, cwd, timeout_s))
        self.envs.append(env)
        self.phases.append(phase)
        res: _ExecResult | ExecResult = _ExecResult(0, stdout=f"ran: {command}\n")
        for needle, reply in self.replies.items():
            if needle in command:
                if isinstance(reply, BaseException):
                    raise reply
                res = reply
                break
        if check and res.timed_out:
            raise CommandTimeoutError(f"Command {command!r} timed out", result=res)
        if check and res.exit_code != 0:
            raise CommandExecutionError(
                f"Command {command!r} failed with exit code {res.exit_code}:\nSTDOUT: {res.stdout}", result=res
            )
        return res

    def write_file(self, path, content):
        self.write_calls += 1
        if self.write_error is not None:
            raise self.write_error
        self.files[path] = content if isinstance(content, bytes) else content.encode()


class _FakeBaseRuntime:
    """What R2E-Gym's DockerRuntime does around the four hooks, and nothing else.
    config and client stand for the kubernetes imports the real base loads."""

    def __init__(self, ds, docker_image=None, command="/bin/bash", logger=None, backend="docker", **kw):
        assert ds
        docker_mod.config.load_kube_config()  # the real base loads a kubeconfig here
        self.client = docker_mod.client.CoreV1Api()
        self.ds, self.docker_image, self.command = ds, docker_image, command
        self.logger = logger or MagicMock()
        self.backend, self.repo_name, self.docker_kwargs = backend, "repo", kw
        self.container = None
        self.container_name = None
        self.start_container(docker_image, command, None)
        self.setup_env()

    def start_container(self, image, command, name, **kw):
        if self.backend == "kubernetes-sandbox":
            try:
                self._start_kubernetes_sandbox()
            except Exception:  # the real base swallows and stops
                self.stop_container()

    def stop_container(self):
        if self.backend == "kubernetes-sandbox":
            self._stop_kubernetes_sandbox()

    def close(self):
        self.stop_container()

    def setup_env(self):
        # Upstream DockerRuntime.setup_env_* wraps self.run() in except Exception.
        try:
            self.run("echo setup")
        except Exception as e:
            self.logger.error("Error setting up environment: %r", e)

    def run(self, code, timeout=90, args="", workdir=None):
        return self._run_kubernetes(code, timeout, args, workdir=workdir or "/testbed")

    def copy_to_container(self, src, dest):
        return self._copy_to_container_kubernetes(src, dest)

    def add_commands(self, files):
        for f in files:
            self.copy_to_container(f, "/usr/local/bin/" + os.path.basename(f))

    def get_task_instruction(self):
        return "instruction"

    def _calculate_reward(self, get_test_output=False, timeout=300):
        output, _ = self.run("bash /root/run_tests.sh", timeout=timeout)
        return 1.0 if "ran:" in output else 0.0


class _FakeAction:
    """Minimal stand-in for R2E-Gym's Action passed to RepoEnv.step."""

    def __init__(self, function_name: str, bash_cmd: str):
        self.function_name = function_name
        self._bash_cmd = bash_cmd

    def to_bashcmd(self) -> str:
        return self._bash_cmd


class _FakeBaseRepoEnv:
    def run_action(self, action, timeout):
        # Mirrors upstream RepoEnv.run_action, which wraps runtime.run() in
        # a broad except Exception and turns failures into ("", -1, dt).
        if not action.function_name:
            return "", 0, 0.0
        try:
            allowed_cmds = [x.name for x in self.commands]
            assert action.function_name in allowed_cmds, f"Invalid Action: {action.function_name}"
            bash_output, error_code = self.runtime.run(action.to_bashcmd(), timeout=timeout)
        except Exception as e:
            self.logger.error("Exception occurred: %s", e)
            error_code = -1
            bash_output = ""
        return bash_output, error_code, 0.0

    def step(self, action, timeout=None):
        if not timeout:
            timeout = self.step_timeout
        bash_output, error_code, total_time = self.run_action(action, timeout=timeout)
        self.observation = SimpleNamespace(
            bash_output=bash_output, error_code=error_code, action=action
        )
        if "finish" in action.function_name.lower() or "submit" in action.function_name.lower():
            self.done = True
        return self.observation, 0, self.done, {"total_time": total_time}

    def compute_reward(self, timeout=None):
        return self.runtime._calculate_reward(timeout=timeout or self.reward_timeout)

    def add_commands(self, files):
        self.runtime.add_commands(files)

    def close(self):
        self.runtime.close()


class _Boom:
    """kubeconfig loading and CoreV1Api must not be reached through ate-env."""

    def load_kube_config(self):
        raise AssertionError("load_kube_config was called")

    def load_incluster_config(self):
        raise AssertionError("load_incluster_config was called")

    def CoreV1Api(self, *a, **k):
        raise AssertionError("CoreV1Api was built")


docker_mod = None


@pytest.fixture
def fake_r2egym(monkeypatch):
    global docker_mod
    adapter._CLASSES = None

    def mod(name):
        m = types.ModuleType(name)
        monkeypatch.setitem(sys.modules, name, m)
        return m

    mod("r2egym")
    mod("r2egym.agenthub")
    mod("r2egym.agenthub.environment")
    env_mod = mod("r2egym.agenthub.environment.env")
    env_mod.EnvArgs = lambda ds=None, repo_path=None, docker_image=None: SimpleNamespace(ds=ds)
    env_mod.RepoEnv = _FakeBaseRepoEnv
    mod("r2egym.agenthub.runtime")
    docker_mod = mod("r2egym.agenthub.runtime.docker")
    docker_mod.DockerRuntime = _FakeBaseRuntime
    docker_mod.CMD_TIMEOUT = 900
    docker_mod.config = _Boom()
    docker_mod.client = _Boom()
    mod("r2egym.agenthub.utils")
    mod("r2egym.agenthub.utils.log").get_logger = lambda *a, **k: MagicMock()
    mod("r2egym.agenthub.agent")
    mod("r2egym.agenthub.agent.commands").ParseCommandBash = lambda: None
    yield docker_mod
    adapter._CLASSES = None


def test_adapters_exposes_r2egym_without_openhands(monkeypatch):
    """TX-1: the adapters package exposes the R2E-Gym adapter without OpenHands."""
    monkeypatch.setitem(sys.modules, "openhands", None)
    from ate_env_rl.adapters import r2egym

    assert r2egym is adapter
    assert "r2egym" in ate_env_rl.adapters.__all__
    assert adapter.logger.name == "ate_env_rl.adapters.r2egym"
    assert adapter.__all__ == [
        "fresh_eval_env",
        "make_fleet_repo_env",
        "r2egym_command_files",
    ]


def test_guard_without_r2egym(monkeypatch):
    """TX-1: without R2E-Gym, a call that needs it raises RuntimeError and names the install."""
    adapter._CLASSES = None
    monkeypatch.setitem(sys.modules, "r2egym", None)
    with pytest.raises(RuntimeError, match=r"^ate_env_rl\.adapters\.r2egym .*not on PyPI"):
        adapter.make_fleet_repo_env(_Handle())
    with pytest.raises(RuntimeError, match="not on PyPI"):
        adapter.r2egym_command_files()


def test_star_import_works_without_r2egym(monkeypatch):
    """TX-1: a star import works without R2E-Gym, and the lazy classes raise on access."""
    adapter._CLASSES = None
    monkeypatch.setitem(sys.modules, "r2egym", None)
    ns: dict[str, object] = {}
    exec("from ate_env_rl.adapters.r2egym import *", ns)
    assert {"fresh_eval_env", "make_fleet_repo_env", "r2egym_command_files"} <= set(ns)
    # The lazy classes are not in __all__: a star import must not need R2E-Gym.
    assert "AteEnvRuntime" not in ns and "AteEnvRepoEnv" not in ns
    assert "AteEnvRuntime" not in adapter.__all__ and "AteEnvRepoEnv" not in adapter.__all__
    with pytest.raises(RuntimeError, match="not on PyPI"):
        _ = adapter.AteEnvRuntime
    with pytest.raises(RuntimeError, match="not on PyPI"):
        _ = adapter.AteEnvRepoEnv


def test_bind_without_kubernetes_and_no_op_teardown(fake_r2egym):
    """TX-2, TX-20: the environment binds the handle without a Kubernetes client, and close() deletes nothing."""
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    rt = env.runtime
    assert rt.container is handle and rt.container_name == "sb-1"
    assert rt.client is None  # built from the stub, never from kubernetes
    assert handle.execs[0][0] == "echo setup"  # setup_env ran through the handle
    env.close()  # no release, no delete: the fleet owns the environment
    assert rt.container is handle
    # Outside a runtime's construction the real kubernetes names answer again.
    with pytest.raises(AssertionError, match="load_kube_config"):
        fake_r2egym.config.load_kube_config()
    with pytest.raises(AssertionError, match="CoreV1Api"):
        fake_r2egym.client.CoreV1Api()


def test_kubernetes_bypass_is_thread_local_and_holds_no_lock(fake_r2egym):
    """TX-10: while one thread builds a runtime, another thread still reaches the real
    kubernetes names, and the build lock is free: rollouts set up in parallel."""
    seen: dict[str, object] = {}
    real_init = fake_r2egym.DockerRuntime.__init__

    def probing_init(self, *args, **kwargs):
        def probe():
            try:
                fake_r2egym.config.load_kube_config()
                seen["other_thread"] = "bypassed"
            except AssertionError:
                seen["other_thread"] = "real"
            seen["lock_free"] = adapter._BUILD_LOCK.acquire(blocking=False)
            if seen["lock_free"]:
                adapter._BUILD_LOCK.release()

        t = threading.Thread(target=probe)
        t.start()
        t.join()
        return real_init(self, *args, **kwargs)

    fake_r2egym.DockerRuntime.__init__ = probing_init
    adapter.make_fleet_repo_env(_Handle())
    assert seen == {"other_thread": "real", "lock_free": True}


def test_run_maps_exit_codes_and_timeouts(fake_r2egym):
    """TX-3: a non-zero exit and a timeout return as R2E-Gym's (output, exit code) result."""
    handle = _Handle()
    handle.replies["ok"] = _ExecResult(0, stdout="\x1b[32mgreen\x1b[0m\r\n")
    handle.replies["fail"] = _ExecResult(2, stdout="out", stderr="err")
    handle.replies["slow"] = _ExecResult(None, timed_out=True)
    handle.replies["t124"] = _ExecResult(124)
    env = adapter.make_fleet_repo_env(handle)
    rt = env.runtime
    assert rt.run("ok") == ("green\n", "0")
    assert rt.run("fail") == ("outerr", "Error: Exit code 2")
    assert rt.run("slow", timeout=7) == ("The command took too long to execute (>7s)", "-1")
    assert rt.run("t124") == ("The command took too long to execute (>90s)", "-1")
    command, cwd, timeout_s = handle.execs[-1]
    assert command == "t124" and cwd == "/testbed" and timeout_s == 90


def test_compute_reward_execs_with_grade_phase(fake_r2egym):
    """TX-7, AC-21: the commands of compute_reward run with phase="grade"; setup and
    the agent's commands, even one naming run_tests.sh, carry no phase."""
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    env.runtime.run("bash /root/run_tests.sh")  # the agent runs the tests itself
    assert env.compute_reward() == 1.0
    env.runtime.run("echo after")
    assert [(c, p) for (c, _, _), p in zip(handle.execs, handle.phases)] == [
        ("echo setup", None),
        ("bash /root/run_tests.sh", None),
        ("bash /root/run_tests.sh", "grade"),
        ("echo after", None),
    ]


def test_compute_reward_failure_clears_the_grade_phase(fake_r2egym, monkeypatch):
    """TX-7, AC-21: a reward computation that raises leaves later commands unphased."""
    def broken(self, get_test_output=False, timeout=300):
        self.run("bash /root/run_tests.sh", timeout=timeout)
        raise ValueError("unparsable test log")

    monkeypatch.setattr(fake_r2egym.DockerRuntime, "_calculate_reward", broken)
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    with pytest.raises(ValueError, match="unparsable"):
        env.compute_reward()
    env.runtime.run("echo after")
    assert handle.phases[-2:] == ["grade", None]


def test_copy_stages_a_tar_and_extracts_into_the_destination(fake_r2egym, tmp_path):
    """TX-5: a copy stages a tar archive and extracts it into the destination."""
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    src = tmp_path / "tool.py"
    src.write_text("print(1)\n")
    env.runtime.copy_to_container(str(src), "/usr/local/bin/renamed.py")
    (staged, data), = handle.files.items()
    assert staged.startswith("/tmp/ate-env-copy-") and staged.endswith(".tar")
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        assert tar.getnames() == ["renamed.py"]
    command = handle.execs[-1][0]
    assert f"tar --no-same-owner -xmf {staged} -C /usr/local/bin" in command and f"rm -f {staged}" in command
    handle.replies["-xmf"] = _ExecResult(1, stderr="tar: no space")
    with pytest.raises(RuntimeError, match="no space"):
        env.runtime.copy_to_container(str(src), "/usr/local/bin/again.py")


def test_copy_archives_members_as_root(fake_r2egym, tmp_path):
    """TX-23: the members of the archive are owned by root."""
    # F-AC4-1: a sandbox root cannot chown to the host uid, thus tar must
    # neither carry the host owner nor try to restore it.
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    tree = tmp_path / "cmds"
    tree.mkdir()
    (tree / "a.sh").write_text("echo a\n")
    env.runtime.copy_to_container(str(tree), "/usr/local/bin/cmds")
    (_, data), = handle.files.items()
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        members = tar.getmembers()
    assert {m.name for m in members} == {"cmds", "cmds/a.sh"}
    assert all((m.uid, m.gid, m.uname, m.gname) == (0, 0, "root", "root") for m in members)
    assert "--no-same-owner" in handle.execs[-1][0]


def test_failed_copy_surfaces_the_tar_error(fake_r2egym, tmp_path):
    """TX-24: a failed copy surfaces the error of the extract."""
    # The tar error must reach the caller, not a strict-mode exception that
    # carries stdout only.
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    src = tmp_path / "x.patch"
    src.write_text("diff\n")
    handle.replies["-xmf"] = _ExecResult(
        2, stdout="", stderr="tar: x.patch: Cannot change ownership to uid 804416, gid 0: Operation not permitted"
    )
    with pytest.raises(RuntimeError, match=r"exit 2\).*Cannot change ownership"):
        env.runtime.copy_to_container(str(src), "/tmp/x.patch")


def test_copy_timeout_says_so_and_removes_the_staged_tar(fake_r2egym, tmp_path):
    """TX-25: a copy that times out says so and removes the staged archive."""
    # A timeout kills the shell before its own rm -f runs. The error must name
    # the timeout, not "exit None", and a separate exec must remove the tar.
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    src = tmp_path / "x.patch"
    src.write_text("diff\n")
    handle.replies["-xmf"] = _ExecResult(None, timed_out=True)
    with pytest.raises(RuntimeError, match=r"-> /tmp/x\.patch timed out after 120 s"):
        env.runtime.copy_to_container(str(src), "/tmp/x.patch")
    (staged, _), = handle.files.items()
    assert handle.execs[-1][0] == f"rm -f {staged}"
    # A failed cleanup must not hide the timeout.
    scripted_exec = handle.exec

    def exec_with_failing_cleanup(command, **kwargs):
        if command.startswith("rm -f "):
            raise ConnectionError("guest gone")
        return scripted_exec(command, **kwargs)

    handle.exec = exec_with_failing_cleanup
    with pytest.raises(RuntimeError, match="timed out after 120 s"):
        env.runtime.copy_to_container(str(src), "/tmp/x.patch")


def test_bind_failure_raises(fake_r2egym):
    """TX-22: a failed bind raises."""
    handle = _Handle(sandbox_id="")  # an empty id cannot be what the hook bound
    handle.sandbox_id = None
    with pytest.raises(RuntimeError, match="failed to bind"):
        adapter.make_fleet_repo_env(handle)


def test_requires_the_dataset_row(fake_r2egym):
    """TX-21: a handle whose task has no dataset row raises."""
    with pytest.raises(
        RuntimeError,
        match=(
            r"metadata\['ds'\].*ate_env_rl\.SweBenchSource\(keep_row=True\).*"
            r"under metadata\['ds'\].*Task\(id=\.\.\., image=\.\.\., metadata=\{'ds': row\}\)"
        ),
    ):
        adapter.make_fleet_repo_env(_Handle(with_ds=False))


def test_command_files_are_copied_in(fake_r2egym, tmp_path):
    """TX-6: make_fleet_repo_env copies the command files into the environment."""
    files = []
    for name in ("a.py", "b.py"):
        p = tmp_path / name
        p.write_text("x")
        files.append(str(p))
    handle = _Handle()
    adapter.make_fleet_repo_env(handle, command_files=files)
    assert len(handle.files) == 2


def test_fresh_eval_env_acquires_a_second_environment_and_releases_it(fake_r2egym):
    """TX-9: fresh_eval_env acquires a second environment for the task and releases it on exit."""
    first = _Handle(sandbox_id="sb-agent")
    second = _Handle(sandbox_id="sb-eval")
    fleet = SimpleNamespace(acquire=MagicMock(return_value=second), release=MagicMock())
    with adapter.fresh_eval_env(fleet, first) as (eval_handle, env):
        assert eval_handle is second and env.runtime.container_name == "sb-eval"
        fleet.acquire.assert_called_once()
        fleet.release.assert_not_called()
    fleet.release.assert_called_once_with(second)


_PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))


@pytest.mark.parametrize("task_policy", [None, _PYPI])
def test_fl32_fresh_eval_env_defaults_to_deny_all(fake_r2egym, task_policy):
    """FL-32: without egress_policy the grading environment is deny-all,
    whatever the task's policy."""
    first = _Handle()
    first.task = dataclasses.replace(first.task, egress_policy=task_policy)
    fleet = SimpleNamespace(acquire=MagicMock(return_value=_Handle(sandbox_id="sb-eval")),
                            release=MagicMock())
    with adapter.fresh_eval_env(fleet, first):
        pass
    (task,), _ = fleet.acquire.call_args
    assert task == dataclasses.replace(first.task, egress_policy=EgressPolicy())
    assert first.task.egress_policy == task_policy


def test_fl32_fresh_eval_env_takes_a_policy(fake_r2egym):
    """FL-32: egress_policy=P acquires with P, and egress_policy=None acquires
    the task as it is."""
    first = _Handle()
    first.task = dataclasses.replace(first.task, egress_policy=_PYPI)
    fleet = SimpleNamespace(acquire=MagicMock(return_value=_Handle(sandbox_id="sb-eval")),
                            release=MagicMock())
    other = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("example.com",))),))
    with adapter.fresh_eval_env(fleet, first, egress_policy=other):
        pass
    assert fleet.acquire.call_args.args[0] == dataclasses.replace(first.task, egress_policy=other)
    fleet.acquire.reset_mock()
    with adapter.fresh_eval_env(fleet, first, egress_policy=None):
        pass
    fleet.acquire.assert_called_once_with(first.task)
    assert fleet.acquire.call_args.args[0] is first.task


def test_classes_are_built_once_under_concurrency(fake_r2egym):
    """TX-10: rollouts on several threads build the adapter's classes once."""
    results = []
    threads = [threading.Thread(target=lambda: results.append(adapter._build_classes())) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len({id(r[0]) for r in results}) == 1
    assert adapter.AteEnvRuntime is results[0][0] and adapter.AteEnvRepoEnv is results[0][1]


def test_run_uses_the_r2e_path_and_docker_environment(fake_r2egym):
    """TX-4: each command runs with R2E-Gym's PATH and docker_kwargs["environment"]."""
    # F-AC4-2: commands run with R2E-Gym's PATH (the testbed venv first) plus
    # docker_kwargs["environment"], which overrides PATH, as R2E-Gym's
    # kubernetes backends do.
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    env.runtime.run("python --version")
    assert handle.envs[-1] == {"PATH": adapter._R2E_DOCKER_PATH}
    assert handle.envs[-1]["PATH"].startswith("/root/.venv/bin:")
    fake_r2egym.DOCKER_PATH = "/custom/bin:/usr/bin"
    adapter._CLASSES = None
    rt = adapter._build_classes()[0](handle, environment={"PIP_NO_INDEX": 1})
    rt.run("pip list")
    assert handle.envs[-1] == {"PATH": "/custom/bin:/usr/bin", "PIP_NO_INDEX": "1"}


def test_docker_environment_can_be_a_list_of_key_value_strings(fake_r2egym):
    """TX-4: docker_kwargs["environment"] can be a mapping or a list of KEY=VALUE strings."""
    # The Docker SDK takes environment as a dict or as ["KEY=VALUE", ...].
    handle = _Handle()
    runtime_cls = adapter._build_classes()[0]
    rt = runtime_cls(handle, environment=["PIP_NO_INDEX=1", "PATH=/opt/bin:/usr/bin", "OPTS=a=b"])
    rt.run("pip list")
    assert handle.envs[-1] == {"PATH": "/opt/bin:/usr/bin", "PIP_NO_INDEX": "1", "OPTS": "a=b"}
    rt = runtime_cls(handle, environment={"PATH": "/opt/bin"})
    rt.run("pip list")
    assert handle.envs[-1] == {"PATH": "/opt/bin"}
    with pytest.raises(TypeError, match="KEY=VALUE"):
        runtime_cls(handle, environment=["NO_EQUALS_SIGN"])
    with pytest.raises(TypeError, match="dict or a list"):
        runtime_cls(handle, environment="A=1")


class _ShellHandle(_Handle):
    """A handle whose exec runs the command in a real shell (cwd: ``root``) and
    whose write_file writes the real path."""

    def __init__(self, root):
        super().__init__()
        self.root = str(root)

    def exec(self, command, cwd="", env=None, timeout_s=None, check=True, phase=None):
        self.execs.append((command, cwd, timeout_s))
        if command == "echo setup":
            return _ExecResult(0)
        done = subprocess.run(["/bin/sh", "-c", command], cwd=self.root, capture_output=True, text=True)
        return _ExecResult(done.returncode, stdout=done.stdout, stderr=done.stderr)

    def write_file(self, path, content):
        super().write_file(path, content)
        with open(path, "wb") as f:
            f.write(self.files[path])


def test_copy_extracts_with_real_tar_and_mkdir(fake_r2egym, tmp_path):
    """TX-5: the copy extracts with a real tar into the destination."""
    # The command runs in a real shell: a destination that ends with "/" is the
    # directory to copy into, and a directory whose name starts with "-" is
    # not read as an option of mkdir.
    root = tmp_path / "root"
    root.mkdir()
    handle = _ShellHandle(root)
    env = adapter.make_fleet_repo_env(handle)
    src = tmp_path / "tool.py"
    src.write_text("print(1)\n")
    tree = tmp_path / "cmds"
    tree.mkdir()
    (tree / "a.sh").write_text("echo a\n")

    env.runtime.copy_to_container(str(src), f"{root}/opt/tools/")
    assert (root / "opt/tools/tool.py").read_text() == "print(1)\n"
    env.runtime.copy_to_container(str(tree) + "/", f"{root}/opt/")
    assert (root / "opt/cmds/a.sh").read_text() == "echo a\n"
    env.runtime.copy_to_container(str(src), "-dir/f.py")
    assert (root / "-dir/f.py").read_text() == "print(1)\n"
    env.runtime.copy_to_container(str(src), f"{root}/opt/tools/renamed.py")
    assert (root / "opt/tools/renamed.py").read_text() == "print(1)\n"
    for staged in handle.files:  # each staged tar is removed after the extract
        assert not os.path.exists(staged)


def test_reset_rebinds_and_detects_a_failed_rebind(fake_r2egym):
    """TX-8: reset() binds the same handle again, and a bind that fails raises."""
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    env.done = True
    assert env.reset() == "Environment reset"
    assert env.done is False and env.state is None
    assert env.runtime.container is handle and env.runtime.container_name == "sb-1"
    # The handle loses its sandbox: the base swallows the hook's error, and the
    # old binding must not pass for a new one.
    handle.sandbox_id = None
    with pytest.raises(RuntimeError, match="rebinding the environment failed"):
        env.reset()
    assert env.runtime.container is None
    # A handle that now names another sandbox binds that one.
    handle.sandbox_id = "sb-2"
    assert env.reset() == "Environment reset"
    assert env.runtime.container_name == "sb-2"


def test_fresh_eval_env_rejects_an_async_fleet(fake_r2egym):
    """TX-26: fresh_eval_env raises TypeError for an async fleet."""
    from ate_env_rl import AsyncSandboxFleet

    fleet = AsyncSandboxFleet.__new__(AsyncSandboxFleet)  # no client: nothing may be called
    with pytest.raises(TypeError, match=r"needs a SandboxFleet, got AsyncSandboxFleet"):
        with adapter.fresh_eval_env(fleet, _Handle()):
            pytest.fail("the body must not run")


def test_fresh_eval_env_validates_before_it_acquires(fake_r2egym):
    """TX-27: fresh_eval_env checks the dataset row before the acquire."""
    fleet = SimpleNamespace(acquire=MagicMock(), release=MagicMock())
    with pytest.raises(RuntimeError, match=r"metadata\['ds'\]"):
        with adapter.fresh_eval_env(fleet, _Handle(with_ds=False)):
            pytest.fail("the body must not run")
    fleet.acquire.assert_not_called()
    fleet.release.assert_not_called()


def test_fresh_eval_env_without_r2egym_acquires_nothing(monkeypatch):
    """TX-27: fresh_eval_env without R2E-Gym acquires nothing."""
    adapter._CLASSES = None
    monkeypatch.setitem(sys.modules, "r2egym", None)
    fleet = SimpleNamespace(acquire=MagicMock(), release=MagicMock())
    with pytest.raises(RuntimeError, match="not on PyPI"):
        with adapter.fresh_eval_env(fleet, _Handle()):
            pytest.fail("the body must not run")
    fleet.acquire.assert_not_called()
    fleet.release.assert_not_called()


def test_invalid_docker_environment_runs_no_command(fake_r2egym):
    """TX-4: an invalid docker_kwargs["environment"] raises before any command runs."""
    handle = _Handle()
    runtime_cls = adapter._build_classes()[0]
    with pytest.raises(TypeError, match="dict or a list"):
        runtime_cls(handle, environment="BAD")
    assert handle.execs == []  # not even the base's setup commands
    # A value that turns invalid after construction raises from run(); it is
    # not reported as a failed command.
    rt = runtime_cls(handle, environment={"A": "1"})
    rt.docker_kwargs["environment"] = "BAD"
    sent = len(handle.execs)
    with pytest.raises(TypeError, match="dict or a list"):
        rt.run("true")
    assert len(handle.execs) == sent
    rt.logger.error.assert_not_called()


def test_command_files_come_from_the_package_directory(fake_r2egym, monkeypatch):
    """TX-6: r2egym_command_files() returns the four tool files of the installed package."""
    pkg = sys.modules["r2egym"]
    tools = ["r2egym/file_editor.py", "search.py", "r2egym/execute_bash.py", "finish.py"]
    monkeypatch.setattr(pkg, "__file__", "/src/R2E-Gym/src/r2egym/__init__.py", raising=False)
    assert adapter.r2egym_command_files() == [
        os.path.join("/src/R2E-Gym/src/r2egym/agenthub/tools", t) for t in tools
    ]
    # A namespace package: __file__ is None, __path__ names the directory.
    monkeypatch.setattr(pkg, "__file__", None, raising=False)
    monkeypatch.setattr(pkg, "__path__", ["/ns/r2egym"], raising=False)
    assert adapter.r2egym_command_files() == [os.path.join("/ns/r2egym/agenthub/tools", t) for t in tools]
    monkeypatch.setattr(pkg, "__path__", [], raising=False)
    with pytest.raises(RuntimeError, match="no __file__ and no __path__"):
        adapter.r2egym_command_files()


def test_tx11_lost_sandbox_raises_infrastructure_error(fake_r2egym):
    """TX-11: a command on a lost sandbox raises the SDK's typed InfrastructureError with retryable."""
    crashed = SandboxStartError("crashed", sandbox_id="sb-1", reason=START_FAILURE_CRASHED)
    unavail = SandboxUnavailableError("gone", sandbox_id="sb-1", status="grpc UNAVAILABLE")
    no_cap = SandboxStartError("full", sandbox_id="sb-1", reason=START_FAILURE_NO_CAPACITY)
    proto = SandboxProtocolError("bad arg", sandbox_id="sb-1")
    cmd_start = CommandStartError("no bin", sandbox_id="sb-1")
    non_retryable = InfrastructureError("fatal", sandbox_id="sb-1", retryable=False)

    for err in (unavail, no_cap):
        handle = _Handle()
        env = adapter.make_fleet_repo_env(handle)
        handle.replies["boom"] = err
        with pytest.raises(type(err)) as exc_info:
            env.runtime.run("boom")
        assert exc_info.value is err
        assert exc_info.value.retryable is True
        # Retryable non-crashed errors do not latch; a subsequent command still runs.
        assert env.runtime.run("echo ok") == ("ran: echo ok\n", "0")

    for err, expected_retryable in (
        (crashed, True),
        (proto, False),
        (cmd_start, False),
        (non_retryable, False),
    ):
        handle = _Handle()
        env = adapter.make_fleet_repo_env(handle)
        handle.replies["boom"] = err
        with pytest.raises(type(err)) as exc_info:
            env.runtime.run("boom")
        assert exc_info.value is err
        assert exc_info.value.retryable is expected_retryable


def test_tx11_failed_command_in_a_live_sandbox_is_a_result(fake_r2egym):
    """TX-11, TX-3: non-zero exits and timeouts in a live sandbox return (output, code) results."""
    handle = _Handle()
    handle.replies["exit1"] = _ExecResult(1, stdout="oops\n")
    handle.replies["missing"] = _ExecResult(127, stderr="not found\n")
    handle.replies["killed"] = _ExecResult(137, stderr="oom\n")
    handle.replies["slow"] = _ExecResult(None, timed_out=True)
    handle.replies["t124"] = _ExecResult(124)
    env = adapter.make_fleet_repo_env(handle)
    rt = env.runtime

    assert rt.run("exit1") == ("oops\n", "Error: Exit code 1")
    assert rt.run("missing") == ("not found\n", "Error: Exit code 127")
    assert rt.run("killed") == ("oom\n", "Error: Exit code 137")
    assert rt.run("slow", timeout=12) == ("The command took too long to execute (>12s)", "-1")
    assert rt.run("t124", timeout=30) == ("The command took too long to execute (>30s)", "-1")
    assert rt.run("echo still-alive") == ("ran: echo still-alive\n", "0")


def test_tx12_compute_reward_on_a_lost_sandbox_raises(fake_r2egym, monkeypatch):
    """TX-12: compute_reward() on a lost sandbox raises InfrastructureError with no reward and resets _grading."""
    crashed = SandboxStartError("crashed", sandbox_id="sb-1", reason=START_FAILURE_CRASHED)
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    handle.replies["run_tests.sh"] = crashed
    with pytest.raises(SandboxStartError) as exc_info:
        env.compute_reward()
    assert exc_info.value is crashed
    assert env.runtime._grading is False

    # Transient SandboxUnavailableError raises during grade, clears _grading, and leaves later commands unphased.
    unavail = SandboxUnavailableError("unavailable", sandbox_id="sb-1")
    handle2 = _Handle(sandbox_id="sb-2")
    env2 = adapter.make_fleet_repo_env(handle2)
    handle2.replies["run_tests.sh"] = unavail
    with pytest.raises(SandboxUnavailableError) as exc_info2:
        env2.compute_reward()
    assert exc_info2.value is unavail
    assert env2.runtime._grading is False
    assert env2.runtime.run("echo after") == ("ran: echo after\n", "0")
    assert handle2.phases[-2:] == ["grade", None]

    # Even if base _calculate_reward swallows Exception and returns 0.0, compute_reward() re-raises.
    swallowed = SandboxUnavailableError("swallowed", sandbox_id="sb-swallow")
    handle_swallow = _Handle(sandbox_id="sb-swallow")
    env_swallow = adapter.make_fleet_repo_env(handle_swallow)
    handle_swallow.replies["run_tests.sh"] = swallowed

    def swallowing_calc_reward(self, get_test_output=False, timeout=300):
        try:
            self.run("bash /root/run_tests.sh", timeout=timeout)
        except Exception:
            return 0.0
        return 1.0

    with monkeypatch.context() as mp:
        mp.setattr(fake_r2egym.DockerRuntime, "_calculate_reward", swallowing_calc_reward)
        with pytest.raises(SandboxUnavailableError) as swallow_exc:
            env_swallow.compute_reward()
    assert swallow_exc.value is swallowed
    assert env_swallow.runtime._grading is False
    assert env_swallow.runtime._last_handle_error is None

    # fresh_eval_env releases the eval handle when compute_reward() raises.
    eval_handle = _Handle(sandbox_id="sb-eval")
    eval_handle.replies["run_tests.sh"] = crashed
    fleet = SimpleNamespace(acquire=MagicMock(return_value=eval_handle), release=MagicMock())
    with pytest.raises(SandboxStartError) as exc_info3:
        with adapter.fresh_eval_env(fleet, _Handle(sandbox_id="sb-agent")) as (_, eval_env):
            eval_env.compute_reward()
    assert exc_info3.value is crashed
    fleet.release.assert_called_once_with(eval_handle)


def _is_fatal_error(err: InfrastructureError) -> bool:
    return (isinstance(err, SandboxStartError) and err.reason == START_FAILURE_CRASHED) or not err.retryable


@pytest.mark.parametrize(
    "err_factory",
    [
        lambda: SandboxStartError("crashed", sandbox_id="sb-1", reason=START_FAILURE_CRASHED),
        lambda: SandboxProtocolError("bad arg", sandbox_id="sb-1"),
        lambda: CommandStartError("missing bin", sandbox_id="sb-1"),
        lambda: SandboxUnavailableError("gone", sandbox_id="sb-1", retryable=False),
        lambda: SandboxStartError(
            "no cap", sandbox_id="sb-1", reason=START_FAILURE_NO_CAPACITY, retryable=False
        ),
    ],
    ids=[
        "crashed",
        "sandbox-protocol",
        "command-start",
        "unavailable-non-retryable",
        "no-capacity-non-retryable",
    ],
)
@pytest.mark.parametrize("trigger", ["run", "compute_reward", "copy_write", "copy_exec", "copy_timeout_cleanup"])
def test_tx13_no_second_call_to_a_crashed_environment(fake_r2egym, tmp_path, err_factory, trigger):
    """TX-13: after a crashed or non-retryable InfrastructureError, later calls raise without touching the handle."""
    err = err_factory()
    if isinstance(err, SandboxStartError) and err.reason == START_FAILURE_CRASHED:
        assert err.retryable is True
    else:
        assert err.retryable is False

    src = tmp_path / "payload.py"
    src.write_text("print(1)\n")
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    rt = env.runtime

    if trigger == "run":
        handle.replies["trigger-cmd"] = err
        with pytest.raises(type(err)) as first_exc:
            rt.run("trigger-cmd")
    elif trigger == "compute_reward":
        handle.replies["run_tests.sh"] = err
        with pytest.raises(type(err)) as first_exc:
            env.compute_reward()
    elif trigger == "copy_write":
        handle.write_error = err
        with pytest.raises(type(err)) as first_exc:
            rt.copy_to_container(str(src), "/tmp/payload.py")
    elif trigger == "copy_exec":
        handle.replies["-xmf"] = err
        with pytest.raises(type(err)) as first_exc:
            rt.copy_to_container(str(src), "/tmp/payload.py")
    else:
        handle.replies["-xmf"] = _ExecResult(None, timed_out=True)
        handle.replies["rm -f /tmp/ate-env-copy-"] = err
        with pytest.raises(type(err)) as first_exc:
            rt.copy_to_container(str(src), "/tmp/payload.py")

    assert first_exc.value is err
    assert rt._grading is False

    execs_before = len(handle.execs)
    writes_before = handle.write_calls
    files_before = dict(handle.files)
    # Clear triggers on the handle to prove the adapter never calls the handle again.
    handle.replies.clear()
    handle.write_error = None

    with pytest.raises(type(err)) as run_exc:
        rt.run("echo should-not-run")
    assert run_exc.value is err

    with pytest.raises(type(err)) as copy_exc:
        rt.copy_to_container(str(src), "/tmp/second.py")
    assert copy_exc.value is err

    with pytest.raises(type(err)) as reward_exc:
        env.compute_reward()
    assert reward_exc.value is err
    assert rt._grading is False

    # reset() rebinds the same handle without clearing _fatal_error.
    assert env.reset() == "Environment reset"
    with pytest.raises(type(err)) as post_reset_exc:
        rt.run("echo after-reset")
    assert post_reset_exc.value is err

    assert len(handle.execs) == execs_before
    assert handle.write_calls == writes_before
    assert handle.files == files_before


def _tb_depth(tb) -> int:
    depth = 0
    while tb is not None:
        depth += 1
        tb = tb.tb_next
    return depth


def _tb_names(tb) -> list[str]:
    names = []
    while tb is not None:
        names.append(tb.tb_frame.f_code.co_name)
        tb = tb.tb_next
    return names


def test_tx11_step_and_setup_propagate_infrastructure_errors(fake_r2egym, monkeypatch):
    """TX-11, TX-13: env.step() and setup_env() propagate InfrastructureError past upstream except Exception."""
    # 1. Setup error swallowed by DockerRuntime.setup_env() still raises out of make_fleet_repo_env
    #    and preserves the original traceback from handle.exec.
    setup_err = SandboxStartError("crashed", sandbox_id="sb-1", reason=START_FAILURE_CRASHED)
    setup_handle = _Handle()
    setup_handle.replies["echo setup"] = setup_err
    with pytest.raises(SandboxStartError) as setup_exc:
        adapter.make_fleet_repo_env(setup_handle)
    assert setup_exc.value is setup_err
    assert "exec" in _tb_names(setup_exc.value.__traceback__)

    # 1b. Multi-step setup_env: a retryable error swallowed in step 1 is not erased
    #     when step 2 succeeds before __init__ returns.
    def two_step_setup(self):
        for cmd in ("echo setup-1", "echo setup-2"):
            try:
                self.run(cmd)
            except Exception as e:
                self.logger.error("Error setting up environment: %r", e)

    with monkeypatch.context() as mp:
        mp.setattr(fake_r2egym.DockerRuntime, "setup_env", two_step_setup)
        multi_err = SandboxUnavailableError("transient setup loss", sandbox_id="sb-1")
        multi_handle = _Handle()
        multi_handle.replies["echo setup-1"] = multi_err
        with pytest.raises(SandboxUnavailableError) as multi_exc:
            adapter.make_fleet_repo_env(multi_handle)
        assert multi_exc.value is multi_err
        assert [c for c, _, _ in multi_handle.execs] == ["echo setup-1", "echo setup-2"]

    # 2. Retryable InfrastructureError propagates from env.step() with original traceback and without latching.
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    env.commands = [SimpleNamespace(name="bash")]
    unavail = SandboxUnavailableError("gone", sandbox_id="sb-1")
    handle.replies["boom"] = unavail
    with pytest.raises(SandboxUnavailableError) as step_exc:
        env.step(_FakeAction("bash", "boom"))
    assert step_exc.value is unavail
    assert "exec" in _tb_names(step_exc.value.__traceback__)
    # Live command failure and invalid actions still return observations as upstream expects.
    handle.replies["fail"] = _ExecResult(2, stdout="oops\n")
    obs, reward, done, _ = env.step(_FakeAction("bash", "fail"))
    assert obs.bash_output == "oops\n" and obs.error_code == "Error: Exit code 2"
    assert reward == 0 and done is False
    bad_obs, _, _, _ = env.step(_FakeAction("unknown_tool", "echo nope"))
    assert bad_obs.bash_output == "" and bad_obs.error_code == -1

    # 3. Fatal agent-phase error (crashed or CommandStartError) latches across step() and compute_reward().
    for fatal in (
        SandboxStartError("crashed", sandbox_id="sb-1", reason=START_FAILURE_CRASHED),
        CommandStartError("missing cwd", sandbox_id="sb-1"),
    ):
        h = _Handle()
        e = adapter.make_fleet_repo_env(h)
        e.commands = [SimpleNamespace(name="bash")]
        h.replies["boom"] = fatal
        with pytest.raises(type(fatal)) as first:
            e.step(_FakeAction("bash", "boom"))
        assert first.value is fatal
        execs_before = len(h.execs)
        h.replies.clear()
        step_depths = []
        for _ in range(3):
            with pytest.raises(type(fatal)) as second:
                e.step(_FakeAction("bash", "echo after"))
            assert second.value is fatal
            step_depths.append(_tb_depth(second.value.__traceback__))
        assert len(set(step_depths)) == 1
        with pytest.raises(type(fatal)) as grade:
            e.compute_reward()
        assert grade.value is fatal
        assert len(h.execs) == execs_before


def test_tx13_reset_to_new_sandbox_clears_latch_and_traceback_stays_bounded(fake_r2egym):
    """TX-13, TX-8: repeated latched raises keep bounded tracebacks; rebinding a new sandbox clears the latch."""
    crashed = SandboxStartError("crashed", sandbox_id="sb-1", reason=START_FAILURE_CRASHED)
    handle = _Handle(sandbox_id="sb-1")
    env = adapter.make_fleet_repo_env(handle)
    rt = env.runtime
    handle.replies["boom"] = crashed
    with pytest.raises(SandboxStartError) as first:
        rt.run("boom")
    assert first.value is crashed
    assert rt._last_handle_error is None
    handle.replies.clear()

    depths = []
    for _ in range(5):
        with pytest.raises(SandboxStartError) as exc:
            rt.run("echo blocked")
        assert exc.value is crashed
        names = _tb_names(exc.value.__traceback__)
        assert "exec" in names
        depths.append(_tb_depth(exc.value.__traceback__))
    assert len(set(depths)) == 1

    # Rebinding the same sandbox keeps the latch.
    assert env.reset() == "Environment reset"
    with pytest.raises(SandboxStartError) as same:
        rt.run("echo still-blocked")
    assert same.value is crashed

    # Rebinding a different sandbox_id clears the latch so calls reach the new sandbox.
    handle.sandbox_id = "sb-2"
    assert env.reset() == "Environment reset"
    assert rt.container_name == "sb-2"
    assert rt._fatal_error is None
    assert rt._fatal_tb is None
    assert rt.run("echo healthy") == ("ran: echo healthy\n", "0")


def test_tx11_non_infrastructure_error_propagates_without_latching(fake_r2egym, tmp_path):
    """Non-InfrastructureError exceptions from the handle propagate unchanged across all paths without latching."""
    # 1. Setup path (past setup_env's except Exception).
    setup_err = RuntimeError("runtime for environment sb-1 is closed")
    setup_handle = _Handle()
    setup_handle.replies["echo setup"] = setup_err
    with pytest.raises(RuntimeError) as setup_exc:
        adapter.make_fleet_repo_env(setup_handle)
    assert setup_exc.value is setup_err

    # 2. Direct rt.run and env.step() paths.
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    env.commands = [SimpleNamespace(name="bash")]
    rt = env.runtime
    conn_err = ConnectionError("socket reset")
    handle.replies["net-fail"] = conn_err
    with pytest.raises(ConnectionError) as exec_exc:
        rt.run("net-fail")
    assert exec_exc.value is conn_err
    assert rt._fatal_error is None

    closed_err = RuntimeError("runtime closed")
    handle.replies["closed-fail"] = closed_err
    with pytest.raises(RuntimeError) as step_exc:
        env.step(_FakeAction("bash", "closed-fail"))
    assert step_exc.value is closed_err
    assert rt._fatal_error is None
    assert rt.run("echo still-ok") == ("ran: echo still-ok\n", "0")

    # 3. copy_to_container write_file path.
    src = tmp_path / "payload.py"
    src.write_text("print(1)\n")
    write_err = ConnectionError("write reset")
    handle.write_error = write_err
    with pytest.raises(ConnectionError) as copy_exc:
        rt.copy_to_container(str(src), "/tmp/payload.py")
    assert copy_exc.value is write_err
    assert rt._fatal_error is None
    handle.write_error = None
    assert rt.run("echo still-ok-after-copy") == ("ran: echo still-ok-after-copy\n", "0")


def test_tx32_copy_on_a_lost_sandbox_raises_infrastructure_error(fake_r2egym, tmp_path):
    """TX-32: copy_to_container propagates typed InfrastructureError on write, extract, or timeout cleanup."""
    src = tmp_path / "x.patch"
    src.write_text("diff\n")

    # 1. Error during write_file: raises directly and runs no extract exec.
    unavail = SandboxUnavailableError("write lost", sandbox_id="sb-1")
    h1 = _Handle()
    env1 = adapter.make_fleet_repo_env(h1)
    h1.write_error = unavail
    execs_before = len(h1.execs)
    with pytest.raises(SandboxUnavailableError) as exc1:
        env1.runtime.copy_to_container(str(src), "/tmp/x.patch")
    assert exc1.value is unavail
    assert len(h1.execs) == execs_before

    # 2. Error during extract exec: raises directly and sends no rm -f cleanup exec.
    crashed = SandboxStartError("crashed", sandbox_id="sb-1", reason=START_FAILURE_CRASHED)
    h2 = _Handle()
    env2 = adapter.make_fleet_repo_env(h2)
    h2.replies["-xmf"] = crashed
    with pytest.raises(SandboxStartError) as exc2:
        env2.runtime.copy_to_container(str(src), "/tmp/x.patch")
    assert exc2.value is crashed
    assert h2.execs[-1][0].startswith("mkdir -p -- /tmp && tar")
    assert not any(cmd.startswith("rm -f ") for cmd, _, _ in h2.execs)

    # 3. Error during timeout cleanup rm -f: not masked by RuntimeError, and latches if fatal.
    h3 = _Handle()
    env3 = adapter.make_fleet_repo_env(h3)
    h3.replies["-xmf"] = _ExecResult(None, timed_out=True)
    h3.replies["rm -f /tmp/ate-env-copy-"] = crashed
    with pytest.raises(SandboxStartError) as exc3:
        env3.runtime.copy_to_container(str(src), "/tmp/x.patch")
    assert exc3.value is crashed
    # Latched from cleanup failure: next call raises without hitting the handle.
    execs_at_latch = len(h3.execs)
    with pytest.raises(SandboxStartError) as exc3_next:
        env3.runtime.run("echo blocked")
    assert exc3_next.value is crashed
    assert len(h3.execs) == execs_at_latch


_INFRA_CLASSES = st.sampled_from([
    InfrastructureError,
    SandboxUnavailableError,
    SandboxProtocolError,
    CommandStartError,
    SandboxStartError,
])
_RETRYABLE_OPT = st.sampled_from([None, True, False])
_START_REASONS = st.one_of(
    st.none(),
    st.sampled_from([START_FAILURE_CRASHED, START_FAILURE_NO_CAPACITY]),
    st.text(min_size=1, max_size=20),
)
_OPS = st.sampled_from(["run", "compute_reward", "copy_write", "copy_exec", "copy_timeout_cleanup"])
_FOLLOWUPS = st.sampled_from(["run", "compute_reward", "copy"])
_LIVE_RESULTS = st.one_of(
    st.tuples(st.just(None), st.just(True), st.text(max_size=20), st.text(max_size=20)),
    st.tuples(st.integers(min_value=0, max_value=255), st.just(False), st.text(max_size=20), st.text(max_size=20)),
)


def _build_infra_error(cls, retryable, reason) -> InfrastructureError:
    if cls is SandboxStartError:
        return cls("boom", sandbox_id="sb-prop", retryable=retryable, reason=reason)
    return cls("boom", sandbox_id="sb-prop", retryable=retryable)


@settings(
    max_examples=200,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    cls=_INFRA_CLASSES,
    retryable=_RETRYABLE_OPT,
    reason=_START_REASONS,
    op=_OPS,
    followup=_FOLLOWUPS,
    live=_LIVE_RESULTS,
)
@example(
    cls=SandboxStartError,
    retryable=True,
    reason=START_FAILURE_CRASHED,
    op="run",
    followup="compute_reward",
    live=(None, True, "", ""),
)
@example(
    cls=SandboxUnavailableError,
    retryable=None,
    reason=None,
    op="copy_timeout_cleanup",
    followup="run",
    live=(124, False, "", ""),
)
def test_tx33_prop_error_classification_invariants(
    fake_r2egym, tmp_path, cls, retryable, reason, op, followup, live
):
    """TX-33: generated infra errors propagate with retryable and latch iff crashed or non-retryable; live exits/timeouts stay results."""
    err = _build_infra_error(cls, retryable, reason)
    expected_retryable = cls.default_retryable if retryable is None else retryable
    assert err.retryable is expected_retryable

    src = tmp_path / "prop.txt"
    if not src.exists():
        src.write_text("prop\n")

    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    rt = env.runtime

    if op == "run":
        handle.replies["op-cmd"] = err
        with pytest.raises(cls) as exc_info:
            rt.run("op-cmd")
    elif op == "compute_reward":
        handle.replies["run_tests.sh"] = err
        with pytest.raises(cls) as exc_info:
            env.compute_reward()
    elif op == "copy_write":
        handle.write_error = err
        with pytest.raises(cls) as exc_info:
            rt.copy_to_container(str(src), "/tmp/prop.txt")
    elif op == "copy_exec":
        handle.replies["-xmf"] = err
        with pytest.raises(cls) as exc_info:
            rt.copy_to_container(str(src), "/tmp/prop.txt")
    else:
        handle.replies["-xmf"] = _ExecResult(None, timed_out=True)
        handle.replies["rm -f /tmp/ate-env-copy-"] = err
        with pytest.raises(cls) as exc_info:
            rt.copy_to_container(str(src), "/tmp/prop.txt")

    assert exc_info.value is err
    assert exc_info.value.retryable is expected_retryable
    if isinstance(err, SandboxStartError):
        assert exc_info.value.reason == reason
    assert rt._grading is False

    # Clear scripted errors and check follow-up behavior.
    handle.replies.clear()
    handle.write_error = None
    execs_before = len(handle.execs)
    writes_before = handle.write_calls
    files_before = len(handle.files)

    if _is_fatal_error(err):
        with pytest.raises(cls) as follow_exc:
            if followup == "run":
                rt.run("echo follow")
            elif followup == "compute_reward":
                env.compute_reward()
            else:
                rt.copy_to_container(str(src), "/tmp/follow.txt")
        assert follow_exc.value is err
        assert rt._grading is False
        assert len(handle.execs) == execs_before
        assert handle.write_calls == writes_before
        assert len(handle.files) == files_before
    else:
        if followup == "run":
            out, code = rt.run("echo follow")
            assert code == "0" and "ran: echo follow" in out
            assert len(handle.execs) == execs_before + 1
        elif followup == "compute_reward":
            assert env.compute_reward() == 1.0
            assert rt._grading is False
            assert len(handle.execs) == execs_before + 1
        else:
            rt.copy_to_container(str(src), "/tmp/follow.txt")
            assert handle.write_calls == writes_before + 1
            assert len(handle.files) == files_before + 1
            assert len(handle.execs) == execs_before + 1

    # In-guest live outcomes always stay (output, exit code) results and never latch _fatal_error.
    exit_code, timed_out, stdout, stderr = live
    live_res = ExecResult(exit_code=exit_code, stdout=stdout, stderr=stderr, timed_out=timed_out)
    live_handle = _Handle()
    live_env = adapter.make_fleet_repo_env(live_handle)
    live_handle.replies["live-cmd"] = live_res
    out, code = live_env.runtime.run("live-cmd", timeout=15)
    if timed_out or exit_code == 124:
        assert (out, code) == ("The command took too long to execute (>15s)", "-1")
    elif exit_code != 0:
        assert (out, code) == (stdout + stderr, f"Error: Exit code {exit_code}")
    else:
        assert (out, code) == (adapter._ANSI.sub("", stdout + stderr), "0")
    assert live_env.runtime._fatal_error is None
    assert live_env.runtime.run("echo still-live") == ("ran: echo still-live\n", "0")

    # Live non-zero exits and timeouts during compute_reward() return a float reward and do not raise.
    live_handle.replies["run_tests.sh"] = live_res
    reward = live_env.compute_reward()
    assert isinstance(reward, float)
    assert live_env.runtime._grading is False
    assert live_env.runtime._fatal_error is None


@pytest.mark.parametrize(
    "reason",
    ["crashed", "deleted", "unreachable", "replaced", "restarted", None],
)
@pytest.mark.parametrize(
    "trigger", ["run", "compute_reward", "copy_write", "copy_exec", "copy_timeout_cleanup"]
)
def test_fl94_r2egym_latches_sandbox_lost(fake_r2egym, tmp_path, reason, trigger):
    """FL-94: R2E-Gym adapter latches SandboxLostError of any reason (as TX-13) and sends no further call."""
    err = SandboxLostError(
        f"sandbox lost ({reason})",
        sandbox_id="sb-1",
        reason=reason,
        crash_reason="oom" if reason == "crashed" else "",
    )
    assert err.retryable is True

    src = tmp_path / "payload.py"
    src.write_text("print(1)\n")
    handle = _Handle()
    env = adapter.make_fleet_repo_env(handle)
    rt = env.runtime

    if trigger == "run":
        handle.replies["trigger-cmd"] = err
        with pytest.raises(SandboxLostError) as first_exc:
            rt.run("trigger-cmd")
    elif trigger == "compute_reward":
        handle.replies["run_tests.sh"] = err
        with pytest.raises(SandboxLostError) as first_exc:
            env.compute_reward()
    elif trigger == "copy_write":
        handle.write_error = err
        with pytest.raises(SandboxLostError) as first_exc:
            rt.copy_to_container(str(src), "/tmp/payload.py")
    elif trigger == "copy_exec":
        handle.replies["-xmf"] = err
        with pytest.raises(SandboxLostError) as first_exc:
            rt.copy_to_container(str(src), "/tmp/payload.py")
    else:
        handle.replies["-xmf"] = _ExecResult(None, timed_out=True)
        handle.replies["rm -f /tmp/ate-env-copy-"] = err
        with pytest.raises(SandboxLostError) as first_exc:
            rt.copy_to_container(str(src), "/tmp/payload.py")

    assert first_exc.value is err
    assert rt._grading is False

    # Clear scripted failures; follow-up calls must raise the latched error without touching the handle.
    handle.replies.clear()
    handle.write_error = None
    execs_before = len(handle.execs)
    writes_before = handle.write_calls

    with pytest.raises(SandboxLostError) as follow_run:
        rt.run("echo after")
    assert follow_run.value is err

    with pytest.raises(SandboxLostError) as follow_copy:
        rt.copy_to_container(str(src), "/tmp/after.py")
    assert follow_copy.value is err

    with pytest.raises(SandboxLostError) as follow_reward:
        env.compute_reward()
    assert follow_reward.value is err
    assert rt._grading is False

    assert len(handle.execs) == execs_before
    assert handle.write_calls == writes_before

    # Rebinding the same sandbox_id keeps the latch; a new sandbox_id clears it.
    env.reset()
    with pytest.raises(SandboxLostError) as still_latched:
        rt.run("echo still-latched")
    assert still_latched.value is err
    assert len(handle.execs) == execs_before

    handle.sandbox_id = "sb-fresh"
    env.reset()
    assert rt.run("echo fresh") == ("ran: echo fresh\n", "0")
