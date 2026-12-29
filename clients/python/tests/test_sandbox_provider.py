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

"""Unit tests for the Trellis Sandboxes-redesign adapter (TX-20..TX-23)."""

from __future__ import annotations

import dataclasses
import unittest
from typing import Any

from ate_env_rl.adapters.sandbox_provider import (
    CleanGradeTransition,
    ContainerSpec,
    Sandbox,
    SandboxProvider,
    SandboxSpec,
    SubstrateSandboxProvider,
    WarmupController,
    release_rollout_before_grade,
)
from ate_env_rl.lookahead import WarmReport
from ate_env_rl.types import EgressPolicy, ExecResult


class _FakeHandle:
    def __init__(self, sandbox_id: str) -> None:
        self.sandbox_id = sandbox_id
        self.exec_calls: list[tuple[str, dict[str, Any]]] = []
        self.files: dict[str, bytes] = {}
        self.alive = True

    def exec(self, cmd: str, **kwargs: Any) -> ExecResult:
        self.exec_calls.append((cmd, kwargs))
        return ExecResult(exit_code=1 if "fail" in cmd else 0, stdout="ok\n", stderr="", duration_s=0.01)

    def write_file(self, path: str, data: bytes) -> None:
        self.files[path] = bytes(data)

    def read_file_bytes(self, path: str) -> bytes:
        return self.files[path]

    def is_alive(self, timeout: float | None = None) -> bool:
        return self.alive


class _FakeWarmer:
    instances: list[_FakeWarmer] = []

    def __init__(self, fleet: Any, *, egress_policy: Any = None, keep_finished: int = 0) -> None:
        self.fleet = fleet
        self.egress_policy = egress_policy
        self.keep_finished = keep_finished
        self.added: list[tuple[Any, dict[str, int], bool]] = []
        self.finished: list[Any] = []
        self.closed = False
        _FakeWarmer.instances.append(self)

    def add(self, step_id: Any, counts: dict[str, int], *, wait: bool = False) -> WarmReport:
        self.added.append((step_id, dict(counts), wait))
        return WarmReport(changes={})

    def finish(self, step_id: Any) -> WarmReport:
        self.finished.append(step_id)
        return WarmReport(changes={})

    def close(self) -> WarmReport:
        self.closed = True
        return WarmReport(changes={})


class _FakeFleet:
    def __init__(self) -> None:
        self.events: list[tuple[str, str, Any]] = []
        self._seq = 0
        self.active: set[str] = set()
        self.peak_active = 0
        self.torndown = False
        self.fail_next_release = False

    def acquire(
        self,
        task: Any,
        *,
        timeout_s: float | None = None,
        source_snapshot: str | None = None,
    ) -> _FakeHandle:
        self._seq += 1
        sid = f"sbx-{self._seq}"
        self.active.add(sid)
        self.peak_active = max(self.peak_active, len(self.active))
        self.events.append(("acquire", sid, task.egress_policy))
        return _FakeHandle(sid)

    def release(self, handle: _FakeHandle) -> None:
        if self.fail_next_release:
            self.fail_next_release = False
            raise RuntimeError("transient release error")
        self.active.discard(handle.sandbox_id)
        self.events.append(("release", handle.sandbox_id, None))

    def teardown(self) -> None:
        self.torndown = True


def _spec(
    task_id: str = "t1",
    image: str = "img@sha256:" + "a" * 64,
    network_mode: str = "public",
) -> SandboxSpec:
    return SandboxSpec(
        task_id=task_id,
        primary=ContainerSpec(name="agent-runtime", image=image),
        workdir="/testbed",
        network_mode=network_mode,
        env_vars={"FOO": "bar"},
    )


class TestSandboxProvider(unittest.TestCase):
    def setUp(self) -> None:
        _FakeWarmer.instances.clear()

    def test_tx20_protocols_and_specs_are_runtime_checkable(self) -> None:
        """TX-20: Protocols and frozen specs satisfy runtime_checkable contracts."""
        fleet = _FakeFleet()
        provider = SubstrateSandboxProvider(fleet, warmer_cls=_FakeWarmer)
        spec = _spec()
        sbx = provider.acquire(spec)
        self.assertIsInstance(provider, SandboxProvider)
        self.assertIsInstance(provider, WarmupController)
        self.assertIsInstance(sbx, Sandbox)
        self.assertTrue(dataclasses.is_dataclass(spec))
        self.assertTrue(dataclasses.is_dataclass(spec.primary))

    def test_tx21_provider_wires_rollout_and_deny_all_grading_warmers(self) -> None:
        """TX-21: Provider routes deny-all specs to EgressPolicy() and warms separate grading pool."""
        fleet = _FakeFleet()
        provider = SubstrateSandboxProvider(fleet, warmer_cls=_FakeWarmer, keep_finished=2)
        img_a = "repo/a@sha256:" + "1" * 64
        img_b = "repo/b@sha256:" + "2" * 64

        reports = provider.warm_step(
            0,
            [_spec("t1", img_a, "public"), _spec("t2", img_b, "deny-all")],
            include_grading_pool=True,
            wait=True,
        )
        self.assertEqual(set(reports.keys()), {"rollout", "grading"})
        self.assertEqual(len(_FakeWarmer.instances), 2)

        rollout_w, grading_w = _FakeWarmer.instances
        self.assertIsNone(rollout_w.egress_policy)
        self.assertEqual(grading_w.egress_policy, EgressPolicy())
        self.assertEqual(rollout_w.added, [(0, {img_a: 1}, True)])
        self.assertEqual(grading_w.added, [(0, {img_a: 1, img_b: 1}, True)])

        sbx_pub = provider.acquire(_spec("t1", img_a, "public"))
        sbx_deny = provider.acquire(_spec("t2", img_b, "none"))
        self.assertIsNone(fleet.events[0][2])
        self.assertEqual(fleet.events[1][2], EgressPolicy())

        provider.release(sbx_pub)
        provider.release(sbx_deny)
        provider.finish_step(0)
        provider.close()
        self.assertTrue(rollout_w.closed)
        self.assertTrue(grading_w.closed)
        self.assertTrue(fleet.torndown)

    def test_tx21_provider_rejects_unsupported_specs_and_grading_policy(self) -> None:
        """TX-21: Provider rejects non-deny grading policy, sidecars, unknown modes, and resource overrides."""
        fleet = _FakeFleet()
        with self.assertRaises(ValueError):
            SubstrateSandboxProvider(fleet, grading_egress_policy=object())  # type: ignore[arg-type]

        provider = SubstrateSandboxProvider(fleet, warmer_cls=_FakeWarmer)
        # Sidecars rejected.
        bad_sidecar = dataclasses.replace(
            _spec(), sidecars=(ContainerSpec(name="eval", image="img@sha256:" + "b" * 64),)
        )
        with self.assertRaises(ValueError):
            provider.acquire(bad_sidecar)
        # Unknown network_mode rejected.
        with self.assertRaises(ValueError):
            provider.acquire(_spec(network_mode="allowlist"))
        # Resource override rejected.
        bad_res = SandboxSpec(
            task_id="t1",
            primary=ContainerSpec(name="agent-runtime", image="img@sha256:" + "a" * 64, cpu_request="4"),
        )
        with self.assertRaises(ValueError):
            provider.acquire(bad_res)

    def test_tx22_sandbox_exec_copy_liveness_and_container_guard(self) -> None:
        """TX-22: SubstrateSandbox uses read_file_bytes, check=False, guards closed I/O, reset, and release retry."""
        fleet = _FakeFleet()
        provider = SubstrateSandboxProvider(fleet, warmer_cls=_FakeWarmer)
        spec = _spec()
        sbx = provider.acquire(spec)

        res = sbx.exec("pytest fail", timeout_s=60.0, phase="grade")
        self.assertEqual(res.exit_code, 1)
        self.assertEqual(sbx.handle.exec_calls[0][0], "pytest fail")
        self.assertEqual(sbx.handle.exec_calls[0][1]["cwd"], "/testbed")
        self.assertEqual(sbx.handle.exec_calls[0][1]["phase"], "grade")
        self.assertIs(sbx.handle.exec_calls[0][1]["check"], False)

        sbx.copy_to({"/tmp/p.diff": b"diff\n"})
        self.assertEqual(sbx.copy_from("/tmp/p.diff"), b"diff\n")
        self.assertTrue(sbx.is_alive())

        with self.assertRaises(NotImplementedError):
            sbx.reset()
        with self.assertRaises(ValueError):
            sbx.exec("ls", container="eval")
        with self.assertRaises(ValueError):
            sbx.copy_to({"/tmp/x": b"1"}, container="eval")
        with self.assertRaises(ValueError):
            sbx.copy_from("/tmp/x", container="eval")

        # Failed release leaves sandbox open so close() can be retried.
        fleet.fail_next_release = True
        with self.assertRaisesRegex(RuntimeError, "transient release error"):
            sbx.close()
        self.assertTrue(sbx.is_alive())

        sbx.close()
        sbx.close()  # idempotent once released
        self.assertFalse(sbx.is_alive())
        with self.assertRaisesRegex(RuntimeError, "closed"):
            sbx.exec("ls")
        with self.assertRaisesRegex(RuntimeError, "closed"):
            sbx.copy_to({"/tmp/a": b"1"})
        with self.assertRaisesRegex(RuntimeError, "closed"):
            sbx.copy_from("/tmp/a")
        self.assertEqual([e[0] for e in fleet.events], ["acquire", "release"])

    def test_tx23_release_rollout_before_grade_orders_handle_release(self) -> None:
        """TX-23: release_rollout_before_grade releases rollout handle before acquiring deny-all grade."""
        fleet = _FakeFleet()
        provider = SubstrateSandboxProvider(fleet, warmer_cls=_FakeWarmer)
        rollout_spec = _spec("t1", network_mode="public")
        rollout_sbx = provider.acquire(rollout_spec)

        with release_rollout_before_grade(provider, rollout_sbx, rollout_spec) as (
            grade_sbx,
            transition,
        ):
            self.assertIsInstance(transition, CleanGradeTransition)
            self.assertTrue(transition.rollout_released_before_grade_acquire)
            self.assertGreaterEqual(transition.handle_release_s, 0.0)
            self.assertGreaterEqual(transition.grade_acquire_s, 0.0)
            self.assertEqual(transition.rollout_sandbox_id, "sbx-1")
            self.assertEqual(transition.grade_sandbox_id, "sbx-2")
            self.assertEqual(fleet.peak_active, 1)
            self.assertEqual(grade_sbx.spec.network_mode, "deny-all")

        self.assertEqual(
            [(op, sid) for op, sid, _ in fleet.events],
            [("acquire", "sbx-1"), ("release", "sbx-1"), ("acquire", "sbx-2"), ("release", "sbx-2")],
        )
        self.assertEqual(fleet.events[2][2], EgressPolicy())
        self.assertEqual(fleet.active, set())

    def test_tx23_release_rollout_before_grade_releases_grade_on_error(self) -> None:
        """TX-23: Grading sandbox is always released when grading raises an error."""
        fleet = _FakeFleet()
        provider = SubstrateSandboxProvider(fleet, warmer_cls=_FakeWarmer)
        rollout_spec = _spec("t1", network_mode="public")
        rollout_sbx = provider.acquire(rollout_spec)

        with self.assertRaisesRegex(RuntimeError, "grader crashed"):
            with release_rollout_before_grade(provider, rollout_sbx, rollout_spec):
                raise RuntimeError("grader crashed")

        self.assertEqual(fleet.active, set())
        self.assertEqual(fleet.peak_active, 1)


if __name__ == "__main__":
    unittest.main()
