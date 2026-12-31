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

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import timedelta

from ..errors import SandboxLostError
from ..types import ExecResult
from .base import RuntimeGuestHook


class MockRuntimeHook(RuntimeGuestHook):
    """In-memory mock guest hook implementing file operations and command responses."""

    def __init__(
        self,
        *,
        sandbox_id: str | None = None,
        liveness_state: Callable[[], str | None] | None = None,
    ):
        self._sandbox_id = sandbox_id
        self._liveness_state = liveness_state
        self.files: dict[str, bytes] = {}
        self.executed_commands: list[str] = []
        self.custom_responses: dict[str, ExecResult | BaseException] = {}

    def _check_not_lost(self) -> None:
        if self._liveness_state is not None and self._liveness_state() == "lost":
            msg = (
                f"mock sandbox {self._sandbox_id} is unreachable"
                if self._sandbox_id
                else "mock sandbox is unreachable"
            )
            raise SandboxLostError(
                msg,
                sandbox_id=self._sandbox_id,
                reason="unreachable",
                crash_reason="",
            )

    def is_alive(self, timeout: float | timedelta | None = None) -> bool:
        """Return False after MockBackendDriver.lose or .replace; True otherwise (FL-96)."""
        if self._liveness_state is not None and self._liveness_state() in ("lost", "replaced"):
            return False
        return True

    def set_response(self, command_substring: str,
                     result: ExecResult | BaseException) -> None:
        """Preset a result, or an exception (e.g. SandboxUnavailableError) to raise."""
        self.custom_responses[command_substring] = result

    def exec(self, command: str | list[str], cwd: str = "",
             env: dict[str, str] | None = None, timeout_s: float = 120.0,
             *, wait_for_output_eof: bool = False) -> ExecResult:
        self._check_not_lost()
        del wait_for_output_eof
        cmd_str = command if isinstance(command, str) else " ".join(command)
        self.executed_commands.append(cmd_str)

        # Check for preset custom responses
        for sub, res in self.custom_responses.items():
            if sub in cmd_str:
                if isinstance(res, BaseException):
                    raise res
                return res

        # Default standard behaviors for common RL / SWE-bench commands
        if "pytest" in cmd_str:
            if "test_version" in cmd_str:
                return ExecResult(exit_code=0, stdout="=== 1 passed in 0.42s ===\n", stderr="")
            return ExecResult(exit_code=0, stdout="=== ALL TESTS PASSED ===\n", stderr="")

        if "git apply" in cmd_str or "patch -p1" in cmd_str:
            return ExecResult(exit_code=0, stdout="Applied patch successfully\n", stderr="")

        if "git -C /testbed log" in cmd_str:
            return ExecResult(exit_code=0, stdout="READY mock-pod 1234abc Base commit\n", stderr="")

        return ExecResult(exit_code=0, stdout=f"Mock exec ok: {cmd_str}\n", stderr="")

    def stream_process(self, argv: list[str], cwd: str = "",
                       env: dict[str, str] | None = None) -> Iterator[str]:
        cmd_str = " ".join(argv)
        yield f"Process started: {cmd_str}\n"
        yield "Process completed.\n"

    def write_file(self, path: str, content: bytes | str) -> None:
        self._check_not_lost()
        raw = content.encode("utf-8") if isinstance(content, str) else content
        self.files[path] = raw

    def read_file_bytes(self, path: str) -> bytes:
        self._check_not_lost()
        if path not in self.files:
            raise FileNotFoundError(f"Mock file not found: {path}")
        return self.files[path]
