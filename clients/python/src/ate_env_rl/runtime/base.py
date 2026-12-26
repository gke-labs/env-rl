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

from abc import ABC, abstractmethod
from collections.abc import Iterator, Sequence
from datetime import timedelta

from ..types import EgressHostCheck, EgressPolicy, EgressPolicyUpdate, ExecResult


def command_to_argv(command: str | list[str]) -> list[str]:
    """Command contract shared by every runtime.

    A ``str`` is a shell command and always runs as ``bash -c <command>``. A
    list is executed directly as argv, without a shell. As a result, a typo
    in a shell string exits 127 (an agent outcome that is scored), while a
    missing ``argv[0]`` raises ``CommandStartError`` (masked).
    """
    if isinstance(command, str):
        return ["bash", "-c", command]
    argv = list(command)
    if not argv:
        raise ValueError("command must not be empty")
    return argv


class RuntimeGuestHook(ABC):
    """
    Data Plane (Runtime Protocol) Interface.
    
    Governs in-guest execution: running commands, streaming processes,
    transferring files, and exposing interactive sessions.
    """

    @abstractmethod
    def exec(self, command: str | list[str], cwd: str = "",
             env: dict[str, str] | None = None, timeout_s: float = 120.0,
             *, wait_for_output_eof: bool = False) -> ExecResult:
        """Execute command inside the guest container/actor.

        Returns an ExecResult only if the guest ran the command and it either
        exited or was killed at ``timeout_s`` (``timed_out=True``). Raises an
        ``InfrastructureError`` subclass for every other outcome; transport or
        HTTP/gRPC statuses are never encoded as exit codes.

        When ``wait_for_output_eof=True``, asks the guest to wait until stdout
        and stderr reach EOF before reporting exit (bounded by ``timeout_s`` and
        floored at the guest's output exit grace). Note that
        ``SandboxHandle.exec`` replaces ``timeout_s=None`` with
        ``default_timeout_s`` and ``SubstrateEnvClientRuntime.exec_async`` stops
        every call at ``timeout_s + 5.0`` s (``RS-26``); callers that need the
        guest default timeout or an unbounded wait should use
        ``Env.start_process`` or ``Env.shell``. On EOF wait
        timeout expiry, ``timed_out`` stays ``False`` and surviving children are
        not killed. Older servers or guest snapshots reject this flag with
        ``SandboxProtocolError`` (non-retryable ``INVALID_ARGUMENT``). Older
        custom ``RuntimeGuestHook`` subclasses that omit this parameter stay
        compatible when ``False`` and raise ``TypeError`` when ``True``.
        """

    @abstractmethod
    def stream_process(self, argv: list[str], cwd: str = "",
                       env: dict[str, str] | None = None) -> Iterator[str]:
        """Stream real-time output chunks from a running guest process."""

    @abstractmethod
    def write_file(self, path: str, content: bytes | str) -> None:
        """Write file content directly into the guest filesystem."""

    @abstractmethod
    def read_file_bytes(self, path: str) -> bytes:
        """Read binary file content from the guest filesystem."""

    async def exec_async(self, command: str | list[str], cwd: str = "",
                         env: dict[str, str] | None = None, timeout_s: float = 120.0,
                         *, wait_for_output_eof: bool = False) -> ExecResult:
        """Asynchronously execute command inside the guest container/actor.

        See ``exec`` for ``wait_for_output_eof`` semantics and subclass
        compatibility.
        """
        import asyncio
        if wait_for_output_eof:
            return await asyncio.to_thread(
                self.exec,
                command,
                cwd=cwd,
                env=env,
                timeout_s=timeout_s,
                wait_for_output_eof=True,
            )
        return await asyncio.to_thread(self.exec, command, cwd=cwd, env=env, timeout_s=timeout_s)

    async def write_file_async(self, path: str, content: bytes | str) -> None:
        """Asynchronously write file content directly into the guest filesystem."""
        import asyncio
        await asyncio.to_thread(self.write_file, path, content)

    async def read_file_bytes_async(self, path: str) -> bytes:
        """Asynchronously read binary file content from the guest filesystem."""
        import asyncio
        return await asyncio.to_thread(self.read_file_bytes, path)

    def initialize(self, init_script: str | None = None, cwd: str = "",
                   timeout_s: float = 120.0) -> ExecResult:
        """Run post-boot initialization script inside the guest."""
        if not init_script:
            return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.0)
        return self.exec(["bash", "-c", init_script], cwd=cwd, timeout_s=timeout_s)

    def set_egress_policy(
        self, policy: EgressPolicy, *, wait: bool = False, timeout: float | timedelta | None = None
    ) -> EgressPolicyUpdate:
        """Store the environment's egress policy; returns an ``EgressPolicyUpdate``."""
        raise NotImplementedError(f"{type(self).__name__} has no egress policy support")

    def get_egress_policy(self) -> EgressPolicy:
        """Return the environment's stored egress policy."""
        raise NotImplementedError(f"{type(self).__name__} has no egress policy support")

    def check_egress(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        """Resolve hostnames from inside the environment."""
        raise NotImplementedError(f"{type(self).__name__} has no egress policy support")

    async def set_egress_policy_async(
        self, policy: EgressPolicy, *, wait: bool = False, timeout: float | timedelta | None = None
    ) -> EgressPolicyUpdate:
        """Asynchronously store the environment's egress policy."""
        import asyncio
        return await asyncio.to_thread(self.set_egress_policy, policy, wait=wait, timeout=timeout)

    async def get_egress_policy_async(self) -> EgressPolicy:
        """Asynchronously return the environment's stored egress policy."""
        import asyncio
        return await asyncio.to_thread(self.get_egress_policy)

    async def check_egress_async(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        """Asynchronously resolve hostnames from inside the environment."""
        import asyncio
        return await asyncio.to_thread(self.check_egress, hostnames, timeout=timeout)

    def is_alive(self, timeout: float | timedelta | None = None) -> bool:
        """Return whether the sandbox is still usable without running a command (FL-89).

        Defaults to True so a runtime without a liveness check does not read as dead.
        """
        return True

    async def is_alive_async(self, timeout: float | timedelta | None = None) -> bool:
        """Asynchronously return whether the sandbox is still usable (FL-89)."""
        import asyncio
        return await asyncio.to_thread(self.is_alive, timeout=timeout)

    def close(self) -> None:
        """Release client-side resources (connections, channels). Idempotent."""
