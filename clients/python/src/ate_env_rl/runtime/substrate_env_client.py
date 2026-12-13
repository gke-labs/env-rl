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

import asyncio
import builtins
import logging
import queue
import threading
import time
from collections.abc import AsyncIterator, Iterator, Sequence
from datetime import timedelta
from typing import Any

from ..client import Client as AteClient
from ..config import TracerConfig
from ..env import Env as AteEnv
from ..errors import (
    CommandStartError,
    FailedPreconditionError,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    RpcError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
    _is_environment_not_found,
    _rpc_infra_error,
)
from ..follow import follow_output
from ..loop_runner import LoopRunner
from ..telemetry.trace_recorder import handle_exec_span
from ..types import (
    EgressHostCheck,
    EgressPolicy,
    EgressPolicyUpdate,
    ExecResult,
    ShellResult,
)
from .base import RuntimeGuestHook

logger = logging.getLogger("ate_env_rl.runtime.substrate_env_client")

# How long exec_async waits for the kill it sends once its outer deadline
# fired, resumes of the kill's wait included, so it cannot run far past it.
_DEADLINE_KILL_BOUND_S = 30.0


def guest_infra_error(e: Exception, env_id: str) -> InfrastructureError:
    """The InfrastructureError exec_async raises for e, a failed guest call.

    A start failure keeps its own error, and so does any other
    InfrastructureError, such as the retryable ProcessLostError of a process
    the guest no longer has. NOT_FOUND for the environment or
    its actor is retryable on a fresh sandbox, as are UNAVAILABLE,
    DEADLINE_EXCEEDED, INTERNAL and ABORTED; the rest (INVALID_ARGUMENT,
    PERMISSION_DENIED, FAILED_PRECONDITION, another NOT_FOUND,
    RESOURCE_EXHAUSTED, ...) is not. The Go client's Retryable gives the same
    answers (proto/testdata/client-parity/error_mapping.json).
    """
    if isinstance(e, SandboxStartError):
        if e.sandbox_id is None:
            e.sandbox_id = env_id
        return e
    if isinstance(e, InfrastructureError):
        return e
    if isinstance(e, (InvalidArgumentError, PermissionDeniedError, FailedPreconditionError)):
        # A fresh sandbox gets the same answer; ProcessExitedError is a
        # FailedPreconditionError.
        return SandboxProtocolError(str(e), sandbox_id=env_id)
    if isinstance(e, NotFoundError):
        if _is_environment_not_found(e):
            return SandboxUnavailableError(str(e), sandbox_id=env_id)
        return CommandStartError(str(e), sandbox_id=env_id)
    if isinstance(e, RpcError):
        return _rpc_infra_error(e, env_id)
    return InfrastructureError(str(e), sandbox_id=env_id)


class SubstrateEnvClientRuntime(RuntimeGuestHook):
    """Substrate guest hook backed directly by the official ate_env_rl.Env handle.

    Leverages ate_env_rl.Client and ate_env_rl.Env for process execution, streaming,
    and chunked file I/O over gRPC.
    """

    def __init__(
        self,
        env_id: str,
        *,
        endpoint: str | None = None,
        atespace: str = "ate-env",
        client: AteClient | None = None,
        env: AteEnv | None = None,
        loop_runner: LoopRunner | None = None,
        tracer_config: TracerConfig | None = None,
    ):
        if not env_id:
            raise ValueError("env_id is required for SubstrateEnvClientRuntime")
        self.env_id = env_id
        self.endpoint = endpoint or "localhost:7777"
        self.atespace = atespace
        # Used only for a client the runtime builds itself; a shared client
        # keeps its own tracing configuration.
        self.tracer_config = tracer_config

        self._loop_runner = loop_runner
        self._owns_loop_runner = loop_runner is None
        self._lock = threading.Lock()

        if env is not None:
            self._env = env
            self._client = env._client
            self._owns_client = False
        elif client is not None:
            self._client = client
            self._env = client.env(env_id, atespace=atespace)
            self._owns_client = False
        else:
            self._client = None
            self._env = None
            self._owns_client = True
        self._closed = False

    @property
    def env(self) -> AteEnv:
        self._check_open()
        with self._lock:
            if self._env is None:
                if self._client is None:
                    self._client = AteClient(self.endpoint, tracer_config=self.tracer_config)
                self._env = self._client.env(self.env_id, atespace=self.atespace)
            return self._env

    def _get_loop_runner(self) -> LoopRunner:
        with self._lock:
            if self._loop_runner is None:
                self._loop_runner = LoopRunner(name="ate-substrate-runtime-sync")
                self._owns_loop_runner = True
            return self._loop_runner

    async def close_async(self) -> None:
        """Close client if owned."""
        if not self._closed:
            self._closed = True
            if self._owns_client and self._client:
                await self._client.close()
                self._client = None
            if self._owns_loop_runner and self._loop_runner:
                self._loop_runner.stop()
                self._loop_runner = None

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._loop_runner:
                if self._owns_client and self._client:
                    self._loop_runner.run(self._client.close())
                    self._client = None
                if self._owns_loop_runner:
                    self._loop_runner.stop()
                    self._loop_runner = None
            elif self._owns_client and self._client:
                self._sync(self._client.close())

    def _own(self, err: SandboxStartError) -> SandboxStartError:
        """err with this environment's id, for a start failure ate-env-api reported."""
        if err.sandbox_id is None:
            err.sandbox_id = self.env_id
        return err

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError(f"runtime for environment {self.env_id} is closed")

    def _sync(self, coro: Any) -> Any:
        return self._get_loop_runner().run(coro)

    async def exec_async(
        self,
        command: str | list[str],
        cwd: str = "",
        env: dict[str, str] | None = None,
        timeout_s: float = 120.0,
    ) -> ExecResult:
        """Native async execution honoring command contract: argv list runs directly, string runs in shell."""
        self._check_open()
        t0 = time.monotonic()
        grace_s = 5.0
        active_env = self.env

        try:
            active_proc = None
            try:
                if isinstance(command, (list, tuple)):
                    argv = list(command)
                    if not argv:
                        raise ValueError("command must not be empty")

                    async def _run_argv() -> ShellResult:
                        nonlocal active_proc
                        proc = await active_env.start_process(
                            argv, cwd=cwd, env=env, timeout=timeout_s
                        )
                        active_proc = proc
                        # Resumes a broken stream as Env.shell() does.
                        out = await follow_output(proc, offset=0, span=handle_exec_span.get())
                        assert out.exit is not None
                        return ShellResult(
                            stdout=out.stdout.decode("utf-8", errors="replace"),
                            stderr=out.stderr.decode("utf-8", errors="replace"),
                            exit_code=out.exit.exit_code,
                            timed_out=out.exit.timed_out,
                        )

                    if hasattr(asyncio, "timeout"):
                        async with asyncio.timeout(timeout_s + grace_s):
                            shell_res = await _run_argv()
                    else:
                        shell_res = await asyncio.wait_for(_run_argv(), timeout=timeout_s + grace_s)
                else:
                    if hasattr(asyncio, "timeout"):
                        async with asyncio.timeout(timeout_s + grace_s):
                            shell_res = await active_env.shell(
                                command, cwd=cwd, env=env, timeout=timeout_s
                            )
                    else:
                        shell_res = await asyncio.wait_for(
                            active_env.shell(command, cwd=cwd, env=env, timeout=timeout_s),
                            timeout=timeout_s + grace_s,
                        )
            except (builtins.TimeoutError, asyncio.TimeoutError):
                if active_proc is not None:
                    try:
                        await asyncio.wait_for(active_proc.kill(), _DEADLINE_KILL_BOUND_S)
                    except (builtins.TimeoutError, asyncio.TimeoutError):
                        logger.warning(
                            "environment %s: gave up waiting for the kill of process %s "
                            "after %gs past the exec deadline",
                            self.env_id,
                            active_proc.id,
                            _DEADLINE_KILL_BOUND_S,
                        )
                    except Exception:
                        pass
                duration = time.monotonic() - t0
                return ExecResult(
                    exit_code=None,
                    stdout="",
                    stderr="",
                    duration_s=duration,
                    timed_out=True,
                )

            duration = time.monotonic() - t0
            if shell_res.timed_out is not None:
                timed_out = shell_res.timed_out
            else:
                # A guest that predates Process.timed_out: infer it from 137
                # (128 + SIGKILL, what the guest sends at the timeout) at or
                # past the deadline. An OOM kill that late reads as one too.
                timed_out = shell_res.exit_code == 137 and duration >= timeout_s
            return ExecResult(
                exit_code=None if timed_out else shell_res.exit_code,
                stdout=shell_res.stdout,
                stderr=shell_res.stderr,
                duration_s=duration,
                timed_out=timed_out,
            )
        except SandboxStartError as e:
            raise self._own(e)
        except InfrastructureError:
            raise
        except Exception as e:
            raise self._infra_error(e) from e

    def _infra_error(self, e: Exception) -> InfrastructureError:
        """The InfrastructureError exec_async raises for e (see guest_infra_error)."""
        if isinstance(e, SandboxStartError):
            return self._own(e)
        return guest_infra_error(e, self.env_id)

    def exec(
        self,
        command: str | list[str],
        cwd: str = "",
        env: dict[str, str] | None = None,
        timeout_s: float = 120.0,
    ) -> ExecResult:
        """Synchronous wrapper for exec_async."""
        return self._sync(self.exec_async(command, cwd=cwd, env=env, timeout_s=timeout_s))

    async def stream_process_async(
        self,
        argv: list[str],
        cwd: str = "",
        env: dict[str, str] | None = None,
    ) -> AsyncIterator[str]:
        """Stream real-time output chunks from running process inside guest."""
        self._check_open()
        try:
            proc = await self.env.start_process(argv, cwd=cwd, env=env)
            async for chunk in proc.output(follow=True):
                if chunk.stdout is not None:
                    yield chunk.stdout.decode("utf-8", errors="replace")
                elif chunk.stderr is not None:
                    yield chunk.stderr.decode("utf-8", errors="replace")
        except SandboxStartError as e:
            raise self._own(e)
        except (InvalidArgumentError, NotFoundError, RpcError) as e:
            raise SandboxUnavailableError(str(e), sandbox_id=self.env_id) from e
        except Exception as e:
            raise InfrastructureError(str(e), sandbox_id=self.env_id) from e

    def stream_process(
        self,
        argv: list[str],
        cwd: str = "",
        env: dict[str, str] | None = None,
    ) -> Iterator[str]:
        """Synchronously stream output chunks in real time."""
        self._check_open()
        q: queue.Queue[tuple[str | None, Exception | None]] = queue.Queue()

        async def _pump():
            try:
                async for item in self.stream_process_async(argv, cwd=cwd, env=env):
                    q.put((item, None))
                q.put((None, None))
            except Exception as e:
                q.put((None, e))

        fut = self._get_loop_runner().submit(_pump())
        try:
            while True:
                item, err = q.get()
                if err is not None:
                    raise err
                if item is None:
                    break
                yield item
        finally:
            fut.cancel()

    async def write_file_async(self, path: str, content: bytes | str) -> None:
        """Write file content directly into guest filesystem via FileSystemService."""
        self._check_open()
        raw = content.encode("utf-8") if isinstance(content, str) else content
        try:
            await self.env.write_file(path, raw)
        except SandboxStartError as e:
            raise self._own(e)
        except InvalidArgumentError as e:
            raise SandboxProtocolError(str(e), sandbox_id=self.env_id) from e
        except NotFoundError as e:
            raise SandboxUnavailableError(str(e), sandbox_id=self.env_id) from e
        except RpcError as e:
            raise _rpc_infra_error(e, self.env_id) from e
        except Exception as e:
            raise InfrastructureError(str(e), sandbox_id=self.env_id) from e

    def write_file(self, path: str, content: bytes | str) -> None:
        self._sync(self.write_file_async(path, content))

    async def read_file_bytes_async(self, path: str) -> bytes:
        """Read binary file content from guest filesystem via FileSystemService."""
        self._check_open()
        try:
            return await self.env.read_file_bytes(path)
        except SandboxStartError as e:
            raise self._own(e)
        except NotFoundError as e:
            if _is_environment_not_found(e):
                raise SandboxUnavailableError(str(e), sandbox_id=self.env_id) from e
            raise FileNotFoundError(f"File not found in sandbox: {path}") from e
        except InvalidArgumentError as e:
            raise SandboxProtocolError(str(e), sandbox_id=self.env_id) from e
        except RpcError as e:
            raise _rpc_infra_error(e, self.env_id) from e
        except Exception as e:
            raise InfrastructureError(str(e), sandbox_id=self.env_id) from e

    def read_file_bytes(self, path: str) -> bytes:
        return self._sync(self.read_file_bytes_async(path))

    async def set_egress_policy_async(
        self, policy: EgressPolicy, *, wait: bool = False, timeout: float | timedelta | None = None
    ) -> EgressPolicyUpdate:
        """Store the environment's egress policy with ``Env.set_egress_policy``."""
        self._check_open()
        return await self.env.set_egress_policy(policy, wait=wait, timeout=timeout)

    def set_egress_policy(
        self, policy: EgressPolicy, *, wait: bool = False, timeout: float | timedelta | None = None
    ) -> EgressPolicyUpdate:
        return self._sync(self.set_egress_policy_async(policy, wait=wait, timeout=timeout))

    async def get_egress_policy_async(self) -> EgressPolicy:
        """Return the environment's egress policy with ``Env.egress_policy``."""
        self._check_open()
        return await self.env.egress_policy()

    def get_egress_policy(self) -> EgressPolicy:
        return self._sync(self.get_egress_policy_async())

    async def check_egress_async(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        """Resolve hostnames from inside the environment with ``Env.check_egress``."""
        self._check_open()
        try:
            return await self.env.check_egress(hostnames, timeout=timeout)
        except SandboxStartError as e:
            raise self._own(e)

    def check_egress(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        return self._sync(self.check_egress_async(hostnames, timeout=timeout))
