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
import concurrent.futures
import logging
import queue
import threading
import time
import weakref
from collections.abc import AsyncIterator, Iterator, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import grpc

from ..client import Client as AteClient
from ..client import _grpc_timeout
from ..config import TracerConfig
from ..env import Env as AteEnv
from ..errors import (
    START_FAILURE_CRASHED,
    CommandStartError,
    FailedPreconditionError,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProcessLostError,
    RpcError,
    SandboxLostError,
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
    EnvironmentStatus,
    ExecResult,
    GuestProbe,
    RawSandboxInstance,
    ShellResult,
)
from .base import RuntimeGuestHook

logger = logging.getLogger("ate_env_rl.runtime.substrate_env_client")

# How long exec_async waits for the kill it sends once its outer deadline
# fired, resumes of the kill's wait included, so it cannot run far past it.
_DEADLINE_KILL_BOUND_S = 30.0

# Deadline for internal liveness probes at acquire, after a guest call wakes
# a suspended sandbox, and after a failed guest call (FL-91, FL-92, FL-93, FL-97).
_PROBE_DEADLINE_S = 10.0


@dataclass
class _FillProbeState:
    task: asyncio.Task[None]
    waiters: int = 0


def _should_probe_lost(err: InfrastructureError) -> bool:
    """Whether a failed guest-call error triggers a lost-sandbox probe (FL-92)."""
    return isinstance(err, (SandboxUnavailableError, ProcessLostError)) and not isinstance(
        err, SandboxLostError
    )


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


_TRANSIENT_PROBE_CODES = frozenset(
    {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.INTERNAL,
    }
)


async def lost_sandbox_error(
    env: AteEnv,
    cause: BaseException | None = None,
    timeout: float | timedelta | None = 10.0,
) -> SandboxLostError | None:
    """Probe ``env`` once and return a ``SandboxLostError`` when the sandbox is lost (AE-33).

    Compares the probe answer with the identity kept by ``env`` (AE-29). Returns
    a ``SandboxLostError`` (FL-88) for ``env.id`` with the ``reason`` and
    ``crash_reason`` of FL-92 and with ``cause.status`` when ``cause`` is an
    ``InfrastructureError``. Returns ``None`` when the probe shows the sandbox
    alive or fails with a transient error (``RpcError`` with ``UNAVAILABLE``,
    ``DEADLINE_EXCEEDED``, ``RESOURCE_EXHAUSTED``, ``ABORTED``, or ``INTERNAL``,
    or a local ``TimeoutError``). Any other client error (including
    ``RpcError`` with ``UNIMPLEMENTED`` or ``UNAUTHENTICATED``,
    ``PermissionDeniedError``, ``FailedPreconditionError``, and
    ``InvalidArgumentError``), ``asyncio.CancelledError``, and invalid
    ``timeout`` values (``TypeError`` or ``ValueError``) are raised unchanged.
    """
    _grpc_timeout(timeout)
    cause_status = cause.status if isinstance(cause, InfrastructureError) else None
    try:
        result = await env.probe(timeout=timeout)
    except NotFoundError:
        return SandboxLostError(
            f"sandbox {env.id} was deleted",
            sandbox_id=env.id,
            status=cause_status,
            reason="deleted",
            crash_reason="",
        )
    except (builtins.TimeoutError, asyncio.TimeoutError):
        return None
    except RpcError as e:
        if e.code in _TRANSIENT_PROBE_CODES:
            return None
        raise

    uid_mismatch, boot_mismatch = env._identity_mismatch(result.uid, result.guest_boot_id)
    if uid_mismatch:
        return SandboxLostError(
            f"sandbox {env.id} was replaced",
            sandbox_id=env.id,
            status=cause_status,
            reason="replaced",
            crash_reason="",
        )
    if result.status == EnvironmentStatus.CRASHED:
        msg = f"sandbox {env.id} crashed"
        if result.crash_reason:
            msg = f"{msg}: {result.crash_reason}"
        return SandboxLostError(
            msg,
            sandbox_id=env.id,
            status=cause_status,
            reason="crashed",
            crash_reason=result.crash_reason,
        )
    if result.status == EnvironmentStatus.DELETING:
        return SandboxLostError(
            f"sandbox {env.id} is being deleted",
            sandbox_id=env.id,
            status=cause_status,
            reason="deleted",
            crash_reason="",
        )
    if boot_mismatch:
        return SandboxLostError(
            f"sandbox {env.id} guest restarted",
            sandbox_id=env.id,
            status=cause_status,
            reason="restarted",
            crash_reason="",
        )
    if result.status == EnvironmentStatus.RUNNING and result.guest == GuestProbe.UNREACHABLE:
        return SandboxLostError(
            f"sandbox {env.id} guest is unreachable",
            sandbox_id=env.id,
            status=cause_status,
            reason="unreachable",
            crash_reason="",
        )
    return None


class SubstrateEnvClientRuntime(RuntimeGuestHook):
    """Substrate guest hook backed directly by the official ate_env_rl.Env handle.

    Leverages ate_env_rl.Client and ate_env_rl.Env for process execution, streaming,
    and chunked file I/O over gRPC.
    """

    _claimed_instance: RawSandboxInstance | None = None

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
        self._guest_reached = False
        self._probe_unimplemented = False
        self._fill_probes: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, _FillProbeState
        ] = weakref.WeakKeyDictionary()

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

    def _has_guest_reached(self) -> bool:
        if self._guest_reached:
            return True
        if self._env is not None and getattr(self._env, "_guest_reached", False):
            self._guest_reached = True
            return True
        return False

    async def _probe_initial_async(self) -> None:
        """Probe once at acquire to seed Env identity without failing acquire (FL-91, FL-99)."""
        if self._closed or self._probe_unimplemented:
            return
        try:
            result = await self.env.probe(timeout=_PROBE_DEADLINE_S)
            if result.guest == GuestProbe.REACHABLE:
                self._guest_reached = True
        except RpcError as e:
            if e.code == grpc.StatusCode.UNIMPLEMENTED:
                self._probe_unimplemented = True
        except Exception:
            pass

    def _probe_initial(self) -> None:
        """Synchronous acquire probe via LoopRunner (FL-91, FL-99)."""
        if self._closed or self._probe_unimplemented:
            return
        self._sync(self._probe_initial_async())

    async def _run_fill_probe(self) -> None:
        if self._closed or self._probe_unimplemented or self._has_guest_reached():
            return
        try:
            result = await self.env.probe(timeout=_PROBE_DEADLINE_S)
            if result.guest == GuestProbe.REACHABLE:
                self._guest_reached = True
        except RpcError as e:
            if e.code == grpc.StatusCode.UNIMPLEMENTED:
                self._probe_unimplemented = True
        except Exception:
            pass

    async def _maybe_fill_boot_id_async(self) -> None:
        """Send one coalesced fill probe after a successful guest call until GUEST_PROBE_REACHABLE (FL-97, FL-98, FL-99)."""
        if self._closed or self._probe_unimplemented or self._has_guest_reached():
            return
        loop = asyncio.get_running_loop()
        state = self._fill_probes.get(loop)
        if state is None or state.task.done():
            task = loop.create_task(self._run_fill_probe())
            state = _FillProbeState(task=task)
            self._fill_probes[loop] = state
        state.waiters += 1
        try:
            await asyncio.shield(state.task)
        finally:
            state.waiters -= 1
            if state.waiters == 0 and not state.task.done():
                if self._fill_probes.get(loop) is state:
                    self._fill_probes.pop(loop, None)
                state.task.cancel()
            elif state.task.done() and self._fill_probes.get(loop) is state:
                self._fill_probes.pop(loop, None)

    async def _probe_lost_async(self, cause: InfrastructureError) -> SandboxLostError | None:
        """Probe once via shared lost_sandbox_error (AE-33, FL-92, FL-93, FL-99)."""
        if self._closed or self._probe_unimplemented:
            return None
        try:
            return await lost_sandbox_error(
                self.env, cause=cause, timeout=_PROBE_DEADLINE_S
            )
        except RpcError as e:
            if e.code == grpc.StatusCode.UNIMPLEMENTED:
                self._probe_unimplemented = True
            return None
        except Exception:
            return None

    async def _crashed_lost_error_async(self, err: SandboxStartError) -> SandboxLostError:
        """Convert a crashed SandboxStartError into SandboxLostError(reason='crashed') (FL-93, AE-33)."""
        lost = await self._probe_lost_async(err)
        if lost is not None and lost.reason == START_FAILURE_CRASHED and lost.crash_reason:
            return lost
        return SandboxLostError(
            str(err) or f"sandbox {self.env_id} crashed",
            sandbox_id=self.env_id,
            status=err.status,
            reason=START_FAILURE_CRASHED,
            crash_reason="",
        )

    async def is_alive_async(self, timeout: float | timedelta | None = None) -> bool:
        """Probe via ``Env.is_alive`` without waking (FL-90); False when closed."""
        if self._closed:
            return False
        _grpc_timeout(timeout)
        try:
            active_env = self.env
        except RuntimeError:
            if self._closed:
                return False
            raise
        try:
            return bool(await active_env.is_alive(timeout=timeout))
        except SandboxStartError as e:
            raise self._own(e)
        except InfrastructureError:
            raise
        except Exception as e:
            raise self._infra_error(e) from e

    def is_alive(self, timeout: float | timedelta | None = None) -> bool:
        """Synchronously probe via ``LoopRunner`` (FL-90); False when closed."""
        if self._closed:
            return False
        _grpc_timeout(timeout)
        return self._sync(self.is_alive_async(timeout=timeout))

    async def exec_async(
        self,
        command: str | list[str],
        cwd: str = "",
        env: dict[str, str] | None = None,
        timeout_s: float = 120.0,
        *,
        wait_for_output_eof: bool = False,
    ) -> ExecResult:
        """Native async execution honoring command contract: argv list runs directly, string runs in shell."""
        self._check_open()
        # A synchronous exec may have waited on LoopRunner across a reap.
        if self._claimed_instance is not None:
            lifetime = self._claimed_instance._lifetime
            if lifetime.deleted or lifetime.reaping or lifetime.delete_only:
                raise RuntimeError(f"environment {self.env_id} is being deleted or was deleted")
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
                            argv,
                            cwd=cwd,
                            env=env,
                            timeout=timeout_s,
                            wait_for_output_eof=wait_for_output_eof,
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
                                command,
                                cwd=cwd,
                                env=env,
                                timeout=timeout_s,
                                wait_for_output_eof=wait_for_output_eof,
                            )
                    else:
                        shell_res = await asyncio.wait_for(
                            active_env.shell(
                                command,
                                cwd=cwd,
                                env=env,
                                timeout=timeout_s,
                                wait_for_output_eof=wait_for_output_eof,
                            ),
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
            result = ExecResult(
                exit_code=None if timed_out else shell_res.exit_code,
                stdout=shell_res.stdout,
                stderr=shell_res.stderr,
                duration_s=duration,
                timed_out=timed_out,
            )
        except SandboxStartError as e:
            err = self._own(e)
            if err.reason == START_FAILURE_CRASHED:
                raise await self._crashed_lost_error_async(err) from err
            raise err
        except InfrastructureError as e:
            if _should_probe_lost(e):
                lost = await self._probe_lost_async(e)
                if lost is not None:
                    raise lost from e
            raise
        except Exception as e:
            infra = self._infra_error(e)
            if isinstance(infra, SandboxUnavailableError) and not isinstance(infra, SandboxLostError):
                infra.__cause__ = e
                lost = await self._probe_lost_async(infra)
                if lost is not None:
                    raise lost from infra
            raise infra from e
        if not result.timed_out and result.exit_code == 0:
            await self._maybe_fill_boot_id_async()
        return result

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
        *,
        wait_for_output_eof: bool = False,
    ) -> ExecResult:
        """Synchronous wrapper for exec_async."""
        return self._sync(
            self.exec_async(
                command,
                cwd=cwd,
                env=env,
                timeout_s=timeout_s,
                wait_for_output_eof=wait_for_output_eof,
            )
        )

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
        q: queue.Queue[tuple[str | None, BaseException | None]] = queue.Queue()

        async def _pump():
            try:
                async for item in self.stream_process_async(argv, cwd=cwd, env=env):
                    q.put((item, None))
                q.put((None, None))
            except BaseException as e:
                q.put((None, e))

        def _on_done(done: concurrent.futures.Future[Any]) -> None:
            if done.cancelled():
                q.put((None, concurrent.futures.CancelledError()))

        fut = self._get_loop_runner().submit(_pump())
        fut.add_done_callback(_on_done)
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
            err = self._own(e)
            if err.reason == START_FAILURE_CRASHED:
                raise await self._crashed_lost_error_async(err) from err
            raise err
        except InvalidArgumentError as e:
            raise SandboxProtocolError(str(e), sandbox_id=self.env_id) from e
        except InfrastructureError as e:
            if _should_probe_lost(e):
                lost = await self._probe_lost_async(e)
                if lost is not None:
                    raise lost from e
            raise
        except NotFoundError as e:
            infra = SandboxUnavailableError(str(e), sandbox_id=self.env_id)
            infra.__cause__ = e
            lost = await self._probe_lost_async(infra)
            if lost is not None:
                raise lost from infra
            raise infra from e
        except RpcError as e:
            infra = _rpc_infra_error(e, self.env_id)
            if isinstance(infra, SandboxUnavailableError):
                infra.__cause__ = e
                lost = await self._probe_lost_async(infra)
                if lost is not None:
                    raise lost from infra
            raise infra from e
        except Exception as e:
            raise InfrastructureError(str(e), sandbox_id=self.env_id) from e
        await self._maybe_fill_boot_id_async()

    def write_file(self, path: str, content: bytes | str) -> None:
        self._sync(self.write_file_async(path, content))

    async def read_file_bytes_async(self, path: str) -> bytes:
        """Read binary file content from guest filesystem via FileSystemService."""
        self._check_open()
        try:
            data = await self.env.read_file_bytes(path)
        except SandboxStartError as e:
            err = self._own(e)
            if err.reason == START_FAILURE_CRASHED:
                raise await self._crashed_lost_error_async(err) from err
            raise err
        except InfrastructureError as e:
            if _should_probe_lost(e):
                lost = await self._probe_lost_async(e)
                if lost is not None:
                    raise lost from e
            raise
        except NotFoundError as e:
            if _is_environment_not_found(e):
                infra = SandboxUnavailableError(str(e), sandbox_id=self.env_id)
                infra.__cause__ = e
                lost = await self._probe_lost_async(infra)
                if lost is not None:
                    raise lost from infra
                raise infra from e
            raise FileNotFoundError(f"File not found in sandbox: {path}") from e
        except InvalidArgumentError as e:
            raise SandboxProtocolError(str(e), sandbox_id=self.env_id) from e
        except RpcError as e:
            infra = _rpc_infra_error(e, self.env_id)
            if isinstance(infra, SandboxUnavailableError):
                infra.__cause__ = e
                lost = await self._probe_lost_async(infra)
                if lost is not None:
                    raise lost from infra
            raise infra from e
        except Exception as e:
            raise InfrastructureError(str(e), sandbox_id=self.env_id) from e
        await self._maybe_fill_boot_id_async()
        return data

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
