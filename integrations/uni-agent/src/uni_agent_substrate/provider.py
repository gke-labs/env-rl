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
"""uni-agent sandbox provider ``ate_env``: one Agent Substrate environment per episode.

The provider implements :class:`uni_agent.sandbox.base.Sandbox` on top of the
``ate_env_rl`` Python client (the Substrate environment API served by ate-env-api).
Each ``start()`` creates an environment from a digest-pinned rootfs image on a base
ActorTemplate; tools run commands with ``Env.start_process`` and read/write files
with the native file RPCs; ``stop()`` deletes the environment.

Long commands (SWE test suites run for many minutes) are collected in bounded
streaming windows and re-attached with byte offsets, so no single gRPC stream
outlives the atenet router's route timeout. ``open_shell`` returns a shell handle
that persists ``cd`` and exported variables across commands without tmux, which
uni-agent would otherwise try to install inside an environment that has no egress.

Config (``sandbox_kwargs`` in the task config, all optional):
  endpoint         ate-env-api address (default ``https://ate-env-api.ate-env.svc:7777``)
  atespace         atespace of the environments (default ``ate-env``)
  template         base ActorTemplate name (default: the server default template)
  image_digests    JSON file mapping tag refs to digest-pinned refs (default
                   ``$ATE_ENV_IMAGE_DIGESTS``); images already pinned pass through
  actor_prefix     environment id prefix (default ``ua``)
  stream_window_s  max seconds one output stream stays open (default 240)
  auth_token_env   env var holding a bearer token for ate-env-api (default ``SUBSTRATE_ENV_AUTH_TOKEN``;
                   with the default name, also resolves ``SUBSTRATE_ENV_AUTH_TOKEN_FILE`` via
                   ``ate_env_rl.resolve_auth_token_source``)
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import os
import posixpath
import random
import re
import shlex
import time
import uuid
import weakref
from pathlib import Path
from typing import Any, NoReturn

from ate_env_rl import Client, Env, resolve_auth_token_source
from ate_env_rl.errors import (
    START_FAILURE_CRASHED,
    CommandStartError,
    EnvError,
    FailedPreconditionError,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProcessExitedError,
    RpcError,
    SandboxLostError,
    SandboxStartError,
    SandboxUnavailableError,
)
from ate_env_rl.runtime.substrate_env_client import (
    guest_infra_error,
    lost_sandbox_error,
)
from ate_env_rl.types import EnvironmentStatus, Signal
from uni_agent.sandbox.base import ExecResult, Sandbox, SandboxConfig
from uni_agent.sandbox.registry import register_sandbox

logger = logging.getLogger(__name__)

DEFAULT_ENDPOINT = "https://ate-env-api.ate-env.svc:7777"
DEFAULT_ATESPACE = "ate-env"
DEFAULT_AUTH_TOKEN_ENV = "SUBSTRATE_ENV_AUTH_TOKEN"
_ALIVE = {
    EnvironmentStatus.RESUMING,
    EnvironmentStatus.RUNNING,
    EnvironmentStatus.SUSPENDING,
    EnvironmentStatus.SUSPENDED,
    EnvironmentStatus.PAUSING,
    EnvironmentStatus.PAUSED,
}
_STREAM_RETRIES = 3
_PROBE_TIMEOUT_S = 10.0

# One client per (event loop, endpoint, token, token_file): uni-agent runs tasks in Ray task
# processes, each with its own loop, and grpc.aio channels are bound to a loop. Keyed on the loop
# object itself (weakly) so a garbage-collected loop takes its clients with it instead of leaving a
# closed client under a reused id.
_CLIENTS: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, str, str | None], Client]
] = weakref.WeakKeyDictionary()


def _validate_auth_args(token: str | None, token_file: str | None) -> str | None:
    if token is not None and token_file is not None:
        raise ValueError("ate_env_rl: pass either token or token_file, not both")
    if token_file is None:
        return None
    if not isinstance(token_file, str):
        raise TypeError(f"ate_env_rl: token_file must be a str, not {type(token_file).__name__}")
    if type(token_file) is not str:
        token_file = str.__str__(token_file)
    if not token_file:
        raise ValueError("ate_env_rl: token_file must not be empty")
    return token_file


def _client_for(endpoint: str, token: str | None, token_file: str | None = None) -> Client:
    token_file = _validate_auth_args(token, token_file)
    loop = asyncio.get_running_loop()
    per_loop = _CLIENTS.get(loop)
    key = (endpoint, token or "", token_file)
    if per_loop is not None and key in per_loop:
        return per_loop[key]
    if token_file is not None:
        client = Client(endpoint, auth_token_file=token_file)
    else:
        # "" keeps Client from reading SUBSTRATE_ENV_AUTH_TOKEN or SUBSTRATE_ENV_AUTH_TOKEN_FILE
        # when auth_token_env names another variable.
        client = Client(endpoint, auth_token=token or "")
    _CLIENTS.setdefault(loop, {})[key] = client
    return client


@functools.lru_cache(maxsize=16)
def _load_digest_map(path: str | None) -> dict[str, str]:
    """tag -> digest-pinned reference map; read once per path per process (one sandbox per episode)."""
    if not path:
        return {}
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"image digest map {path!r} must be a JSON object")
    return {str(k): str(v) for k, v in data.items()}


def resolve_image(image: str, digests: dict[str, str]) -> str:
    """Return a digest-pinned reference for ``image`` or raise.

    Substrate rejects tag references for ``rootfs_image``; the recipe's
    ``resolve_images.sh`` writes the tag -> digest map this consults.
    """
    if "@sha256:" in image:
        return image
    pinned = digests.get(image)
    if pinned is None and "/" in image and not image.startswith("docker.io/"):
        pinned = digests.get("docker.io/" + image)
    if pinned is None:
        raise RuntimeError(
            f"image {image!r} is not digest-pinned and not in the image digest map; "
            "run integrations/uni-agent/scripts/resolve_images.sh for this dataset slice"
        )
    return pinned


_POOL_FULL_MARKER = "no worker has room"
_SLOW_WAKE_MARKER = "did not answer within the wake budget"
_BUSY_MARKER = "another operation is in progress"
# Guest missing-file NotFoundError format from guest/filesystem/service.go.
_MISSING_FILE_NOT_FOUND_RE = re.compile(r'^file "(?:[^"\\]|\\.)*" not found\Z')
# Guest ReadFile and WriteFile filesystem INTERNAL formats from guest/filesystem/service.go.
_GUEST_FS_INTERNAL_RE = re.compile(
    r'^failed to (?:open file|read file|create parent directories for|'
    r'create file|seek in file|write to file|close file|stat file|chmod file|rename file) '
    r'"(?:[^"\\]|\\.)*": '
)
# Guest Tracker.Start command-start failure formats from guest/process/tracker.go and service.go.
_GUEST_PROCESS_START_INTERNAL_RE = re.compile(r"^starting process: ")
_GUEST_PROCESS_CAP_RE = re.compile(r"^maximum concurrent processes limit reached \(")
# Guest ReadFile and WriteFile permission/argument formats from guest/filesystem/service.go.
_GUEST_FS_PERMISSION_DENIED_RE = re.compile(
    r'^(?:access denied: path "(?:[^"\\]|\\.)*" is outside sandbox root directory '
    r'"(?:[^"\\]|\\.)*"\Z|permission denied (?:reading|opening) "(?:[^"\\]|\\.)*")'
)
_GUEST_FS_INVALID_ARG_RE = re.compile(
    r"^(?:file path cannot be empty|seek_offset cannot be negative|no file data received|"
    r"expected_sha256 must be 64 lowercase hexadecimal characters|"
    r"cannot overwrite sandbox root directory|target path is a directory)\Z"
)
_GUEST_FS_FAILED_PRECONDITION_RE = re.compile(
    r"^target path is not a regular file or directory\Z"
)
_CREATE_RETRYABLE_CODE_NAMES = frozenset(
    {"NOT_FOUND", "UNAVAILABLE", "DEADLINE_EXCEEDED", "INTERNAL", "ABORTED"}
)


def _is_missing_file_not_found(exc: NotFoundError) -> bool:
    """True when ``exc`` matches ``guest/filesystem/service.go`` missing-file ``NotFound``."""
    return _MISSING_FILE_NOT_FOUND_RE.match(str(exc)) is not None


def _raise_mapped_create_error(exc: EnvError, env_id: str) -> NoReturn:
    """Classify a control-plane ``client.create`` failure without guest heuristics."""
    if isinstance(exc, InfrastructureError):
        if exc.sandbox_id is None:
            exc.sandbox_id = env_id
        raise exc
    if isinstance(
        exc, (NotFoundError, InvalidArgumentError, PermissionDeniedError, FailedPreconditionError)
    ):
        raise SandboxStartError(str(exc), sandbox_id=env_id, retryable=False) from exc
    if isinstance(exc, RpcError):
        code_name = getattr(exc.code, "name", None)
        status = f"grpc {code_name}" if code_name else None
        if code_name in _CREATE_RETRYABLE_CODE_NAMES:
            raise SandboxUnavailableError(str(exc), sandbox_id=env_id, status=status) from exc
        raise SandboxStartError(str(exc), sandbox_id=env_id, status=status, retryable=False) from exc
    raise SandboxStartError(str(exc), sandbox_id=env_id, retryable=False) from exc


def _is_pool_full(exc: BaseException) -> bool:
    """Substrate could not book the environment on any worker: it is unplaced, so delete it and queue a new one."""
    return _POOL_FULL_MARKER in str(exc)


def _is_slow_wake(exc: BaseException) -> bool:
    """The environment is booked and resuming but missed the server's wake budget (pool under a startup wave).

    Keep waiting on the same environment: deleting it now is rejected while it is mid-resume and would leave
    an orphan holding the booking.
    """
    return _SLOW_WAKE_MARKER in str(exc) and not _is_pool_full(exc)


def _is_capacity_error(exc: BaseException) -> bool:
    """True for either retryable wait condition (pool full or slow wake)."""
    return _is_pool_full(exc) or _is_slow_wake(exc)


_ROUTE_MARKERS = ("did not answer within the running budget", "upstream connect error")
_START_RETRIES = 3


def _is_transient_route_error(exc: BaseException) -> bool:
    """The sandbox is RUNNING but the exec route did not answer (e.g. "upstream connect error" under load):
    the command never started, so starting it again is safe. Wake/capacity errors are handled by start()."""
    text = str(exc)
    return any(m in text for m in _ROUTE_MARKERS) and not _is_capacity_error(exc)


def _is_busy(exc: BaseException) -> bool:
    """gRPC Aborted / "another operation is in progress": the actor is mid-resume or mid-suspend; retry shortly."""
    code = getattr(exc, "code", None)
    return getattr(code, "name", "") == "ABORTED" or _BUSY_MARKER in str(exc)


class _SandboxCoordinator:
    """Per-job coordinator (a detached Ray actor): startup gate plus a registry that reclaims orphans.

    Gate: at most ``limit`` environment start-ups in flight. uni-agent's ``SANDBOX_STARTUP_CONCURRENCY``
    semaphore lives in each runner process (one per session), so it bounds nothing across sessions: a
    1,000-session step issues 1,000 creates and wakes at once. Slots carry a lease so a holder that dies
    without releasing frees its slot.

    Registry: every environment id a provider creates is tracked with a lease that the owning session
    renews while it runs. Ids whose lease expired (owner never got ready, or its process died) or that the
    owner abandoned (delete kept failing) are deleted by a background sweep; under a saturated pool such
    environments otherwise sit RUNNING for the rest of the run, holding bookings no session uses.
    """

    def __init__(self, limit: int, lease_s: float, endpoint: str = "", atespace: str = DEFAULT_ATESPACE,
                 token: str | None = None, recheck_s: float = 5.0, sweep_s: float = 60.0,
                 delete_timeout_s: float = 30.0, *, token_file: str | None = None) -> None:
        token_file = _validate_auth_args(token, token_file)
        self._limit = int(limit)
        self._lease = float(lease_s)
        self._recheck = float(recheck_s)
        self._sweep_s = float(sweep_s)
        self._delete_timeout = float(delete_timeout_s)
        self._endpoint, self._atespace, self._token, self._token_file = endpoint, atespace, token, token_file
        self._held: dict[str, float] = {}
        self._cond = asyncio.Condition()
        self._tracked: dict[str, float] = {}   # env id -> lease expiry
        self._due: dict[str, int] = {}         # env id -> delete attempts so far
        self._sweeper: asyncio.Task | None = None
        self._client: Any = None
        self.reclaimed = 0

    # gate
    def _expire(self) -> None:
        now = time.monotonic()
        self._held = {t: e for t, e in self._held.items() if e > now}

    async def acquire(self, token: str) -> None:
        if self._limit <= 0:
            return
        async with self._cond:
            while True:
                self._expire()
                if len(self._held) < self._limit:
                    self._held[token] = time.monotonic() + self._lease
                    return
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._cond.wait(), self._recheck)  # re-check leases periodically

    async def release(self, token: str) -> None:
        async with self._cond:
            if self._held.pop(token, None) is not None:
                self._cond.notify(1)

    def held(self) -> int:
        self._expire()
        return len(self._held)

    # registry
    def track(self, env_id: str, lease_s: float) -> None:
        self._tracked[env_id] = time.monotonic() + float(lease_s)
        self._due.pop(env_id, None)
        self._ensure_sweeper()

    def heartbeat(self, env_id: str, lease_s: float) -> None:
        if env_id in self._tracked:
            self._tracked[env_id] = time.monotonic() + float(lease_s)

    def untrack(self, env_id: str) -> None:
        self._tracked.pop(env_id, None)
        self._due.pop(env_id, None)

    def abandon(self, env_id: str) -> None:
        self._tracked.pop(env_id, None)
        self._due.setdefault(env_id, 0)
        self._ensure_sweeper()

    def pending(self) -> dict[str, int]:
        return dict(self._due)

    def _ensure_sweeper(self) -> None:
        if self._sweeper is None or self._sweeper.done():
            self._sweeper = asyncio.get_running_loop().create_task(self._sweep_loop())

    async def _sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(self._sweep_s)
            with contextlib.suppress(Exception):
                await self.sweep()

    async def sweep(self) -> int:
        """Delete every due environment once; returns how many were reclaimed. Busy ones are retried next round."""
        now = time.monotonic()
        for env_id, expiry in list(self._tracked.items()):
            if expiry <= now:
                self._tracked.pop(env_id, None)
                self._due.setdefault(env_id, 0)
        if not self._due:
            return 0
        if self._client is None:
            if self._token_file is not None:
                self._client = Client(self._endpoint, auth_token_file=self._token_file)
            else:
                self._client = Client(self._endpoint, auth_token=self._token or "")
        done = 0
        for env_id in list(self._due):
            try:
                await asyncio.wait_for(self._client.delete(env_id, atespace=self._atespace), self._delete_timeout)
            except NotFoundError:
                self._due.pop(env_id, None)  # already gone (owner's delete landed after all, or purged)
                continue
            except FailedPreconditionError as exc:
                # CRASHED actors cannot be suspended, and this API deletes by suspend-then-delete: no retry will
                # help. They hold no booking; deploy.sh purges them through kubectl-ate at up/down.
                self._due.pop(env_id, None)
                logger.info("sandbox coordinator: %s cannot be deleted through the API (%s); left for the purge", env_id, exc)
                continue
            except Exception as exc:  # busy (mid-operation) or transient: retry next round, give up after 30 rounds
                self._due[env_id] += 1
                if _is_busy(exc) or self._due[env_id] < 30:
                    continue
                logger.warning("sandbox coordinator: giving up on orphan %s: %s", env_id, exc)
                self._due.pop(env_id, None)
                continue
            self._due.pop(env_id, None)
            done += 1
            self.reclaimed += 1
            logger.warning("sandbox coordinator: reclaimed orphan environment %s", env_id)
        return done


_COORDINATORS: dict[str, Any] = {}


@functools.cache
def _warn_no_coordinator(reason: str) -> None:  # once per process and reason
    logger.warning("sandbox coordinator unavailable (%s): the startup gate and the orphan sweep are off", reason)


def _coordinator(
    prefix: str,
    limit: int,
    lease_s: float,
    endpoint: str,
    atespace: str,
    token: str | None,
    *,
    token_file: str | None = None,
):
    """Handle to the job-wide coordinator actor, or None outside a Ray worker (then nothing is gated or swept)."""
    token_file = _validate_auth_args(token, token_file)
    try:
        import ray
    except ImportError:
        _warn_no_coordinator("ray is not installed")
        return None
    if not ray.is_initialized():
        _warn_no_coordinator("ray is not initialized in this process")
        return None
    name = f"{prefix}-sandbox-coordinator"
    handle = _COORDINATORS.get(name)
    if handle is None:
        handle = (
            ray.remote(num_cpus=0, max_concurrency=4096)(_SandboxCoordinator)
            .options(name=name, namespace="uni_agent_substrate", lifetime="detached", get_if_exists=True)
            .remote(limit, lease_s, endpoint, atespace, token, token_file=token_file)
        )
        _COORDINATORS[name] = handle
    return handle


@register_sandbox("ate_env")
class AteEnvSandbox(Sandbox):
    """Agent Substrate environment as a uni-agent sandbox."""

    supports_shell = True

    def __init__(
        self,
        *,
        image: str,
        runtime_timeout: float = 3600.0,
        endpoint: str = DEFAULT_ENDPOINT,
        atespace: str = DEFAULT_ATESPACE,
        template: str | None = None,
        image_digests: str | None = None,
        actor_prefix: str = "ua",
        stream_window_s: float = 240.0,
        start_wait_s: float = 1800.0,
        startup_concurrency: int | None = None,
        stop_retry_s: float = 120.0,
        auth_token_env: str = DEFAULT_AUTH_TOKEN_ENV,
        **ignored: Any,
    ) -> None:
        if not image:
            raise ValueError("ate_env provider requires a sandbox image")
        if ignored:
            logger.debug("ate_env provider ignoring sandbox kwargs %s", sorted(ignored))
        self.image = image
        self.runtime_timeout = float(runtime_timeout)
        self.endpoint = endpoint
        self.atespace = atespace
        self.template = template or None
        self._digests = _load_digest_map(image_digests or os.environ.get("ATE_ENV_IMAGE_DIGESTS"))
        self.actor_prefix = actor_prefix
        self.stream_window_s = float(stream_window_s)
        self.start_wait_s = float(start_wait_s)
        if startup_concurrency is None:  # default: the same knob uni-agent reads, applied job-wide here
            startup_concurrency = int(os.environ.get("SANDBOX_STARTUP_CONCURRENCY", "0") or 0)
        self.startup_concurrency = int(startup_concurrency)
        self.stop_retry_s = float(stop_retry_s)
        self._token: str | None = None
        self._token_file: str | None = None
        if auth_token_env == DEFAULT_AUTH_TOKEN_ENV:
            source = resolve_auth_token_source()
            if source is not None:
                if source.path is not None:
                    self._token_file = source.path
                else:
                    self._token = source()
        else:
            self._token = os.environ.get(auth_token_env, "").strip() or None
        self._env: Env | None = None
        self.env_id: str | None = None
        self._coord: Any = None
        self._last_heartbeat = 0.0

    @classmethod
    def from_config(cls, config: SandboxConfig) -> AteEnvSandbox:
        if getattr(config, "image_mounts", None):
            raise ValueError("ate_env provider does not support image_mounts; bake tools into the rootfs image")
        return cls(image=config.image or "", runtime_timeout=config.runtime_timeout, **config.sandbox_kwargs)

    # ----- lifecycle -----

    def _coordinator(self):
        if self._coord is None:
            self._coord = _coordinator(
                self.actor_prefix,
                self.startup_concurrency,
                self.start_wait_s + 600.0,
                self.endpoint,
                self.atespace,
                self._token,
                token_file=self._token_file,
            )
        return self._coord

    async def _registry(self, method: str, *args: Any, wait: bool = True) -> None:
        """Best-effort call on the coordinator's registry (no coordinator outside Ray)."""
        coord = self._coordinator()
        if coord is None:
            return
        ref = getattr(coord, method).remote(*args)
        if wait:
            with contextlib.suppress(Exception):
                await ref

    @contextlib.asynccontextmanager
    async def _startup_slot(self):
        coord = self._coordinator()
        if coord is None or self.startup_concurrency <= 0:
            yield
            return
        token = uuid.uuid4().hex
        await coord.acquire.remote(token)
        try:
            yield
        finally:
            with contextlib.suppress(Exception):
                await coord.release.remote(token)

    async def start(self) -> None:
        """Create an environment and wake it, waiting for the pool instead of failing.

        Two wait conditions, both bounded by ``start_wait_s``: the pool is full ("no worker has
        room": the environment is unplaced, delete it and queue a new one with backoff) or the wake
        missed the server's budget under a startup wave ("did not answer within the wake budget"
        while RESUMING: keep the same environment and probe again; deleting it mid-resume is rejected
        and would leave an orphan holding the booking). Start-ups are also gated job-wide by
        ``startup_concurrency`` (``SANDBOX_STARTUP_CONCURRENCY``), so a step of thousands of
        sessions does not hit the control plane with every create and wake at once. Treating any of
        this as fatal would make ``max_concurrent_sessions`` a hard cap on the sandbox pool.

        After the readiness probe succeeds and the startup slot is released, ``start`` probes once
        with a 10 s deadline outside ``start_wait_s`` to record the sandbox ``uid`` and guest boot
        ID (UA-8). Set uni-agent's ``SANDBOX_STARTUP_TIMEOUT`` to cover ``start_wait_s`` plus 10 s.
        """
        client = _client_for(self.endpoint, self._token, token_file=self._token_file)
        rootfs = resolve_image(self.image, self._digests)
        deadline = time.monotonic() + self.start_wait_s
        t0 = time.monotonic()
        attempt = 0
        last_log = t0
        async with self._startup_slot():
            while True:
                attempt += 1
                if self._env is None:
                    env_id = f"{self.actor_prefix}-{uuid.uuid4().hex[:12]}"
                    await self._registry("track", env_id, self.start_wait_s + 600.0)  # before create: never untracked
                    try:
                        self._env = await client.create(
                            env_id, atespace=self.atespace, template_name=self.template, rootfs_image=rootfs
                        )
                    except EnvError as exc:
                        _raise_mapped_create_error(exc, env_id)
                    except TimeoutError as exc:
                        raise SandboxUnavailableError(
                            f"environment {env_id} create timed out: {exc}", sandbox_id=env_id
                        ) from exc
                    self.env_id = env_id
                try:
                    # First command wakes the environment (cold images pay the template derivation and pull).
                    res = await self._exec(
                        ["true"],
                        timeout=min(300.0, self.runtime_timeout),
                        probe_on_loss=False,
                    )
                    if res.exit_code != 0:
                        raise RuntimeError(
                            f"environment {self.env_id} did not become ready: exit {res.exit_code} {res.stderr[-300:]}"
                        )
                except BaseException as exc:
                    retryable = (
                        isinstance(exc, Exception)
                        and _is_capacity_error(exc)
                        and getattr(exc, "reason", None) != START_FAILURE_CRASHED
                    )
                    if not retryable or time.monotonic() >= deadline:
                        failed_env_id = self.env_id or ""
                        await self.stop()
                        if isinstance(exc, TimeoutError):
                            raise SandboxUnavailableError(
                                f"environment {failed_env_id} readiness probe timed out: {exc}",
                                sandbox_id=failed_env_id,
                            ) from exc
                        raise
                    if _is_pool_full(exc):
                        await self.stop()  # unplaced: a fresh create queues for the next free booking
                        reason = "pool full"
                    else:
                        reason = f"slow wake, keeping {self.env_id}"
                    if time.monotonic() - last_log >= 60:
                        logger.info("ate_env sandbox: %s, waiting (%.0fs so far, attempt %d)",
                                    reason, time.monotonic() - t0, attempt)
                        last_log = time.monotonic()
                    await asyncio.sleep(min(30.0, 5.0 * attempt) * (0.75 + 0.5 * random.random()))
                    continue
                break
        env = self._env
        if env is None:
            return
        try:
            # Record uid and guest boot ID once the environment is running (UA-8).
            await env.probe(timeout=_PROBE_TIMEOUT_S)
        except Exception as exc:
            logger.debug("ate_env sandbox %s identity probe failed: %s", self.env_id, exc)
        except BaseException:
            await self.stop()
            raise
        logger.info("ate_env sandbox %s ready in %.1fs after %d attempt(s) (image %s)",
                    self.env_id, time.monotonic() - t0, attempt, rootfs)
        await self._registry("heartbeat", self.env_id, self._lease_s(), wait=False)

    def _lease_s(self) -> float:
        """Registry lease for a running environment: the whole session budget plus margin, renewed on every
        output window, so only an owner that is really gone lets the coordinator reclaim it."""
        return self.runtime_timeout + 600.0

    async def stop(self) -> None:
        """Delete the environment; retry while Substrate reports it mid-operation (resume/suspend in progress).

        ate-env-api deletes by suspend-then-delete, which is Aborted while the actor is still RESUMING. Giving
        up on the first Aborted leaves the environment RUNNING as an orphan that holds a booking for the rest
        of the run; the actor leaves RESUMING within about a minute, so retry up to ``stop_retry_s``.
        """
        env, self._env = self._env, None
        if env is None:
            return
        deadline = time.monotonic() + self.stop_retry_s
        delay = 2.0
        while True:
            try:
                await env.delete()
            except NotFoundError:
                pass
            except EnvError as exc:
                if _is_busy(exc) and time.monotonic() < deadline:
                    logger.debug("ate_env sandbox %s busy (%s); retrying delete in %.0fs", self.env_id, exc, delay)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2.0, 15.0)
                    continue
                logger.warning("ate_env sandbox %s delete failed: %s (handed to the coordinator sweep)", self.env_id, exc)
                await self._registry("abandon", self.env_id)
                return
            await self._registry("untrack", self.env_id)
            return

    async def is_alive(self) -> bool:
        env = self._env
        if env is None:
            return False
        try:
            return await env.is_alive(timeout=_PROBE_TIMEOUT_S)
        except RpcError as exc:
            if getattr(exc.code, "name", "") == "UNIMPLEMENTED":
                try:
                    info = await asyncio.wait_for(env.info(), timeout=_PROBE_TIMEOUT_S)
                except Exception:
                    return False
                return info.status in _ALIVE
            return False
        except Exception:
            return False

    def _require_env(self) -> Env:
        if self._env is None:
            raise RuntimeError("ate_env sandbox is not started")
        return self._env

    async def _raise_mapped_guest_error(
        self,
        exc: EnvError,
        *,
        env: Env | None = None,
        file_op: bool = False,
        allow_missing_file: bool = False,
        allow_process_start_passthrough: bool = False,
        probe_on_loss: bool = True,
        probe_on_command_start: bool = False,
    ) -> NoReturn:
        """Classify a guest-call ``EnvError`` while preserving live-guest rejections.

        Precedence: ``ProcessExitedError``, guest missing-file ``NotFoundError``
        (when ``allow_missing_file`` is True), guest filesystem ``INTERNAL`` /
        ``PermissionDeniedError`` / ``InvalidArgumentError`` /
        ``FailedPreconditionError`` path rejections (when
        ``file_op`` is True), guest process-start ``INTERNAL`` (``starting
        process: ``) and process-cap ``RESOURCE_EXHAUSTED`` (when
        ``allow_process_start_passthrough`` is True on command calls), and
        finally ``guest_infra_error``. When ``probe_on_loss`` is True (post-start
        calls), ``SandboxUnavailableError``, ``CommandStartError`` from an output
        stream (``probe_on_command_start``), and crashed ``SandboxStartError``
        probe once via ``lost_sandbox_error`` (UA-9, UA-10).
        """
        if isinstance(exc, ProcessExitedError):
            raise exc
        if allow_missing_file and isinstance(exc, NotFoundError) and _is_missing_file_not_found(exc):
            raise exc
        code_name = getattr(exc.code, "name", "") if isinstance(exc, RpcError) else ""
        if file_op:
            if code_name == "INTERNAL" and _GUEST_FS_INTERNAL_RE.match(str(exc)):
                raise exc
            if isinstance(exc, PermissionDeniedError) and _GUEST_FS_PERMISSION_DENIED_RE.match(str(exc)):
                raise exc
            if isinstance(exc, InvalidArgumentError) and _GUEST_FS_INVALID_ARG_RE.match(str(exc)):
                raise exc
            if isinstance(exc, FailedPreconditionError) and _GUEST_FS_FAILED_PRECONDITION_RE.match(str(exc)):
                raise exc
        elif allow_process_start_passthrough:
            if code_name == "INTERNAL" and _GUEST_PROCESS_START_INTERNAL_RE.match(str(exc)):
                raise exc
            if code_name == "RESOURCE_EXHAUSTED" and _GUEST_PROCESS_CAP_RE.match(str(exc)):
                raise exc
        mapped = guest_infra_error(exc, self.env_id or "")
        if mapped is not exc:
            mapped.__cause__ = exc
        probe_env = env if env is not None else self._env
        if probe_on_loss and probe_env is not None:
            if isinstance(mapped, SandboxStartError) and mapped.reason == START_FAILURE_CRASHED:
                lost = await _probe_lost_sandbox(probe_env, mapped)
                if lost is not None and lost.reason == START_FAILURE_CRASHED:
                    raise lost from mapped
                sandbox_id = mapped.sandbox_id or self.env_id
                raise SandboxLostError(
                    f"sandbox {sandbox_id} crashed" if sandbox_id else "sandbox crashed",
                    sandbox_id=sandbox_id,
                    status=mapped.status,
                    reason=START_FAILURE_CRASHED,
                    crash_reason="",
                ) from mapped
            if (
                isinstance(mapped, SandboxUnavailableError)
                and not isinstance(mapped, SandboxLostError)
            ) or (probe_on_command_start and isinstance(mapped, CommandStartError)):
                lost = await _probe_lost_sandbox(probe_env, mapped)
                if lost is not None:
                    raise lost from mapped
        if mapped is exc:
            raise exc
        raise mapped from exc

    # ----- data plane -----

    async def exec(
        self,
        argv: list[str],
        *,
        timeout: float | None = None,
        workdir: str | None = None,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        """Run ``argv`` once while letting ``InfrastructureError`` escape directly.

        Overrides :meth:`uni_agent.sandbox.base.Sandbox.exec` (pinned uni-agent
        revision ``174b040``): the base implementation catches ``Exception``,
        converts ``TimeoutError`` to ``exit_code=-1``, and otherwise gates
        re-raising on ``await self.is_alive()``, which would turn a crashed or
        dead guest behind a ``RUNNING`` actor into ``exit_code=127``. Letting
        ``InfrastructureError`` bypass ``is_alive()`` preserves lost-sandbox and
        protocol faults while keeping base timeout and live-sandbox fallback
        semantics for non-infrastructure errors.
        """
        try:
            return await self._exec(
                argv,
                timeout=timeout,
                workdir=workdir,
                env=env,
                allow_process_start_passthrough=True,
            )
        except InfrastructureError:
            raise
        except Exception as exc:
            if isinstance(exc, TimeoutError):
                return ExecResult(exit_code=-1, stdout="", stderr=f"exec timed out after {timeout}s: {exc}")
            if not await self.is_alive():
                raise
            return ExecResult(exit_code=127, stdout="", stderr=str(exc))

    async def _exec(
        self,
        argv: list[str],
        *,
        timeout: float | None = None,
        workdir: str | None = None,
        env: dict[str, str] | None = None,
        allow_process_start_passthrough: bool = False,
        probe_on_loss: bool = True,
    ) -> ExecResult:
        env_handle = self._require_env()
        limit = float(timeout) if timeout else self.runtime_timeout
        for attempt in range(1, _START_RETRIES + 1):
            try:
                proc = await env_handle.start_process(list(argv), cwd=workdir or "", env=env, timeout=limit)
                break
            except RpcError as exc:
                if attempt == _START_RETRIES or not _is_transient_route_error(exc):
                    await self._raise_mapped_guest_error(
                        exc,
                        env=env_handle,
                        allow_process_start_passthrough=allow_process_start_passthrough,
                        probe_on_loss=probe_on_loss,
                    )
                logger.warning("ate_env start_process for %s did not get through (%s); retrying in %ds",
                               self.env_id, str(exc)[:160], 5 * attempt)
                await asyncio.sleep(5.0 * attempt)
            except EnvError as exc:
                await self._raise_mapped_guest_error(
                    exc,
                    env=env_handle,
                    allow_process_start_passthrough=allow_process_start_passthrough,
                    probe_on_loss=probe_on_loss,
                )
        deadline = time.monotonic() + limit + 5.0
        out, err = bytearray(), bytearray()
        exit_info = None
        retries = 0
        while exit_info is None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                await _kill_quietly(proc)
                raise TimeoutError(f"command exceeded {limit:g}s: {argv[:3]}")
            window = min(self.stream_window_s, remaining)
            if time.monotonic() - self._last_heartbeat >= 60.0 and self.env_id:
                self._last_heartbeat = time.monotonic()
                await self._registry("heartbeat", self.env_id, self._lease_s(), wait=False)
            try:
                async with asyncio.timeout(window):
                    async for msg in proc.output(follow=True, stdout_offset=len(out), stderr_offset=len(err)):
                        if msg.stdout:
                            out += msg.stdout
                        if msg.stderr:
                            err += msg.stderr
                        if msg.exit is not None:
                            exit_info = msg.exit
                            break
                retries = 0
            except TimeoutError:
                continue  # window elapsed while the process runs: re-attach with offsets
            except RpcError as exc:
                retries += 1
                if retries > _STREAM_RETRIES:
                    await self._raise_mapped_guest_error(exc, env=env_handle, probe_on_loss=probe_on_loss)
                logger.warning("ate_env output stream for %s interrupted (%s); re-attaching", self.env_id, exc)
                await asyncio.sleep(min(2.0 * retries, 10.0))
            except EnvError as exc:
                await self._raise_mapped_guest_error(
                    exc,
                    env=env_handle,
                    probe_on_loss=probe_on_loss,
                    probe_on_command_start=True,
                )
        code = exit_info.exit_code
        if code == 137 and time.monotonic() >= deadline - 5.0 - 1.0:
            raise TimeoutError(f"command killed at its {limit:g}s timeout: {argv[:3]}")
        return ExecResult(exit_code=code, stdout=_text(out), stderr=_text(err))

    async def read_file(self, path: str) -> bytes:
        env_handle = self._require_env()
        try:
            return await env_handle.read_file_bytes(path)
        except EnvError as exc:
            await self._raise_mapped_guest_error(
                exc, env=env_handle, file_op=True, allow_missing_file=True
            )

    async def write_file(self, path: str, content: bytes | str) -> None:
        data = content.encode("utf-8") if isinstance(content, str) else bytes(content)
        parent = posixpath.dirname(path)
        if parent and parent != "/":
            await self._exec(["mkdir", "-p", parent], timeout=30)   # awaited: write_file must not race the mkdir
        env_handle = self._require_env()
        try:
            await env_handle.write_file(path, data)
        except EnvError as exc:
            await self._raise_mapped_guest_error(exc, env=env_handle, file_op=True)

    async def upload_file(self, local_file: Path | str, remote_file: str) -> None:
        await self.write_file(remote_file, Path(local_file).read_bytes())

    async def download_file(self, remote_file: str, local_file: Path | str) -> None:
        data = await self.read_file(remote_file)
        dst = Path(local_file)
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(data)

    async def open_shell(self, *, cwd: str | None = None, env: dict[str, str] | None = None) -> AteEnvShell:
        return AteEnvShell(self, cwd=cwd or "/", env=env or {})


class AteEnvShell:
    """Shell handle for :meth:`AteEnvSandbox.open_shell`.

    Each ``run`` executes one ``bash -c`` command that first restores the working
    directory and exported variables saved by the previous command, then saves them
    again, so ``cd`` and ``export`` persist across tool calls. The job table of
    the shell and shell functions do not survive between commands.
    """

    def __init__(self, sandbox: AteEnvSandbox, *, cwd: str, env: dict[str, str]) -> None:
        self._sandbox = sandbox
        self._cwd = cwd
        self._env = dict(env)
        self._state = f"/tmp/.ua_shell_{uuid.uuid4().hex[:8]}"

    async def start(self) -> None:
        return None

    async def run(self, command: str, *, timeout: float = 120.0) -> ExecResult:
        state = shlex.quote(self._state)
        script = "\n".join(
            [
                f"__s={state}; mkdir -p \"$__s\"",
                f"cd \"$(cat \"$__s/cwd\" 2>/dev/null || printf %s {shlex.quote(self._cwd)})\" 2>/dev/null || cd /",
                "[ -f \"$__s/env\" ] && . \"$__s/env\" 2>/dev/null",
                "unset __s",
                command,
                "__rc=$?",
                f"pwd > {state}/cwd",
                f"declare -px 2>/dev/null | grep -vE '^declare -x (PWD|OLDPWD|SHLVL|_|__rc|__s)=' > {state}/env",
                "exit $__rc",
            ]
        )
        return await self._sandbox.exec(["bash", "-c", script], timeout=timeout, env=self._env or None)

    async def close(self) -> None:
        try:
            await self._sandbox.exec(["rm", "-rf", self._state], timeout=30)
        except Exception:  # best effort; the environment is deleted at stop()
            pass


async def _probe_lost_sandbox(env: Env, cause: BaseException) -> SandboxLostError | None:
    """Call ``lost_sandbox_error`` once with the liveness deadline, treating client errors as None."""
    try:
        return await lost_sandbox_error(env, cause=cause, timeout=_PROBE_TIMEOUT_S)
    except EnvError:
        return None


def _text(data: bytearray) -> str:
    return bytes(data).decode("utf-8", errors="replace")


async def _kill_quietly(proc: Any) -> None:
    """SIGKILL without waiting: the guest reaps the process, and waiting would reopen a stream."""
    try:
        await proc.signal(Signal.KILL)
    except Exception:
        pass
