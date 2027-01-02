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

"""The Harbor environment provider on ate-env.

One Harbor environment is one ate-env environment: a Substrate actor that runs
the task image unmodified with the ate-env guest mounted in. Commands go
through the guest's process API, files through its file API, and directories
through tar over both, the way Harbor's cloud providers stage them.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import inspect
import io
import itertools
import json
import logging
import os
import posixpath
import re
import shlex
import shutil
import signal
import stat
import tarfile
import time
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any, NoReturn

import grpc
from ate_env_rl import (
    Client,
    CommandStartError,
    EgressPolicy,
    EgressRule,
    Env,
    EnvError,
    EnvironmentStatus,
    FailedPreconditionError,
    HttpRule,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    Ports,
    ProcessExitedError,
    RpcError,
    SandboxLostError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
    ShellResult,
    TlsPassthroughRule,
)
from ate_env_rl.client import _grpc_timeout
from ate_env_rl.errors import START_FAILURE_CRASHED
from ate_env_rl.runtime.substrate_env_client import (
    guest_infra_error,
    lost_sandbox_error,
)
from harbor.environments.base import BaseEnvironment, ExecResult
from harbor.environments.capabilities import (
    EnvironmentCapabilities,
    EnvironmentResourceCapabilities,
)
from harbor.environments.definition import (
    effective_exec_cwd,
    parse_dockerfile_workdir,
    require_agent_environment_definition,
)
from harbor.environments.tar_transfer import (
    extract_dir_from_bytes,
    remote_pack_command,
    remote_unpack_command,
)
from harbor.models.task.config import EnvironmentConfig, NetworkMode, NetworkPolicy
from harbor.models.trial.config import ResourceMode
from harbor.models.trial.paths import TrialPaths

from ._client import server_features, shared_client
from ._names import env_id as make_env_id
from .images import BUILD_MODES, ImageResolver
from .templates import DEFAULT_PREFIX, class_template_name, register_command

ENV_TYPE = "ate-env"
DEFAULT_API_URL = "127.0.0.1:7777"
DEFAULT_ATESPACE = "ate-env"
DEFAULT_TEMPLATE = "default-template"
RECORD_FILE = "ate_env.json"
# Harbor's separate verifier mode starts more environments for the same trial
# (session ids "<trial>__verifier__<step>", truncated to 63 characters with a
# hash when the trial name is long); each records itself in its own file so
# the agent environment's record (session id "<trial>__env", never truncated)
# is not overwritten.
VERIFIER_RECORD_FORMAT = "ate_env.verifier.{step}.json"
# The same variables the ate-env CLI reads, plus one for the image registry.
API_ENV = "SUBSTRATE_ENV_API"
TOKEN_ENV = "SUBSTRATE_ENV_AUTH_TOKEN"
_TOKEN_FILE_ENV = "SUBSTRATE_ENV_AUTH_TOKEN_FILE"
REGISTRY_ENV = "SUBSTRATE_ENV_HARBOR_REGISTRY"
_CLI_BIN = "ate-env"
_CLI_RELEASES_URL = "https://github.com/gke-labs/env-rl/releases"
# Inner script of the CLI's default attach command (defaultAttachShellScript in
# cmd/ate-env/attach.go, AT-15 and AT-42). Pinned by
# test_attach_default_command_matches_the_cli.
_DEFAULT_ATTACH_SHELL_SCRIPT = (
    "if command -v bash >/dev/null 2>&1; then exec bash; else exec sh; fi"
)
# Bound on waiting for ate-env to exit after SIGTERM when attach() is cancelled.
# The CLI restores the terminal and waits up to 5 s for SIGHUP (AT-26, AT-37).
_ATTACH_TERMINATE_TIMEOUT = 10.0
# The probe that learns which user the image runs as; the test fakes answer it.
WHOAMI_COMMAND = "id -un"
# Login shells source /etc/profile, which overwrites PATH on Debian, Ubuntu and
# Alpine images, then the files in /etc/profile.d; this one restores the tool paths.
DEFAULT_TOOL_PATHS_PROFILE = "/etc/profile.d/zz-harbor-tools.sh"
_COMPOSE_FILE = "docker-compose.yaml"
_PREFLIGHT_TIMEOUT = 15.0
# The server_info() feature a create with egress_policy needs (#71).
_EGRESS_POLICY_FEATURE = "egress_policy"
# The server_info() feature of a server that has a default policy for creates
# without one (--default-egress-policy-file, #102).
_DEFAULT_EGRESS_POLICY_FEATURE = "default_egress_policy"
# The server_info() feature of a server whose SetEnvironmentEgressPolicy takes
# wait_for_enforcement and that serves CheckEnvironmentEgress (#114).
_EGRESS_POLICY_WAIT_FEATURE = "egress_policy_wait"
# The values of the public_policy kwarg.
_ALLOW_ALL = "allow-all"
# Substrate's limit on the hostnames of one egress rule, and ate-env-api's
# limit on the hostnames of one CheckEnvironmentEgress call (EG-34).
_MAX_RULE_HOSTNAMES = 256
_MAX_CHECK_HOSTNAMES = 256
# The check_egress answers that show an added hostname resolves (HB-44).
_RESOLVED = frozenset({"addresses", "no_records"})
# The pause between two rounds of check_egress.
_CHECK_INTERVAL = 0.5
# HB-43: the server default applies to a create without a policy only.
_PUBLIC_PHASE_ERROR = (
    "a phase with network_mode='public' on an environment whose baseline is not public needs "
    f'public_policy="{_ALLOW_ALL}" (--ek public_policy={_ALLOW_ALL}): the server default '
    "policy applies only to a create without a policy, and ate-env-api has no call that "
    "returns it."
)
# One DNS-1123 label: lowercase alphanumerics and inner hyphens. The server's
# check (k8s content.IsDNS1123Subdomain) sets no per-label length limit.
_DNS_LABEL = re.compile(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?")
# Guest missing-file NotFoundError format from guest/filesystem/service.go.
_GUEST_MISSING_FILE_RE = re.compile(r'^file "(?:[^"\\]|\\.)*" not found\Z')
# Guest ReadFile and WriteFile filesystem INTERNAL formats from guest/filesystem/service.go.
_GUEST_FS_INTERNAL_RE = re.compile(
    r'^failed to (?:open file|read file|create parent directories for|'
    r'create file|seek in file|write to file|close file|stat file|chmod file|rename file) '
    r'"(?:[^"\\]|\\.)*": '
)
# Guest ReadFile and WriteFile permission and argument formats from guest/filesystem/service.go.
_GUEST_FS_PERMISSION_DENIED_RE = re.compile(
    r'^(?:access denied: path "(?:[^"\\]|\\.)*" is outside sandbox root directory '
    r'"(?:[^"\\]|\\.)*"\Z|permission denied reading "(?:[^"\\]|\\.)*"\Z'
    r'|permission denied opening "(?:[^"\\]|\\.)*": )'
)
_GUEST_FS_INVALID_ARG_RE = re.compile(
    r"^(?:file path cannot be empty|seek_offset cannot be negative|no file data received|"
    r"expected_sha256 must be 64 lowercase hexadecimal characters|"
    r"cannot overwrite sandbox root directory|target path is a directory)\Z"
)
_GUEST_FS_FAILED_PRECONDITION_RE = re.compile(
    r"^target path is not a regular file or directory\Z"
)
# Guest Tracker.Start command-start INTERNAL format from guest/process/tracker.go.
# Only cmd.Start() ("starting process: ...") is a caller command-start failure; the
# other Tracker.Start errors (log creation, PTY allocation, output and stdin pipes) are guest
# OS/resource faults and map through guest_infra_error to SandboxUnavailableError.
# Known limit (shared with integrations/uni-agent): cmd.Start() resource errors such
# as EAGAIN ("starting process: fork/exec ...: resource temporarily unavailable")
# carry the same prefix and also map to CommandStartError.
_GUEST_PROCESS_START_INTERNAL_RE = re.compile(r"^starting process: ")
# Guest Tracker.Start concurrent-process cap format from guest/process/tracker.go and service.go.
_GUEST_PROCESS_CAP_RE = re.compile(r"^maximum concurrent processes limit reached \(")
# Minimum interval between best-effort env.info() polls during _wait_ready.
_STATE_CHECK_INTERVAL = 5.0
# Bound on one control-plane env.info() lookup during readiness wait and suspend error confirmation.
_STATE_LOOKUP_TIMEOUT = 5.0
# Deadline of the identity probe at start (HB-55) and default deadline of lost() (HB-56).
_LIVENESS_PROBE_TIMEOUT = 10.0
# gRPC statuses a guest call answers with while the actor is still coming up.
_RETRY_CODES = frozenset(
    {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.UNKNOWN,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.CANCELLED,
    }
)
_logger = logging.getLogger(__name__)
_warned_token_kwarg = False


class AteEnvEnvironment(BaseEnvironment):
    """A Harbor environment backed by an ate-env environment.

    Select it with ``-e ate_env_harbor:AteEnvEnvironment``. Kwargs, each also
    an ``--ek key=value``:

    - ``api_url``: ate-env-api endpoint; default ``$SUBSTRATE_ENV_API`` (the
      variable the ``ate-env`` CLI reads), else ``127.0.0.1:7777``.
    - ``api_token``: caller token; default ``$SUBSTRATE_ENV_AUTH_TOKEN``. Sent as
      gRPC metadata and passed to the ``ate-env`` child of ``attach()`` in
      ``SUBSTRATE_ENV_AUTH_TOKEN``. Never written to the provider's record file
      (Harbor records ``--ek`` kwargs in ``result.json``).
    - ``atespace``: atespace of the environments; default ``ate-env``.
    - ``template``: base template when the task sets no resources, or as the
      fallback under the ``auto`` policy; default ``default-template``.
    - ``template_prefix``: resource class templates are named
      ``<prefix>c<cpus>-m<memory_mb>``; default ``harbor-``.
    - ``registry``: where images built from ``environment/Dockerfile`` are
      pushed; default ``$SUBSTRATE_ENV_HARBOR_REGISTRY``.
    - ``build``: ``local`` (docker buildx, the default), ``cloud-build``
      (gcloud builds submit) or ``none`` (prebuilt ``docker_image`` only).
    - ``platform``: build platform, the worker nodes' architecture; default
      ``linux/amd64``.
    - ``create_timeout_sec``: create plus the first guest answer; default 600 (a
      final control-plane state lookup at the deadline can add up to 5 seconds).
    - ``exec_timeout_sec``: the bound on a command Harbor runs without a
      timeout (the verifier's test command, for one); default 24 hours. The
      guest would apply its own default of one hour otherwise.
    - ``workdir``: working directory when neither the task nor the Dockerfile
      sets one.
    - ``scratch_dir``: where tar archives are staged inside the environment;
      default ``/tmp``.
    - ``docker_bin``, ``gcloud_bin``: the executables used for images.
    - ``tool_paths``: directories that a runtime layer mounts into the
      environment (``ate-env manifest template --layer``), put first on
      ``PATH`` for every command; a list, or one string with ``:`` between
      the paths. ``start`` fails when one is missing, which means the base
      template lacks the layer. See ``examples/harbor-tools-layer``.
    - ``tool_paths_profile``: the ``/etc/profile.d`` drop-in written at
      ``start`` so login shells (terminus-2's ``bash --login`` tmux session)
      see the tool paths too; default ``/etc/profile.d/zz-harbor-tools.sh``,
      empty to skip. A write the image user is not allowed is a warning.
    - ``worker_selector``: labels the worker pool must carry, ``key=value``
      pairs separated by commas (``pool=a,zone=b``, the syntax of ``ate-env
      create --worker-selector``) or a mapping. Substrate ANDs them with the
      template's own selector, thus they narrow the template's pools and
      never widen them; empty keeps the template's pools. A key given twice,
      an empty item or a value that is not a string is a ``ValueError``.
    - ``public_policy``: ``allow-all`` writes TLS on port 443 and HTTP on port
      80 to every host for a ``public`` task. Unset, a ``public`` task gets the
      server's default policy, and ``start`` fails on a server without one.
      Another value is a ``ValueError``.
    - ``dynamic_network_policy``: ``true`` lets the network policy change
      between the agent and verifier phases on one environment. ``start``
      then needs a server that lists ``egress_policy_wait``. Default false.
    - ``network_policy_timeout_sec``: the bound on one change, the write and
      the check of the added hostnames together; default 30.
    """

    def __init__(
        self,
        environment_dir: Path,
        environment_name: str,
        session_id: str,
        trial_paths: TrialPaths,
        task_env_config: EnvironmentConfig,
        logger: logging.Logger | None = None,
        *,
        api_url: str | None = None,
        api_token: str | None = None,
        atespace: str = DEFAULT_ATESPACE,
        template: str = DEFAULT_TEMPLATE,
        template_prefix: str = DEFAULT_PREFIX,
        registry: str | None = None,
        build: str = "local",
        platform: str = "linux/amd64",
        create_timeout_sec: float = 600,
        exec_timeout_sec: float = 24 * 3600,
        workdir: str | None = None,
        scratch_dir: str = "/tmp",
        docker_bin: str = "docker",
        gcloud_bin: str = "gcloud",
        tool_paths: str | list[str] | tuple[str, ...] | None = None,
        tool_paths_profile: str | None = DEFAULT_TOOL_PATHS_PROFILE,
        worker_selector: str | Mapping[str, str] | None = None,
        public_policy: str | None = None,
        dynamic_network_policy: bool = False,
        network_policy_timeout_sec: float = 30,
        **kwargs: Any,
    ) -> None:
        self._api_url = api_url or os.environ.get(API_ENV) or DEFAULT_API_URL
        self._api_token = api_token or os.environ.get(TOKEN_ENV) or None
        if api_token:
            _warn_token_kwarg()
        self._atespace = atespace or DEFAULT_ATESPACE
        self._template = template or DEFAULT_TEMPLATE
        self._template_prefix = template_prefix
        self._build = str(build)
        if self._build not in BUILD_MODES:
            raise ValueError(f"build must be one of {', '.join(BUILD_MODES)}, got {build!r}")
        self._create_timeout = float(create_timeout_sec)
        self._exec_timeout = float(exec_timeout_sec)
        self._workdir_kwarg = workdir or None
        self._scratch_dir = str(scratch_dir).rstrip("/") or "/tmp"
        self._tool_paths = _parse_tool_paths(tool_paths)
        self._tool_paths_profile = str(tool_paths_profile) if tool_paths_profile else None
        self._worker_selector = parse_worker_selector(worker_selector)
        _check_public_policy(public_policy)
        self._public_policy = public_policy
        # Harbor reads capabilities in the base constructor (HB-41).
        if not isinstance(dynamic_network_policy, bool):
            raise ValueError(
                f"dynamic_network_policy must be true or false, got {dynamic_network_policy!r}"
            )
        self._dynamic_network_policy = dynamic_network_policy
        self._network_policy_timeout = float(network_policy_timeout_sec)
        if not self._network_policy_timeout > 0:
            raise ValueError(
                f"network_policy_timeout_sec must be positive, got {network_policy_timeout_sec!r}"
            )
        self._resolver = ImageResolver(
            registry=registry or os.environ.get(REGISTRY_ENV),
            build=self._build,
            platform=platform,
            docker=docker_bin,
            gcloud=gcloud_bin,
        )
        # The base constructor validates the definition and the resource
        # policies, thus everything the validators read is set above.
        super().__init__(
            environment_dir=environment_dir,
            environment_name=environment_name,
            session_id=session_id,
            trial_paths=trial_paths,
            task_env_config=task_env_config,
            logger=logger,
            **kwargs,
        )
        self._resolver.logger = self.logger
        self._dockerfile_workdir = parse_dockerfile_workdir(environment_dir / "Dockerfile")
        self._env_id = make_env_id(session_id)
        self._env: Env | None = None
        self._image_user: str | None = None
        self._switch_tool: str | None = None  # "sudo", "su" or "" once probed
        self._exec_shell: str = "bash"  # "bash" when present, else "sh" (probed at start)
        self._template_used: str | None = None
        self._image_ref: str | None = None
        self._archives = itertools.count(1)
        # The rules of the server default a public create got (read back only
        # with dynamic_network_policy).
        self._public_rules: EgressPolicy | None = None
        # The error of the last network change when it failed; exec and the
        # uploads refuse to run until a later change succeeds (HB-45).
        self._network_error: str | None = None

    # --- identity and capabilities ---

    @staticmethod
    def type() -> str:
        return ENV_TYPE

    @property
    def env_id(self) -> str:
        """The ate-env environment id (the actor name)."""
        return self._env_id

    @property
    def api_url(self) -> str:
        return self._api_url

    @property
    def tool_paths(self) -> tuple[str, ...]:
        """Layer directories put first on PATH for every command."""
        return self._tool_paths

    @property
    def worker_selector(self) -> dict[str, str]:
        """Labels the worker pool must carry; empty keeps the template's pools."""
        return dict(self._worker_selector)

    def _tooled(self, command: str) -> str:
        """``command`` with the tool paths first on PATH, when there are any."""
        if not self._tool_paths:
            return command
        # ${PATH:+:$PATH}: an empty PATH must not leave a trailing colon,
        # which POSIX sh reads as the current directory.
        return f"PATH={_path_prefix(self._tool_paths)}; export PATH; {command}"

    @property
    def capabilities(self) -> EnvironmentCapabilities:
        # No host mounts, no compose, no GPUs. The network policy is written
        # on the create (HB-31): no-network and allowlists of hostnames, exact
        # or *.<name>. Egress policies match hostnames only, thus IP and CIDR
        # entries stay false. The policy changes after start only with the
        # dynamic_network_policy kwarg (HB-40, HB-41).
        return EnvironmentCapabilities(
            disable_internet=True,
            network_allowlist=True,
            network_allowlist_hostnames=True,
            network_allowlist_wildcard_hostnames=True,
            dynamic_network_policy=self._dynamic_network_policy,
        )

    @classmethod
    def resource_capabilities(cls) -> EnvironmentResourceCapabilities:
        # Limits come from the base template (Substrate requires both); a
        # fractional CPU maps to millicores. Requests are not a separate knob.
        return EnvironmentResourceCapabilities(
            cpu_limit=True, memory_limit=True, fractional_cpus=True
        )

    @classmethod
    def preflight(cls, kwargs: dict[str, Any] | None = None) -> None:
        """Check that ate-env-api answers before trials are queued.

        Harbor 0.26 passes the job's environment kwargs (0.25 passes none): the
        endpoint is the ``api_url`` kwarg, else ``SUBSTRATE_ENV_API``. Without
        either the check is skipped and the default endpoint is tried when the
        first trial starts.
        """
        # Harbor 0.26's base hook takes the kwargs and validates them against a
        # declared options model (this provider declares none, thus its kwargs
        # pass as they are); Harbor 0.25's takes no argument.
        base = super().preflight
        if "kwargs" in inspect.signature(base).parameters:
            base(kwargs)
        else:
            base()
        options = kwargs or {}
        # Harbor 0.26 decodes an --ek value as JSON (`--ek api_url=1234` is an
        # int). Harbor's preflight runner reports a ValueError and ends cleanly.
        for key in ("api_url", "api_token"):
            value = options.get(key)
            if value is not None and not isinstance(value, str):
                raise ValueError(
                    f"ate-env preflight: {key} must be a string, got {type(value).__name__}"
                )
        # HB-39: a bad public_policy fails the job before a trial is queued.
        _check_public_policy(options.get("public_policy"))
        api = options.get("api_url") or os.environ.get(API_ENV)
        token = options.get("api_token") or os.environ.get(TOKEN_ENV) or None
        if not api:
            _logger.debug("%s is not set; skipping the ate-env preflight", API_ENV)
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            problem = asyncio.run(_probe_api(api, token))
        else:
            # Called from inside a loop (Harbor's local validation path):
            # the probe needs a loop of its own, on a worker thread.
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                problem = pool.submit(asyncio.run, _probe_api(api, token)).result()
        if problem:
            raise SystemExit(f"ate-env preflight: {problem}")

    def _validate_definition(self) -> None:
        cfg = self.task_env_config
        require_agent_environment_definition(self.environment_dir, docker_image=cfg.docker_image)
        if (self.environment_dir / _COMPOSE_FILE).exists():
            raise ValueError(
                f"{self.environment_dir / _COMPOSE_FILE}: Docker Compose tasks are not "
                "supported on ate-env; an actor runs one container"
            )
        if self._build == "none" and not cfg.docker_image:
            raise ValueError(
                "build=none but the task has no docker_image in task.toml; prebuild the "
                "dataset with `harbor admin upload-images --registry <repo> --push "
                "--update-config`, or pass --ek build=local"
            )

    # --- lifecycle ---

    async def start(self, force_build: bool) -> None:
        cfg = self.task_env_config
        # The policy is checked before the image is built and the server
        # before the create (HB-34, HB-35, HB-38, HB-41, HB-43).
        egress_policy = _egress_policy_for(self.network_policy, self._public_policy)
        if self._dynamic_network_policy:
            self._check_public_phases()
        need = f"network_mode={self.network_policy.network_mode.value!r}"
        if egress_policy is not None:
            await self._require_feature(_EGRESS_POLICY_FEATURE, need, "Upgrade ate-env-api.")
        else:
            await self._require_feature(
                _DEFAULT_EGRESS_POLICY_FEATURE,
                need,
                "Start ate-env-api with --default-egress-policy-file, or pass "
                f'public_policy="{_ALLOW_ALL}" (--ek public_policy={_ALLOW_ALL}) to allow TLS on '
                "port 443 and HTTP on port 80 to every host.",
            )
        if self._dynamic_network_policy:
            await self._require_feature(
                _EGRESS_POLICY_WAIT_FEATURE,
                "dynamic_network_policy=true",
                "Upgrade ate-env-api, or leave out dynamic_network_policy.",
            )
        image = await self._resolver.resolve(
            docker_image=cfg.docker_image,
            environment_dir=self.environment_dir,
            environment_name=self.environment_name,
            environment_id=self.environment_id,
            force_build=force_build,
            build_timeout_sec=cfg.build_timeout_sec,
        )
        client = shared_client(self._api_url, self._api_token)
        # One deadline for the create and the first guest answer
        # (create_timeout_sec). Harbor also wraps start() in
        # build_timeout_sec, which can cancel the create after CreateActor
        # succeeded on the server; the id is chosen before the call, thus the
        # cleanup deletes by id whether or not the create returned.
        deadline = time.monotonic() + self._create_timeout
        env = client.env(self._env_id, atespace=self._atespace)
        try:
            env = await self._create(client, image, egress_policy)
            await self._wait_ready(env, deadline)
            await self._probe_identity(env)
            if self._dynamic_network_policy and egress_policy is None:
                # HB-43: the server default applied. SetEnvironmentEgressPolicy
                # needs explicit rules, thus a switch back to public writes these.
                try:
                    self._public_rules = await env.egress_policy()
                except EnvError as exc:
                    self._raise_mapped(exc)
            await self._probe_user(env)
            await self._probe_shell(env)
            await self._check_tool_paths(env)
            await self._write_tool_profile(env)
            self._env = env
            await self._ensure_workdir(env)
            await self.ensure_dirs(self._mount_targets(writable_only=True))
            await self._upload_environment_dir_after_start()
        except BaseException:
            self._env = None
            await self._delete_quietly(env)
            raise
        self._write_record()

    async def _require_feature(self, feature: str, need: str, fix: str) -> None:
        """Fails start unless the server lists ``feature``.

        ``egress_policy`` for a create with a policy (HB-35),
        ``default_egress_policy`` for a ``public`` create without one (HB-38),
        and ``egress_policy_wait`` for ``dynamic_network_policy`` (HB-41).
        ``need`` names what needs the feature.
        """
        features = await server_features(self._api_url, self._api_token)
        if feature not in features:
            raise RuntimeError(
                f"{need} needs an ate-env-api that lists the feature {feature!r}; "
                f"{self._api_url} lists {sorted(features) or 'none'}. {fix}"
            )

    def _check_public_phases(self) -> None:
        """HB-43: a ``public`` phase over a non-``public`` baseline needs ``allow-all``."""
        if (
            self._public_policy != _ALLOW_ALL
            and self.network_policy.network_mode != NetworkMode.PUBLIC
            and any(p.network_mode == NetworkMode.PUBLIC for p in self._phase_network_policies)
        ):
            raise ValueError(_PUBLIC_PHASE_ERROR)

    async def _create(self, client: Client, image: str, egress_policy: EgressPolicy | None) -> Env:
        template = self._class_template() or self._template

        async def do_create(template_name: str) -> Env:
            try:
                return await client.create(
                    self._env_id,
                    atespace=self._atespace,
                    template_name=template_name,
                    rootfs_image=image,
                    worker_selector=self._worker_selector or None,
                    egress_policy=egress_policy,
                )
            except RpcError as exc:
                if exc.code in _RETRY_CODES:
                    status = f"grpc {exc.code.name}" if exc.code else "grpc RpcError"
                    raise SandboxUnavailableError(
                        str(exc), sandbox_id=self._env_id, status=status
                    ) from exc
                raise

        try:
            env = await do_create(template)
        except FailedPreconditionError as e:
            if template == self._template or not (
                "base actor template" in str(e) and "not found" in str(e)
            ):
                raise
            hint = self._register_hint()
            if not self._may_fall_back():
                raise FailedPreconditionError(f"{e}; register it with: {hint}") from e
            self.logger.warning(
                "class template %r is not registered in atespace %r; using %r instead. "
                "Register it with: %s",
                template,
                self._atespace,
                self._template,
                hint,
            )
            template = self._template
            env = await do_create(template)
        self._template_used = template
        self._image_ref = image
        return env

    def _class_resources(self) -> tuple[int | float | None, int | None]:
        cpus = self._effective_cpus if self._resource_mode("cpu") != ResourceMode.IGNORE else None
        memory = (
            self._effective_memory_mb
            if self._resource_mode("memory") != ResourceMode.IGNORE
            else None
        )
        return cpus, memory

    def _class_template(self) -> str | None:
        cpus, memory = self._class_resources()
        return class_template_name(self._template_prefix, cpus, memory)

    def _may_fall_back(self) -> bool:
        lenient = (ResourceMode.AUTO, ResourceMode.IGNORE)
        return self._resource_mode("cpu") in lenient and self._resource_mode("memory") in lenient

    def _register_hint(self) -> str:
        cpus, memory = self._class_resources()
        command = register_command(
            self._template_prefix,
            cpus,
            memory,
            extra=("--guest-image", "<guest@sha256:...>"),
        )
        return f"{command} (integrations/harbor/hack/register-templates.sh prints these)"

    async def _check_start_state(
        self,
        env: Env,
        last: BaseException | None,
        *,
        at_deadline: bool,
        deadline: float | None = None,
    ) -> None:
        detail = f": {last}" if last else ""
        lookup_timeout = (
            _STATE_LOOKUP_TIMEOUT
            if (at_deadline or deadline is None)
            else min(_STATE_LOOKUP_TIMEOUT, max(0.5, deadline - time.monotonic()))
        )
        try:
            info = await asyncio.wait_for(env.info(), timeout=lookup_timeout)
        except NotFoundError as exc:
            raise SandboxUnavailableError(
                f"environment {self._env_id} not found before becoming ready: {exc}",
                sandbox_id=self._env_id,
            ) from exc
        except TimeoutError as exc:
            if not at_deadline:
                return
            raise SandboxUnavailableError(
                f"environment {self._env_id} did not become ready and state lookup failed: {exc}",
                sandbox_id=self._env_id,
            ) from exc
        except RpcError as exc:
            if not at_deadline and exc.code in _RETRY_CODES:
                return
            self._raise_mapped(exc)
        except EnvError as exc:
            self._raise_mapped(exc)

        if info.status == EnvironmentStatus.CRASHED:
            reason_detail = f": {info.crash_reason}" if info.crash_reason else detail
            raise SandboxStartError(
                f"environment {self._env_id} crashed before becoming ready{reason_detail}",
                sandbox_id=self._env_id,
                reason=START_FAILURE_CRASHED,
            )
        if info.status == EnvironmentStatus.DELETING:
            raise SandboxUnavailableError(
                f"environment {self._env_id} is being deleted before becoming ready{detail}",
                sandbox_id=self._env_id,
            )

    async def _wait_ready(self, env: Env, deadline: float) -> None:
        """Wait for the first guest answer until ``deadline`` (``time.monotonic``)."""
        last: BaseException | None = None
        last_state_check: float | None = None

        async def maybe_check_state(err: BaseException) -> None:
            nonlocal last_state_check
            now = time.monotonic()
            if last_state_check is None or (now - last_state_check) >= _STATE_CHECK_INTERVAL:
                last_state_check = now
                await self._check_start_state(env, err, at_deadline=False, deadline=deadline)

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                await self._check_start_state(env, last, at_deadline=True, deadline=deadline)
                detail = f": {last}" if last else ""
                raise TimeoutError(
                    f"environment {self._env_id} did not answer within "
                    f"{self._create_timeout:g}s{detail}"
                )
            probe = min(30.0, max(1.0, remaining))
            try:
                result = await asyncio.wait_for(env.shell("true", timeout=probe), probe + 5)
                if result.exit_code == 0:
                    return
                last = RuntimeError(f"probe exited {result.exit_code}: {result.stderr.strip()}")
            except (SandboxStartError, NotFoundError, PermissionDeniedError, InvalidArgumentError) as e:
                self._raise_mapped(e)
            except FailedPreconditionError as e:
                if isinstance(e, ProcessExitedError):
                    raise
                await self._check_start_state(env, e, at_deadline=False, deadline=deadline)
                self._raise_mapped(e)
            except TimeoutError as e:
                last = e
                await maybe_check_state(last)
            except RpcError as e:
                if e.code not in _RETRY_CODES:
                    await self._check_start_state(env, e, at_deadline=False, deadline=deadline)
                    self._raise_mapped(e)
                last = e
                await maybe_check_state(last)
            await asyncio.sleep(min(1.0, max(0.0, deadline - time.monotonic())))

    async def _probe_identity(self, env: Env) -> None:
        """HB-55: probe once after readiness so Env records uid and guest boot ID."""
        try:
            await env.probe(timeout=_LIVENESS_PROBE_TIMEOUT)
        except RpcError as exc:
            if exc.code == grpc.StatusCode.UNIMPLEMENTED:
                self.logger.warning(
                    "identity probe after readiness is unsupported by server: %s", exc
                )
                return
            self.logger.debug("identity probe failed after readiness: %s", exc)
        except Exception as exc:  # noqa: BLE001 - best-effort identity capture (HB-55)
            self.logger.debug("identity probe failed after readiness: %s", exc)

    async def _probe_user(self, env: Env) -> None:
        try:
            result = await self._run_shell(env, WHOAMI_COMMAND, timeout=30)
        except (SandboxStartError, SandboxUnavailableError):
            raise
        except EnvError as e:
            self.logger.debug("user probe failed: %s", e)
            return
        if result.exit_code == 0 and result.stdout.strip():
            self._image_user = result.stdout.strip()

    async def _probe_shell(self, env: Env) -> None:
        """HB-30: bash runs the commands when the image has it, else sh."""
        try:
            result = await self._run_shell(env, "command -v bash >/dev/null 2>&1", timeout=30)
        except (SandboxStartError, SandboxUnavailableError):
            raise
        except EnvError as e:
            self.logger.debug("shell probe failed, commands run under sh: %s", e)
            self._exec_shell = "sh"
            return
        self._exec_shell = "bash" if result.exit_code == 0 else "sh"

    async def _ensure_workdir(self, env: Env) -> None:
        """Create the configured working directory; a prebuilt image may lack it."""
        workdir = self.task_env_config.workdir or self._dockerfile_workdir or self._workdir_kwarg
        if workdir:
            await self._mkdir(env, workdir)

    async def _check_tool_paths(self, env: Env) -> None:
        """Fail early when the layer the tool paths come from is not mounted."""
        for path in self._tool_paths:
            result = await self._run_shell(env, f"test -d {shlex.quote(path)}", timeout=30)
            if result.exit_code != 0:
                raise RuntimeError(
                    f"tool path {path} is not in environment {self._env_id}: the base template "
                    f"({self._template_used}) must mount a runtime layer there, with "
                    f"`ate-env manifest template ... --layer tools=<image@sha256:...>={_mount_of(path)}` "
                    "(see examples/harbor-tools-layer)"
                )

    async def _write_tool_profile(self, env: Env) -> None:
        """Give login shells the tool paths: /etc/profile overwrites PATH, then sources profile.d."""
        if not self._tool_paths or not self._tool_paths_profile:
            return
        content = (
            "# ate-env-harbor: the runtime layer's tools first on PATH, for login shells too.\n"
            f"PATH={_path_prefix(self._tool_paths)}; export PATH\n"
        )
        try:
            await self._write_file(env, self._tool_paths_profile, content.encode(), mode=0o644)
        except (SandboxStartError, SandboxUnavailableError):
            raise
        except EnvError as e:
            self.logger.warning(
                "could not write %s (%s); login shells in this environment will not see "
                "tool_paths unless the image's profile keeps PATH",
                self._tool_paths_profile,
                e,
            )

    async def _delete_quietly(self, env: Env) -> None:
        try:
            await env.delete()
        except NotFoundError:
            pass
        except Exception as e:  # noqa: BLE001 - cleanup after another failure
            self.logger.warning("could not delete %s after a failed start: %s", self._env_id, e)

    @property
    def record_file(self) -> str:
        """The file under the trial directory that records this environment.

        The agent environment's session id is ``<trial>__env`` and Harbor never
        truncates it; every other environment of the trial is a verifier's,
        named after what remains of its session id once the trial name and
        the ``verifier`` marker are removed (the step name, or Harbor's hash
        suffix when the id was truncated).
        """
        if self.session_id.endswith("__env"):
            return RECORD_FILE
        trial = self.trial_paths.trial_dir.name
        tail = self.session_id
        if trial and tail.startswith(trial):
            tail = tail[len(trial):]
        tail = tail.strip("_")
        if tail.startswith("verifier"):
            tail = tail[len("verifier"):].strip("_")
        tail = re.sub(r"[^A-Za-z0-9.-]+", "_", tail).strip("_") or "verifier"
        return VERIFIER_RECORD_FORMAT.format(step=tail)

    def _write_record(self) -> None:
        record = {
            "id": self._env_id,
            "atespace": self._atespace,
            "template": self._template_used,
            "rootfs_image": self._image_ref,
            "image_user": self._image_user,
            "session_id": self.session_id,
            "context_id": str(self.context_id) if self.context_id else None,
            "api_url": self._api_url,
            "tool_paths": list(self._tool_paths),
            "tool_paths_profile": self._tool_paths_profile if self._tool_paths else None,
            "worker_selector": dict(self._worker_selector),
        }
        try:
            self.trial_paths.trial_dir.mkdir(parents=True, exist_ok=True)
            (self.trial_paths.trial_dir / self.record_file).write_text(
                json.dumps(record, indent=2) + "\n"
            )
        except OSError as e:
            self.logger.debug("could not write %s: %s", self.record_file, e)

    async def stop(self, delete: bool) -> None:
        env, self._env = self._env, None
        if env is None:
            return
        try:
            if delete:
                await env.delete()
                return
            await env.suspend()
        except NotFoundError:
            return
        except FailedPreconditionError as exc:
            if delete:
                raise
            try:
                info = await asyncio.wait_for(env.info(), timeout=_STATE_LOOKUP_TIMEOUT)
            except NotFoundError:
                return
            except Exception as info_exc:  # noqa: BLE001 - confirm state before ignoring suspend failure
                self.logger.warning(
                    "suspend failed on environment %s (%s) and state lookup failed (%s)",
                    self._env_id,
                    exc,
                    info_exc,
                )
                raise exc
            if info.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING):
                self.logger.info(
                    "environment %s is %s and was not suspended: %s",
                    self._env_id,
                    info.status.name.lower(),
                    exc,
                )
                return
            self.logger.warning(
                "suspend failed on environment %s in state %s: %s",
                self._env_id,
                info.status.name,
                exc,
            )
            raise exc
        self.logger.info(
            "environment %s is kept suspended; it wakes on the next call. Inspect it with: "
            "ate-env %s shell --api %s --atespace %s 'cat /logs/verifier/reward.txt'",
            self._env_id,
            self._env_id,
            self._api_url,
            self._atespace,
        )

    async def lost(
        self, timeout: float | timedelta | None = _LIVENESS_PROBE_TIMEOUT
    ) -> SandboxLostError | None:
        """Probe once without waking and return why the sandbox is lost, or None (HB-56).

        Validates ``timeout`` (seconds, ``timedelta``, or ``None``) with
        ``_grpc_timeout`` first, so invalid values raise ``TypeError`` or
        ``ValueError`` before ``start`` and after ``stop``. A ``timeout`` of
        ``0`` sends a zero gRPC deadline, which expires with
        ``DEADLINE_EXCEEDED`` and returns ``None``.

        With a valid ``timeout``, returns ``None`` with no call before ``start``
        and after ``stop``. Otherwise returns what ``lost_sandbox_error``
        (AE-33) returns: a ``SandboxLostError`` with ``reason`` and
        ``crash_reason`` when the sandbox is crashed, deleted, unreachable,
        replaced, or restarted, and ``None`` when it is alive (including
        suspended while started, without waking it) or when the probe fails
        transiently. Raises ``SandboxProtocolError`` for ``UNIMPLEMENTED`` and
        any other permanent client error that ``lost_sandbox_error`` raises
        (``PermissionDeniedError``, ``FailedPreconditionError``,
        ``InvalidArgumentError``, ``UNAUTHENTICATED``, or another non-transient
        error). Propagates ``asyncio.CancelledError`` unchanged.
        """
        _grpc_timeout(timeout)
        env = self._env
        if env is None:
            return None
        try:
            return await lost_sandbox_error(env, timeout=timeout)
        except EnvError as exc:
            mapped = guest_infra_error(exc, self._env_id)
            if not isinstance(mapped, SandboxProtocolError):
                mapped = SandboxProtocolError(
                    str(exc), sandbox_id=self._env_id, status=mapped.status
                )
            if mapped is exc:
                raise
            raise mapped from exc

    async def attach(self) -> None:
        """Open an interactive shell through ``ate-env <id> attach`` (AT-29 to AT-32, AT-42).

        Runs the CLI as a child process inheriting stdin, stdout and stderr,
        waits for it, and returns for any exit code so Harbor's ``finally``
        still runs ``stop(delete=True)``. Passes ``--cwd`` with the same
        default working directory as ``exec()``, and with ``tool_paths`` passes
        ``-- /bin/sh -c`` with the tool paths prepended to the CLI's default
        shell script. The shell runs as the guest user without switching to
        ``default_user``.

        When the provider holds a token, the child receives a copy of
        ``os.environ`` with ``SUBSTRATE_ENV_AUTH_TOKEN`` set to it and
        ``SUBSTRATE_ENV_AUTH_TOKEN_FILE`` removed. Without a token, the child
        receives an unchanged copy of ``os.environ``.

        Ignores ``SIGINT`` and ``SIGHUP`` via ``signal.signal`` while the child
        runs and restores the previous handlers on return or error (using
        ``SIG_DFL`` when a previous handler was installed outside Python and
        returned ``None``). Requires Unix (Linux or macOS) and the main thread.
        Run only one ``attach()`` at a time per process, because it shares
        stdio and process-wide signal handlers. On cancellation, sends
        ``SIGTERM`` to a running child and waits up to 10 seconds. If the child
        is still running after 10 seconds or a second cancellation arrives,
        sends ``SIGKILL`` and waits before restoring the handlers and
        re-raising ``asyncio.CancelledError``.

        Raises ``RuntimeError`` before ``start`` or after ``stop``, and
        ``NotImplementedError`` naming the release download URL when
        ``ate-env`` is absent from ``PATH``. Propagates ``ValueError`` from
        ``signal.signal`` when called off the main thread, and ``OSError`` from
        ``signal.signal``, spawning, or signalling the child.
        """
        self._require_started()
        cli = shutil.which(_CLI_BIN)
        if cli is None:
            raise NotImplementedError(
                f"attach needs the {_CLI_BIN} CLI on PATH. "
                f"Download a release binary from {_CLI_RELEASES_URL} "
                "(or build it from a checkout with `make build-cli`)."
            )
        argv = [
            cli,
            self._env_id,
            "attach",
            "--api",
            self._api_url,
            "--atespace",
            self._atespace,
        ]
        workdir = self._effective_workdir()
        if workdir:
            argv.extend(["--cwd", workdir])
        if self._tool_paths:
            argv.extend(["--", "/bin/sh", "-c", self._tooled(_DEFAULT_ATTACH_SHELL_SCRIPT)])

        child_env = os.environ.copy()
        if self._api_token:
            child_env[TOKEN_ENV] = self._api_token
            child_env.pop(_TOKEN_FILE_ENV, None)

        # Install SIG_IGN before spawning so a signal cannot kill Harbor before
        # wait() and a failed install spawns no child. The Go CLI's
        # signal.Notify overrides the inherited SIG_IGN once it starts; a
        # signal arriving before signal.Notify is ignored, and wrapper scripts
        # inherit SIG_IGN.
        with contextlib.ExitStack() as stack:
            for sig in (signal.SIGINT, signal.SIGHUP):
                prev = signal.signal(sig, signal.SIG_IGN)
                stack.callback(signal.signal, sig, signal.SIG_DFL if prev is None else prev)
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=None,
                stdout=None,
                stderr=None,
                env=child_env,
            )
            try:
                await proc.wait()
            except asyncio.CancelledError:
                if proc.returncode is None:
                    with contextlib.suppress(ProcessLookupError):
                        proc.terminate()
                    try:
                        await asyncio.wait_for(proc.wait(), _ATTACH_TERMINATE_TIMEOUT)
                    except TimeoutError:
                        pass
                    finally:
                        if proc.returncode is None:
                            with contextlib.suppress(ProcessLookupError):
                                proc.kill()
                            await proc.wait()
                raise

    # --- network changes after start ---

    async def _apply_network_policy(self, network_policy: NetworkPolicy) -> None:
        """Write the phase's egress policy and wait until it holds (HB-42 to HB-45).

        Harbor's ``set_network_policy`` calls this with
        ``dynamic_network_policy=true``, and records the policy only once it
        returns. The write waits on the server until each removed hostname
        is blocked inside the environment, then ``check_egress`` waits until
        each added exact hostname resolves. Both share one deadline,
        ``network_policy_timeout_sec``. At the deadline the call raises
        ``RuntimeError``: a ``TimeoutError`` inside Harbor's agent phase
        would read as the agent's own timeout. The server's message says
        when the new policy is written. After the client's own deadline,
        the state of the write is unknown. Other errors go to the caller.

        Harbor records the error of the change back to the baseline after
        the agent phase, and then runs the verifier without a change. Thus
        after any failed change, ``exec`` and the uploads raise with its
        error until a later change succeeds.
        """
        env = self._require_started()
        try:
            await self._write_network_policy(env, network_policy)
        except Exception as e:
            self._network_error = f"{type(e).__name__}: {e}"
            raise
        self._network_error = None

    async def _write_network_policy(self, env: Env, network_policy: NetworkPolicy) -> None:
        egress = self._egress_for(network_policy)
        # Against the policy Harbor recorded, which a failed change leaves.
        before = set(_rule_hostnames(self._egress_for(self.network_policy)))
        added = [h for h in _rule_hostnames(egress) if "*" not in h and h not in before]
        timeout = self._network_policy_timeout
        deadline = time.monotonic() + timeout
        try:
            update = await env.set_egress_policy(egress, wait=True, timeout=timeout)
        except RpcError as e:
            if e.code != grpc.StatusCode.DEADLINE_EXCEEDED:
                raise
            raise RuntimeError(
                f"the egress policy of environment {self._env_id} did not hold within "
                f"network_policy_timeout_sec={timeout:g}, and the state of the write is "
                f"unknown unless the server's message says it is written: {e}"
            ) from e
        if update.enforcement is None:
            # A server that ignores wait_for_enforcement returns before the
            # removed hosts are blocked.
            raise RuntimeError(
                f"the egress policy of environment {self._env_id} is written, and the server "
                "did not wait for its enforcement (no enforcement in the answer); upgrade "
                "ate-env-api"
            )
        await self._wait_resolved(env, added, deadline)

    def _require_network(self) -> None:
        """Refuse a call after a failed network change (HB-45)."""
        if self._network_error is not None:
            raise RuntimeError(
                f"environment {self._env_id} refuses commands and uploads: its last network "
                f"policy change failed, and the policy it holds is not the one Harbor "
                f"recorded ({self._network_error})"
            )

    def _egress_for(self, network_policy: NetworkPolicy) -> EgressPolicy:
        """The egress policy a change to ``network_policy`` writes (HB-42, HB-43)."""
        if network_policy.network_mode == NetworkMode.PUBLIC and self._public_policy != _ALLOW_ALL:
            if self._public_rules is None:
                raise ValueError(_PUBLIC_PHASE_ERROR)
            return self._public_rules
        egress = _egress_policy_for(network_policy, self._public_policy)
        assert egress is not None  # public maps to None only without allow-all
        return egress

    async def _wait_resolved(self, env: Env, hostnames: list[str], deadline: float) -> None:
        """HB-44: ``check_egress`` until each hostname answers ``addresses`` or ``no_records``.

        At most 256 hostnames per call (EG-34). A hostname that answers
        ``nxdomain`` or ``error`` is checked again until ``deadline``.
        """
        pending = {h: "pending" for h in hostnames}
        while pending:
            names = list(pending)
            for i in range(0, len(names), _MAX_CHECK_HOSTNAMES):
                batch = names[i : i + _MAX_CHECK_HOSTNAMES]
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    results = await env.check_egress(batch, timeout=remaining)
                except RpcError as e:
                    if e.code != grpc.StatusCode.DEADLINE_EXCEEDED:
                        raise
                    break
                # One result per hostname, in request order.
                for host, r in zip(batch, results, strict=True):
                    if r.result in _RESOLVED:
                        del pending[host]
                    else:
                        pending[host] = f"error: {r.error}" if r.error else r.result
            if not pending:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                answers = ", ".join(f"{h} ({why})" for h, why in pending.items())
                raise RuntimeError(
                    f"the egress policy of environment {self._env_id} is written, and these "
                    "added hostnames did not resolve inside it within "
                    f"network_policy_timeout_sec={self._network_policy_timeout:g}: {answers}"
                )
            await asyncio.sleep(min(_CHECK_INTERVAL, remaining))

    # --- commands ---

    def _map_env_error(self, exc: EnvError, *, file_op: bool = False) -> EnvError:
        """Classify a lower-level EnvError through ``guest_infra_error``.

        ``ProcessExitedError`` stays excluded from lost-sandbox mapping. On file
        operations, guest missing-file ``NotFoundError`` and guest ReadFile/WriteFile
        ``INTERNAL``, ``PermissionDeniedError``, ``InvalidArgumentError``, and
        ``FailedPreconditionError`` failures stay unmapped without running the
        lost-sandbox heuristic. On
        command calls, a guest ``Tracker.Start`` ``starting process: `` ``INTERNAL``
        failure maps to non-retryable ``CommandStartError`` and a guest
        concurrent-process cap ``RESOURCE_EXHAUSTED`` failure stays unmapped.
        """
        if isinstance(exc, ProcessExitedError):
            return exc
        if file_op:
            if isinstance(exc, NotFoundError) and _GUEST_MISSING_FILE_RE.match(str(exc)):
                return exc
            if (
                isinstance(exc, RpcError)
                and exc.code == grpc.StatusCode.INTERNAL
                and _GUEST_FS_INTERNAL_RE.match(str(exc))
            ):
                return exc
            if (
                isinstance(exc, PermissionDeniedError)
                and _GUEST_FS_PERMISSION_DENIED_RE.match(str(exc))
            ):
                return exc
            if (
                isinstance(exc, InvalidArgumentError)
                and _GUEST_FS_INVALID_ARG_RE.match(str(exc))
            ):
                return exc
            if (
                isinstance(exc, FailedPreconditionError)
                and _GUEST_FS_FAILED_PRECONDITION_RE.match(str(exc))
            ):
                return exc
        elif isinstance(exc, RpcError):
            if (
                exc.code == grpc.StatusCode.INTERNAL
                and _GUEST_PROCESS_START_INTERNAL_RE.match(str(exc))
            ):
                return CommandStartError(str(exc), sandbox_id=self._env_id)
            if (
                exc.code == grpc.StatusCode.RESOURCE_EXHAUSTED
                and _GUEST_PROCESS_CAP_RE.match(str(exc))
            ):
                return exc
        return guest_infra_error(exc, self._env_id)

    def _raise_mapped(self, exc: EnvError, *, file_op: bool = False) -> NoReturn:
        mapped = self._map_env_error(exc, file_op=file_op)
        if mapped is exc:
            raise exc
        raise mapped from exc

    async def _run_shell(
        self,
        handle: Env,
        command: str,
        *,
        cwd: str = "",
        env: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> ShellResult:
        try:
            return await handle.shell(command, cwd=cwd, env=env, timeout=timeout)
        except EnvError as exc:
            self._raise_mapped(exc)

    async def _write_file(
        self,
        handle: Env,
        path: str,
        data: bytes,
        *,
        mode: int = 0o644,
    ) -> int:
        try:
            return await handle.write_file(path, data, mode=mode)
        except EnvError as exc:
            self._raise_mapped(exc, file_op=True)

    async def _read_file_bytes(self, handle: Env, path: str) -> bytes:
        try:
            return await handle.read_file_bytes(path)
        except EnvError as exc:
            self._raise_mapped(exc, file_op=True)

    def _require_started(self) -> Env:
        if self._env is None:
            raise RuntimeError(f"environment {self._env_id} is not started (or already stopped)")
        return self._env

    def _effective_workdir(self, cwd: str | None = None) -> str | None:
        return (
            effective_exec_cwd(cwd, self.task_env_config.workdir, self._dockerfile_workdir)
            or self._workdir_kwarg
        )

    async def exec(
        self,
        command: str,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        timeout_sec: int | None = None,
        user: str | int | None = None,
    ) -> ExecResult:
        handle = self._require_started()
        self._require_network()
        resolved_user = self._resolve_user(user)
        merged = self._merge_env(env)
        workdir = self._effective_workdir(cwd)
        # The tool paths go inside the command, thus inside the `<shell> -c`
        # wrapper, where sudo's reset of the environment cannot drop them.
        command = self._as_user_command(
            self._tooled(command), resolved_user, merged, await self._switch_tool_for(resolved_user)
        )
        timeout = float(timeout_sec) if timeout_sec is not None else self._exec_timeout
        result = await self._run_shell(handle, command, cwd=workdir or "", env=merged, timeout=timeout)
        return ExecResult(stdout=result.stdout, stderr=result.stderr, return_code=result.exit_code)

    def _needs_switch(self, user: str | int | None) -> bool:
        # Unknown image user (no `id` in the image): run as is. Task images
        # run as root as a rule, and root is what Harbor asks for.
        return user is not None and self._image_user is not None and str(user) != self._image_user

    async def _switch_tool_for(self, user: str | int | None) -> str | None:
        return await self._user_switch_tool() if self._needs_switch(user) else None

    def _as_user_command(
        self, command: str, user: str | int | None, env: dict[str, str] | None, tool: str | None
    ) -> str:
        """Wrap ``command`` in bash (when available) and switch to ``user`` if needed.

        Matches Harbor's Docker and GKE providers, which execute commands under
        ``bash -c`` so scripts whose first line is not a shebang still run under
        bash rather than POSIX sh (dash). Falls back to ``sh`` on images without
        bash (such as Alpine).

        The environment is inlined with ``env K=V ...`` on user switch: sudo's
        ``env_reset`` drops the caller's variables, and the guest applied them to
        the outer process only.
        """
        inner = f"{self._exec_shell} -c {shlex.quote(command)}"
        if not self._needs_switch(user):
            return inner if self._exec_shell != "sh" else command
        name = str(user)
        if env:
            inner = "env " + " ".join(shlex.quote(f"{k}={v}") for k, v in env.items()) + " " + inner
        if tool == "sudo":
            target = f"#{name}" if name.isdigit() else name
            return f"sudo -n -u {shlex.quote(target)} {inner}"
        if tool == "su" and self._image_user == "root":
            if name.isdigit():
                raise RuntimeError(f"user={name!r}: su wants a user name; a uid needs sudo in the image")
            return f"su {shlex.quote(name)} -s /bin/sh -c {shlex.quote(inner)}"
        raise RuntimeError(
            f"ate-env runs commands as the image's user ({self._image_user!r}); "
            f"user={name!r} needs sudo in the image (or su, when the image runs as root)"
        )

    async def _user_switch_tool(self) -> str:
        if self._switch_tool is None:
            handle = self._require_started()
            result = await self._run_shell(
                handle,
                "if command -v sudo >/dev/null 2>&1; then echo sudo; "
                "elif command -v su >/dev/null 2>&1; then echo su; fi",
                timeout=30,
            )
            self._switch_tool = result.stdout.strip() if result.exit_code == 0 else ""
        return self._switch_tool

    # --- files ---

    def _scratch_path(self, kind: str) -> str:
        return f"{self._scratch_dir}/.harbor-{kind}-{self._env_id}-{next(self._archives)}.tgz"

    async def _mkdir(self, handle: Env, directory: str) -> None:
        if directory in ("", "/", "."):
            return
        result = await self._run_shell(handle, self._tooled(f"mkdir -p {shlex.quote(directory)}"))
        if result.exit_code != 0:
            raise RuntimeError(
                f"mkdir -p {directory} failed ({result.exit_code}): {result.stderr.strip()}"
            )

    async def upload_file(self, source_path: Path | str, target_path: str) -> None:
        handle = self._require_started()
        self._require_network()
        source = Path(source_path)
        mode = stat.S_IMODE(source.stat().st_mode)
        await self._mkdir(handle, posixpath.dirname(target_path))
        await self._write_file(handle, target_path, source.read_bytes(), mode=mode)

    async def upload_dir(self, source_dir: Path | str, target_dir: str) -> None:
        handle = self._require_started()
        self._require_network()
        archive = self._scratch_path("upload")
        payload = pack_dir_as_root(source_dir)
        await self._write_file(handle, archive, payload)
        unpack = remote_unpack_command(archive, target_dir)
        try:
            result = await self._run_shell(
                handle,
                self._tooled(f"{unpack}; rc=$?; rm -f {shlex.quote(archive)}; exit $rc"),
            )
        except BaseException as exc:
            # The shell command removes the archive itself; when the call
            # does not come back (a transport error, a cancellation), remove
            # it from here so a failed upload leaves nothing in scratch_dir.
            # Skip cleanup when the sandbox is confirmed crashed, unstartable,
            # or missing so no extra RPC goes to a dead actor.
            if not _skip_scratch_cleanup(exc):
                with contextlib.suppress(Exception):
                    await handle.shell(self._tooled(f"rm -f {shlex.quote(archive)}"))
            raise
        if result.exit_code != 0:
            raise RuntimeError(
                f"unpacking {source_dir} into {target_dir} failed ({result.exit_code}): "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )

    async def download_file(self, source_path: str, target_path: Path | str) -> None:
        handle = self._require_started()
        data = await self._read_file_bytes(handle, source_path)
        target = Path(target_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    async def download_dir(self, source_dir: str, target_dir: Path | str) -> None:
        handle = self._require_started()
        archive = self._scratch_path("download")
        result = await self._run_shell(handle, self._tooled(remote_pack_command(source_dir, archive)))
        if result.exit_code != 0:
            raise RuntimeError(
                f"packing {source_dir} failed ({result.exit_code}): "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )
        remove_archive = True
        try:
            data = await self._read_file_bytes(handle, archive)
        except BaseException as exc:
            if _skip_scratch_cleanup(exc):
                remove_archive = False
            raise
        finally:
            if remove_archive:
                with contextlib.suppress(Exception):
                    await handle.shell(self._tooled(f"rm -f {shlex.quote(archive)}"))
        extract_dir_from_bytes(data, target_dir)


def _skip_scratch_cleanup(exc: BaseException) -> bool:
    """True when the sandbox is confirmed crashed, unstartable, or missing."""
    return isinstance(exc, SandboxStartError) or (
        isinstance(exc, SandboxUnavailableError) and isinstance(exc.__cause__, NotFoundError)
    )


def pack_dir_as_root(source_dir: Path | str) -> bytes:
    """A gzipped tar of ``source_dir`` rooted at ``.``, every member owned by root.

    Harbor's ``pack_dir_to_bytes`` keeps the host's uid and gid. GNU tar
    extracting as root restores them, and inside an actor that chown fails
    ("Cannot change ownership to uid ..."), thus the upload of ``environment/``
    and ``tests/`` failed on glibc images. Owned by root, the members are
    extracted as the image's user without a chown. Modes, symlinks and empty
    directories are kept, as in Harbor's helper. The top-level path is
    resolved first: a ``source_dir`` that is itself a symlink to a directory
    would otherwise be archived as one ``SYMLINK`` member named ``.``, which
    GNU tar refuses to extract into an existing directory. Symlinks inside
    the tree stay symlinks.
    """
    source = Path(source_dir).resolve()
    if not source.is_dir():
        raise FileNotFoundError(f"Source directory {source_dir} does not exist")

    def as_root(member: tarfile.TarInfo) -> tarfile.TarInfo:
        member.uid = member.gid = 0
        member.uname = member.gname = "root"
        return member

    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        tar.add(source, arcname=".", filter=as_root)
    return buffer.getvalue()


def _check_public_policy(value: object) -> None:
    """HB-39: ``public_policy`` is ``allow-all`` or unset; another value is a ``ValueError``."""
    if value is not None and value != _ALLOW_ALL:
        raise ValueError(f"public_policy must be {_ALLOW_ALL!r} or unset, got {value!r}")


def _egress_policy_for(policy: NetworkPolicy, public_policy: str | None) -> EgressPolicy | None:
    """The egress policy a create carries for Harbor's ``policy``.

    ``no-network`` is a policy with no rules, which denies all egress (HB-32).
    ``allowlist`` is ``tls_passthrough`` on 443 and ``http`` on 80 over the
    allowed hostnames, without repeats and in order, in rules of at most 256
    hostnames (HB-33); an empty allowlist denies all egress. A hostname that
    env-rl refuses is a ``ValueError`` that names it (HB-34). ``public`` with
    ``public_policy="allow-all"`` is the allowlist shape over ``*`` (HB-39).
    ``public`` without it is None: the create carries no policy, and the
    server default applies (HB-37).
    """
    if policy.network_mode == NetworkMode.PUBLIC:
        return _web_rules(["*"]) if public_policy == _ALLOW_ALL else None
    if policy.network_mode == NetworkMode.NO_NETWORK:
        return EgressPolicy()
    hosts = list(dict.fromkeys(policy.allowed_hosts))
    for host in hosts:
        if not _valid_egress_hostname(host):
            raise ValueError(
                f"allowed_hosts entry {host!r} is not a hostname env-rl accepts: a lowercase "
                "DNS name of at most 253 characters whose last label is not all digits, "
                "optionally after '*.'"
            )
    return _web_rules(hosts)


def _web_rules(hosts: list[str]) -> EgressPolicy:
    """``tls_passthrough`` on 443, then ``http`` on 80, in rules of at most 256 hostnames."""
    chunks = [
        tuple(hosts[i : i + _MAX_RULE_HOSTNAMES]) for i in range(0, len(hosts), _MAX_RULE_HOSTNAMES)
    ]
    rules = [
        EgressRule(tls_passthrough=TlsPassthroughRule(hostnames=c, ports=Ports(numbers=(443,))))
        for c in chunks
    ] + [EgressRule(http=HttpRule(hostnames=c, ports=Ports(numbers=(80,)))) for c in chunks]
    return EgressPolicy(rules=tuple(rules))


def _rule_hostnames(policy: EgressPolicy | None) -> list[str]:
    """The hostnames of ``policy``'s rules, without repeats and in order."""
    if policy is None:
        return []
    names = (
        host
        for rule in policy.rules
        for member in (rule.tls_passthrough, rule.http, rule.https)
        if member is not None
        for host in member.hostnames
    )
    return list(dict.fromkeys(names))


def _valid_egress_hostname(host: str) -> bool:
    """``validEgressHostname`` of ate-env-api without the bare ``*``.

    A DNS-1123 subdomain, optionally after ``*.``, whose last label is not
    all digits. Harbor never passes a bare ``*``.
    """
    name = host.removeprefix("*.")
    if not name or len(name) > 253:
        return False
    labels = name.split(".")
    if not all(_DNS_LABEL.fullmatch(label) for label in labels):
        return False
    return not labels[-1].isdigit()


def _parse_tool_paths(value: str | list[str] | tuple[str, ...] | None) -> tuple[str, ...]:
    if value is None or value == "":
        return ()
    items = [value] if isinstance(value, str) else [str(p) for p in value]
    parts = [part for item in items for part in item.split(":")]
    paths = tuple(p.rstrip("/") or "/" for p in (q.strip() for q in parts) if p)
    for path in paths:
        if not path.startswith("/"):
            raise ValueError(f"tool_paths must be absolute directories inside the environment, got {path!r}")
    return paths


def parse_worker_selector(value: str | Mapping[str, str] | None) -> dict[str, str]:
    """``{"pool": "a"}`` from ``"pool=a,zone=b"`` or from a mapping; ``{}`` when unset.

    The syntax of ``ate-env create --worker-selector``, with its errors: an
    item without ``=`` or with an empty key, an empty item between commas
    and a key given twice are a ``ValueError``, typos to surface rather than
    guess at. A mapping must have non-empty string keys and string values:
    Harbor's ``--ek`` decodes a JSON value, thus ``worker_selector=true`` or
    ``worker_selector=["d0"]`` arrive as other types, and are refused too.
    """
    if value is None or value == "":
        return {}
    items: list[tuple[str, str]] = []
    if isinstance(value, str):
        for item in value.split(","):
            key, sep, label = item.partition("=")
            if not sep or not key.strip():
                what = "an empty item" if not item.strip() else repr(item.strip())
                raise ValueError(
                    "worker_selector must be key=value pairs separated by commas; "
                    f"{what} in {value!r}"
                )
            items.append((key.strip(), label.strip()))
    elif isinstance(value, Mapping):
        for key, label in value.items():
            if not isinstance(key, str) or not key.strip() or not isinstance(label, str):
                raise ValueError(
                    "worker_selector must map non-empty string keys to string values, "
                    f"got {value!r}"
                )
            items.append((key.strip(), label.strip()))
    else:
        raise ValueError(
            f"worker_selector must be a string or a mapping, got {type(value).__name__} {value!r}"
        )
    selector: dict[str, str] = {}
    for key, label in items:
        if key in selector:
            raise ValueError(f"worker_selector gives {key} twice ({selector[key]!r} and {label!r})")
        selector[key] = label
    return selector


def _path_prefix(paths: tuple[str, ...]) -> str:
    """``<paths>${PATH:+:$PATH}``, the value that puts the tool paths first."""
    return shlex.quote(":".join(paths)) + "${PATH:+:$PATH}"


def _mount_of(path: str) -> str:
    """The layer mount point a tool path sits in: its parent for ``.../bin``, else itself."""
    return posixpath.dirname(path) if posixpath.basename(path) in ("bin", "sbin") else path


def _warn_token_kwarg() -> None:
    """Harbor writes the environment kwargs into each trial's result.json."""
    global _warned_token_kwarg
    if _warned_token_kwarg:
        return
    _warned_token_kwarg = True
    _logger.warning(
        "api_token was passed as an environment kwarg; Harbor records kwargs in the trial's "
        "result.json. Set %s instead, which stays out of the trial artifacts.",
        TOKEN_ENV,
    )


async def _probe_api(api: str, token: str | None) -> str | None:
    """None when ate-env-api answers (and accepts the token), else the problem."""
    client = Client(api, auth_token=token)
    try:
        try:
            await asyncio.wait_for(client.server_info(), _PREFLIGHT_TIMEOUT)
        except RpcError as e:
            if e.code == grpc.StatusCode.UNIMPLEMENTED:
                return None  # a server from before GetServerInfo; reachable
            if e.code == grpc.StatusCode.UNAUTHENTICATED:
                return (
                    f"{api} rejected the caller token; set {TOKEN_ENV} "
                    "(or --ek api_token) to the ate-env-api token"
                )
            return f"cannot reach ate-env-api at {api}: {e}"
        except PermissionDeniedError as e:
            return f"{api} denied the caller: {e}; check {TOKEN_ENV}"
        except TimeoutError:
            return f"no answer from ate-env-api at {api} within {_PREFLIGHT_TIMEOUT:g}s"
    finally:
        await client.close()
    return None
