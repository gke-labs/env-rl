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

import copy
import math
import os
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import MISSING, asdict, dataclass, field, fields
from typing import TYPE_CHECKING, Any, Literal

from google.protobuf import json_format

from ._gen.ateenv.v1alpha import env_pb2
from .faults import DEFAULT_INFRA_FAULT_RATE_TARGET, validate_target_rate
from .types import (
    EgressPolicy,
    Task,
    _egress_policy_from_pb,
    _egress_policy_key,
    _egress_policy_to_pb,
)

if TYPE_CHECKING:
    from .handle import SandboxHandle

BackendType = Literal["substrate", "mock"]
StrategyType = Literal["none", "naive", "sliding", "pipelined"]

# Atespaces (Substrate) are DNS-1123 labels.
_DNS1123_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")

ALLOWED_BACKENDS = {"substrate", "mock"}
ALLOWED_STRATEGIES = {"none", "naive", "sliding", "pipelined"}
ALLOWED_DATA_PLANES = {"ate_env"}
# FleetConfig.preflight_golden, in the order the docs give them.
PREFLIGHT_GOLDEN_POLICIES = ("wait", "skip", "fail")
# What ate-env-api's WarmImage takes (parseWarmOptions in
# internal/apiservice/placement.go): it refuses more probes per node or
# rounds, and a probe timeout that is not positive. The timeout goes on the
# wire in whole microseconds, so less than one is zero there; the upper end
# is the range of a protobuf Duration (10,000 years), the most that encodes.
WARM_MAX_PROBES_PER_NODE = 8
WARM_MAX_ROUNDS = 10
WARM_MIN_PROBE_TIMEOUT_S = 1e-6
WARM_MAX_PROBE_TIMEOUT_S = 315_576_000_000


def warm_knob_error(
    probes_per_node: Any,
    max_rounds: Any,
    probe_timeout_s: Any,
    *,
    names: tuple[str, str, str],
    allow_server_defaults: bool = False,
) -> str | None:
    """The reason ate-env-api's ``WarmImage`` would refuse these knobs, or
    None. One check for ``FleetConfig`` and ``PreflightWarmer``, which name
    the three differently (``names``). With ``allow_server_defaults=True``,
    ``0`` (and ``None`` for ``probe_timeout_s``) are also accepted so the
    server applies its defaults."""
    lo = 0 if allow_server_defaults else 1
    for name, value, most in (
        (names[0], probes_per_node, WARM_MAX_PROBES_PER_NODE),
        (names[1], max_rounds, WARM_MAX_ROUNDS),
    ):
        if not isinstance(value, int) or isinstance(value, bool) or not lo <= value <= most:
            return f"{name} must be an int between {lo} and {most}, got {value!r}"
    if allow_server_defaults and (
        probe_timeout_s is None
        or (
            isinstance(probe_timeout_s, (int, float))
            and not isinstance(probe_timeout_s, bool)
            and probe_timeout_s == 0
        )
    ):
        return None
    if (
        not isinstance(probe_timeout_s, (int, float))
        or isinstance(probe_timeout_s, bool)
        or not WARM_MIN_PROBE_TIMEOUT_S <= probe_timeout_s <= WARM_MAX_PROBE_TIMEOUT_S
    ):
        extra = " (or 0 / None for server default)" if allow_server_defaults else ""
        return (
            f"{names[2]} must be a number between {WARM_MIN_PROBE_TIMEOUT_S:g} and "
            f"{WARM_MAX_PROBE_TIMEOUT_S} seconds{extra}, got {probe_timeout_s!r}"
        )
    return None

# Run id the Substrate backend gives warm-pool actors created without a run
# id (a direct warm_pool() call; fleets pass theirs). Reserved, so a job's
# environments never share an id with those.
WARM_POOL_RUN_ID = "warm-pool"

# Reserved label keys attached by a fleet with label_environments=True (RL-C).
FLEET_RUN_ID_LABEL = "ate-env.dev/run-id"
FLEET_OWNER_LABEL = "ate-env.dev/owner"
_RESERVED_FLEET_LABELS = frozenset({FLEET_RUN_ID_LABEL, FLEET_OWNER_LABEL})

# Server label limits (internal/apiservice/labels.go), leaving room for the
# two reserved fleet labels inside the 32-label server cap.
_MAX_SERVER_LABELS = 32
_MAX_CUSTOM_FLEET_LABELS = _MAX_SERVER_LABELS - len(_RESERVED_FLEET_LABELS)
_MAX_LABEL_KEY_BYTES = 63
_MAX_LABEL_VALUE_BYTES = 256

# Minimum environment time to live in seconds (3x envstore.SweepInterval, 30 s,
# in internal/envstore/envstore.go). Both constants must change together.
MIN_TIME_TO_LIVE_S: float = 90.0
# Minimum positive snapshot time to live in seconds (one microsecond, matching
# client._snapshot_ttl_timedelta and timedelta precision).
MIN_SNAPSHOT_TIME_TO_LIVE_S: float = 1e-6
# Upper bound within Go's int64 nanosecond time.Duration range (math.MaxInt64 ns,
# ~292 years), where ate-env-api's durationpb.Duration.AsDuration() saturates
# and well within Python datetime.max.
MAX_TIME_TO_LIVE_S: float = 9_223_372_036.0


class ValidationError(ValueError):
    """Configuration validation error."""


def _recycle_value_repr(value: object) -> str:
    """Keep a rejected value's repr from masking the validation error."""
    # 256 bits fit in 78 decimal digits. Avoid converting larger integers
    # even when Python's decimal digit limit is disabled.
    if issubclass(type(value), int) and int.bit_length(value) > 256:
        return "<large integer>"
    try:
        # A custom repr can return a str subclass with its own formatting.
        text = str.__str__(repr(value))
    except Exception:
        return "<unprintable>"
    return text if len(text) <= 80 else text[:77] + "..."


def validate_time_to_live_s(value: Any, *, allow_none: bool = True) -> float | None:
    """Validate an environment time to live in seconds against [MIN_TIME_TO_LIVE_S, MAX_TIME_TO_LIVE_S]."""
    if value is None:
        if allow_none:
            return None
        raise ValidationError(
            f"time_to_live_s must be a finite number between {MIN_TIME_TO_LIVE_S:g} and "
            f"{MAX_TIME_TO_LIVE_S:g} seconds, got None"
        )
    msg = (
        f"time_to_live_s must be a finite number between {MIN_TIME_TO_LIVE_S:g} and "
        f"{MAX_TIME_TO_LIVE_S:g} seconds, got {value!r}"
    )
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValidationError(msg)
    try:
        val = float(value)
        finite = math.isfinite(val)
    except OverflowError as err:
        raise ValidationError(msg) from err
    if not finite or val < MIN_TIME_TO_LIVE_S or val > MAX_TIME_TO_LIVE_S:
        raise ValidationError(msg)
    return val


def validate_label_value(name: str, value: Any) -> str:
    """Validate a non-empty label value (e.g. ``run_id``, ``owner``) <= 256 UTF-8 bytes."""
    if not isinstance(value, str) or not value:
        raise ValidationError(f"{name} must be a non-empty str, got {value!r}")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as e:
        raise ValidationError(f"{name} must be valid UTF-8: {e}") from e
    if len(encoded) > _MAX_LABEL_VALUE_BYTES:
        raise ValidationError(
            f"{name} is {len(encoded)} UTF-8 bytes; at most {_MAX_LABEL_VALUE_BYTES} bytes are allowed"
        )
    return value


def _validate_label_entries(labels: Mapping[Any, Any]) -> None:
    """Validate EM-4 label key and value types, encoding, and byte limits."""
    for key, value in labels.items():
        if not isinstance(key, str) or not key:
            raise ValidationError(f"label key must be a non-empty str, got {key!r}")
        try:
            key_bytes = key.encode("utf-8")
        except UnicodeEncodeError as e:
            raise ValidationError(f"label key {key!r} must be valid UTF-8: {e}") from e
        if len(key_bytes) > _MAX_LABEL_KEY_BYTES:
            raise ValidationError(
                f"label key {key!r} is {len(key_bytes)} bytes; at most {_MAX_LABEL_KEY_BYTES} bytes are allowed"
            )
        if any(b < 0x20 or b > 0x7E for b in key_bytes):
            raise ValidationError(
                f"label key {key!r} must be printable ASCII (0x20..0x7e)"
            )
        if not isinstance(value, str):
            raise ValidationError(f"label {key!r} value must be a str, got {type(value).__name__}")
        try:
            val_bytes = value.encode("utf-8")
        except UnicodeEncodeError as e:
            raise ValidationError(f"label {key!r} value must be valid UTF-8: {e}") from e
        if len(val_bytes) > _MAX_LABEL_VALUE_BYTES:
            raise ValidationError(
                f"label {key!r} value is {len(val_bytes)} UTF-8 bytes; at most {_MAX_LABEL_VALUE_BYTES} bytes are allowed"
            )


def _validate_server_labels(labels: Mapping[Any, Any]) -> None:
    """Validate server label limits (EM-4: at most 32 entries, no reserved-key check)."""
    if len(labels) > _MAX_SERVER_LABELS:
        raise ValidationError(
            f"labels has {len(labels)} entries; at most {_MAX_SERVER_LABELS} labels are allowed"
        )
    _validate_label_entries(labels)


def validate_custom_fleet_labels(labels: Mapping[Any, Any], *, check_limits: bool) -> None:
    """Validate ``FleetConfig.labels`` for reserved keys and (when opted in) server limits."""
    for key in labels:
        if key in _RESERVED_FLEET_LABELS:
            raise ValidationError(
                f"labels key {key!r} is reserved for fleet labeling and cannot be set explicitly"
            )
    if not check_limits:
        return
    if len(labels) > _MAX_CUSTOM_FLEET_LABELS:
        raise ValidationError(
            f"labels has {len(labels)} entries; at most {_MAX_CUSTOM_FLEET_LABELS} custom labels "
            f"are allowed with label_environments=True (server cap {_MAX_SERVER_LABELS})"
        )
    _validate_label_entries(labels)


def _normalize_auth_token_file_path(
    auth_token_file: Any, *, prefix: str = ""
) -> str | None:
    """Validate and normalize an ``auth_token_file`` argument to a plain ``str``."""
    if auth_token_file is None:
        return None
    if not isinstance(auth_token_file, (str, os.PathLike)):
        raise TypeError(
            f"{prefix}auth_token_file must be a str or os.PathLike[str], "
            f"not {type(auth_token_file).__name__}"
        )
    try:
        path = os.fspath(auth_token_file)
    except TypeError as e:
        raise TypeError(
            f"{prefix}auth_token_file must be a str or os.PathLike[str], "
            f"not {type(auth_token_file).__name__}"
        ) from e
    if not isinstance(path, str):
        raise TypeError(
            f"{prefix}auth_token_file must be a str or os.PathLike[str], "
            f"not {type(auth_token_file).__name__}"
        )
    if type(path) is not str:
        path = str.__str__(path)
    if not path:
        raise ValueError(f"{prefix}auth_token_file must not be empty")
    return path


class SecretStr:
    """Wraps sensitive strings to prevent accidental leakage in repr or str."""

    def __init__(self, secret_value: str):
        if not isinstance(secret_value, str):
            raise TypeError("SecretStr value must be a str")
        self._secret_value = secret_value

    def get_secret_value(self) -> str:
        return self._secret_value

    def __repr__(self) -> str:
        return "SecretStr('**********')"

    def __str__(self) -> str:
        return "**********"

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, SecretStr):
            return self._secret_value == other._secret_value
        return False

    def __hash__(self) -> int:
        return hash(self._secret_value)


def _init_fields(obj: Any, kwargs: dict[str, Any]) -> None:
    """Set dataclass fields from kwargs, rejecting unknown names."""
    valid_fields = {f.name: f for f in fields(obj)}
    unknown = set(kwargs.keys()) - set(valid_fields.keys())
    if unknown:
        raise ValidationError(f"Unknown fields for {type(obj).__name__}: {sorted(unknown)}")
    for name, f in valid_fields.items():
        if name in kwargs:
            val = kwargs[name]
        elif f.default is not MISSING:
            val = f.default
        elif f.default_factory is not MISSING:
            val = f.default_factory()
        else:
            val = None
        object.__setattr__(obj, name, val)


@dataclass(frozen=True)
class TracerConfig:
    """OpenTelemetry tracing for the ate_env_rl client (needs the ``tracing`` extra).

    trace_service_name is the OTel resource ``service.name`` of the process's
    TracerProvider; client spans are always named ``ate_env_client.<op>``.
    Unknown fields are rejected.
    """

    enable_tracing: bool = False
    trace_service_name: str = "ate-env-client"

    def __init__(self, **kwargs: Any):
        _init_fields(self, kwargs)
        self.__post_init__()

    def __post_init__(self) -> None:
        if not isinstance(self.enable_tracing, bool):
            raise ValidationError(f"enable_tracing must be a bool, got {self.enable_tracing!r}")
        if not isinstance(self.trace_service_name, str) or not self.trace_service_name:
            raise ValidationError(
                f"trace_service_name must be a non-empty str, got {self.trace_service_name!r}"
            )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TracerConfig:
        return cls(**data)


@dataclass(frozen=True)
class ObservabilityConfig:
    """Fleet observability: the always-on RunReport plus optional layers.

    enable_metrics registers the ``ate_env_fleet_*`` and ``ate_env_client_*``
    Prometheus series. The default, None, turns them on whenever
    prometheus_client is importable (for example inside Ray, which installs
    it) and otherwise logs one INFO message; True asks for them, so a missing
    prometheus_client logs a WARNING; False turns them off. Enabling them
    calls ``enable_client_metrics()``, which is process-global and one-way:
    once any fleet in the process has enabled metrics, the
    ``ate_env_client_*`` histograms keep recording, even for a later fleet
    with enable_metrics=False.
    enable_tracing emits ``ate_env_fleet.<phase>`` spans and turns on client
    tracing under trace_service_name (needs the ``tracing`` extra).
    target_rate sets the infrastructure fault-rate threshold on ``RunReport``
    (finite float in ``(0.0, 1.0]``, default ``0.02``).
    Unknown fields are rejected.
    """

    enable_metrics: bool | None = None
    enable_tracing: bool = False
    trace_service_name: str = "ate-env-fleet"
    target_rate: float = DEFAULT_INFRA_FAULT_RATE_TARGET

    def __init__(self, **kwargs: Any):
        _init_fields(self, kwargs)
        self.__post_init__()

    def __post_init__(self) -> None:
        if self.enable_metrics is not None and not isinstance(self.enable_metrics, bool):
            raise ValidationError(f"enable_metrics must be a bool or None, got {self.enable_metrics!r}")
        if not isinstance(self.enable_tracing, bool):
            raise ValidationError(f"enable_tracing must be a bool, got {self.enable_tracing!r}")
        if not isinstance(self.trace_service_name, str) or not self.trace_service_name:
            raise ValidationError(
                f"trace_service_name must be a non-empty str, got {self.trace_service_name!r}"
            )
        try:
            validated_target = validate_target_rate(self.target_rate)
        except ValueError as e:
            raise ValidationError(str(e)) from e
        object.__setattr__(self, "target_rate", validated_target)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ObservabilityConfig:
        return cls(**data)


def _nested(cls: Any, name: str, value: Any) -> Any:
    """Accept a config dataclass or a plain dict for a nested FleetConfig field."""
    if value is None:
        return cls()
    if isinstance(value, cls):
        return value
    if isinstance(value, dict):
        return cls(**value)
    raise ValidationError(f"{name} must be a {cls.__name__} or a dict, got {type(value).__name__}")


@dataclass(frozen=True)
class FleetConfig:
    """Configuration for SandboxFleet and associated BackendDriver.

    Unknown fields are rejected so misspelled or unsupported options
    fail loudly instead of being silently ignored.
    """

    backend: BackendType = "substrate"
    endpoint: str = "127.0.0.1:7777"
    data_plane: Literal["ate_env"] = "ate_env"
    tenancy: str = "ate-env"
    strategy: StrategyType = "sliding"
    template: str | None = None
    image_templates: dict[str, str] = field(default_factory=dict)
    # Off by default. True installs an atexit hook and, from the main thread,
    # SIGINT/SIGTERM handlers that tear the SandboxFleet down. AsyncSandboxFleet
    # refuses it (#398): await teardown() in a try/finally instead.
    exit_hooks: bool = False

    # Sizing & Rollout parameters
    batch_size: int = 8
    max_concurrent: int = 64
    # Opt-in conservative cap on in-flight acquires and checked-out handles per
    # placement pool (Ref #295): an int applies to every pool; a dict maps pool
    # names (canonical "k=v,..." selector, non-"default" "ate-env/domain" value,
    # non-"default" single-label value, or "default" for an empty selector) to per-pool caps. Unclaimed
    # warm-pool replicas, recycled handles, and released handles do not hold a
    # slot (checked-out handles reserve a slot even before first guest wake;
    # external processes are not tracked). None disables per-pool limiting.
    max_running_per_pool: int | dict[str, int] | None = None
    max_warmpool_replicas: int = 4
    window_size: int | None = None
    # Warm-pool depth. False sizes each image's pool to its share of
    # max_concurrent (see ate_env_rl.sizing); True gives every task its own warm
    # replica, up to max_warmpool_replicas, so the G rollouts of a problem
    # claim at once.
    warm_per_task: bool = False
    # Images warmed at the same time by setup() and warm_images().
    warm_parallelism: int = 16
    # Warm creates in flight at once across all images (FL-16); None leaves
    # each warm_pool call's own limit alone.
    warm_create_budget: int | None = None
    # Optional guest commands run in order before returning a sandbox to
    # the pool. A failed command or the max_reuses-th recycle retires it.
    recycle_reset: str | list[str] | None = None
    recycle_verify: str | list[str] | None = None
    recycle_timeout_s: float = 120.0
    max_reuses: int | None = None
    # gRPC connections to ate-env-api. Each HTTP/2 connection carries a
    # bounded number of concurrent calls (the server's MaxConcurrentStreams,
    # 250 on a Go server without an HTTP/2 config), and a Service spreads
    # connections, not calls, over the ate-env-api pods. None picks
    # ceil(max_concurrent / 200).
    connections: int | None = None

    # Hardware & placement. worker_family and tolerations are reserved.
    worker_family: str | None = "c2"
    # Labels the worker pool of every environment must carry: sent as the
    # per-environment worker_selector on CreateEnvironment, which Substrate
    # ANDs with the template's own selector, so it narrows the template's
    # pools and never widens them, and holds for the environment's wakes.
    node_selector: dict[str, str] = field(default_factory=dict)
    # Per-image labels merged over node_selector, keyed by the task image
    # (the rootfs_image): the placement plan that keeps an image's
    # environments on the pools whose nodes already hold it.
    placement: dict[str, dict[str, str]] = field(default_factory=dict)
    # Image pre-flight: before the strategy runs, run() puts every loaded
    # task's digest-pinned image on every node of the pools its creates can
    # land on (node_selector, placement), through ate-env-api's WarmImage,
    # so the run's first boot of an image on a node is a restore, not a
    # pull (see ate_env_rl.PreflightWarmer). Needs ate-env-api's global
    # viewer binding (ate-env manifest access-policy --global) to list the
    # pools. An incomplete pre-flight is logged and the run goes on; the
    # coverage is fleet.preflight_coverage and in the run report.
    preflight: bool = False
    # The image pre-flight's knobs (they do nothing without preflight).
    # Probes started per node of a pool in one round, 1 to 8, and the
    # rounds per (image, pool) before the pair is short, 1 to 10. A pool's
    # node_slots bounds the probes per node. ate-env-api refuses a value
    # above its -warm-max-probes-per-node (2 unless raised): each warm call
    # then fails and the pairs are reported short with that reason.
    preflight_probes_per_node: int = 2
    preflight_rounds: int = 3
    # Seconds one probe may take on the server (create, resume, node read;
    # not the delete, which has the server's own 60 s; at least a
    # microsecond, the wire's unit), and seconds the
    # pass waits for the goldens while none becomes ready or fails.
    preflight_probe_timeout_s: float = 10 * 60
    preflight_golden_timeout_s: float = 30 * 60
    # What the pass does about an image's golden snapshot: "wait" for it
    # (up to preflight_golden_timeout_s without progress), then probe the
    # image whether or not it is ready; "skip" the wait and probe at once,
    # so a job over many new images starts on time with the layers on the
    # nodes and the goldens still baking; "fail" waits, does not probe an
    # image whose golden is not ready, and raises PreflightError before any
    # task runs when one is not.
    preflight_golden: str = "wait"
    tolerations: list[dict[str, Any]] = field(default_factory=list)
    labels: dict[str, str] = field(default_factory=dict)

    # Run identity. None gives each fleet a random id. Set it to the job's id
    # (a DNS-1123 label other than "warm-pool") so every process of one
    # training or eval job (an orchestrator that warms and the workers that
    # claim) reports the same run id on its handles, spans and run report.
    # Set label_environments=True to send ate-env.dev/run-id, ate-env.dev/owner,
    # and custom labels to ate-env-api (requires --environment-store=configmaps).
    # When owner is None with label_environments=True, each fleet generates a
    # random owner-<12 hex> id. A child created with os.fork() keeps its
    # parent fleet's owner and must construct its own fleet instance.
    run_id: str | None = None
    label_environments: bool = False
    owner: str | None = None

    # The egress policy of every task without its own Task.egress_policy
    # (FL-31). The fleet sends it on each create of such a task, and warm
    # calls without egress_policy fill and drain its pools. It overrides the
    # server's default policy, and a task's own policy overrides it. None
    # sends no policy. Stored in its canonical form (the pool key: default
    # ports filled in, rules, hostnames and ports sorted), so a later change
    # to a list of the caller's object does not reach the fleet. A dict is
    # read as the protobuf JSON of an EgressPolicy (the format of
    # ate-env-api's --default-egress-policy-file), and to_dict() writes it
    # back in that format.
    egress_policy: EgressPolicy | None = None

    # Timeouts & Breakers
    acquire_timeout_s: float = 180.0
    ready_timeout_s: float = 180.0
    step_timeout_s: float = 120.0
    time_to_live_s: float | None = None
    # Optional task-level setup hook called once per (task.id, task.image,
    # task.template) by ensure_task_snapshot (FL-110). SandboxFleet calls a
    # synchronous hook on the caller thread. AsyncSandboxFleet awaits an async
    # hook or runs a synchronous hook in a worker thread.
    task_setup_snapshot: Callable[[Task, SandboxHandle], Awaitable[None] | None] | None = None
    # Default time_to_live (seconds) passed to handle.snapshot by
    # ensure_task_snapshot when time_to_live is None (FL-110). Must be a finite
    # number in [MIN_SNAPSHOT_TIME_TO_LIVE_S, MAX_TIME_TO_LIVE_S] when set.
    task_setup_snapshot_ttl_s: float | None = None
    auth_token: SecretStr | None = None
    auth_token_file: str | None = None

    # Telemetry
    tracing: TracerConfig = field(default_factory=TracerConfig)
    observability: ObservabilityConfig = field(default_factory=ObservabilityConfig)

    def __init__(self, **kwargs: Any):
        _init_fields(self, kwargs)
        self.__post_init__()

    def __post_init__(self) -> None:
        if self.backend not in ALLOWED_BACKENDS:
            raise ValidationError(f"Invalid backend {self.backend!r}, must be one of {ALLOWED_BACKENDS}")

        if self.data_plane not in ALLOWED_DATA_PLANES:
            raise ValidationError(f"Invalid data_plane {self.data_plane!r}, must be one of {ALLOWED_DATA_PLANES}")

        if not isinstance(self.tenancy, str) or not _DNS1123_LABEL.match(self.tenancy):
            raise ValidationError(f"Invalid tenancy {self.tenancy!r}: must match DNS-1123 label regex")

        if self.strategy not in ALLOWED_STRATEGIES:
            raise ValidationError(f"Invalid strategy {self.strategy!r}, must be one of {ALLOWED_STRATEGIES}")

        object.__setattr__(self, "image_templates", dict(self.image_templates))

        if not isinstance(self.batch_size, int) or self.batch_size < 1:
            raise ValidationError(f"batch_size must be >= 1, got {self.batch_size}")

        if not isinstance(self.max_concurrent, int) or self.max_concurrent < 1:
            raise ValidationError(f"max_concurrent must be >= 1, got {self.max_concurrent}")

        if self.max_running_per_pool is not None:
            mrpp = self.max_running_per_pool
            if isinstance(mrpp, bool):
                raise ValidationError(
                    "max_running_per_pool must be a positive int or mapping of pool -> positive int"
                )
            if isinstance(mrpp, int):
                cap_int = int.__index__(mrpp)
                if cap_int < 1:
                    raise ValidationError("max_running_per_pool must be >= 1")
                object.__setattr__(self, "max_running_per_pool", cap_int)
            elif isinstance(mrpp, Mapping):
                normalized_mrpp: dict[str, int] = {}
                for pool_name, cap in mrpp.items():
                    if not isinstance(pool_name, str):
                        raise ValidationError(
                            f"max_running_per_pool keys must be non-empty strings, got {type(pool_name).__name__}"
                        )
                    raw_key = str.__str__(pool_name)
                    stripped = raw_key.strip()
                    if not stripped or stripped != raw_key:
                        raise ValidationError(
                            "max_running_per_pool keys must be non-empty strings without leading or trailing whitespace"
                        )
                    # Canonicalize comma-separated k=v selector keys so unsorted forms match,
                    # rejecting empty/repeated label keys and duplicate canonical keys.
                    if "=" in raw_key:
                        if "," in raw_key:
                            parts = [p.strip() for p in raw_key.split(",")]
                        else:
                            parts = [raw_key]
                        if any(not p or p.count("=") != 1 for p in parts):
                            raise ValidationError(
                                f"max_running_per_pool selector key {raw_key!r} must use 'k=v,...' pairs"
                            )
                        pairs = [p.split("=", 1) for p in parts]
                        seen_label_keys: set[str] = set()
                        for label_k, label_v in pairs:
                            if not label_k or label_k != label_k.strip() or label_v != label_v.strip():
                                raise ValidationError(
                                    f"max_running_per_pool selector key {raw_key!r} has an invalid label pair"
                                )
                            if label_k in seen_label_keys:
                                raise ValidationError(
                                    f"max_running_per_pool selector key {raw_key!r} repeats label key {label_k!r}"
                                )
                            seen_label_keys.add(label_k)
                        norm_key = ",".join(f"{k}={v}" for k, v in sorted(pairs))
                    else:
                        norm_key = raw_key
                    if norm_key in normalized_mrpp:
                        raise ValidationError(
                            f"max_running_per_pool contains duplicate canonical key {norm_key!r}"
                        )
                    if isinstance(cap, bool) or not isinstance(cap, int):
                        raise ValidationError(
                            f"max_running_per_pool[{raw_key!r}] must be an int >= 1"
                        )
                    cap_int = int.__index__(cap)
                    if cap_int < 1:
                        raise ValidationError(
                            f"max_running_per_pool[{raw_key!r}] must be an int >= 1"
                        )
                    normalized_mrpp[norm_key] = cap_int
                object.__setattr__(self, "max_running_per_pool", normalized_mrpp)
            else:
                raise ValidationError(
                    "max_running_per_pool must be a positive int or mapping of pool -> positive int"
                )

        if not isinstance(self.max_warmpool_replicas, int) or self.max_warmpool_replicas < 0:
            raise ValidationError(f"max_warmpool_replicas must be >= 0, got {self.max_warmpool_replicas}")

        if self.window_size is not None and (not isinstance(self.window_size, int) or self.window_size < 1):
            raise ValidationError(f"window_size must be >= 1, got {self.window_size}")

        if not isinstance(self.warm_per_task, bool):
            raise ValidationError(f"warm_per_task must be a bool, got {self.warm_per_task!r}")

        if (not isinstance(self.warm_parallelism, int) or isinstance(self.warm_parallelism, bool)
                or self.warm_parallelism < 1):
            raise ValidationError(f"warm_parallelism must be >= 1, got {self.warm_parallelism}")

        if self.warm_create_budget is not None and (
            not isinstance(self.warm_create_budget, int)
            or isinstance(self.warm_create_budget, bool)
            or self.warm_create_budget < 1
        ):
            raise ValidationError(f"warm_create_budget must be >= 1, got {self.warm_create_budget}")

        for name in ("recycle_reset", "recycle_verify"):
            cmd = getattr(self, name)
            if cmd is None or (isinstance(cmd, str) and cmd.strip()):
                continue
            if (isinstance(cmd, list) and cmd and all(isinstance(s, str) for s in cmd)
                    and cmd[0].strip()):
                object.__setattr__(self, name, list(cmd))
                continue
            raise ValidationError(f"{name} must be a non-empty shell command or argv list")

        # StartProcess encodes its deadline through a timedelta (whole microseconds).
        timeout = self.recycle_timeout_s
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or not WARM_MIN_PROBE_TIMEOUT_S <= timeout <= WARM_MAX_PROBE_TIMEOUT_S):
            raise ValidationError(
                f"recycle_timeout_s must be a number between {WARM_MIN_PROBE_TIMEOUT_S:g} and "
                f"{WARM_MAX_PROBE_TIMEOUT_S} seconds, got {_recycle_value_repr(timeout)}"
            )
        object.__setattr__(self, "recycle_timeout_s", float(timeout))
        if self.max_reuses is not None and (
            not isinstance(self.max_reuses, int) or isinstance(self.max_reuses, bool) or self.max_reuses < 1
        ):
            raise ValidationError(f"max_reuses must be an integer >= 1, got {_recycle_value_repr(self.max_reuses)}")

        if self.connections is not None and (
            not isinstance(self.connections, int) or isinstance(self.connections, bool) or self.connections < 1
        ):
            raise ValidationError(f"connections must be >= 1, got {self.connections}")

        object.__setattr__(self, "node_selector", dict(self.node_selector))
        placement: dict[str, dict[str, str]] = {}
        for image, labels in dict(self.placement or {}).items():
            if not isinstance(image, str) or not image:
                raise ValidationError(f"placement keys must be image references, got {image!r}")
            if not isinstance(labels, Mapping) or not all(
                isinstance(k, str) and k and isinstance(v, str) for k, v in labels.items()
            ):
                raise ValidationError(
                    f"placement[{image!r}] must map label keys to string values, got {labels!r}"
                )
            placement[image] = dict(labels)
        object.__setattr__(self, "placement", placement)
        if not isinstance(self.preflight, bool):
            raise ValidationError(f"preflight must be a bool, got {self.preflight!r}")
        bad = warm_knob_error(
            self.preflight_probes_per_node,
            self.preflight_rounds,
            self.preflight_probe_timeout_s,
            names=("preflight_probes_per_node", "preflight_rounds", "preflight_probe_timeout_s"),
        )
        if bad:
            raise ValidationError(bad)
        value = self.preflight_golden_timeout_s
        if (
            not isinstance(value, (int, float))
            or isinstance(value, bool)
            or not math.isfinite(value)
            or value <= 0
        ):
            raise ValidationError(
                f"preflight_golden_timeout_s must be a finite number > 0, got {value!r}"
            )
        if self.preflight_golden not in PREFLIGHT_GOLDEN_POLICIES:
            raise ValidationError(
                f"preflight_golden must be one of {', '.join(PREFLIGHT_GOLDEN_POLICIES)}, "
                f"got {self.preflight_golden!r}"
            )
        object.__setattr__(self, "tolerations", list(self.tolerations))
        if not isinstance(self.label_environments, bool):
            raise ValidationError(
                f"label_environments must be a bool, got {self.label_environments!r}"
            )
        if self.owner is not None:
            if not self.label_environments:
                raise ValidationError("owner requires label_environments=True")
            validate_label_value("owner", self.owner)
        try:
            labels = dict(self.labels)
        except (TypeError, ValueError) as e:
            raise ValidationError(f"labels must be a mapping or key/value iterable: {e}") from e
        validate_custom_fleet_labels(labels, check_limits=self.label_environments)
        object.__setattr__(self, "labels", labels)

        if self.run_id is not None and (
            not isinstance(self.run_id, str) or not _DNS1123_LABEL.match(self.run_id)
        ):
            raise ValidationError(f"Invalid run_id {self.run_id!r}: must match DNS-1123 label regex")
        if self.run_id == WARM_POOL_RUN_ID:
            raise ValidationError(
                f"Invalid run_id {self.run_id!r}: reserved for the Substrate backend's warm-pool actors"
            )

        if isinstance(self.egress_policy, Mapping):
            try:
                pb = json_format.ParseDict(self.egress_policy, env_pb2.EgressPolicy())
            except json_format.ParseError as e:
                raise ValidationError(f"Invalid egress_policy: {e}") from e
            object.__setattr__(self, "egress_policy", _egress_policy_from_pb(pb))
        if self.egress_policy is not None and not isinstance(self.egress_policy, EgressPolicy):
            raise ValidationError(
                f"egress_policy must be an EgressPolicy or its protobuf JSON, got {self.egress_policy!r}"
            )
        try:
            object.__setattr__(self, "egress_policy", _egress_policy_key(self.egress_policy))
        except (ValueError, TypeError, AttributeError) as e:
            raise ValidationError(f"Invalid egress_policy: {e}") from e

        if self.acquire_timeout_s <= 0:
            raise ValidationError(f"acquire_timeout_s must be > 0, got {self.acquire_timeout_s}")
        object.__setattr__(self, "acquire_timeout_s", float(self.acquire_timeout_s))

        if self.ready_timeout_s <= 0:
            raise ValidationError(f"ready_timeout_s must be > 0, got {self.ready_timeout_s}")
        object.__setattr__(self, "ready_timeout_s", float(self.ready_timeout_s))

        if self.step_timeout_s <= 0:
            raise ValidationError(f"step_timeout_s must be > 0, got {self.step_timeout_s}")
        object.__setattr__(self, "step_timeout_s", float(self.step_timeout_s))

        object.__setattr__(
            self, "time_to_live_s", validate_time_to_live_s(self.time_to_live_s, allow_none=True)
        )

        if self.task_setup_snapshot is not None and not callable(self.task_setup_snapshot):
            raise ValidationError(
                "task_setup_snapshot must be callable or None, "
                f"got {type(self.task_setup_snapshot).__name__}"
            )
        snap_ttl = self.task_setup_snapshot_ttl_s
        if snap_ttl is not None:
            bounds = (
                f"between {MIN_SNAPSHOT_TIME_TO_LIVE_S:g} and "
                f"{MAX_TIME_TO_LIVE_S:g} seconds"
            )
            if isinstance(snap_ttl, bool) or not isinstance(snap_ttl, (int, float)):
                raise ValidationError(
                    f"task_setup_snapshot_ttl_s must be a finite number {bounds}, got {snap_ttl!r}"
                )
            try:
                snap_ttl_f = float(snap_ttl)
                snap_ttl_finite = math.isfinite(snap_ttl_f)
            except OverflowError as err:
                raise ValidationError(
                    f"task_setup_snapshot_ttl_s must be a finite number {bounds} "
                    f"(got {type(snap_ttl).__name__} outside float range)"
                ) from err
            if (
                not snap_ttl_finite
                or snap_ttl_f < MIN_SNAPSHOT_TIME_TO_LIVE_S
                or snap_ttl_f > MAX_TIME_TO_LIVE_S
            ):
                raise ValidationError(
                    f"task_setup_snapshot_ttl_s must be a finite number {bounds}, "
                    f"got {snap_ttl_f!r}"
                )
            object.__setattr__(self, "task_setup_snapshot_ttl_s", snap_ttl_f)

        if self.auth_token is not None and self.auth_token_file is not None:
            raise ValidationError("Pass either auth_token or auth_token_file, not both")

        if self.auth_token is not None and not isinstance(self.auth_token, SecretStr):
            object.__setattr__(self, "auth_token", SecretStr(str(self.auth_token)))

        if self.auth_token_file is not None:
            try:
                path = _normalize_auth_token_file_path(self.auth_token_file)
            except (TypeError, ValueError) as e:
                raise ValidationError(str(e)) from e
            object.__setattr__(self, "auth_token_file", path)

        object.__setattr__(self, "tracing", _nested(TracerConfig, "tracing", self.tracing))
        object.__setattr__(
            self, "observability", _nested(ObservabilityConfig, "observability", self.observability)
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize configuration to dict, keeping auth_token as SecretStr for safe round-tripping.

        Nested configs (``tracing``, ``observability``) become plain dicts,
        and ``egress_policy`` its protobuf JSON, which from_dict accepts.
        ``task_setup_snapshot`` stays as the callable when set (or ``None``,
        which stays JSON-serializable) so ``from_dict`` round-trips it.
        """
        res: dict[str, Any] = {}
        for f in fields(self):
            val = getattr(self, f.name)
            if isinstance(val, (TracerConfig, ObservabilityConfig)):
                val = asdict(val)
            elif isinstance(val, EgressPolicy):
                val = json_format.MessageToDict(
                    _egress_policy_to_pb(val), preserving_proto_field_name=True
                )
            elif isinstance(val, (dict, list)):
                # A copy, so the caller cannot reach into a frozen config.
                val = copy.deepcopy(val)
            res[f.name] = val
        return res

    model_dump = to_dict

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FleetConfig:
        return cls(**data)

    model_validate = from_dict
