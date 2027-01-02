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

"""Public dataclasses and enums mirroring the ateenv.v1alpha proto types.

Generated protobuf classes stay out of the public API; the raw stubs remain
reachable under ate_env_rl._gen for callers that need them.
"""

from __future__ import annotations

import enum
import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Literal

from ._gen.ateenv.v1alpha import env_pb2, guest_pb2
from .errors import SandboxProtocolError

if TYPE_CHECKING:
    from .env import Env
    from .handle import SandboxHandle

__all__ = [
    "EnvironmentStatus",
    "GuestProbe",
    "PullCheckStatus",
    "SnapshotStatus",
    "SnapshotOrigin",
    "SuspendMode",
    "ProcessState",
    "Signal",
    "Template",
    "EnvironmentInfo",
    "ProbeResult",
    "PullCheckResult",
    "EgressPolicy",
    "EgressRule",
    "EgressHostCheck",
    "EgressEnforcement",
    "EgressPolicyUpdate",
    "HttpRule",
    "HttpsRule",
    "TlsPassthroughRule",
    "Ports",
    "EnvironmentPage",
    "SnapshotInfo",
    "SnapshotPage",
    "SnapshotPoolKey",
    "ForkResult",
    "FleetForkResult",
    "ProcessInfo",
    "ProcessOutput",
    "ShellResult",
    "ResourceLimits",
    "PlacementSpec",
    "EnvironmentSpec",
    "Task",
    "ExecResult",
    "DataPlaneEndpoint",
    "RawSandboxInstance",
    "PlanEntry",
    "FleetPlan",
    "TeardownReport",
    "ReapReport",
]



class EnvironmentStatus(enum.IntEnum):
    """Lifecycle status of an environment (ateenv.v1alpha.EnvironmentStatus)."""

    UNSPECIFIED = 0
    RESUMING = 1
    RUNNING = 2
    SUSPENDING = 3
    SUSPENDED = 4
    PAUSING = 5
    PAUSED = 6
    CRASHED = 7
    DELETING = 8


class GuestProbe(enum.IntEnum):
    """Outcome of the guest reachability check in ``Client.probe()`` (ateenv.v1alpha.GuestProbe)."""

    UNSPECIFIED = env_pb2.GUEST_PROBE_UNSPECIFIED
    NOT_PROBED = env_pb2.GUEST_PROBE_NOT_PROBED
    REACHABLE = env_pb2.GUEST_PROBE_REACHABLE
    UNREACHABLE = env_pb2.GUEST_PROBE_UNREACHABLE


class PullCheckStatus(enum.IntEnum):
    """Outcome of ``Client.check_image_pull()`` (ateenv.v1alpha.PullCheckStatus)."""

    UNSPECIFIED = env_pb2.PULL_CHECK_STATUS_UNSPECIFIED
    OK = env_pb2.PULL_CHECK_STATUS_OK
    DENIED = env_pb2.PULL_CHECK_STATUS_DENIED
    NOT_FOUND = env_pb2.PULL_CHECK_STATUS_NOT_FOUND
    ERROR = env_pb2.PULL_CHECK_STATUS_ERROR


class SnapshotStatus(enum.IntEnum):
    """Lifecycle status of a snapshot (ateenv.v1alpha.SnapshotStatus)."""

    UNSPECIFIED = env_pb2.SNAPSHOT_STATUS_UNSPECIFIED
    PENDING = env_pb2.SNAPSHOT_STATUS_PENDING
    READY = env_pb2.SNAPSHOT_STATUS_READY
    DELETING = env_pb2.SNAPSHOT_STATUS_DELETING


class SnapshotOrigin(enum.IntEnum):
    """How a snapshot was created (ateenv.v1alpha.SnapshotOrigin)."""

    UNSPECIFIED = env_pb2.SNAPSHOT_ORIGIN_UNSPECIFIED
    USER = env_pb2.SNAPSHOT_ORIGIN_USER
    FORK = env_pb2.SNAPSHOT_ORIGIN_FORK


class SuspendMode(enum.IntEnum):
    """How ``Client.suspend()`` treats the snapshot (ateenv.v1alpha.SuspendMode).

    ``DURABLE`` returns once the snapshot is in object storage: the
    environment survives the loss of its node and resumes on any node.
    ``LOCAL`` returns once the snapshot is on the worker's node and leaves the
    upload in the background: until it lands the environment resumes on that
    node only, its status is ``PAUSED``, and a node lost before then takes the
    snapshot with it. One park-and-resume cycle is cheaper with ``LOCAL``,
    which is what a loop that parks a sandbox between every command wants.
    """

    UNSPECIFIED = 0
    DURABLE = 1
    LOCAL = 2


class ProcessState(enum.IntEnum):
    """Lifecycle state of a process (ateenv.v1alpha.ProcessState)."""

    UNSPECIFIED = 0
    RUNNING = 1
    EXITED = 2


class Signal(enum.IntEnum):
    """POSIX signal deliverable with Process.signal(); values match Linux signal numbers."""

    HUP = 1
    INT = 2
    QUIT = 3
    ILL = 4
    TRAP = 5
    ABRT = 6
    BUS = 7
    FPE = 8
    KILL = 9
    USR1 = 10
    SEGV = 11
    USR2 = 12
    PIPE = 13
    ALRM = 14
    TERM = 15
    CHLD = 17
    CONT = 18
    STOP = 19
    TSTP = 20
    TTIN = 21
    TTOU = 22
    URG = 23
    XCPU = 24
    XFSZ = 25
    VTALRM = 26
    PROF = 27
    WINCH = 28
    IO = 29
    SYS = 31


@dataclass(frozen=True)
class Template:
    """ActorTemplate an environment is instantiated from."""

    name: str
    atespace: str


@dataclass(frozen=True)
class EnvironmentInfo:
    """Details and status of an environment."""

    id: str
    atespace: str
    template: Template | None
    status: EnvironmentStatus
    # Kubernetes node the environment runs on, or last ran on; "" before its
    # first placement.
    node: str = ""
    # The per-environment worker selector it was created with; {} when none.
    # Left out of the hash so EnvironmentInfo stays hashable, as before.
    worker_selector: Mapping[str, str] = field(default_factory=dict, hash=False)
    # When Substrate created the environment's actor, in UTC; None when the
    # server did not report it.
    create_time: datetime | None = None
    # The deadline, in UTC: the server deletes the environment after it. None
    # when the environment has no deadline, or the server runs without the
    # environment store.
    expire_time: datetime | None = None
    # Caller-supplied labels for the environment; {} when none were set or the
    # server runs without the environment store. Left out of the hash so
    # EnvironmentInfo stays hashable.
    labels: Mapping[str, str] = field(default_factory=dict, hash=False)
    # Control-plane crash message when status is EnvironmentStatus.CRASHED;
    # "" in all other states or when talking to an older server.
    crash_reason: str = ""


@dataclass(frozen=True)
class ProbeResult:
    """Result of ``Client.probe()`` / ``Env.probe()`` (ateenv.v1alpha.ProbeEnvironmentResponse).

    ``status`` and ``crash_reason`` match ``Client.get()``. ``guest`` is the
    outcome of the in-guest check (``NOT_PROBED`` unless ``status`` is
    ``RUNNING``). ``uid`` is the actor's control-plane UID, and
    ``guest_boot_id`` is the guest process's boot ID when reachable (``""``
    otherwise, against an older guest, or when the server rejects an invalid,
    non-UTF-8, oversized, or multi-value trailer).
    """

    status: EnvironmentStatus
    crash_reason: str = ""
    guest: GuestProbe = GuestProbe.UNSPECIFIED
    uid: str = ""
    guest_boot_id: str = ""


@dataclass(frozen=True)
class Ports:
    """Destination ports of an egress rule (ateenv.v1alpha.Ports).

    Exactly one of ``all`` (every port) and ``numbers`` (1 to 16 distinct
    numbers in 1..65535) is set; the server refuses anything else.
    """

    all: bool = False
    numbers: tuple[int, ...] = ()


@dataclass(frozen=True)
class HttpRule:
    """Cleartext HTTP to the hostnames (ateenv.v1alpha.HttpRule).

    A hostname is a lowercase DNS name, ``"*.<name>"`` for one whole leftmost
    label, or ``"*"`` for every name; 1 to 256 distinct ones per rule.
    ``ports`` None means 80.
    """

    hostnames: tuple[str, ...] = ()
    ports: Ports | None = None


@dataclass(frozen=True)
class HttpsRule:
    """HTTPS that the egress gateway intercepts (ateenv.v1alpha.HttpsRule).

    The task image must trust the gateway CA; for HTTPS without interception
    use ``TlsPassthroughRule``. Hostnames as in ``HttpRule``. ``ports`` None
    means 443.
    """

    hostnames: tuple[str, ...] = ()
    ports: Ports | None = None


@dataclass(frozen=True)
class TlsPassthroughRule:
    """TLS forwarded on the SNI without decryption (ateenv.v1alpha.TlsPassthroughRule).

    Hostnames as in ``HttpRule``. ``ports`` is required.
    """

    hostnames: tuple[str, ...] = ()
    ports: Ports | None = None


@dataclass(frozen=True)
class EgressRule:
    """One allow rule of an egress policy (ateenv.v1alpha.EgressRule).

    Exactly one protocol is set. Setting more than one raises ``ValueError``
    when the rule is sent; the server refuses a rule with none.
    """

    http: HttpRule | None = None
    https: HttpsRule | None = None
    tls_passthrough: TlsPassthroughRule | None = None


@dataclass(frozen=True)
class EgressPolicy:
    """Egress policy of an environment (ateenv.v1alpha.EgressPolicy).

    At most 256 rules. Traffic that matches no rule is denied, thus a policy
    with no rules denies all egress. Two rules must not tie on a hostname and
    a port, whatever their protocols, after the port defaults are applied.
    """

    rules: tuple[EgressRule, ...] = ()


@dataclass(frozen=True)
class EgressHostCheck:
    """The DNS answer for one hostname inside an environment (ateenv.v1alpha.EgressHostCheck).

    ``result`` is ``"addresses"`` (``ips`` holds the A and AAAA records),
    ``"nxdomain"`` (the egress policy blocks the name, or the name does not
    exist), ``"no_records"`` (NOERROR with no A or AAAA record) or ``"error"``
    (any other failure, such as a timeout, described in ``error``, which a
    caller can retry).
    """

    hostname: str
    result: Literal["addresses", "nxdomain", "no_records", "error"]
    ips: tuple[str, ...] = ()
    error: str = ""


@dataclass(frozen=True)
class EgressEnforcement:
    """What ``set_egress_policy(..., wait=True)`` waited for (ateenv.v1alpha.EgressEnforcement).

    ``probed_hostnames`` lists the removed hostnames the server resolved inside
    the environment, in the order of the old policy. It is empty when the
    change removes none, or when the environment was not running. ``waited``
    is how long the server waited after the write.
    """

    probed_hostnames: tuple[str, ...] = ()
    waited: timedelta = timedelta(0)


@dataclass(frozen=True)
class EgressPolicyUpdate:
    """The result of ``set_egress_policy`` (ateenv.v1alpha.SetEnvironmentEgressPolicyResponse).

    ``policy`` is the policy as stored, with the port defaults. ``enforcement``
    is set only for a call with ``wait=True``.
    """

    policy: EgressPolicy
    enforcement: EgressEnforcement | None = None


@dataclass(frozen=True)
class TeardownReport:
    """What ``teardown(verify=True)`` or ``verify_by_label`` found (FL-18, FL-19, FL-73, FL-84).

    For ``teardown(verify=True)``, ``checked`` is how many environments the
    reaps of the run deleted or tried to delete: the ones the fleet's backend
    created and tracked for the run, warm-pool ones included, less the ones an
    earlier verify read as gone. For ``verify_by_label`` /
    ``verify_by_label_async``, ``checked`` is the number of matched surviving
    environments (``len(surviving)``).

    ``surviving`` lists the environments that still exist, and ``by_status``
    counts them per status. ``snapshot_delete_failures`` maps each run-owned
    snapshot ID to its error message for snapshots whose teardown delete failed
    (stored as an unaliased ``dict``, empty by default). In-process ``teardown(verify=True)`` never
    checks environments that the fleet did not create (nor one whose create
    raised), and a backend keeps targets for its last 64 reaped runs, so a
    verify past that checks nothing and reports ``clean`` when no snapshot
    delete failed.
    """

    checked: int
    surviving: tuple[str, ...] = ()
    by_status: Mapping[EnvironmentStatus, int] = field(default_factory=dict)
    snapshot_delete_failures: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "snapshot_delete_failures",
            dict(self.snapshot_delete_failures),
        )

    @property
    def clean(self) -> bool:
        """True when no surviving environments remain and no snapshot delete failed.

        Also true when ``checked`` is 0 and ``snapshot_delete_failures`` is
        empty (for ``teardown(verify=True)``, no reap of the run was recorded
        or all earlier targets were read as gone; for ``verify_by_label``, no
        matching environments were found).
        """
        return not self.surviving and not self.snapshot_delete_failures


@dataclass(frozen=True)
class ReapReport:
    """Result of ``reap_by_label``, ``reap_snapshots_by_label``, or ``reap_orphans`` (FL-67 to FL-72, FL-85).

    ``matched`` lists the environment or snapshot ids selected for deletion.
    When ``dry_run`` is False, ``deleted``, ``already_gone``, and ``failed``
    keys partition ``matched``.
    """

    matched: tuple[str, ...] = ()
    deleted: tuple[str, ...] = ()
    already_gone: tuple[str, ...] = ()
    failed: Mapping[str, str] = field(default_factory=dict)
    dry_run: bool = False

    @property
    def ok(self) -> bool:
        """True when no deletes failed."""
        return not self.failed


@dataclass(frozen=True)
class EnvironmentPage:
    """One page of ``Client.list_environments``.

    ``next_page_token`` is "" on the last page. With a status filter a page
    can hold fewer environments than the page size, or none, while the token
    is set.
    """

    environments: tuple[EnvironmentInfo, ...]
    next_page_token: str = ""


@dataclass(frozen=True)
class SnapshotInfo:
    """Details and status of a snapshot (ateenv.v1alpha.Snapshot)."""

    id: str
    atespace: str
    source_environment_id: str
    template: Template | None
    template_uid: str
    status: SnapshotStatus
    origin: SnapshotOrigin
    # When Substrate created the tag, in UTC; None when not reported.
    create_time: datetime | None = None
    # Deadline after which the snapshot expires, in UTC; None when unset or
    # when the server does not advertise "snapshot_policy".
    expire_time: datetime | None = None
    # Caller-supplied labels for the snapshot; {} when unset. Left out of the
    # hash so SnapshotInfo stays hashable, matching EnvironmentInfo.
    labels: Mapping[str, str] = field(default_factory=dict, hash=False)


@dataclass(frozen=True)
class SnapshotPage:
    """One page of ``Client.list_snapshots``.

    ``next_page_token`` is "" on the last page. Because the server filters
    golden, non-TAG_SCOPE_ATESPACE, and internal ``fork-*`` tags (and skips
    missing or UID-mismatched orphans when ``label_selector`` is set), a page
    can hold fewer snapshots than ``page_size``, or none, while the token is
    set.
    """

    snapshots: tuple[SnapshotInfo, ...]
    next_page_token: str = ""


@dataclass(frozen=True)
class SnapshotPoolKey:
    """Warm-pool key naming a source snapshot (FL-86).

    Distinct from plain ``str`` image keys, so a snapshot and an image with the
    same string never share a warm pool, target, or claim counter.
    """

    source_snapshot: str

    def __post_init__(self) -> None:
        if not isinstance(self.source_snapshot, str) or not self.source_snapshot:
            raise ValueError(
                f"source_snapshot must be a non-empty str, got {self.source_snapshot!r}"
            )


@dataclass(frozen=True)
class ForkResult:
    """Result of ``Client.fork_with_snapshot`` and ``Env.fork_with_snapshot``.

    ``environments`` is a ``list[Env]``, so ``ForkResult`` is unhashable.
    ``Env`` is imported under ``TYPE_CHECKING`` to avoid an import cycle; pass
    ``localns={"Env": Env}`` when calling ``typing.get_type_hints(ForkResult)``.
    """

    environments: list[Env]
    source_tag: str


@dataclass(frozen=True)
class FleetForkResult:
    """Result of ``SandboxFleet.fork_with_snapshot`` and ``AsyncSandboxFleet.fork_with_snapshot``.

    ``handles`` is a ``list[SandboxHandle]``, so ``FleetForkResult`` is
    unhashable.
    """

    handles: list[SandboxHandle]
    source_tag: str


class GoldenSnapshotState(enum.IntEnum):
    """State of a derived template's golden snapshot."""

    UNSPECIFIED = env_pb2.GOLDEN_SNAPSHOT_STATE_UNSPECIFIED
    NONE = env_pb2.GOLDEN_SNAPSHOT_STATE_NONE
    PENDING = env_pb2.GOLDEN_SNAPSHOT_STATE_PENDING
    READY = env_pb2.GOLDEN_SNAPSHOT_STATE_READY
    FAILED = env_pb2.GOLDEN_SNAPSHOT_STATE_FAILED


@dataclass(frozen=True)
class PoolReadiness:
    """One image's warm pools in ``wait_pools_ready()`` (FL-15, FL-26).

    ``target`` sums the replicas that the last ``warm_images``,
    ``warm_image`` or ``set_pool_replicas`` asked for per pool (an egress
    policy) of the image. ``ready`` sums the idle warm sandboxes the backend
    reports per pool, each capped at its pool's target, so a surplus in one
    pool does not hide a short one. It is None when the backend cannot tell
    for a pool.
    """

    ready: int | None
    target: int

    @property
    def met(self) -> bool:
        return self.ready is not None and self.ready >= self.target


PreflightStatus = Literal["ok", "failed", "skipped"]


@dataclass(frozen=True)
class PreflightCheck:
    """One check of ``preflight_report()`` (FL-1).

    ``name`` is ``connectivity``, ``placement``, ``image:<image>``,
    ``labels``, ``time_to_live``, ``disk`` / ``disk:*``, or ``pull`` /
    ``pull:*``. ``status`` is ``ok``, ``failed``, or ``skipped`` (the server
    lacks the RPC, or the connectivity check failed); ``detail`` says what
    was seen.
    """

    name: str
    status: PreflightStatus
    detail: str = ""


@dataclass(frozen=True)
class PreflightReport:
    """What ``SandboxFleet.preflight_report()`` found (FL-1 to FL-4)."""

    checks: tuple[PreflightCheck, ...] = ()

    @property
    def failed(self) -> tuple[PreflightCheck, ...]:
        """The checks whose status is ``failed``."""
        return tuple(c for c in self.checks if c.status == "failed")

    @property
    def ok(self) -> bool:
        """True when no check failed (``skipped`` ones do not count)."""
        return not self.failed

    def check(self, name: str) -> PreflightCheck | None:
        """The check called ``name``, or None."""
        return next((c for c in self.checks if c.name == name), None)


@dataclass(frozen=True)
class ImageStatus:
    """The template derived for a rootfs image and its golden snapshot's state.

    ``golden`` is NONE while no template exists, PENDING while the golden
    bakes (environments created now boot from the image), READY once it is
    tagged, FAILED when the bake gave up (``golden_error`` says why).
    """

    rootfs_image: str
    template: Template
    template_exists: bool
    golden: GoldenSnapshotState
    golden_tag: str = ""
    golden_error: str = ""


@dataclass(frozen=True)
class PlacementDomain:
    """A worker pool as a per-environment worker selector addresses it.

    ``selector`` is the labels the pool's workers carry: a ``worker_selector``
    equal to them keeps an environment in the pool. ``nodes`` and ``workers``
    count the active ones; ``node_slots`` is the environments one node runs
    at once, 0 when unknown. ``node_cache_bytes`` is usable unpacked
    image-cache bytes per node, 0 when unknown or unreported by the server.

    An ``ImagePlacement`` plan's domains are this type too: the plan file
    carries ``name``, ``selector``, ``nodes`` and ``node_slots``, and
    ``worker_namespace`` and ``workers`` when the plan was made from
    ``placement-domains --json``; they keep their defaults otherwise.
    """

    name: str
    worker_namespace: str = ""
    selector: Mapping[str, str] = field(default_factory=dict, hash=False)
    nodes: int = 0
    workers: int = 0
    node_slots: int = 0
    node_cache_bytes: int = 0


@dataclass(frozen=True)
class PullCheckResult:
    """Result of ``Client.check_image_pull()`` (ateenv.v1alpha.CheckImagePullResponse).

    ``duration`` is elapsed seconds (matching ``WarmProbe.duration``).
    ``undeleted_actor`` and ``undeleted_template`` are non-empty only when
    cleanup left a probe resource behind.
    """

    status: PullCheckStatus
    detail: str = ""
    node: str = ""
    duration: float = 0.0
    undeleted_actor: str = ""
    undeleted_template: str = ""


@dataclass(frozen=True)
class WarmProbe:
    """One probe environment of a ``warm_image`` call: created, run, node read, deleted."""

    id: str
    node: str
    round: int
    duration: float  # seconds
    error: str = ""


@dataclass(frozen=True)
class WarmImageCoverage:
    """What a ``warm_image`` call covered.

    ``complete`` is True when ``nodes`` reached ``wanted``; ``error`` is the
    last probe error when the call stopped short. ``undeleted_probes`` are the
    probe environments the server could not delete (the delete failed after
    its retries, or an older control plane refused deleting a CRASHED probe):
    ids in the call's atespace, for the caller to sweep with
    ``delete()``. ``waited`` is the time, in seconds, the rounds waited for
    probe slots on the worker selector held by other ``warm_image`` calls.
    """

    nodes: tuple[str, ...]
    wanted: int
    probes: int
    failed: int
    rounds: int
    complete: bool
    error: str = ""
    undeleted_probes: tuple[str, ...] = ()
    waited: float = 0.0


@dataclass(frozen=True)
class ServerInfo:
    """Identity, version and optional features of the ate-env-api server.

    Check a feature with ``"pty" in info.features`` before depending on it;
    names this client does not know can appear and are to be ignored.
    """

    server: str  # "sandboxenv-rl" for this repository's ate-env-api
    version: str
    substrate_version: str  # the go.ate.dev/substrate module version, or "unknown"
    features: tuple[str, ...]


@dataclass(frozen=True)
class PortCapability:
    """A port capability that ``Client.mint_port_capability`` returns.

    Pass ``capability`` as ``ate-env-capability:<capability>@`` in the user
    info of a WebSocket URL to the port proxy, until ``expire_time``.
    """

    capability: str
    expire_time: datetime


@dataclass(frozen=True)
class ProcessInfo:
    """Identity, lifecycle state, and exit status of a process."""

    process_id: str
    command: tuple[str, ...]
    pid: int
    state: ProcessState
    exit_code: int  # valid once EXITED; 128 + signal number if killed by a signal
    started_at: datetime | None
    finished_at: datetime | None
    # set once EXITED: True if the guest killed it at its timeout; None from a
    # guest that predates the field
    timed_out: bool | None = None

    @property
    def running(self) -> bool:
        """True until the process has exited."""
        return self.state == ProcessState.RUNNING


@dataclass(frozen=True)
class ProcessOutput:
    """One message from a process output stream; exactly one field is set.

    exit is the final message: the process has exited and the output the
    guest spooled was delivered. What a descendant of the process writes to
    the same stdout or stderr after the guest recorded the exit is dropped.
    It is absent if the stream ends while the process runs.
    """

    stdout: bytes | None = None
    stderr: bytes | None = None
    exit: ProcessInfo | None = None


@dataclass(frozen=True)
class ShellResult:
    """Captured output and exit status of a shell command."""

    stdout: str
    stderr: str
    exit_code: int  # 128 + signal number if killed by a signal
    timed_out: bool | None = None  # the guest's report; None from an older guest


def _template_from_pb(pb: env_pb2.Template) -> Template:
    return Template(name=pb.name, atespace=pb.atespace)


def _environment_info_from_pb(pb: env_pb2.Environment) -> EnvironmentInfo:
    template = _template_from_pb(pb.template) if pb.HasField("template") else None
    return EnvironmentInfo(
        id=pb.id,
        atespace=pb.atespace,
        template=template,
        status=EnvironmentStatus(pb.status),
        node=pb.node,
        worker_selector=dict(pb.worker_selector),
        create_time=(
            pb.create_time.ToDatetime(tzinfo=timezone.utc) if pb.HasField("create_time") else None
        ),
        expire_time=(
            pb.expire_time.ToDatetime(tzinfo=timezone.utc) if pb.HasField("expire_time") else None
        ),
        labels=dict(pb.labels),
        crash_reason=pb.crash_reason,
    )


def _snapshot_info_from_pb(pb: env_pb2.Snapshot) -> SnapshotInfo:
    template = _template_from_pb(pb.template) if pb.HasField("template") else None
    try:
        status = SnapshotStatus(pb.status)
    except ValueError:
        status = SnapshotStatus.UNSPECIFIED
    try:
        origin = SnapshotOrigin(pb.origin)
    except ValueError:
        origin = SnapshotOrigin.UNSPECIFIED
    return SnapshotInfo(
        id=pb.id,
        atespace=pb.atespace,
        source_environment_id=pb.source_environment_id,
        template=template,
        template_uid=pb.template_uid,
        status=status,
        origin=origin,
        create_time=(
            pb.create_time.ToDatetime(tzinfo=timezone.utc) if pb.HasField("create_time") else None
        ),
        expire_time=(
            pb.expire_time.ToDatetime(tzinfo=timezone.utc) if pb.HasField("expire_time") else None
        ),
        labels=dict(pb.labels),
    )


def _ports_to_pb(ports: Ports) -> env_pb2.Ports:
    pb = env_pb2.Ports(numbers=list(ports.numbers))
    if ports.all:
        pb.all.SetInParent()
    return pb


def _ports_from_pb(pb: env_pb2.Ports) -> Ports:
    return Ports(all=pb.HasField("all"), numbers=tuple(pb.numbers))


def _egress_policy_to_pb(policy: EgressPolicy) -> env_pb2.EgressPolicy:
    pb = env_pb2.EgressPolicy()
    for rule in policy.rules:
        protocols = [
            (name, member)
            for name, member in (
                ("http", rule.http),
                ("https", rule.https),
                ("tls_passthrough", rule.tls_passthrough),
            )
            if member is not None
        ]
        if len(protocols) > 1:
            raise ValueError(
                f"ate_env_rl: an EgressRule sets one protocol, got {[n for n, _ in protocols]}"
            )
        rule_pb = pb.rules.add()
        for name, member in protocols:
            member_pb = getattr(rule_pb, name)
            member_pb.SetInParent()
            member_pb.hostnames.extend(member.hostnames)
            if member.ports is not None:
                member_pb.ports.CopyFrom(_ports_to_pb(member.ports))
    return pb


def _egress_policy_from_pb(pb: env_pb2.EgressPolicy) -> EgressPolicy:
    rules = []
    for rule_pb in pb.rules:
        which = rule_pb.WhichOneof("protocol")
        if which is None:
            rules.append(EgressRule())
            continue
        member_pb = getattr(rule_pb, which)
        kind = {"http": HttpRule, "https": HttpsRule, "tls_passthrough": TlsPassthroughRule}[which]
        member = kind(
            hostnames=tuple(member_pb.hostnames),
            ports=_ports_from_pb(member_pb.ports) if member_pb.HasField("ports") else None,
        )
        rules.append(EgressRule(**{which: member}))
    return EgressPolicy(rules=tuple(rules))


_DEFAULT_PORTS = {"http": 80, "https": 443}


def _egress_policy_key(policy: EgressPolicy | None) -> EgressPolicy | None:
    """Return the canonical form of a policy, the key of its warm pool (FL-21).

    The port defaults (80 for ``http``, 443 for ``https``) are filled in, the
    hostnames and port numbers of each rule are sorted, and the rules are
    sorted by their deterministic proto serialization. None stays None, so no
    policy and ``EgressPolicy()`` (deny-all) get different keys. A rule with
    more than one protocol raises ``ValueError``, as on a send.
    """
    if policy is None:
        return None
    pb = _egress_policy_to_pb(policy)
    for rule_pb in pb.rules:
        which = rule_pb.WhichOneof("protocol")
        if which is None:
            continue
        member_pb = getattr(rule_pb, which)
        if which in _DEFAULT_PORTS and not member_pb.HasField("ports"):
            member_pb.ports.numbers.append(_DEFAULT_PORTS[which])
        member_pb.hostnames[:] = sorted(member_pb.hostnames)
        if member_pb.HasField("ports"):
            member_pb.ports.numbers[:] = sorted(member_pb.ports.numbers)
    rules = sorted(pb.rules, key=lambda r: r.SerializeToString(deterministic=True))
    return _egress_policy_from_pb(env_pb2.EgressPolicy(rules=rules))


def _task_pools(
    tasks: Iterable[Any], default: EgressPolicy | None = None
) -> list[tuple[str, EgressPolicy | None]]:
    """The pool (image, effective policy key) of each task, in task order.

    ``default`` is the key of a task without its own policy: the fleet's
    ``FleetConfig.egress_policy``, which the config keeps in canonical form
    (FL-31). The key of each policy object is built once per call: tasks that
    share one object (the usual shape of a trainer with one policy) cost one
    key.
    """
    keys: dict[int, EgressPolicy | None] = {}
    out = []
    for t in tasks:
        policy = t.egress_policy
        if policy is None:
            key = default
        elif id(policy) in keys:
            key = keys[id(policy)]
        else:
            key = keys[id(policy)] = _egress_policy_key(policy)
        out.append((t.image, key))
    return out


def _egress_policy_update_from_pb(
    pb: env_pb2.SetEnvironmentEgressPolicyResponse,
) -> EgressPolicyUpdate:
    enforcement = None
    if pb.HasField("enforcement"):
        enforcement = EgressEnforcement(
            probed_hostnames=tuple(pb.enforcement.probed_hostnames),
            waited=pb.enforcement.waited.ToTimedelta(),
        )
    return EgressPolicyUpdate(policy=_egress_policy_from_pb(pb.egress_policy), enforcement=enforcement)


def _egress_host_check_from_pb(pb: env_pb2.EgressHostCheck) -> EgressHostCheck:
    which = pb.WhichOneof("result")
    if which == "addresses":
        return EgressHostCheck(hostname=pb.hostname, result=which, ips=tuple(pb.addresses.ips))
    if which == "error":
        return EgressHostCheck(hostname=pb.hostname, result=which, error=pb.error)
    if which in ("nxdomain", "no_records"):
        return EgressHostCheck(hostname=pb.hostname, result=which)
    raise SandboxProtocolError(f"CheckEnvironmentEgress returned no known result for {pb.hostname!r}")


def _probe_result_from_pb(pb: env_pb2.ProbeEnvironmentResponse) -> ProbeResult:
    try:
        status = EnvironmentStatus(pb.status)
    except ValueError:
        status = EnvironmentStatus.UNSPECIFIED
    try:
        guest = GuestProbe(pb.guest)
    except ValueError:
        guest = GuestProbe.UNSPECIFIED
    return ProbeResult(
        status=status,
        crash_reason=pb.crash_reason,
        guest=guest,
        uid=pb.uid,
        guest_boot_id=pb.guest_boot_id,
    )


def _image_status_from_pb(pb: env_pb2.ImageStatus) -> ImageStatus:
    return ImageStatus(
        rootfs_image=pb.rootfs_image,
        template=_template_from_pb(pb.template),
        template_exists=pb.template_exists,
        golden=GoldenSnapshotState(pb.golden),
        golden_tag=pb.golden_tag,
        golden_error=pb.golden_error,
    )


def _server_info_from_pb(pb: env_pb2.GetServerInfoResponse) -> ServerInfo:
    return ServerInfo(
        server=pb.server,
        version=pb.version,
        substrate_version=pb.substrate_version,
        features=tuple(pb.features),
    )


def _port_capability_from_pb(pb: env_pb2.MintPortCapabilityResponse) -> PortCapability:
    return PortCapability(
        capability=pb.capability,
        expire_time=pb.expire_time.ToDatetime(tzinfo=timezone.utc),
    )


def _process_info_from_pb(pb: guest_pb2.Process) -> ProcessInfo:
    started_at = (
        pb.started_at.ToDatetime(tzinfo=timezone.utc) if pb.HasField("started_at") else None
    )
    finished_at = (
        pb.finished_at.ToDatetime(tzinfo=timezone.utc) if pb.HasField("finished_at") else None
    )
    return ProcessInfo(
        process_id=pb.process_id,
        command=tuple(pb.command),
        pid=pb.pid,
        state=ProcessState(pb.state),
        exit_code=pb.exit_code,
        started_at=started_at,
        finished_at=finished_at,
        timed_out=pb.timed_out if pb.HasField("timed_out") else None,
    )


def _process_output_from_pb(pb: guest_pb2.ProcessOutput) -> ProcessOutput:
    which = pb.WhichOneof("output")
    if which == "stdout":
        return ProcessOutput(stdout=pb.stdout)
    if which == "stderr":
        return ProcessOutput(stderr=pb.stderr)
    if which == "exit":
        return ProcessOutput(exit=_process_info_from_pb(pb.exit))
    raise ValueError(f"ate_env_rl: unexpected process output {pb!r}")


@dataclass(frozen=True)
class ResourceLimits:
    """CPU and memory limits for a sandbox environment."""
    cpu: str = "2"
    memory: str = "4Gi"


@dataclass(frozen=True)
class PlacementSpec:
    """Placement constraints and worker hardware selectors."""
    node_selector: dict[str, str] = field(default_factory=dict)
    tolerations: list[dict[str, Any]] = field(default_factory=list)
    worker_family: str | None = None  # e.g., "c2", "n2", "c3"


@dataclass(frozen=True)
class EnvironmentSpec:
    """Immutable environment definition representing image, bundle, and constraints."""
    image: str
    runtime_bundle: str = "default-guest"
    limits: ResourceLimits = field(default_factory=ResourceLimits)
    placement: PlacementSpec = field(default_factory=PlacementSpec)
    snapshot_storage_uri: str | None = None

    def template_key(self) -> str:
        """Derive canonical template ID including CPU family and bundle digest."""
        raw = f"{self.image}::{self.runtime_bundle}::{self.placement.worker_family or 'ambient'}"
        img_hash = hashlib.sha256(raw.encode()).hexdigest()[:12]
        # Clean alphanumeric template name
        clean_img = self.image.split("/")[-1].split(":")[0].replace(".", "-").replace("_", "-")
        return f"tmpl-{clean_img[:20]}-{img_hash}"


@dataclass
class Task:
    """Single workload/task definition (e.g. one SWE-bench instance).

    Attributes:
        id: Unique identifier for this task.
        image: OCI container image reference. For Substrate backends, if mapped in
            image_templates the mapped ActorTemplate is used; otherwise it is passed
            as rootfs_image to derive a template on the fly.
        metadata: Optional dictionary of arbitrary task metadata.
        template: Optional explicit ActorTemplate name override.
        egress_policy: Optional egress policy that a create sends as
            ``CreateEnvironment``'s ``egress_policy`` (FL-20). None sends
            ``FleetConfig.egress_policy`` when the fleet sets one (FL-31),
            else no policy: the server applies its default, or Substrate
            denies all egress. The task claims warm sandboxes only from the
            pool of its policy's key, and a recycle returns its sandbox to
            that pool (FL-23, FL-27).
    """
    id: str
    image: str
    metadata: dict[str, Any] = field(default_factory=dict)
    template: str | None = None
    egress_policy: EgressPolicy | None = None



@dataclass
class ExecResult:
    """Outcome of a command that the guest actually ran.

    A runtime returns an ExecResult only when the guest started the command
    and either observed it exit (``exit_code`` set) or killed it at its
    deadline (``timed_out=True`` and ``exit_code=None``; output may be
    partial). Anything else (unreachable sandbox, HTTP/gRPC error, malformed
    response) raises ``InfrastructureError`` instead, so transport failures
    can never be mistaken for agent failures.

    ``timed_out`` comes from the guest's ``Process.timed_out``. A guest that
    predates that field does not report it; then a runtime infers a timeout
    from ``exit_code == 137 and duration >= timeout_s``, which also reads an
    external SIGKILL near the deadline (an out-of-memory kill, for example)
    as a timeout.

    Exit codes follow standard POSIX/Linux conventions: a command killed by
    a signal reports 128 plus the signal number (for example 137 for SIGKILL).
    """
    exit_code: int | None
    stdout: str
    stderr: str
    duration_s: float = 0.0
    timed_out: bool = False

    def __post_init__(self) -> None:
        if self.timed_out and self.exit_code is not None:
            raise ValueError("ExecResult: exit_code must be None when timed_out=True")
        if not self.timed_out and self.exit_code is None:
            raise ValueError("ExecResult: exit_code is required unless timed_out=True")

    @property
    def ok(self) -> bool:
        """True iff the command finished within its deadline with exit code 0."""
        return not self.timed_out and self.exit_code == 0


_SENSITIVE_HEADERS = frozenset({"authorization", "proxy-authorization", "cookie", "x-api-key"})


@dataclass(repr=False)
class DataPlaneEndpoint:
    """Per-sandbox data-plane coordinates produced by a BackendDriver.

    Attributes:
        protocol: ``"grpc"`` (in-guest gRPC server multiplexed via ate-env-api).
        address: Host:port of the ate-env-api endpoint.
        headers: gRPC metadata routing headers to this specific sandbox,
            e.g. ``{"x-env-id": "<actor>", "x-env-atespace": "<atespace>"}``.
    """
    protocol: Literal["grpc"] = "grpc"
    address: str = ""
    headers: dict[str, str] = field(default_factory=dict)

    def __repr__(self) -> str:
        shown = {k: ("<redacted>" if k.lower() in _SENSITIVE_HEADERS else v)
                 for k, v in self.headers.items()}
        return (f"DataPlaneEndpoint(protocol={self.protocol!r}, "
                f"address={self.address!r}, headers={shown!r})")


@dataclass
class _InstanceLifetime:
    """Shared by copies of one claim, never by a newly created namesake."""

    deleted: bool = False
    reaping: int = 0
    delete_only: bool = False
    create_time: datetime | None = None
    delete_attempted: bool = False
    release_deferred: bool = False


@dataclass
class RawSandboxInstance:
    """Low-level sandbox handle returned by BackendDriver."""
    instance_id: str
    endpoint: str
    template_id: str
    run_id: str
    metadata: dict[str, Any] = field(default_factory=dict)
    # Keyed by data-plane name matching FleetConfig.data_plane ("router", "grpc").
    data_planes: dict[str, DataPlaneEndpoint] = field(default_factory=dict)
    rootfs_image: str | None = None
    # The egress policy of the create, None for a create without one (FL-20).
    egress_policy: EgressPolicy | None = None
    # The snapshot tag that seeded this instance, or None for image/template
    # creates (FL-81, FL-82, FL-86).
    source_snapshot: str | None = None
    # The key of egress_policy, computed once here: a recycle pools the
    # sandbox by this key, not by a key computed again from a policy object
    # whose lists the caller can change after the create (FL-27). The
    # Substrate driver's acquire sets it to the key it computed before its
    # RPC, so a change during the RPC does not move the sandbox either.
    egress_policy_key: EgressPolicy | None = field(init=False, repr=False, compare=False)
    # Completed trips back to the pool for this sandbox. A warm-up does
    # not count. Pooling drivers carry the count across claims (FL-13).
    recycle_count: int = 0
    _lifetime: _InstanceLifetime = field(default_factory=_InstanceLifetime, compare=False, repr=False)

    def __post_init__(self) -> None:
        self.egress_policy_key = _egress_policy_key(self.egress_policy)


@dataclass
class PlanEntry:
    """One pool's calculated provisioning plan: an image and an egress policy key.

    ``egress_policy`` is the effective policy of the entry's tasks: a task's
    own, else ``FleetConfig.egress_policy``, else None (FL-24, FL-31).
    """
    image: str
    template_id: str
    replicas: int
    tasks: int
    rootfs_image: str | None = None
    egress_policy: EgressPolicy | None = None


class FleetPlan:
    """The complete provisioning plan computed by SandboxFleet.plan().

    ``default_egress_policy`` is the fleet's ``FleetConfig.egress_policy``.
    """
    def __init__(self, entries: list[PlanEntry], default_egress_policy: EgressPolicy | None = None):
        self.entries = entries
        self._default_key = _egress_policy_key(default_egress_policy)
        self._by_pool = {(e.image, _egress_policy_key(e.egress_policy)): e for e in entries}

    def for_image(self, image: str, *, egress_policy: EgressPolicy | None = None) -> PlanEntry | None:
        """The entry of ``image`` and ``egress_policy``'s key; None means the
        fleet's default policy, or the tasks without a policy when the fleet
        has none (FL-31)."""
        key = self._default_key if egress_policy is None else _egress_policy_key(egress_policy)
        return self._by_pool.get((image, key))

    @property
    def total_replicas(self) -> int:
        return sum(e.replicas for e in self.entries)


def _placement_domain_from_pb(pb: env_pb2.PlacementDomain) -> PlacementDomain:
    return PlacementDomain(
        name=pb.name,
        worker_namespace=pb.worker_namespace,
        selector=dict(pb.selector),
        nodes=pb.nodes,
        workers=pb.workers,
        node_slots=pb.node_slots,
        node_cache_bytes=pb.node_cache_bytes,
    )


def _pull_check_result_from_pb(pb: env_pb2.CheckImagePullResponse) -> PullCheckResult:
    try:
        status = PullCheckStatus(pb.status)
    except ValueError:
        status = PullCheckStatus.UNSPECIFIED
    return PullCheckResult(
        status=status,
        detail=pb.detail,
        node=pb.node,
        duration=pb.duration.ToTimedelta().total_seconds() if pb.HasField("duration") else 0.0,
        undeleted_actor=pb.undeleted_actor,
        undeleted_template=pb.undeleted_template,
    )


def _warm_probe_from_pb(pb: env_pb2.WarmProbe) -> WarmProbe:
    return WarmProbe(
        id=pb.id,
        node=pb.node,
        round=pb.round,
        duration=pb.duration.ToTimedelta().total_seconds() if pb.HasField("duration") else 0.0,
        error=pb.error,
    )


def _warm_coverage_from_pb(pb: env_pb2.WarmImageCoverage) -> WarmImageCoverage:
    return WarmImageCoverage(
        nodes=tuple(pb.nodes),
        wanted=pb.wanted,
        probes=pb.probes,
        failed=pb.failed,
        rounds=pb.rounds,
        complete=pb.complete,
        error=pb.error,
        undeleted_probes=tuple(pb.undeleted_probes),
        waited=pb.waited.ToTimedelta().total_seconds() if pb.HasField("waited") else 0.0,
    )
