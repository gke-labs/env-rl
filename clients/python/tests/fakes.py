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

"""In-process grpc.aio fake servicers mirroring the real server semantics.

The metadata contract and error codes/messages replicate
internal/apiservice/server.go and the guest services, so the client is
exercised against realistic behavior without a cluster.
"""

from __future__ import annotations

import asyncio
import ipaddress
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from ate_env_rl._gen.ateenv.v1alpha import (
    env_pb2,
    env_pb2_grpc,
    guest_pb2,
    guest_pb2_grpc,
)

CHUNK_SIZE = 64 * 1024
# The status codes by number, as output_resume.json writes them.
_STATUS_CODES = {c.value[0]: c for c in grpc.StatusCode}
# ate-env-api's warmRunIDPattern (internal/apiservice/placement.go).
_WARM_RUN_ID = re.compile(r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")
# A DNS label, as ate-env-api's CheckEnvironmentEgress checks it
# (internal/apiservice/egresscheck.go).
_DNS_LABEL = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$")
# A DNS-1123 label, matching internal/apiservice's shortName (63 chars max).
_DNS_1123_LABEL = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")


def _truncate_for_error(value: str, max_bytes: int = 63) -> str:
    raw = value.encode("utf-8")
    if len(raw) <= max_bytes:
        return value
    cut = 0
    for ch in value:
        size = len(ch.encode("utf-8"))
        if cut + size > max_bytes:
            break
        cut += size
    return raw[:cut].decode("utf-8") + "..."


def _resolvable(host: str) -> bool:
    name = host.removesuffix(".")
    if not name or "*" in name or len(name) > 253:
        return False
    try:
        ipaddress.ip_address(name)
        return False
    except ValueError:
        pass
    labels = name.split(".")
    return all(_DNS_LABEL.fullmatch(label) for label in labels) and not re.fullmatch(r"[0-9]+", labels[-1])


async def _require_env(context: grpc.aio.ServicerContext) -> tuple[str, str]:
    """Extract (env_id, atespace) metadata like the API server's proxy does."""
    md = {key: value for key, value in (context.invocation_metadata() or ())}
    env_id = md.get("x-env-id", "")
    if not env_id:
        await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "x-env-id header is required")
    return env_id, md.get("x-env-atespace", "ate-env")


class FakeEnvironmentService(env_pb2_grpc.EnvironmentServiceServicer):
    def __init__(self):
        self.image_templates: dict = {}
        # Base templates ListPlacementDomains can filter by: (atespace, name)
        # to the template's own worker selector. The default template has
        # none, so it addresses every pool with a selector.
        self.template_selectors: dict[tuple[str, str], dict[str, str]] = {
            ("ate-env", "default-template"): {},
        }
        self.environments: dict[tuple[str, str], env_pb2.Environment] = {}
        self.last_create_request: env_pb2.CreateEnvironmentRequest | None = None
        # CreateEnvironment: (code, message) aborts the call with no
        # ate-env-start-failure trailer after request and rootfs_image
        # validation, before ALREADY_EXISTS and environment creation.
        # create_start_failure runs first when set. Otherwise create_fail_queue
        # pops one outcome per call (None skips create_fail, leaving
        # ALREADY_EXISTS and creation to run) and falls back to create_fail
        # once empty.
        self.create_fail: tuple[grpc.StatusCode, str] | None = None
        self.create_fail_queue: list[tuple[grpc.StatusCode, str] | None] = []
        self.create_start_failure: tuple[grpc.StatusCode, str, str] | None = None
        self.create_deadlines: list[float | None] = []
        self.create_ids: list[str] = []
        # Egress policies by (atespace, id), as SetEnvironmentEgressPolicy
        # stores them.
        self.egress_policies: dict[tuple[str, str], env_pb2.EgressPolicy] = {}
        # CheckEnvironmentEgress: the result kind each hostname gets
        # ("addresses", the default, with 192.0.2.1; "nxdomain", "no_records"
        # or "error"), the hostname lists sent to the guest, and whether the
        # guest predates NetworkService (FAILED_PRECONDITION).
        self.egress_answers: dict[str, str] = {}
        self.egress_checks: list[list[str]] = []
        self.egress_guest_old = False
        # CheckEnvironmentEgress: (code, message, reason) fails a check that
        # reaches the guest as an environment that cannot start (see
        # _start_failure).
        self.egress_start_failure: tuple[grpc.StatusCode, str, str] | None = None
        # SetEnvironmentEgressPolicy and CheckEnvironmentEgress: the
        # wait_for_enforcement of each set, the time left before each call's
        # deadline (None without one), and how long a set with
        # wait_for_enforcement waits. As ate-env-api, the wait ends 1 second
        # before the caller's deadline with DEADLINE_EXCEEDED naming the
        # probed hostnames.
        self.egress_waits: list[bool] = []
        self.egress_deadlines: list[float | None] = []
        self.egress_wait_delay = 0.0
        self.server_info_calls = 0
        self.server_info_unimplemented = False
        self.server_info_delay_s = 0.0
        self.server_info_timeouts: list[float | None] = []
        self.required_auth_token: str | None = None
        # MintPortCapability: the requests it got.
        self.mint_requests: list[env_pb2.MintPortCapabilityRequest] = []
        self.list_page_sizes: list[int] = []
        self.list_selectors: list[dict[str, str]] = []
        self.list_timeouts: list[float | None] = []
        self.list_fail_code: grpc.StatusCode | None = None
        self.list_permission_denied_atespaces: set[str] = set()
        self.list_permission_denied_detail: dict[str, str] = {}
        self.list_override_envs: list[env_pb2.Environment] | None = None
        self.last_suspend_request: env_pb2.SuspendEnvironmentRequest | None = None
        # Whether the server runs with the environment store (EM-H: one switch
        # enabling both time_to_live and labels). Off, as ate-env-api is by default.
        self.environment_store = False
        self.last_fork_request: env_pb2.ForkEnvironmentRequest | None = None
        # Snapshot RPC state: snapshots keyed by (atespace, id), sets of
        # borrowing environment ids per snapshot, golden/published tags,
        # template UIDs per atespace, recorded deadlines/page sizes, and an
        # optional (code, message) failure applied to snapshot RPCs.
        self.snapshots: dict[tuple[str, str], env_pb2.Snapshot] = {}
        self.snapshot_borrowers: dict[tuple[str, str], set[str]] = {}
        self.golden_snapshots: set[tuple[str, str]] = set()
        self.published_snapshots: set[tuple[str, str]] = set()
        self.template_uids: dict[str, set[str]] = {}
        self.snapshot_deadlines: list[float | None] = []
        self.snapshot_list_page_sizes: list[int] = []
        self.snapshot_list_timeouts: list[float | None] = []
        self.snapshot_list_override_pages: list[env_pb2.ListSnapshotsResponse] | None = None
        self.snapshot_list_fail: tuple[grpc.StatusCode, str] | None = None
        self.snapshot_list_delay_s = 0.0
        self.snapshot_deleted_call_ids: list[str] = []
        self.snapshot_delete_forces: list[bool] = []
        self.snapshot_delete_timeouts: list[float | None] = []
        self.snapshot_delete_fail_codes: dict[str, tuple[grpc.StatusCode, str]] = {}
        self.snapshot_delete_delay_s = 0.0
        self._active_snapshot_deletes = 0
        self.max_concurrent_snapshot_deletes = 0
        self.delete_order: list[tuple[str, str]] = []
        self.recorded_create_requests: list[env_pb2.CreateEnvironmentRequest] = []
        self.fork_fail: tuple[grpc.StatusCode, str] | None = None
        self.last_create_snapshot_request: env_pb2.CreateSnapshotRequest | None = None
        self.last_list_snapshots_request: env_pb2.ListSnapshotsRequest | None = None
        self.last_delete_snapshot_request: env_pb2.DeleteSnapshotRequest | None = None
        self.last_set_snapshot_ttl_request: env_pb2.SetSnapshotTimeToLiveRequest | None = None
        self.snapshot_fail: tuple[grpc.StatusCode, str] | None = None
        self._fork_tag_seq = 0
        self._fork_id_seq = 0
        # Placement, for creates, ListPlacementDomains and WarmImage: the nodes
        # behind each value of the ate-env/domain selector label, the slots per node
        # per domain, whether the global role is missing, whether every probe
        # lands on the first node, and the WarmImage requests seen.
        self.domain_nodes: dict[str, list[str]] = {}
        self._domain_counter: dict[str, int] = {}
        self.node_slots: dict[str, int] = {}
        self.node_cache_bytes: dict[str, int] = {}
        self.custom_domains: list[env_pb2.PlacementDomain] | None = None
        self.list_domains_calls = 0
        self.list_domains_unimplemented = False
        self.list_domains_fail: tuple[grpc.StatusCode, str] | None = None
        self.deny_list_workers = False
        # How many ListPlacementDomains calls answer UNAVAILABLE first.
        self.list_unavailable_first = 0
        # GetImageStatus (not the ensure): the calls seen, and the seconds
        # each is held before its answer, so a test can act with one in flight.
        self.status_calls = 0
        self.status_hold = 0.0
        # The order of creates and warm calls, for tests of what came first.
        self.call_log: list[str] = []
        self.warm_same_node = False
        self.warm_requests: list[env_pb2.WarmImageRequest] = []
        # Environment ids whose delete fails and leaves them in place, and
        # ids whose delete answers NOT_FOUND (gone already).
        self.delete_fail: set[str] = set()
        self.delete_not_found: set[str] = set()
        self.deleted_call_ids: list[str] = []
        self.delete_timeouts: list[float | None] = []
        self.delete_fail_codes: dict[str, tuple[grpc.StatusCode, str]] = {}
        self.delete_delay_s = 0.0
        self._active_deletes = 0
        self.max_concurrent_deletes = 0
        # Probe ids the next WarmImage reports undeleted, and the seconds it
        # reports waited for probe slots.
        self.warm_undeleted: list[str] = []
        self.warm_waited = 0.0
        # WarmImage: seconds a round's probes are held before their delete
        # (so a cancel can land mid-round and concurrent calls overlap); how
        # many calls fail with UNAVAILABLE before any event; a (code, message)
        # every call fails with; the calls seen.
        self.warm_hold = 0.0
        # When set, warm_hold applies to calls for these images only; the
        # images in warm_hold_before_images are held before a round's
        # creates instead of after them.
        self.warm_hold_images: set[str] = set()
        self.warm_hold_before_images: set[str] = set()
        self.warm_unavailable_first = 0
        # ate-env-api's -warm-max-probes-per-node: a request's
        # probes_per_node above it is refused (2 unless raised).
        self.warm_max_probes_per_node = 2
        self.warm_fail: tuple[grpc.StatusCode, str] | None = None
        self.warm_calls = 0
        # How many calls end with UNAVAILABLE right after their first round's
        # creates, leaving the probes in place, as an api server restart does.
        self.warm_cut_after_create = 0
        # An environment created without a known domain reports no node, as
        # before its placement; creates hand the domain's nodes out round-robin.
        self.first_node_creates = 0
        # ProbeEnvironment state: per-environment UIDs, guest boot IDs, guest
        # probe overrides, recorded deadlines, and failure knobs.
        self._uid_seq = 0
        self.env_uids: dict[tuple[str, str], str] = {}
        self.guest_boot_ids: dict[tuple[str, str], str] = {}
        self.probe_guest: dict[tuple[str, str], int] = {}
        self.probe_deadlines: list[float | None] = []
        self.probe_calls = 0
        self.probe_unimplemented = False
        self.probe_fail: tuple[grpc.StatusCode, str] | None = None
        self.probe_delay_s = 0.0
        # CheckImagePull state: recorded requests/deadlines, concurrency, and scripted replies.
        self.pull_requests: list[env_pb2.CheckImagePullRequest] = []
        self.pull_deadlines: list[float | None] = []
        self.pull_unimplemented = False
        self.pull_fail: tuple[grpc.StatusCode, str] | None = None
        self.pull_fail_by_image: dict[str, tuple[grpc.StatusCode, str]] = {}
        self.pull_responses: dict[str, env_pb2.CheckImagePullResponse] = {}
        self.pull_delay_s = 0.0
        self._active_pulls = 0
        self.max_concurrent_pulls = 0

    async def _check_auth(self, context) -> None:
        if self.required_auth_token is None:
            return
        want = f"Bearer {self.required_auth_token}"
        vals = [v for k, v in (context.invocation_metadata() or ()) if k == "authorization"]
        if vals != [want]:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "bad token")

    def seed_env(
        self,
        env_id: str,
        *,
        atespace: str = "ate-env",
        labels: Mapping[str, str] | None = None,
        create_time: datetime | None = None,
        clear_create_time: bool = False,
        status: int = env_pb2.ENVIRONMENT_STATUS_RUNNING,
    ) -> env_pb2.Environment:
        """Insert a raw Environment proto for label/reap/runs tests."""
        env = env_pb2.Environment(
            id=env_id,
            atespace=atespace,
            status=status,
            template=env_pb2.Template(name="default-template", atespace=atespace),
        )
        if clear_create_time:
            env.ClearField("create_time")
        else:
            env.create_time.FromDatetime(create_time or datetime.now(timezone.utc))
        if labels:
            env.labels.update(labels)
        self.environments[(atespace, env_id)] = env
        return env

    async def CreateEnvironment(self, request, context):
        await self._check_auth(context)
        self.call_log.append("create")
        self.last_create_request = request
        self.recorded_create_requests.append(request)
        rem = context.time_remaining()
        self.create_deadlines.append(rem if rem is not None and rem < 1e9 else None)
        self.create_ids.append(request.id)
        atespace = request.atespace or "ate-env"
        key = (atespace, request.id)
        if not request.id:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "id is required")
        # Mirror ate-env-api: a negative time to live is INVALID_ARGUMENT, and
        # a positive one needs the environment store; both create nothing,
        # and both come before the control plane is asked about the id.
        ttl = request.time_to_live.ToTimedelta()
        if ttl < timedelta(0):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"time_to_live {ttl} is negative")
        if request.labels:
            await self._validate_labels("labels", request.labels, context)
        if request.source_snapshot:
            if request.HasField("template"):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, "source_snapshot and template are exclusive"
                )
            if request.rootfs_image:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "source_snapshot and rootfs_image are exclusive",
                )
            if not _DNS_1123_LABEL.fullmatch(request.source_snapshot):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"source_snapshot {request.source_snapshot!r} is not a DNS label",
                )
            if not _DNS_1123_LABEL.fullmatch(atespace):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, f"atespace {atespace!r} is not a DNS label"
                )
        if ttl > timedelta(0) and not self.environment_store:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION, "time_to_live needs the environment store"
            )
        if request.labels and not self.environment_store:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION, "labels needs the environment store"
            )
        egress_policy = None
        if request.HasField("egress_policy"):
            egress_policy = await self._checked_egress_policy(request.egress_policy, context)
        template = env_pb2.Template(name="default-template", atespace="ate-env")
        if request.source_snapshot:
            snap = await self._resolve_ready_snapshot(atespace, request.source_snapshot, context)
            template.CopyFrom(snap.template)
        elif request.HasField("template"):
            if request.template.name:
                template.name = request.template.name
            if request.template.atespace:
                template.atespace = request.template.atespace
        if request.rootfs_image:
            # Mirror ate-env-api: the template becomes the base of one derived
            # per image, named after the digest.
            if "@sha256:" not in request.rootfs_image:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "image is not pinned by digest")
            digest = request.rootfs_image.split("@sha256:", 1)[1]
            template.name = f"{template.name}-{digest[:12]}"
        if self.create_start_failure is not None:
            await _start_failure(context, self.create_start_failure)
        if self.create_fail_queue:
            queued = self.create_fail_queue.pop(0)
            if queued is not None:
                await context.abort(*queued)
        elif self.create_fail is not None:
            await context.abort(*self.create_fail)
        if key in self.environments:
            await context.abort(
                grpc.StatusCode.ALREADY_EXISTS,
                f'environment "{request.id}" already exists',
            )
        environment = self._new_environment(key, template, request.worker_selector)
        if request.source_snapshot:
            self.snapshot_borrowers.setdefault((atespace, request.source_snapshot), set()).add(
                request.id
            )
        if request.labels:
            environment.labels.update(request.labels)
        if egress_policy is not None:
            self.egress_policies[key] = egress_policy
        if ttl > timedelta(0):
            # The deadline counts from the create time.
            environment.expire_time.FromDatetime(environment.create_time.ToDatetime() + ttl)
        return env_pb2.CreateEnvironmentResponse(environment=environment)

    @staticmethod
    async def _checked_egress_policy(policy, context):
        # Mirror ate-env-api: a hostname that is not lowercase is
        # INVALID_ARGUMENT (the fake checks no other rule), and the stored
        # policy gets the port defaults.
        stored = env_pb2.EgressPolicy()
        stored.CopyFrom(policy)
        for rule in stored.rules:
            member = getattr(rule, rule.WhichOneof("protocol") or "http")
            if any(h != h.lower() for h in member.hostnames):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "hostnames must be lowercase")
            if rule.HasField("http") and not rule.http.HasField("ports"):
                rule.http.ports.numbers.append(80)
            if rule.HasField("https") and not rule.https.HasField("ports"):
                rule.https.ports.numbers.append(443)
        return stored

    async def SetEnvironmentEgressPolicy(self, request, context):
        # Mirror ate-env-api: a missing policy is INVALID_ARGUMENT and an
        # unknown environment NOT_FOUND.
        if not request.HasField("egress_policy"):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "egress_policy is required")
        stored = await self._checked_egress_policy(request.egress_policy, context)
        environment = await self._lookup(request, context)
        self.egress_waits.append(request.wait_for_enforcement)
        self.egress_deadlines.append(context.time_remaining())
        key = (environment.atespace, environment.id)
        old = self.egress_policies.get(key, env_pb2.EgressPolicy())
        self.egress_policies[key] = stored
        resp = env_pb2.SetEnvironmentEgressPolicyResponse(egress_policy=stored)
        if request.wait_for_enforcement:
            # As ate-env-api reports the wait, for exact names only: the
            # hostnames of the old policy without a wildcard that the new one
            # does not list (the server also drops those a new wildcard
            # matches), and a 7 second span.
            kept = {h for r in stored.rules for h in getattr(r, r.WhichOneof("protocol")).hostnames}
            removed = []
            for r in old.rules:
                for h in getattr(r, r.WhichOneof("protocol")).hostnames:
                    if not h.startswith("*") and h not in kept and h not in removed:
                        removed.append(h)
            remaining = context.time_remaining()
            if remaining is not None and remaining - 1 < self.egress_wait_delay:
                await asyncio.sleep(max(remaining - 1, 0))
                await context.abort(
                    grpc.StatusCode.DEADLINE_EXCEEDED,
                    f"policy written; still resolving: {', '.join(removed)}",
                )
            await asyncio.sleep(self.egress_wait_delay)
            resp.enforcement.probed_hostnames.extend(removed)
            resp.enforcement.waited.FromSeconds(7)
        return resp

    async def GetEnvironmentEgressPolicy(self, request, context):
        environment = await self._lookup(request, context)
        stored = self.egress_policies.get((environment.atespace, environment.id))
        if stored is None:
            stored = env_pb2.EgressPolicy()
        return env_pb2.GetEnvironmentEgressPolicyResponse(egress_policy=stored)

    async def CheckEnvironmentEgress(self, request, context):
        # Mirror ate-env-api: the hostnames are checked first, then the
        # environment is looked up, and an empty list calls no guest.
        hosts = list(request.hostnames)
        if len(hosts) > 256:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"{len(hosts)} hostnames, more than 256")
        for i, h in enumerate(hosts):
            if not _resolvable(h):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"hostnames[{i}]: {h!r} is not a DNS name")
        await self._lookup(request, context)
        self.egress_deadlines.append(context.time_remaining())
        if not hosts:
            return env_pb2.CheckEnvironmentEgressResponse()
        if self.egress_start_failure:
            await _start_failure(context, self.egress_start_failure)
        if self.egress_guest_old:
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "the guest predates NetworkService")
        self.egress_checks.append(hosts)
        resp = env_pb2.CheckEnvironmentEgressResponse()
        for h in hosts:
            r = resp.results.add(hostname=h)
            kind = self.egress_answers.get(h, "addresses")
            if kind == "addresses":
                r.addresses.ips.append("192.0.2.1")
            elif kind == "error":
                r.error = "timeout"
            else:
                getattr(r, kind).SetInParent()
        return resp

    async def SetEnvironmentTimeToLive(self, request, context):
        # Mirror ate-env-api: the new deadline counts from the call, zero
        # removes it, a negative value is INVALID_ARGUMENT, and the call
        # needs the environment store. The fake deletes nothing at a deadline.
        ttl = request.time_to_live.ToTimedelta()
        if ttl < timedelta(0):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"time_to_live {ttl} is negative")
        if not self.environment_store:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                "SetEnvironmentTimeToLive needs the environment store",
            )
        environment = await self._lookup(request, context)
        environment.ClearField("expire_time")
        if ttl > timedelta(0):
            environment.expire_time.FromDatetime(datetime.now(timezone.utc).replace(tzinfo=None) + ttl)
        return env_pb2.SetEnvironmentTimeToLiveResponse(environment=environment)

    def _new_environment(self, key, template, worker_selector) -> env_pb2.Environment:
        """Place and store an environment, as a create and a WarmImage probe do."""
        atespace, env_id = key
        environment = env_pb2.Environment(
            id=env_id,
            atespace=atespace,
            template=template,
            status=env_pb2.ENVIRONMENT_STATUS_RUNNING,
        )
        environment.create_time.GetCurrentTime()
        environment.worker_selector.update(worker_selector)
        domain = worker_selector.get("ate-env/domain", "")
        if nodes := self.domain_nodes.get(domain):
            n = self._domain_counter.get(domain, 0)
            # The first first_node_creates creates of a domain all land on its
            # first node, as a scheduler that favours a warm node does; the
            # rest go round-robin (always the first with warm_same_node).
            first = n < self.first_node_creates or self.warm_same_node
            environment.node = nodes[0 if first else n % len(nodes)]
            self._domain_counter[domain] = n + 1
        self.environments[key] = environment
        self._uid_seq += 1
        self.env_uids[key] = f"uid-{self._uid_seq}"
        self.guest_boot_ids[key] = f"{self._uid_seq:032x}"
        self.probe_guest.pop(key, None)
        return environment

    def crash(self, env_id: str, reason: str = "", *, atespace: str = "ate-env") -> None:
        """Move an existing environment to CRASHED with the given reason."""
        env = self.environments[(atespace, env_id)]
        env.status = env_pb2.ENVIRONMENT_STATUS_CRASHED
        env.crash_reason = reason

    async def GetEnvironment(self, request, context):
        await self._check_auth(context)
        environment = await self._lookup(request, context)
        return env_pb2.GetEnvironmentResponse(environment=environment)

    async def ProbeEnvironment(self, request, context):
        await self._check_auth(context)
        self.probe_calls += 1
        self.probe_deadlines.append(context.time_remaining())
        if self.probe_unimplemented:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, "ProbeEnvironment not implemented")
        if self.probe_delay_s > 0:
            await asyncio.sleep(self.probe_delay_s)
        if self.probe_fail is not None:
            code, msg = self.probe_fail
            await context.abort(code, msg)
        if not request.id:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "id is required")
        environment = await self._lookup(request, context)
        key = (environment.atespace, environment.id)
        uid = self.env_uids.get(key, "")
        crash_reason = (
            environment.crash_reason
            if environment.status == env_pb2.ENVIRONMENT_STATUS_CRASHED
            else ""
        )
        if key in self.probe_guest:
            guest = self.probe_guest[key]
        elif environment.status == env_pb2.ENVIRONMENT_STATUS_RUNNING:
            guest = env_pb2.GUEST_PROBE_REACHABLE
        else:
            guest = env_pb2.GUEST_PROBE_NOT_PROBED
        boot_id = (
            self.guest_boot_ids.get(key, "")
            if guest == env_pb2.GUEST_PROBE_REACHABLE
            else ""
        )
        return env_pb2.ProbeEnvironmentResponse(
            status=environment.status,
            crash_reason=crash_reason,
            guest=guest,
            uid=uid,
            guest_boot_id=boot_id,
        )

    @property
    def time_to_live(self) -> bool:
        return self.environment_store

    @time_to_live.setter
    def time_to_live(self, value: bool) -> None:
        self.environment_store = bool(value)

    @property
    def labels(self) -> bool:
        return self.environment_store

    @labels.setter
    def labels(self, value: bool) -> None:
        self.environment_store = bool(value)

    @staticmethod
    async def _validate_labels(field: str, labels, context) -> None:
        if len(labels) > 32:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"{field} has {len(labels)} labels; at most 32 are allowed",
            )
        for k in sorted(labels):
            if not k:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, f"{field} has an empty label key"
                )
            kb = k.encode("utf-8")
            if len(kb) > 63:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"{field} label {_truncate_for_error(k, 63)!r} key is {len(kb)} bytes; at most 63 bytes are allowed",
                )
            if any(b < 0x20 or b > 0x7E for b in kb):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"{field} label {k!r} key must be printable ASCII (0x20..0x7e)",
                )
            vb = labels[k].encode("utf-8")
            if len(vb) > 256:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"{field} label {k!r} value is {len(vb)} bytes; at most 256 bytes are allowed",
                )

    async def ListEnvironments(self, request, context):
        await self._check_auth(context)
        # Mirror ate-env-api: validate page_size, statuses, label_selector,
        # then store check; without label_selector, one page of the atespace
        # in id order with offset token; with label_selector, sorted ID match
        # and last taken ID token.
        self.list_page_sizes.append(request.page_size)
        self.list_selectors.append(dict(request.label_selector))
        self.list_timeouts.append(context.time_remaining())
        atespace = request.atespace or "ate-env"
        if atespace in self.list_permission_denied_detail:
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED,
                self.list_permission_denied_detail[atespace],
            )
        if atespace in self.list_permission_denied_atespaces:
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED,
                f"atespace {atespace!r} is not in -list-environments-atespaces",
            )
        if self.list_fail_code is not None:
            await context.abort(self.list_fail_code, f"injected ListEnvironments failure: {self.list_fail_code.name}")
        if request.page_size < 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"page_size {request.page_size} is negative")
        for s in request.statuses:
            if s not in env_pb2.EnvironmentStatus.values():
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"status {s} is not an EnvironmentStatus")
        if request.label_selector:
            await self._validate_labels("label_selector", request.label_selector, context)
            if not self.environment_store:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    'label_selector needs the environment store, and this server runs without it '
                    '(ate-env-api --environment-store=configmaps; GetServerInfo lists "labels" when it is on)',
                )
            if request.page_token and not _DNS_1123_LABEL.fullmatch(request.page_token):
                token_bytes = len(request.page_token.encode("utf-8"))
                if token_bytes > 63:
                    await context.abort(
                        grpc.StatusCode.INVALID_ARGUMENT,
                        f"page_token {_truncate_for_error(request.page_token, 63)!r} ({token_bytes} bytes) is not a valid environment id",
                    )
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"page_token {request.page_token!r} is not a valid environment id",
                )
        if self.list_override_envs is not None:
            return env_pb2.ListEnvironmentsResponse(environments=list(self.list_override_envs))
        if request.label_selector:
            ids = sorted(
                env_id
                for (space, env_id), env in self.environments.items()
                if space == atespace
                and all(
                    k in env.labels and env.labels[k] == v
                    for k, v in request.label_selector.items()
                )
            )
            if request.page_token:
                ids = [env_id for env_id in ids if env_id > request.page_token]
            limit = min(request.page_size or 100, 1000)
            taken = ids[:limit]
            page = [self.environments[(atespace, env_id)] for env_id in taken]
            next_token = taken[-1] if len(ids) > limit else ""
            return env_pb2.ListEnvironmentsResponse(
                environments=[e for e in page if not request.statuses or e.status in request.statuses],
                next_page_token=next_token,
            )
        ids = sorted(env_id for space, env_id in self.environments if space == atespace)
        start = 0
        if request.page_token:
            if not request.page_token.isdigit() or int(request.page_token) > len(ids):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid page_token")
            start = int(request.page_token)
        end = start + min(request.page_size or 100, 1000)
        page = [self.environments[(atespace, env_id)] for env_id in ids[start:end]]
        return env_pb2.ListEnvironmentsResponse(
            environments=[e for e in page if not request.statuses or e.status in request.statuses],
            next_page_token=str(end) if end < len(ids) else "",
        )

    async def SuspendEnvironment(self, request, context):
        environment = await self._lookup(request, context)
        self.last_suspend_request = request
        # Mirror ate-env-api: an unknown mode is INVALID_ARGUMENT; a suspended
        # or paused environment is left as it is, because Substrate's
        # SuspendActor returns at once on it; a local suspend of a running one
        # is PAUSED until its upload lands, a durable one SUSPENDED.
        if request.mode not in (
            env_pb2.SUSPEND_MODE_UNSPECIFIED,
            env_pb2.SUSPEND_MODE_DURABLE,
            env_pb2.SUSPEND_MODE_LOCAL,
        ):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, f"mode {request.mode} is not a SuspendMode"
            )
        if environment.status in (
            env_pb2.ENVIRONMENT_STATUS_SUSPENDED,
            env_pb2.ENVIRONMENT_STATUS_PAUSED,
        ):
            return env_pb2.SuspendEnvironmentResponse()
        if request.mode == env_pb2.SUSPEND_MODE_LOCAL:
            environment.status = env_pb2.ENVIRONMENT_STATUS_PAUSED
        else:
            environment.status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
            self._drop_snapshot_borrower(environment.atespace, environment.id)
        environment.crash_reason = ""
        return env_pb2.SuspendEnvironmentResponse()

    async def DeleteEnvironment(self, request, context):
        await self._check_auth(context)
        self.deleted_call_ids.append(request.id)
        self.delete_order.append(("env", request.id))
        self.delete_timeouts.append(context.time_remaining())
        self._active_deletes += 1
        if self._active_deletes > self.max_concurrent_deletes:
            self.max_concurrent_deletes = self._active_deletes
        try:
            if self.delete_delay_s > 0:
                await asyncio.sleep(self.delete_delay_s)
            await self._lookup(request, context)
            if request.id in self.delete_fail_codes:
                code, msg = self.delete_fail_codes[request.id]
                await context.abort(code, msg)
            if request.id in self.delete_fail:
                # As a CRASHED actor's delete fails today: the environment stays.
                await context.abort(grpc.StatusCode.INTERNAL, f"DeleteVolumes prerequisite not met for {request.id}")
            if request.id in self.delete_not_found:
                self.environments.pop((request.atespace or "ate-env", request.id), None)
                await context.abort(grpc.StatusCode.NOT_FOUND, f'environment "{request.id}" not found')
            del self.environments[(request.atespace or "ate-env", request.id)]
            self.egress_policies.pop((request.atespace or "ate-env", request.id), None)
            self.env_uids.pop((request.atespace or "ate-env", request.id), None)
            self.guest_boot_ids.pop((request.atespace or "ate-env", request.id), None)
            self.probe_guest.pop((request.atespace or "ate-env", request.id), None)
            self._drop_snapshot_borrower(request.atespace or "ate-env", request.id)
            return env_pb2.DeleteEnvironmentResponse()
        finally:
            self._active_deletes -= 1

    def _drop_snapshot_borrower(self, atespace: str, env_id: str) -> None:
        for (space, _), borrowers in self.snapshot_borrowers.items():
            if space == atespace:
                borrowers.discard(env_id)

    def _record_snapshot_deadline(self, context) -> None:
        rem = context.time_remaining()
        self.snapshot_deadlines.append(rem if rem is not None and rem < 1e9 else None)

    @staticmethod
    async def _parse_snapshot_ttl(field_name: str, duration, context) -> int:
        if abs(duration.nanos) >= 1_000_000_000:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, f"{field_name}: nanos out of range"
            )
        if (duration.seconds > 0 and duration.nanos < 0) or (
            duration.seconds < 0 and duration.nanos > 0
        ):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"{field_name}: seconds and nanos have different signs",
            )
        if duration.seconds < 0 or duration.nanos < 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"{field_name} is negative")
        max_ns = (1 << 63) - 1
        total_ns = duration.seconds * 1_000_000_000 + duration.nanos
        if total_ns > max_ns:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, f"{field_name} exceeds maximum duration"
            )
        return total_ns

    async def _validate_new_snapshot_id(
        self, field_name: str, atespace: str, snap_id: str, context
    ) -> None:
        if not snap_id:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"{field_name} is required")
        if not _DNS_1123_LABEL.fullmatch(snap_id):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"{field_name} {_truncate_for_error(snap_id)!r} is not a DNS label",
            )
        if snap_id.startswith("fork-"):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"{field_name} {snap_id!r} must not start with 'fork-'",
            )
        if not _DNS_1123_LABEL.fullmatch(atespace):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, f"atespace {atespace!r} is not a DNS label"
            )
        if snap_id in self.template_uids.get(atespace, ()):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"{field_name} {snap_id!r} matches an ActorTemplate UID",
            )

    async def _check_snapshot_absent(self, atespace: str, snap_id: str, context) -> None:
        key = (atespace, snap_id)
        if key in self.snapshots or key in self.published_snapshots or key in self.golden_snapshots:
            await context.abort(
                grpc.StatusCode.ALREADY_EXISTS,
                f'snapshot "{snap_id}" already exists in atespace "{atespace}"',
            )

    async def _resolve_ready_snapshot(
        self, atespace: str, snap_id: str, context
    ) -> env_pb2.Snapshot:
        key = (atespace, snap_id)
        if key in self.golden_snapshots or key in self.published_snapshots or key not in self.snapshots:
            await context.abort(
                grpc.StatusCode.NOT_FOUND,
                f'snapshot "{snap_id}" not found in atespace "{atespace}"',
            )
        snap = self.snapshots[key]
        if snap.status != env_pb2.SNAPSHOT_STATUS_READY:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION, f'snapshot "{snap_id}" is not ready'
            )
        if not snap.HasField("template"):
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                f'snapshot "{snap_id}" requires missing template UID "{snap.template_uid}"',
            )
        return snap

    def _store_snapshot(
        self,
        atespace: str,
        snap_id: str,
        source: env_pb2.Environment,
        origin: int,
        ttl_ns: int = 0,
    ) -> env_pb2.Snapshot:
        tmpl = env_pb2.Template(
            name=source.template.name or "default-template",
            atespace=source.template.atespace or atespace,
        )
        snap = env_pb2.Snapshot(
            id=snap_id,
            atespace=atespace,
            source_environment_id=source.id,
            template=tmpl,
            template_uid=f"uid-{tmpl.name}",
            status=env_pb2.SNAPSHOT_STATUS_READY,
            origin=origin,
        )
        snap.create_time.FromDatetime(datetime.now(timezone.utc))
        if ttl_ns > 0:
            snap.expire_time.FromNanoseconds(snap.create_time.ToNanoseconds() + ttl_ns)
        self.snapshots[(atespace, snap_id)] = snap
        self.snapshot_borrowers[(atespace, snap_id)] = set()
        return snap

    async def ForkEnvironment(self, request, context):
        # Mirror ate-env-api: validate source/snapshot, count and ids, suspend
        # the source locally (when forking from id), then create every copy or
        # none.
        await self._check_auth(context)
        self.last_fork_request = request
        if self.fork_fail is not None:
            await context.abort(*self.fork_fail)
        atespace = request.atespace or "ate-env"
        if not request.id and not request.source_snapshot:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "id or source_snapshot is required")
        if request.id and request.source_snapshot:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "id and source_snapshot are exclusive"
            )
        if request.source_snapshot and request.snapshot_id:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "source_snapshot and snapshot_id are exclusive"
            )
        has_snap_ttl = request.HasField("snapshot_time_to_live")
        if request.source_snapshot and has_snap_ttl:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "source_snapshot and snapshot_time_to_live are exclusive",
            )
        if not request.snapshot_id and has_snap_ttl:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "snapshot_time_to_live requires snapshot_id",
            )
        if request.source_snapshot:
            if not _DNS_1123_LABEL.fullmatch(request.source_snapshot):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"source_snapshot {request.source_snapshot!r} is not a DNS label",
                )
            if not _DNS_1123_LABEL.fullmatch(atespace):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, f"atespace {atespace!r} is not a DNS label"
                )
        if request.snapshot_id and not _DNS_1123_LABEL.fullmatch(request.id):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "id must be a DNS label")
        snap_ttl_ns = 0
        if has_snap_ttl:
            snap_ttl_ns = await self._parse_snapshot_ttl(
                "snapshot_time_to_live", request.snapshot_time_to_live, context
            )
        count = request.count or len(request.ids)
        if not 1 <= count <= 64:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"count {request.count} is outside 1 to 64")
        if request.ids and (request.id_prefix or len(request.ids) != count or len(set(request.ids)) != count):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "bad ids")
        if request.snapshot_id:
            await self._validate_new_snapshot_id(
                "snapshot_id", atespace, request.snapshot_id, context
            )
            if snap_ttl_ns > 0 and not self.environment_store:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    "snapshot_time_to_live needs the environment store",
                )
            await self._check_snapshot_absent(atespace, request.snapshot_id, context)
        base = request.id or request.source_snapshot
        if len(base) > 50:
            base = base[:50].rstrip("-")
        if request.ids:
            ids = list(request.ids)
        elif request.id_prefix:
            ids = [f"{request.id_prefix}-{i}" for i in range(count)]
        else:
            self._fork_id_seq += 1
            ids = [f"{base}-{self._fork_id_seq:06x}-{i}" for i in range(count)]
        if request.source_snapshot:
            snap = await self._resolve_ready_snapshot(atespace, request.source_snapshot, context)
            if any((atespace, i) in self.environments for i in ids):
                await context.abort(grpc.StatusCode.ALREADY_EXISTS, "a copy exists")
            template = snap.template
            selector = request.worker_selector
            source_tag = request.source_snapshot
        else:
            source = await self._lookup(request, context)
            if any((atespace, i) in self.environments for i in ids):
                await context.abort(grpc.StatusCode.ALREADY_EXISTS, "a copy exists")
            # The local suspend leaves the source PAUSED, and CreateTag uploads
            # its snapshot first, so it ends SUSPENDED.
            if source.status in (env_pb2.ENVIRONMENT_STATUS_RUNNING, env_pb2.ENVIRONMENT_STATUS_PAUSED):
                source.status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
                self._drop_snapshot_borrower(atespace, source.id)
            template = source.template
            selector = request.worker_selector or source.worker_selector
            if request.snapshot_id:
                source_tag = request.snapshot_id
                try:
                    self._store_snapshot(
                        atespace,
                        source_tag,
                        source,
                        env_pb2.SNAPSHOT_ORIGIN_USER,
                        ttl_ns=snap_ttl_ns,
                    )
                except ValueError:
                    await context.abort(
                        grpc.StatusCode.INVALID_ARGUMENT,
                        "snapshot_time_to_live: deadline is out of range",
                    )
            else:
                self._fork_tag_seq += 1
                source_tag = f"fork-{self._fork_tag_seq:016x}"
                self._store_snapshot(atespace, source_tag, source, env_pb2.SNAPSHOT_ORIGIN_FORK)
        copies = []
        borrowers = self.snapshot_borrowers.setdefault((atespace, source_tag), set())
        for i in ids:
            copy = self._new_environment((atespace, i), template, selector)
            copy.status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
            copies.append(copy)
            borrowers.add(i)
        return env_pb2.ForkEnvironmentResponse(environments=copies, source_tag=source_tag)

    async def CreateSnapshot(self, request, context):
        await self._check_auth(context)
        self._record_snapshot_deadline(context)
        self.last_create_snapshot_request = request
        if self.snapshot_fail is not None:
            await context.abort(*self.snapshot_fail)
        atespace = request.atespace or "ate-env"
        if not request.source_environment_id or not _DNS_1123_LABEL.fullmatch(
            request.source_environment_id
        ):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "source_environment_id must be a DNS label"
            )
        ttl_ns = 0
        if request.HasField("time_to_live"):
            ttl_ns = await self._parse_snapshot_ttl("time_to_live", request.time_to_live, context)
        await self._validate_labels("labels", request.labels, context)
        await self._validate_new_snapshot_id("id", atespace, request.id, context)
        if ttl_ns > 0 and not self.environment_store:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION, "time_to_live needs the environment store"
            )
        if request.labels and not self.environment_store:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION, "labels needs the environment store"
            )
        await self._check_snapshot_absent(atespace, request.id, context)
        source = self.environments.get((atespace, request.source_environment_id))
        if source is None:
            await context.abort(
                grpc.StatusCode.NOT_FOUND,
                f'environment "{request.source_environment_id}" not found',
            )
        if source.status in (env_pb2.ENVIRONMENT_STATUS_RUNNING, env_pb2.ENVIRONMENT_STATUS_PAUSED):
            source.status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
            self._drop_snapshot_borrower(atespace, source.id)
        try:
            snap = self._store_snapshot(
                atespace, request.id, source, env_pb2.SNAPSHOT_ORIGIN_USER, ttl_ns=ttl_ns
            )
        except ValueError:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "time_to_live: deadline is out of range"
            )
        if request.labels:
            snap.labels.update(request.labels)
        return env_pb2.CreateSnapshotResponse(snapshot=snap)

    async def GetSnapshot(self, request, context):
        await self._check_auth(context)
        self._record_snapshot_deadline(context)
        if self.snapshot_fail is not None:
            await context.abort(*self.snapshot_fail)
        atespace = request.atespace or "ate-env"
        if not request.id or not _DNS_1123_LABEL.fullmatch(request.id):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "id must be a DNS label")
        if not _DNS_1123_LABEL.fullmatch(atespace):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "atespace must be a DNS label")
        key = (atespace, request.id)
        if key in self.golden_snapshots or key in self.published_snapshots or key not in self.snapshots:
            await context.abort(grpc.StatusCode.NOT_FOUND, f'snapshot "{request.id}" not found')
        return env_pb2.GetSnapshotResponse(snapshot=self.snapshots[key])

    async def ListSnapshots(self, request, context):
        await self._check_auth(context)
        self._record_snapshot_deadline(context)
        self.snapshot_list_timeouts.append(context.time_remaining())
        self.last_list_snapshots_request = request
        if self.snapshot_list_delay_s > 0:
            await asyncio.sleep(self.snapshot_list_delay_s)
        if self.snapshot_list_fail is not None:
            await context.abort(*self.snapshot_list_fail)
        if self.snapshot_fail is not None:
            await context.abort(*self.snapshot_fail)
        atespace = request.atespace or "ate-env"
        if not _DNS_1123_LABEL.fullmatch(atespace):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "atespace must be a DNS label")
        self.snapshot_list_page_sizes.append(request.page_size)
        if self.snapshot_list_override_pages is not None:
            if self.snapshot_list_override_pages:
                return self.snapshot_list_override_pages.pop(0)
            return env_pb2.ListSnapshotsResponse()
        if request.page_size < 0:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, f"page_size {request.page_size} is negative"
            )
        await self._validate_labels("label_selector", request.label_selector, context)
        limit = min(request.page_size or 100, 1000)
        if request.label_selector:
            if not self.environment_store:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    "label_selector needs the environment store",
                )
            if request.page_token and not _DNS_1123_LABEL.fullmatch(request.page_token):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"page_token {_truncate_for_error(request.page_token)!r} is not a valid snapshot id",
                )
            matched = sorted(
                snap_id
                for (space, snap_id), snap in self.snapshots.items()
                if space == atespace
                and (request.include_internal or not snap_id.startswith("fork-"))
                and all(k in snap.labels and snap.labels[k] == v for k, v in request.label_selector.items())
            )
            if request.page_token:
                matched = [sid for sid in matched if sid > request.page_token]
            page_ids = matched[:limit]
            next_token = page_ids[-1] if len(matched) > limit else ""
            kept = [
                self.snapshots[(atespace, sid)]
                for sid in page_ids
                if (atespace, sid) not in self.golden_snapshots
                and (atespace, sid) not in self.published_snapshots
            ]
            return env_pb2.ListSnapshotsResponse(snapshots=kept, next_page_token=next_token)
        ids = sorted(snap_id for space, snap_id in self.snapshots if space == atespace)
        start = 0
        if request.page_token:
            if not request.page_token.isdigit() or int(request.page_token) > len(ids):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid page_token")
            start = int(request.page_token)
        end = start + limit
        kept = []
        for snap_id in ids[start:end]:
            key = (atespace, snap_id)
            if key in self.golden_snapshots or key in self.published_snapshots:
                continue
            if not request.include_internal and snap_id.startswith("fork-"):
                continue
            kept.append(self.snapshots[key])
        return env_pb2.ListSnapshotsResponse(
            snapshots=kept,
            next_page_token=str(end) if end < len(ids) else "",
        )

    async def DeleteSnapshot(self, request, context):
        await self._check_auth(context)
        self._record_snapshot_deadline(context)
        self.last_delete_snapshot_request = request
        self.snapshot_deleted_call_ids.append(request.id)
        self.snapshot_delete_forces.append(bool(request.force))
        self.snapshot_delete_timeouts.append(context.time_remaining())
        self.delete_order.append(("snapshot", request.id))
        self._active_snapshot_deletes += 1
        if self._active_snapshot_deletes > self.max_concurrent_snapshot_deletes:
            self.max_concurrent_snapshot_deletes = self._active_snapshot_deletes
        try:
            if self.snapshot_delete_delay_s > 0:
                await asyncio.sleep(self.snapshot_delete_delay_s)
            if self.snapshot_fail is not None:
                await context.abort(*self.snapshot_fail)
            if request.id in self.snapshot_delete_fail_codes:
                code, msg = self.snapshot_delete_fail_codes[request.id]
                await context.abort(code, msg)
            atespace = request.atespace or "ate-env"
            if not request.id or not _DNS_1123_LABEL.fullmatch(request.id):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "id must be a DNS label")
            if not _DNS_1123_LABEL.fullmatch(atespace):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "atespace must be a DNS label")
            key = (atespace, request.id)
            if key in self.golden_snapshots:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f'snapshot "{request.id}" is a Substrate golden tag and cannot be deleted',
                )
            if key in self.published_snapshots:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f'snapshot "{request.id}" has scope TAG_SCOPE_PUBLISHED',
                )
            if key not in self.snapshots:
                await context.abort(grpc.StatusCode.NOT_FOUND, f'snapshot "{request.id}" not found')
            if not request.force:
                borrowers = sorted(self.snapshot_borrowers.get(key, ()))
                if borrowers:
                    await context.abort(
                        grpc.StatusCode.FAILED_PRECONDITION,
                        f'snapshot "{request.id}" is still borrowed by {", ".join(borrowers)}',
                    )
            del self.snapshots[key]
            self.snapshot_borrowers.pop(key, None)
            return env_pb2.DeleteSnapshotResponse()
        finally:
            self._active_snapshot_deletes -= 1

    async def SetSnapshotTimeToLive(self, request, context):
        await self._check_auth(context)
        self._record_snapshot_deadline(context)
        self.last_set_snapshot_ttl_request = request
        if self.snapshot_fail is not None:
            await context.abort(*self.snapshot_fail)
        atespace = request.atespace or "ate-env"
        if not request.id or not _DNS_1123_LABEL.fullmatch(request.id):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "id must be a DNS label")
        if not _DNS_1123_LABEL.fullmatch(atespace):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "atespace must be a DNS label")
        ttl_ns = 0
        if request.HasField("time_to_live"):
            ttl_ns = await self._parse_snapshot_ttl("time_to_live", request.time_to_live, context)
        if not self.environment_store:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                "SetSnapshotTimeToLive needs the environment store",
            )
        key = (atespace, request.id)
        if key in self.golden_snapshots:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                f'snapshot "{request.id}" is a Substrate golden tag and cannot have its deadline changed',
            )
        if key in self.published_snapshots:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                f'snapshot "{request.id}" has scope TAG_SCOPE_PUBLISHED '
                "(only TAG_SCOPE_ATESPACE can have its deadline changed through ate-env-api)",
            )
        snap = self.snapshots.get(key)
        if snap is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, f'snapshot "{request.id}" not found')
        if snap.status == env_pb2.SNAPSHOT_STATUS_DELETING:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                f'snapshot "{request.id}" is deleting',
            )
        if ttl_ns > 0:
            expire = Timestamp()
            expire.FromDatetime(datetime.now(timezone.utc))
            try:
                expire.FromNanoseconds(expire.ToNanoseconds() + ttl_ns)
            except ValueError:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, "time_to_live: deadline is out of range"
                )
            snap.expire_time.CopyFrom(expire)
        else:
            snap.ClearField("expire_time")
        return env_pb2.SetSnapshotTimeToLiveResponse(snapshot=snap)

    def _image_status(self, request):
        template = env_pb2.Template(name="default-template", atespace="ate-env")
        if request.HasField("template"):
            if request.template.name:
                template.name = request.template.name
            if request.template.atespace:
                template.atespace = request.template.atespace
        atespace = request.atespace or template.atespace
        if not re.search(r"@sha256:[0-9a-f]{64}$", request.rootfs_image):
            return None, atespace, template
        digest = request.rootfs_image.split("@sha256:", 1)[1]
        derived = env_pb2.Template(name=f"{template.name}-{digest[:12]}", atespace=atespace)
        return (atespace, derived.name), atespace, derived

    async def GetImageStatus(self, request, context):
        self.status_calls += 1
        if self.status_hold:
            await asyncio.sleep(self.status_hold)
        return await self._get_image_status(request, context)

    async def _get_image_status(self, request, context):
        key, atespace, derived = self._image_status(request)
        if key is None:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "image is not pinned by digest")
        golden = self.image_templates.get(key)
        if golden is None:
            return env_pb2.ImageStatus(
                rootfs_image=request.rootfs_image, template=derived, template_exists=False,
                golden=env_pb2.GOLDEN_SNAPSHOT_STATE_NONE,
            )
        return env_pb2.ImageStatus(
            rootfs_image=request.rootfs_image, template=derived, template_exists=True,
            golden=golden.golden, golden_tag=golden.golden_tag, golden_error=golden.golden_error,
        )

    async def EnsureImageTemplate(self, request, context):
        key, _, _ = self._image_status(request)
        if key is None:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "image is not pinned by digest")
        # Mirror ate-env-api: a missing template is created and bakes; a
        # template whose bake failed is recreated and bakes again.
        existing = self.image_templates.get(key)
        if existing is None or existing.golden == env_pb2.GOLDEN_SNAPSHOT_STATE_FAILED:
            self.image_templates[key] = env_pb2.ImageStatus(golden=env_pb2.GOLDEN_SNAPSHOT_STATE_PENDING)
        return await self._get_image_status(request, context)

    async def ListPlacementDomains(self, request, context):
        # Mirror ate-env-api: one domain per value of the ate-env/domain label
        # with the nodes behind it; PermissionDenied without the global role.
        self.list_domains_calls += 1
        if self.list_domains_unimplemented:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, "ListPlacementDomains is unimplemented")
        if self.list_domains_fail is not None:
            await context.abort(*self.list_domains_fail)
        selector = None
        if request.HasField("template") or request.atespace:
            name = request.template.name or "default-template"
            atespace = request.atespace or request.template.atespace or "ate-env"
            if (atespace, name) not in self.template_selectors:
                await context.abort(grpc.StatusCode.NOT_FOUND, f"actor template {name!r} not found")
            selector = self.template_selectors[(atespace, name)]
        if self.deny_list_workers:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, "not allowed to list workers")
        if self.list_unavailable_first > 0:
            self.list_unavailable_first -= 1
            await context.abort(grpc.StatusCode.UNAVAILABLE, "api server restarting")
        resp = env_pb2.ListPlacementDomainsResponse()
        if self.custom_domains is not None:
            for cd in self.custom_domains:
                if selector is not None and (
                    not cd.selector
                    or any(cd.selector.get(k) != v for k, v in selector.items())
                ):
                    continue
                resp.domains.append(cd)
            return resp
        for name in sorted(self.domain_nodes):
            labels = {"ate-env/domain": name}
            if selector is not None and any(labels.get(k) != v for k, v in selector.items()):
                continue
            d = resp.domains.add(
                name=f"pool-{name}", worker_namespace="ate-system",
                nodes=len(set(self.domain_nodes[name])), workers=len(self.domain_nodes[name]),
                node_slots=self.node_slots.get(name, 0),
                node_cache_bytes=self.node_cache_bytes.get(name, 0),
            )
            d.selector["ate-env/domain"] = name
        return resp

    async def WarmImage(self, request, context):
        # Mirror ate-env-api: rounds of nodes x probes_per_node probes named
        # <run>-<round>-<slot>, placed as creates are (round-robin on the
        # domain's nodes, the first node with warm_same_node), held for
        # warm_hold, then deleted (delete_fail lists one undeleted); a probe
        # event each, then the coverage. A name that exists already fails the
        # probe and is left alone. A cancelled call deletes what it created.
        self.warm_calls += 1
        self.call_log.append("warm")
        if self.warm_fail is not None:
            await context.abort(*self.warm_fail)
        if self.warm_unavailable_first > 0:
            self.warm_unavailable_first -= 1
            await context.abort(grpc.StatusCode.UNAVAILABLE, "api server restarting")
        if not re.search(r"@sha256:[0-9a-f]{64}$", request.rootfs_image):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "image is not pinned by digest")
        # What ate-env-api refuses before it creates a probe (parseWarmOptions
        # and the checks after it in internal/apiservice/placement.go), in the
        # server's order: 0 means the default. warm_max_probes_per_node is the
        # server's -warm-max-probes-per-node.
        if request.nodes < 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "nodes must be >= 0")
        if not 0 <= request.probes_per_node <= 8:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "probes_per_node must be between 1 and 8")
        if request.probes_per_node > self.warm_max_probes_per_node:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"probes_per_node {request.probes_per_node} exceeds the {self.warm_max_probes_per_node} "
                "probes per node this server runs on one worker selector at once "
                "(ate-env-api -warm-max-probes-per-node)",
            )
        if not 0 <= request.max_rounds <= 10:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "max_rounds must be between 1 and 10")
        if request.HasField("probe_timeout") and request.probe_timeout.ToNanoseconds() <= 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "probe_timeout must be positive")
        if request.run_id and (len(request.run_id) > 20 or not _WARM_RUN_ID.match(request.run_id)):
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"run_id must match {_WARM_RUN_ID.pattern} and be at most 20 characters",
            )
        domain = request.worker_selector.get("ate-env/domain", "")
        pool = self.domain_nodes.get(domain)
        wanted = request.nodes
        # The server counts the distinct nodes behind the selector and refuses
        # a request for more. With no pool for the selector here, or without
        # the permission to list workers, the request's nodes are trusted.
        listed = 0 if self.deny_list_workers else len(set(pool or ()))
        if listed and wanted > listed:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"nodes {wanted} exceeds the {listed} nodes the selector's workers run on",
            )
        width = (wanted or listed) * (request.probes_per_node or min(2, self.warm_max_probes_per_node))
        if width > 256:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"{wanted or listed} nodes x {width // (wanted or listed)} probes per node exceed "
                "the 256 probes a round may start",
            )
        if wanted == 0:
            if self.deny_list_workers:
                await context.abort(
                    grpc.StatusCode.PERMISSION_DENIED,
                    "nodes is 0 and ate-env-api may not list workers: pass nodes",
                )
            if not pool:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f"no active worker matches the selector {dict(request.worker_selector)}",
                )
            wanted = len(set(pool))
        per_node = request.probes_per_node or min(2, self.warm_max_probes_per_node)
        rounds = request.max_rounds or 3
        run_id = request.run_id or "warm"
        atespace = request.atespace or "ate-env"
        template = env_pb2.Template(name="default-template", atespace="ate-env")
        if request.HasField("template"):
            if request.template.name:
                template.name = request.template.name
            if request.template.atespace:
                template.atespace = request.template.atespace
        digest = request.rootfs_image.split("@sha256:", 1)[1]
        template.name = f"{template.name}-{digest[:12]}"
        self.warm_requests.append(request)
        covered: set[str] = set()
        probes = failed = 0
        error = ""
        rnd = 0
        undeleted = list(self.warm_undeleted)
        created: list[str] = []
        try:
            while rnd < rounds and len(covered) < wanted:
                if self.warm_hold and request.rootfs_image in self.warm_hold_before_images:
                    await asyncio.sleep(self.warm_hold)
                rnd += 1
                created = []
                started = round_failed = 0
                # As ate-env-api: the round's probes are all created before
                # any event goes out, so two concurrent calls on one pool do
                # not take turns at the node counter probe by probe.
                events: list[env_pb2.WarmImageEvent] = []
                for k in range(wanted * per_node):
                    probe_id = f"{run_id}-{rnd}-{k}"
                    key = (atespace, probe_id)
                    probes += 1
                    started += 1
                    probe = env_pb2.WarmProbe(id=probe_id, round=rnd)
                    probe.duration.FromMilliseconds(5)
                    if key in self.environments:
                        probe.error = f'environment "{probe_id}" already exists'
                    else:
                        environment = self._new_environment(key, template, request.worker_selector)
                        created.append(probe_id)
                        probe.node = environment.node
                        if not probe.node:
                            probe.error = "running but the control plane reports no node"
                    if probe.error:
                        failed += 1
                        round_failed += 1
                        error = probe.error
                    else:
                        covered.add(probe.node)
                    events.append(env_pb2.WarmImageEvent(probe=probe))
                for ev in events:
                    yield ev
                if self.warm_cut_after_create > 0:
                    self.warm_cut_after_create -= 1
                    created = []  # the probes stay
                    await context.abort(grpc.StatusCode.UNAVAILABLE, "api server restarted; its probes stay")
                if self.warm_hold and (
                    not self.warm_hold_images or request.rootfs_image in self.warm_hold_images
                ):
                    await asyncio.sleep(self.warm_hold)
                for probe_id in created:
                    if probe_id in self.delete_fail:
                        undeleted.append(probe_id)
                    else:
                        # A delete that answers NotFound is gone all the same.
                        self.environments.pop((atespace, probe_id), None)
                created = []
                if started and round_failed == started:
                    break
        finally:
            # A cancelled call: the server deletes the round's probes.
            for probe_id in created:
                if probe_id not in self.delete_fail:
                    self.environments.pop((atespace, probe_id), None)
        coverage = env_pb2.WarmImageCoverage(
            nodes=sorted(covered), wanted=wanted, probes=probes, failed=failed, rounds=rnd,
            complete=len(covered) >= wanted, error=error, undeleted_probes=undeleted,
        )
        if self.warm_waited:
            coverage.waited.FromTimedelta(timedelta(seconds=self.warm_waited))
        yield env_pb2.WarmImageEvent(coverage=coverage)

    async def CheckImagePull(self, request, context):
        await self._check_auth(context)
        self.pull_requests.append(request)
        rem = context.time_remaining()
        self.pull_deadlines.append(rem if rem is not None and rem < 1e9 else None)
        self._active_pulls += 1
        if self._active_pulls > self.max_concurrent_pulls:
            self.max_concurrent_pulls = self._active_pulls
        try:
            if self.pull_delay_s > 0:
                await asyncio.sleep(self.pull_delay_s)
            if self.pull_unimplemented:
                await context.abort(grpc.StatusCode.UNIMPLEMENTED, "CheckImagePull is unimplemented")
            if request.rootfs_image in self.pull_fail_by_image:
                await context.abort(*self.pull_fail_by_image[request.rootfs_image])
            if self.pull_fail is not None:
                await context.abort(*self.pull_fail)
            if request.rootfs_image in self.pull_responses:
                return self.pull_responses[request.rootfs_image]
            resp = env_pb2.CheckImagePullResponse(
                status=env_pb2.PULL_CHECK_STATUS_OK,
                node="node-1",
            )
            resp.duration.FromTimedelta(timedelta(milliseconds=50))
            return resp
        finally:
            self._active_pulls -= 1

    async def MintPortCapability(self, request, context):
        # Mirror ate-env-api's time_to_live rule (CA-62): unset or zero is one
        # hour, else whole seconds from 60 to 604500. The capability is a
        # placeholder in the v2 shape.
        await self._check_auth(context)
        self.mint_requests.append(request)
        ttl = request.time_to_live
        seconds = 3600
        if ttl.seconds or ttl.nanos:
            if ttl.nanos or not 60 <= ttl.seconds <= 604500:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "time_to_live must be whole seconds from 60 to 604500",
                )
            seconds = ttl.seconds
        expiry = int(datetime.now(timezone.utc).timestamp()) + seconds
        resp = env_pb2.MintPortCapabilityResponse(
            capability=f"v2.{expiry}.k1.dG9rZW46c3RhdGlj.{request.port:064x}"
        )
        resp.expire_time.FromSeconds(expiry)
        return resp

    async def GetServerInfo(self, request, context):
        await self._check_auth(context)
        self.server_info_calls += 1
        self.server_info_timeouts.append(context.time_remaining())
        if self.server_info_delay_s > 0:
            await asyncio.sleep(self.server_info_delay_s)
        if self.server_info_unimplemented:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, "GetServerInfo is unimplemented")
        return env_pb2.GetServerInfoResponse(
            server="sandboxenv-rl",
            version="v0.0.0-fake",
            substrate_version="unknown",
            features=["rootfs_image", "pty", "suspend_mode", "image_status", "placement_domains", "warm_image", "egress_policy"]
            + (["time_to_live", "labels", "snapshot_policy"] if self.environment_store else []),
        )

    async def _lookup(self, request, context):
        key = (request.atespace or "ate-env", request.id)
        environment = self.environments.get(key)
        if environment is None:
            await context.abort(
                grpc.StatusCode.NOT_FOUND, f'environment "{request.id}" not found'
            )
        return environment


@dataclass
class FakeProc:
    """Scripted behavior for one process started against the fake.

    chunks are (field, data) pairs where field is "stdout" or "stderr";
    they are replayed by StreamProcessOutput. exit_code/signal describe the
    final state. running_polls is the number of GetProcess calls that still
    report RUNNING before the process is considered exited; a follow stream
    exits it immediately once the chunks are replayed. echo_stdin appends
    written input as stdout, like cat.
    """

    chunks: list[tuple[str, bytes]] = field(default_factory=list)
    exit_code: int = 0
    signal: int = 0
    running_polls: int = 0
    echo_stdin: bool = False
    hang_follow: bool = False  # a follow stream never ends (process never exits)
    timed_out: bool | None = None  # None leaves Process.timed_out unset (an old guest)
    # request capture, filled by StartProcess / WriteProcessInput / SignalProcess:
    command: list[str] = field(default_factory=list)
    cwd: str = ""
    env: dict[str, str] = field(default_factory=dict)
    stdin: bool = False
    wait_for_output_eof: bool = False
    timeout_seconds: float | None = None
    stdin_data: bytearray = field(default_factory=bytearray)
    stdin_closed: bool = False
    signals: list[int] = field(default_factory=list)
    exited: bool = False


async def _start_failure(context, failure):
    """Answer like ate-env-api for an environment that cannot start: the
    ate-env-start-failure trailer, then the status. failure is
    (grpc.StatusCode, message, reason)."""
    code, message, reason = failure
    context.set_trailing_metadata((("ate-env-start-failure", reason),))
    await context.abort(code, message)


class FakeProcessService(guest_pb2_grpc.ProcessServiceServicer):
    def __init__(self):
        # (code, message, reason): fail every call as an environment that
        # cannot start (see _start_failure).
        self.start_failure: tuple[grpc.StatusCode, str, str] | None = None
        self.next_procs: list[FakeProc] = []  # scripts for upcoming StartProcess calls
        self.procs: dict[str, FakeProc] = {}
        self.last_env: tuple[str, str] | None = None
        self._counter = 0
        # output_script, when set, answers each StreamProcessOutput with its
        # next attempt instead of the process's chunks: the attempts of
        # proto/testdata/client-parity/output_resume.json, as the Go fake's
        # script (clients/go/run_test.go). An attempt is {"messages": [...],
        # "end": {...}, "repeat": n}; a message is {"stdout": s},
        # {"stderr": s} or {"exit_code": c, "timed_out": b}. The end is a
        # "code" (an int, with "message" and an optional start-failure
        # "trailer"), "eof", or held open until the client ends the call:
        # "cancel" and "close" call on_hold(end) so the test cancels the
        # caller or closes the client, and "hold" waits. With "header" set,
        # it first sends the response headers, once the asyncio.Event
        # "header_gate" (if given) is set. "delay" waits that long before a
        # status, with no headers. A call past the script's end fails
        # FAILED_PRECONDITION.
        self.output_script: list[dict] | None = None
        self.on_hold: Callable[[dict], None] | None = None
        # output_breaks fails that many StreamProcessOutput calls with
        # UNAVAILABLE before they reach the process.
        self.output_breaks = 0
        self.output_reqs: list[guest_pb2.StreamProcessOutputRequest] = []
        self.output_times: list[float] = []  # loop time of each StreamProcessOutput
        self.holds: list[dict] = []  # one per held attempt: header_sent, ended, ended_before_header
        self.start_calls = 0

    def _to_pb(self, process_id: str, proc: FakeProc, *, exited: bool) -> guest_pb2.Process:
        pb = guest_pb2.Process(
            process_id=process_id,
            command=proc.command,
            pid=1000 + int(process_id.rsplit("-", 1)[1]),
            state=guest_pb2.PROCESS_STATE_EXITED if exited else guest_pb2.PROCESS_STATE_RUNNING,
        )
        pb.started_at.GetCurrentTime()
        if exited:
            pb.finished_at.GetCurrentTime()
            pb.exit_code = 128 + proc.signal if proc.signal else proc.exit_code
            if proc.timed_out is not None:
                pb.timed_out = proc.timed_out
        return pb

    async def StartProcess(self, request, context):
        self.start_calls += 1
        self.last_env = await _require_env(context)
        if self.start_failure:
            await _start_failure(context, self.start_failure)
        if not request.command:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "command cannot be empty")
        proc = self.next_procs.pop(0) if self.next_procs else FakeProc()
        proc.command = list(request.command)
        proc.cwd = request.cwd
        proc.env = dict(request.env)
        proc.stdin = request.stdin
        proc.wait_for_output_eof = request.wait_for_output_eof
        if request.HasField("timeout"):
            proc.timeout_seconds = request.timeout.ToTimedelta().total_seconds()
        self._counter += 1
        process_id = f"proc-{self._counter}"
        self.procs[process_id] = proc
        return self._to_pb(process_id, proc, exited=False)

    async def GetProcess(self, request, context):
        self.last_env = await _require_env(context)
        proc = await self._lookup(request.process_id, context)
        if not proc.exited and proc.running_polls > 0:
            proc.running_polls -= 1
            return self._to_pb(request.process_id, proc, exited=False)
        proc.exited = True
        return self._to_pb(request.process_id, proc, exited=True)

    async def StreamProcessOutput(self, request, context):
        self.last_env = await _require_env(context)
        self.output_reqs.append(request)
        self.output_times.append(asyncio.get_running_loop().time())
        if self.output_script is not None:
            async for msg in self._play_script(request, context):
                yield msg
            return
        if self.output_breaks > 0:
            self.output_breaks -= 1
            await context.abort(grpc.StatusCode.UNAVAILABLE, "injected break")
        proc = await self._lookup(request.process_id, context)
        stdout_skip = request.stdout_offset
        stderr_skip = request.stderr_offset
        for source, data in proc.chunks:
            if source == "stdout":
                data, stdout_skip = data[stdout_skip:], max(0, stdout_skip - len(data))
                if data:
                    yield guest_pb2.ProcessOutput(stdout=data)
            else:
                data, stderr_skip = data[stderr_skip:], max(0, stderr_skip - len(data))
                if data:
                    yield guest_pb2.ProcessOutput(stderr=data)
        if request.follow and proc.hang_follow:
            await asyncio.Event().wait()
        if request.follow:
            # Simulate a live process: yield to the loop between chunks and exit.
            for _ in range(proc.running_polls):
                await asyncio.sleep(0)
            proc.running_polls = 0
            proc.exited = True
        if proc.exited or proc.running_polls == 0:
            proc.exited = True
            yield guest_pb2.ProcessOutput(exit=self._to_pb(request.process_id, proc, exited=True))

    async def _play_script(self, request, context):
        if not self.output_script:
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "fake: output script exhausted")
        attempt = self.output_script[0]
        if attempt.get("repeat", 1) > 1:
            self.output_script[0] = {**attempt, "repeat": attempt["repeat"] - 1}
        else:
            self.output_script.pop(0)
        loop = asyncio.get_running_loop()
        # The first message carries the response headers.
        header_sent = loop.time() if attempt.get("messages") else None
        for m in attempt.get("messages", []):
            if "stdout" in m:
                yield guest_pb2.ProcessOutput(stdout=m["stdout"].encode())
            elif "stderr" in m:
                yield guest_pb2.ProcessOutput(stderr=m["stderr"].encode())
            else:
                exit_pb = guest_pb2.Process(
                    process_id=request.process_id,
                    state=guest_pb2.PROCESS_STATE_EXITED,
                    exit_code=m["exit_code"],
                )
                if "timed_out" in m:
                    exit_pb.timed_out = m["timed_out"]
                yield guest_pb2.ProcessOutput(exit=exit_pb)
        end = attempt.get("end", {})
        if end.get("cancel") or end.get("close") or end.get("hold"):
            hold = {"header_sent": header_sent, "ended": None, "ended_before_header": False}
            try:
                if end.get("header") and header_sent is None:
                    hold["ended_before_header"] = True
                    if end.get("header_gate") is not None:
                        await end["header_gate"].wait()
                    await context.send_initial_metadata(())
                    hold["header_sent"] = loop.time()
                    hold["ended_before_header"] = False
                if self.on_hold is not None and (end.get("cancel") or end.get("close")):
                    self.on_hold(end)
                await asyncio.Event().wait()
            finally:
                hold["ended"] = loop.time()
                self.holds.append(hold)
        if end.get("delay"):
            await asyncio.sleep(end["delay"])
        if end.get("code"):
            if end.get("trailer"):
                context.set_trailing_metadata((("ate-env-start-failure", end["trailer"]),))
            await context.abort(_STATUS_CODES[end["code"]], end.get("message", ""))

    def output_offsets(self) -> list[list[int]]:
        """The (stdout, stderr) offsets of each StreamProcessOutput so far."""
        return [[r.stdout_offset, r.stderr_offset] for r in self.output_reqs]

    async def WriteProcessInput(self, request_iterator, context):
        self.last_env = await _require_env(context)
        proc = None
        process_id = ""
        written = 0
        async for request in request_iterator:
            if proc is None:
                process_id = request.process_id
                if not process_id:
                    await context.abort(
                        grpc.StatusCode.INVALID_ARGUMENT,
                        "process_id is required on the first message",
                    )
                proc = await self._lookup(process_id, context)
                if not proc.stdin:
                    await context.abort(
                        grpc.StatusCode.FAILED_PRECONDITION,
                        f'process "{process_id}" was started without stdin',
                    )
            if proc.exited:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION, f'process "{process_id}" has exited'
                )
            if request.data and proc.stdin_closed:
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f'stdin of process "{process_id}" is closed',
                )
            proc.stdin_data.extend(request.data)
            written += len(request.data)
            if request.data and proc.echo_stdin:
                proc.chunks.append(("stdout", bytes(request.data)))
            if request.close:
                proc.stdin_closed = True
        if proc is None:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "process_id is required on the first message"
            )
        return guest_pb2.WriteProcessInputResponse(bytes_written=written)

    async def SignalProcess(self, request, context):
        self.last_env = await _require_env(context)
        proc = await self._lookup(request.process_id, context)
        if request.signal == guest_pb2.SIGNAL_UNSPECIFIED:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "unsupported signal")
        if proc.exited:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                f'process "{request.process_id}" has exited',
            )
        proc.signals.append(request.signal)
        if request.signal in (guest_pb2.SIGNAL_KILL, guest_pb2.SIGNAL_TERM):
            proc.signal = request.signal
            proc.running_polls = 0
        return self._to_pb(request.process_id, proc, exited=False)

    async def _lookup(self, process_id, context):
        proc = self.procs.get(process_id)
        if proc is None:
            await context.abort(
                grpc.StatusCode.NOT_FOUND, f'process "{process_id}" not found'
            )
        return proc


class FakeFileSystemService(guest_pb2_grpc.FileSystemServiceServicer):
    def __init__(self):
        self.start_failure: tuple[grpc.StatusCode, str, str] | None = None
        self.files: dict[str, bytes] = {}
        self.modes: dict[str, int] = {}
        self.last_env: tuple[str, str] | None = None
        self.last_write_chunk_sizes: list[int] = []

    async def _validate_path(self, path, context):
        # Mirrors guest/filesystem resolveAndValidatePath's sandbox check.
        if path.startswith(".."):
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED,
                f'access denied: path "{path}" is outside sandbox root directory "/workspace"',
            )

    async def ReadFile(self, request, context):
        self.last_env = await _require_env(context)
        if self.start_failure:
            await _start_failure(context, self.start_failure)
        await self._validate_path(request.path, context)
        data = self.files.get(request.path)
        if data is None:
            await context.abort(
                grpc.StatusCode.NOT_FOUND,
                f"open {request.path}: no such file or directory",
            )
        for i in range(0, len(data), CHUNK_SIZE):
            yield guest_pb2.ReadFileResponse(chunk=data[i : i + CHUNK_SIZE])

    async def WriteFile(self, request_iterator, context):
        self.last_env = await _require_env(context)
        path = None
        mode = 0
        buf = bytearray()
        chunk_sizes = []
        async for request in request_iterator:
            if path is None:
                # ate-env-api wakes the environment once the first message
                # arrives, so a start failure answers after it.
                if self.start_failure:
                    await _start_failure(context, self.start_failure)
                if not request.path:
                    await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "path is required")
                await self._validate_path(request.path, context)
                path = request.path
                mode = request.mode
                if request.seek_offset < 0:
                    await context.abort(
                        grpc.StatusCode.INVALID_ARGUMENT, "seek_offset cannot be negative"
                    )
                if request.seek_offset > 0:
                    # Keep existing content, zero-fill up to the offset.
                    buf = bytearray(self.files.get(path, b""))
                    buf.extend(b"\0" * max(0, request.seek_offset - len(buf)))
                    pos = request.seek_offset
                else:
                    pos = 0
            buf[pos : pos + len(request.chunk)] = request.chunk
            pos += len(request.chunk)
            chunk_sizes.append(len(request.chunk))
        self.last_write_chunk_sizes = chunk_sizes
        if path is None:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "path is required")
        self.files[path] = bytes(buf)
        self.modes.setdefault(path, mode)
        return guest_pb2.WriteFileResponse(bytes_written=sum(chunk_sizes))
