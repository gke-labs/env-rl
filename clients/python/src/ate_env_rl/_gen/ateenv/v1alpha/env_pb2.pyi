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

import datetime

from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf import empty_pb2 as _empty_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class EnvironmentStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ENVIRONMENT_STATUS_UNSPECIFIED: _ClassVar[EnvironmentStatus]
    ENVIRONMENT_STATUS_RESUMING: _ClassVar[EnvironmentStatus]
    ENVIRONMENT_STATUS_RUNNING: _ClassVar[EnvironmentStatus]
    ENVIRONMENT_STATUS_SUSPENDING: _ClassVar[EnvironmentStatus]
    ENVIRONMENT_STATUS_SUSPENDED: _ClassVar[EnvironmentStatus]
    ENVIRONMENT_STATUS_PAUSING: _ClassVar[EnvironmentStatus]
    ENVIRONMENT_STATUS_PAUSED: _ClassVar[EnvironmentStatus]
    ENVIRONMENT_STATUS_CRASHED: _ClassVar[EnvironmentStatus]
    ENVIRONMENT_STATUS_DELETING: _ClassVar[EnvironmentStatus]

class SuspendMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SUSPEND_MODE_UNSPECIFIED: _ClassVar[SuspendMode]
    SUSPEND_MODE_DURABLE: _ClassVar[SuspendMode]
    SUSPEND_MODE_LOCAL: _ClassVar[SuspendMode]

class GuestProbe(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    GUEST_PROBE_UNSPECIFIED: _ClassVar[GuestProbe]
    GUEST_PROBE_NOT_PROBED: _ClassVar[GuestProbe]
    GUEST_PROBE_REACHABLE: _ClassVar[GuestProbe]
    GUEST_PROBE_UNREACHABLE: _ClassVar[GuestProbe]

class SnapshotStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SNAPSHOT_STATUS_UNSPECIFIED: _ClassVar[SnapshotStatus]
    SNAPSHOT_STATUS_PENDING: _ClassVar[SnapshotStatus]
    SNAPSHOT_STATUS_READY: _ClassVar[SnapshotStatus]
    SNAPSHOT_STATUS_DELETING: _ClassVar[SnapshotStatus]

class SnapshotOrigin(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SNAPSHOT_ORIGIN_UNSPECIFIED: _ClassVar[SnapshotOrigin]
    SNAPSHOT_ORIGIN_USER: _ClassVar[SnapshotOrigin]
    SNAPSHOT_ORIGIN_FORK: _ClassVar[SnapshotOrigin]

class GoldenSnapshotState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    GOLDEN_SNAPSHOT_STATE_UNSPECIFIED: _ClassVar[GoldenSnapshotState]
    GOLDEN_SNAPSHOT_STATE_NONE: _ClassVar[GoldenSnapshotState]
    GOLDEN_SNAPSHOT_STATE_PENDING: _ClassVar[GoldenSnapshotState]
    GOLDEN_SNAPSHOT_STATE_READY: _ClassVar[GoldenSnapshotState]
    GOLDEN_SNAPSHOT_STATE_FAILED: _ClassVar[GoldenSnapshotState]

class PullCheckStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PULL_CHECK_STATUS_UNSPECIFIED: _ClassVar[PullCheckStatus]
    PULL_CHECK_STATUS_OK: _ClassVar[PullCheckStatus]
    PULL_CHECK_STATUS_DENIED: _ClassVar[PullCheckStatus]
    PULL_CHECK_STATUS_NOT_FOUND: _ClassVar[PullCheckStatus]
    PULL_CHECK_STATUS_ERROR: _ClassVar[PullCheckStatus]
ENVIRONMENT_STATUS_UNSPECIFIED: EnvironmentStatus
ENVIRONMENT_STATUS_RESUMING: EnvironmentStatus
ENVIRONMENT_STATUS_RUNNING: EnvironmentStatus
ENVIRONMENT_STATUS_SUSPENDING: EnvironmentStatus
ENVIRONMENT_STATUS_SUSPENDED: EnvironmentStatus
ENVIRONMENT_STATUS_PAUSING: EnvironmentStatus
ENVIRONMENT_STATUS_PAUSED: EnvironmentStatus
ENVIRONMENT_STATUS_CRASHED: EnvironmentStatus
ENVIRONMENT_STATUS_DELETING: EnvironmentStatus
SUSPEND_MODE_UNSPECIFIED: SuspendMode
SUSPEND_MODE_DURABLE: SuspendMode
SUSPEND_MODE_LOCAL: SuspendMode
GUEST_PROBE_UNSPECIFIED: GuestProbe
GUEST_PROBE_NOT_PROBED: GuestProbe
GUEST_PROBE_REACHABLE: GuestProbe
GUEST_PROBE_UNREACHABLE: GuestProbe
SNAPSHOT_STATUS_UNSPECIFIED: SnapshotStatus
SNAPSHOT_STATUS_PENDING: SnapshotStatus
SNAPSHOT_STATUS_READY: SnapshotStatus
SNAPSHOT_STATUS_DELETING: SnapshotStatus
SNAPSHOT_ORIGIN_UNSPECIFIED: SnapshotOrigin
SNAPSHOT_ORIGIN_USER: SnapshotOrigin
SNAPSHOT_ORIGIN_FORK: SnapshotOrigin
GOLDEN_SNAPSHOT_STATE_UNSPECIFIED: GoldenSnapshotState
GOLDEN_SNAPSHOT_STATE_NONE: GoldenSnapshotState
GOLDEN_SNAPSHOT_STATE_PENDING: GoldenSnapshotState
GOLDEN_SNAPSHOT_STATE_READY: GoldenSnapshotState
GOLDEN_SNAPSHOT_STATE_FAILED: GoldenSnapshotState
PULL_CHECK_STATUS_UNSPECIFIED: PullCheckStatus
PULL_CHECK_STATUS_OK: PullCheckStatus
PULL_CHECK_STATUS_DENIED: PullCheckStatus
PULL_CHECK_STATUS_NOT_FOUND: PullCheckStatus
PULL_CHECK_STATUS_ERROR: PullCheckStatus

class Template(_message.Message):
    __slots__ = ("name", "atespace")
    NAME_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    name: str
    atespace: str
    def __init__(self, name: _Optional[str] = ..., atespace: _Optional[str] = ...) -> None: ...

class Environment(_message.Message):
    __slots__ = ("id", "atespace", "template", "status", "node", "worker_selector", "create_time", "expire_time", "labels", "crash_reason")
    class WorkerSelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    WORKER_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    CREATE_TIME_FIELD_NUMBER: _ClassVar[int]
    EXPIRE_TIME_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    CRASH_REASON_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    template: Template
    status: EnvironmentStatus
    node: str
    worker_selector: _containers.ScalarMap[str, str]
    create_time: _timestamp_pb2.Timestamp
    expire_time: _timestamp_pb2.Timestamp
    labels: _containers.ScalarMap[str, str]
    crash_reason: str
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., template: _Optional[_Union[Template, _Mapping]] = ..., status: _Optional[_Union[EnvironmentStatus, str]] = ..., node: _Optional[str] = ..., worker_selector: _Optional[_Mapping[str, str]] = ..., create_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., expire_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., labels: _Optional[_Mapping[str, str]] = ..., crash_reason: _Optional[str] = ...) -> None: ...

class Snapshot(_message.Message):
    __slots__ = ("id", "atespace", "source_environment_id", "template", "template_uid", "status", "origin", "create_time", "expire_time", "labels")
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    SOURCE_ENVIRONMENT_ID_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_UID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    ORIGIN_FIELD_NUMBER: _ClassVar[int]
    CREATE_TIME_FIELD_NUMBER: _ClassVar[int]
    EXPIRE_TIME_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    source_environment_id: str
    template: Template
    template_uid: str
    status: SnapshotStatus
    origin: SnapshotOrigin
    create_time: _timestamp_pb2.Timestamp
    expire_time: _timestamp_pb2.Timestamp
    labels: _containers.ScalarMap[str, str]
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., source_environment_id: _Optional[str] = ..., template: _Optional[_Union[Template, _Mapping]] = ..., template_uid: _Optional[str] = ..., status: _Optional[_Union[SnapshotStatus, str]] = ..., origin: _Optional[_Union[SnapshotOrigin, str]] = ..., create_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., expire_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., labels: _Optional[_Mapping[str, str]] = ...) -> None: ...

class CreateEnvironmentRequest(_message.Message):
    __slots__ = ("id", "atespace", "template", "rootfs_image", "worker_selector", "time_to_live", "egress_policy", "labels", "source_snapshot")
    class WorkerSelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    ROOTFS_IMAGE_FIELD_NUMBER: _ClassVar[int]
    WORKER_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    TIME_TO_LIVE_FIELD_NUMBER: _ClassVar[int]
    EGRESS_POLICY_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    SOURCE_SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    template: Template
    rootfs_image: str
    worker_selector: _containers.ScalarMap[str, str]
    time_to_live: _duration_pb2.Duration
    egress_policy: EgressPolicy
    labels: _containers.ScalarMap[str, str]
    source_snapshot: str
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., template: _Optional[_Union[Template, _Mapping]] = ..., rootfs_image: _Optional[str] = ..., worker_selector: _Optional[_Mapping[str, str]] = ..., time_to_live: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., egress_policy: _Optional[_Union[EgressPolicy, _Mapping]] = ..., labels: _Optional[_Mapping[str, str]] = ..., source_snapshot: _Optional[str] = ...) -> None: ...

class EgressPolicy(_message.Message):
    __slots__ = ("rules",)
    RULES_FIELD_NUMBER: _ClassVar[int]
    rules: _containers.RepeatedCompositeFieldContainer[EgressRule]
    def __init__(self, rules: _Optional[_Iterable[_Union[EgressRule, _Mapping]]] = ...) -> None: ...

class EgressRule(_message.Message):
    __slots__ = ("http", "https", "tls_passthrough")
    HTTP_FIELD_NUMBER: _ClassVar[int]
    HTTPS_FIELD_NUMBER: _ClassVar[int]
    TLS_PASSTHROUGH_FIELD_NUMBER: _ClassVar[int]
    http: HttpRule
    https: HttpsRule
    tls_passthrough: TlsPassthroughRule
    def __init__(self, http: _Optional[_Union[HttpRule, _Mapping]] = ..., https: _Optional[_Union[HttpsRule, _Mapping]] = ..., tls_passthrough: _Optional[_Union[TlsPassthroughRule, _Mapping]] = ...) -> None: ...

class HttpRule(_message.Message):
    __slots__ = ("hostnames", "ports")
    HOSTNAMES_FIELD_NUMBER: _ClassVar[int]
    PORTS_FIELD_NUMBER: _ClassVar[int]
    hostnames: _containers.RepeatedScalarFieldContainer[str]
    ports: Ports
    def __init__(self, hostnames: _Optional[_Iterable[str]] = ..., ports: _Optional[_Union[Ports, _Mapping]] = ...) -> None: ...

class HttpsRule(_message.Message):
    __slots__ = ("hostnames", "ports")
    HOSTNAMES_FIELD_NUMBER: _ClassVar[int]
    PORTS_FIELD_NUMBER: _ClassVar[int]
    hostnames: _containers.RepeatedScalarFieldContainer[str]
    ports: Ports
    def __init__(self, hostnames: _Optional[_Iterable[str]] = ..., ports: _Optional[_Union[Ports, _Mapping]] = ...) -> None: ...

class TlsPassthroughRule(_message.Message):
    __slots__ = ("hostnames", "ports")
    HOSTNAMES_FIELD_NUMBER: _ClassVar[int]
    PORTS_FIELD_NUMBER: _ClassVar[int]
    hostnames: _containers.RepeatedScalarFieldContainer[str]
    ports: Ports
    def __init__(self, hostnames: _Optional[_Iterable[str]] = ..., ports: _Optional[_Union[Ports, _Mapping]] = ...) -> None: ...

class Ports(_message.Message):
    __slots__ = ("all", "numbers")
    ALL_FIELD_NUMBER: _ClassVar[int]
    NUMBERS_FIELD_NUMBER: _ClassVar[int]
    all: AllPorts
    numbers: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, all: _Optional[_Union[AllPorts, _Mapping]] = ..., numbers: _Optional[_Iterable[int]] = ...) -> None: ...

class AllPorts(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class CreateEnvironmentResponse(_message.Message):
    __slots__ = ("environment",)
    ENVIRONMENT_FIELD_NUMBER: _ClassVar[int]
    environment: Environment
    def __init__(self, environment: _Optional[_Union[Environment, _Mapping]] = ...) -> None: ...

class GetImageStatusRequest(_message.Message):
    __slots__ = ("rootfs_image", "template", "atespace")
    ROOTFS_IMAGE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    rootfs_image: str
    template: Template
    atespace: str
    def __init__(self, rootfs_image: _Optional[str] = ..., template: _Optional[_Union[Template, _Mapping]] = ..., atespace: _Optional[str] = ...) -> None: ...

class EnsureImageTemplateRequest(_message.Message):
    __slots__ = ("rootfs_image", "template", "atespace")
    ROOTFS_IMAGE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    rootfs_image: str
    template: Template
    atespace: str
    def __init__(self, rootfs_image: _Optional[str] = ..., template: _Optional[_Union[Template, _Mapping]] = ..., atespace: _Optional[str] = ...) -> None: ...

class ImageStatus(_message.Message):
    __slots__ = ("rootfs_image", "template", "template_exists", "golden", "golden_tag", "golden_error")
    ROOTFS_IMAGE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_EXISTS_FIELD_NUMBER: _ClassVar[int]
    GOLDEN_FIELD_NUMBER: _ClassVar[int]
    GOLDEN_TAG_FIELD_NUMBER: _ClassVar[int]
    GOLDEN_ERROR_FIELD_NUMBER: _ClassVar[int]
    rootfs_image: str
    template: Template
    template_exists: bool
    golden: GoldenSnapshotState
    golden_tag: str
    golden_error: str
    def __init__(self, rootfs_image: _Optional[str] = ..., template: _Optional[_Union[Template, _Mapping]] = ..., template_exists: _Optional[bool] = ..., golden: _Optional[_Union[GoldenSnapshotState, str]] = ..., golden_tag: _Optional[str] = ..., golden_error: _Optional[str] = ...) -> None: ...

class GetEnvironmentRequest(_message.Message):
    __slots__ = ("id", "atespace")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ...) -> None: ...

class GetEnvironmentResponse(_message.Message):
    __slots__ = ("environment",)
    ENVIRONMENT_FIELD_NUMBER: _ClassVar[int]
    environment: Environment
    def __init__(self, environment: _Optional[_Union[Environment, _Mapping]] = ...) -> None: ...

class ListEnvironmentsRequest(_message.Message):
    __slots__ = ("atespace", "page_size", "page_token", "statuses", "label_selector")
    class LabelSelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    STATUSES_FIELD_NUMBER: _ClassVar[int]
    LABEL_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    atespace: str
    page_size: int
    page_token: str
    statuses: _containers.RepeatedScalarFieldContainer[EnvironmentStatus]
    label_selector: _containers.ScalarMap[str, str]
    def __init__(self, atespace: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ..., statuses: _Optional[_Iterable[_Union[EnvironmentStatus, str]]] = ..., label_selector: _Optional[_Mapping[str, str]] = ...) -> None: ...

class ListEnvironmentsResponse(_message.Message):
    __slots__ = ("environments", "next_page_token")
    ENVIRONMENTS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    environments: _containers.RepeatedCompositeFieldContainer[Environment]
    next_page_token: str
    def __init__(self, environments: _Optional[_Iterable[_Union[Environment, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class SuspendEnvironmentRequest(_message.Message):
    __slots__ = ("id", "atespace", "mode")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    mode: SuspendMode
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., mode: _Optional[_Union[SuspendMode, str]] = ...) -> None: ...

class SuspendEnvironmentResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class DeleteEnvironmentRequest(_message.Message):
    __slots__ = ("id", "atespace")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ...) -> None: ...

class DeleteEnvironmentResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class SetEnvironmentTimeToLiveRequest(_message.Message):
    __slots__ = ("id", "atespace", "time_to_live")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    TIME_TO_LIVE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    time_to_live: _duration_pb2.Duration
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., time_to_live: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class SetEnvironmentTimeToLiveResponse(_message.Message):
    __slots__ = ("environment",)
    ENVIRONMENT_FIELD_NUMBER: _ClassVar[int]
    environment: Environment
    def __init__(self, environment: _Optional[_Union[Environment, _Mapping]] = ...) -> None: ...

class ForkEnvironmentRequest(_message.Message):
    __slots__ = ("id", "atespace", "count", "ids", "id_prefix", "worker_selector", "source_snapshot", "snapshot_id", "snapshot_time_to_live")
    class WorkerSelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    COUNT_FIELD_NUMBER: _ClassVar[int]
    IDS_FIELD_NUMBER: _ClassVar[int]
    ID_PREFIX_FIELD_NUMBER: _ClassVar[int]
    WORKER_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    SOURCE_SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_ID_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_TIME_TO_LIVE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    count: int
    ids: _containers.RepeatedScalarFieldContainer[str]
    id_prefix: str
    worker_selector: _containers.ScalarMap[str, str]
    source_snapshot: str
    snapshot_id: str
    snapshot_time_to_live: _duration_pb2.Duration
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., count: _Optional[int] = ..., ids: _Optional[_Iterable[str]] = ..., id_prefix: _Optional[str] = ..., worker_selector: _Optional[_Mapping[str, str]] = ..., source_snapshot: _Optional[str] = ..., snapshot_id: _Optional[str] = ..., snapshot_time_to_live: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class ForkEnvironmentResponse(_message.Message):
    __slots__ = ("environments", "source_tag")
    ENVIRONMENTS_FIELD_NUMBER: _ClassVar[int]
    SOURCE_TAG_FIELD_NUMBER: _ClassVar[int]
    environments: _containers.RepeatedCompositeFieldContainer[Environment]
    source_tag: str
    def __init__(self, environments: _Optional[_Iterable[_Union[Environment, _Mapping]]] = ..., source_tag: _Optional[str] = ...) -> None: ...

class CreateSnapshotRequest(_message.Message):
    __slots__ = ("id", "atespace", "source_environment_id", "time_to_live", "labels")
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    SOURCE_ENVIRONMENT_ID_FIELD_NUMBER: _ClassVar[int]
    TIME_TO_LIVE_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    source_environment_id: str
    time_to_live: _duration_pb2.Duration
    labels: _containers.ScalarMap[str, str]
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., source_environment_id: _Optional[str] = ..., time_to_live: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., labels: _Optional[_Mapping[str, str]] = ...) -> None: ...

class CreateSnapshotResponse(_message.Message):
    __slots__ = ("snapshot",)
    SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    snapshot: Snapshot
    def __init__(self, snapshot: _Optional[_Union[Snapshot, _Mapping]] = ...) -> None: ...

class GetSnapshotRequest(_message.Message):
    __slots__ = ("id", "atespace")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ...) -> None: ...

class GetSnapshotResponse(_message.Message):
    __slots__ = ("snapshot",)
    SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    snapshot: Snapshot
    def __init__(self, snapshot: _Optional[_Union[Snapshot, _Mapping]] = ...) -> None: ...

class ListSnapshotsRequest(_message.Message):
    __slots__ = ("atespace", "page_size", "page_token", "include_internal", "label_selector")
    class LabelSelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    INCLUDE_INTERNAL_FIELD_NUMBER: _ClassVar[int]
    LABEL_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    atespace: str
    page_size: int
    page_token: str
    include_internal: bool
    label_selector: _containers.ScalarMap[str, str]
    def __init__(self, atespace: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ..., include_internal: _Optional[bool] = ..., label_selector: _Optional[_Mapping[str, str]] = ...) -> None: ...

class ListSnapshotsResponse(_message.Message):
    __slots__ = ("snapshots", "next_page_token")
    SNAPSHOTS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    snapshots: _containers.RepeatedCompositeFieldContainer[Snapshot]
    next_page_token: str
    def __init__(self, snapshots: _Optional[_Iterable[_Union[Snapshot, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class DeleteSnapshotRequest(_message.Message):
    __slots__ = ("id", "atespace", "force")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    FORCE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    force: bool
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., force: _Optional[bool] = ...) -> None: ...

class DeleteSnapshotResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class SetSnapshotTimeToLiveRequest(_message.Message):
    __slots__ = ("id", "atespace", "time_to_live")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    TIME_TO_LIVE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    time_to_live: _duration_pb2.Duration
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., time_to_live: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class SetSnapshotTimeToLiveResponse(_message.Message):
    __slots__ = ("snapshot",)
    SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    snapshot: Snapshot
    def __init__(self, snapshot: _Optional[_Union[Snapshot, _Mapping]] = ...) -> None: ...

class SetEnvironmentEgressPolicyRequest(_message.Message):
    __slots__ = ("id", "atespace", "egress_policy", "wait_for_enforcement")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    EGRESS_POLICY_FIELD_NUMBER: _ClassVar[int]
    WAIT_FOR_ENFORCEMENT_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    egress_policy: EgressPolicy
    wait_for_enforcement: bool
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., egress_policy: _Optional[_Union[EgressPolicy, _Mapping]] = ..., wait_for_enforcement: _Optional[bool] = ...) -> None: ...

class SetEnvironmentEgressPolicyResponse(_message.Message):
    __slots__ = ("egress_policy", "enforcement")
    EGRESS_POLICY_FIELD_NUMBER: _ClassVar[int]
    ENFORCEMENT_FIELD_NUMBER: _ClassVar[int]
    egress_policy: EgressPolicy
    enforcement: EgressEnforcement
    def __init__(self, egress_policy: _Optional[_Union[EgressPolicy, _Mapping]] = ..., enforcement: _Optional[_Union[EgressEnforcement, _Mapping]] = ...) -> None: ...

class EgressEnforcement(_message.Message):
    __slots__ = ("probed_hostnames", "waited")
    PROBED_HOSTNAMES_FIELD_NUMBER: _ClassVar[int]
    WAITED_FIELD_NUMBER: _ClassVar[int]
    probed_hostnames: _containers.RepeatedScalarFieldContainer[str]
    waited: _duration_pb2.Duration
    def __init__(self, probed_hostnames: _Optional[_Iterable[str]] = ..., waited: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class GetEnvironmentEgressPolicyRequest(_message.Message):
    __slots__ = ("id", "atespace")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ...) -> None: ...

class GetEnvironmentEgressPolicyResponse(_message.Message):
    __slots__ = ("egress_policy", "matches_server_default")
    EGRESS_POLICY_FIELD_NUMBER: _ClassVar[int]
    MATCHES_SERVER_DEFAULT_FIELD_NUMBER: _ClassVar[int]
    egress_policy: EgressPolicy
    matches_server_default: bool
    def __init__(self, egress_policy: _Optional[_Union[EgressPolicy, _Mapping]] = ..., matches_server_default: _Optional[bool] = ...) -> None: ...

class CheckEnvironmentEgressRequest(_message.Message):
    __slots__ = ("id", "atespace", "hostnames")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    HOSTNAMES_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    hostnames: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., hostnames: _Optional[_Iterable[str]] = ...) -> None: ...

class CheckEnvironmentEgressResponse(_message.Message):
    __slots__ = ("results",)
    RESULTS_FIELD_NUMBER: _ClassVar[int]
    results: _containers.RepeatedCompositeFieldContainer[EgressHostCheck]
    def __init__(self, results: _Optional[_Iterable[_Union[EgressHostCheck, _Mapping]]] = ...) -> None: ...

class EgressHostCheck(_message.Message):
    __slots__ = ("hostname", "addresses", "nxdomain", "no_records", "error")
    HOSTNAME_FIELD_NUMBER: _ClassVar[int]
    ADDRESSES_FIELD_NUMBER: _ClassVar[int]
    NXDOMAIN_FIELD_NUMBER: _ClassVar[int]
    NO_RECORDS_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    hostname: str
    addresses: EgressHostAddresses
    nxdomain: _empty_pb2.Empty
    no_records: _empty_pb2.Empty
    error: str
    def __init__(self, hostname: _Optional[str] = ..., addresses: _Optional[_Union[EgressHostAddresses, _Mapping]] = ..., nxdomain: _Optional[_Union[_empty_pb2.Empty, _Mapping]] = ..., no_records: _Optional[_Union[_empty_pb2.Empty, _Mapping]] = ..., error: _Optional[str] = ...) -> None: ...

class EgressHostAddresses(_message.Message):
    __slots__ = ("ips",)
    IPS_FIELD_NUMBER: _ClassVar[int]
    ips: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, ips: _Optional[_Iterable[str]] = ...) -> None: ...

class ProbeEnvironmentRequest(_message.Message):
    __slots__ = ("id", "atespace")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ...) -> None: ...

class ProbeEnvironmentResponse(_message.Message):
    __slots__ = ("status", "crash_reason", "guest", "uid", "guest_boot_id")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    CRASH_REASON_FIELD_NUMBER: _ClassVar[int]
    GUEST_FIELD_NUMBER: _ClassVar[int]
    UID_FIELD_NUMBER: _ClassVar[int]
    GUEST_BOOT_ID_FIELD_NUMBER: _ClassVar[int]
    status: EnvironmentStatus
    crash_reason: str
    guest: GuestProbe
    uid: str
    guest_boot_id: str
    def __init__(self, status: _Optional[_Union[EnvironmentStatus, str]] = ..., crash_reason: _Optional[str] = ..., guest: _Optional[_Union[GuestProbe, str]] = ..., uid: _Optional[str] = ..., guest_boot_id: _Optional[str] = ...) -> None: ...

class GetServerInfoRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class GetServerInfoResponse(_message.Message):
    __slots__ = ("server", "version", "substrate_version", "features")
    SERVER_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    SUBSTRATE_VERSION_FIELD_NUMBER: _ClassVar[int]
    FEATURES_FIELD_NUMBER: _ClassVar[int]
    server: str
    version: str
    substrate_version: str
    features: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, server: _Optional[str] = ..., version: _Optional[str] = ..., substrate_version: _Optional[str] = ..., features: _Optional[_Iterable[str]] = ...) -> None: ...

class ListPlacementDomainsRequest(_message.Message):
    __slots__ = ("template", "atespace")
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    template: Template
    atespace: str
    def __init__(self, template: _Optional[_Union[Template, _Mapping]] = ..., atespace: _Optional[str] = ...) -> None: ...

class PlacementDomain(_message.Message):
    __slots__ = ("name", "worker_namespace", "selector", "nodes", "workers", "node_slots", "node_cache_bytes")
    class SelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    NAME_FIELD_NUMBER: _ClassVar[int]
    WORKER_NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    SELECTOR_FIELD_NUMBER: _ClassVar[int]
    NODES_FIELD_NUMBER: _ClassVar[int]
    WORKERS_FIELD_NUMBER: _ClassVar[int]
    NODE_SLOTS_FIELD_NUMBER: _ClassVar[int]
    NODE_CACHE_BYTES_FIELD_NUMBER: _ClassVar[int]
    name: str
    worker_namespace: str
    selector: _containers.ScalarMap[str, str]
    nodes: int
    workers: int
    node_slots: int
    node_cache_bytes: int
    def __init__(self, name: _Optional[str] = ..., worker_namespace: _Optional[str] = ..., selector: _Optional[_Mapping[str, str]] = ..., nodes: _Optional[int] = ..., workers: _Optional[int] = ..., node_slots: _Optional[int] = ..., node_cache_bytes: _Optional[int] = ...) -> None: ...

class ListPlacementDomainsResponse(_message.Message):
    __slots__ = ("domains",)
    DOMAINS_FIELD_NUMBER: _ClassVar[int]
    domains: _containers.RepeatedCompositeFieldContainer[PlacementDomain]
    def __init__(self, domains: _Optional[_Iterable[_Union[PlacementDomain, _Mapping]]] = ...) -> None: ...

class WarmImageRequest(_message.Message):
    __slots__ = ("rootfs_image", "template", "atespace", "worker_selector", "nodes", "probes_per_node", "max_rounds", "probe_timeout", "run_id")
    class WorkerSelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ROOTFS_IMAGE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    WORKER_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    NODES_FIELD_NUMBER: _ClassVar[int]
    PROBES_PER_NODE_FIELD_NUMBER: _ClassVar[int]
    MAX_ROUNDS_FIELD_NUMBER: _ClassVar[int]
    PROBE_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    rootfs_image: str
    template: Template
    atespace: str
    worker_selector: _containers.ScalarMap[str, str]
    nodes: int
    probes_per_node: int
    max_rounds: int
    probe_timeout: _duration_pb2.Duration
    run_id: str
    def __init__(self, rootfs_image: _Optional[str] = ..., template: _Optional[_Union[Template, _Mapping]] = ..., atespace: _Optional[str] = ..., worker_selector: _Optional[_Mapping[str, str]] = ..., nodes: _Optional[int] = ..., probes_per_node: _Optional[int] = ..., max_rounds: _Optional[int] = ..., probe_timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., run_id: _Optional[str] = ...) -> None: ...

class WarmImageEvent(_message.Message):
    __slots__ = ("probe", "coverage")
    PROBE_FIELD_NUMBER: _ClassVar[int]
    COVERAGE_FIELD_NUMBER: _ClassVar[int]
    probe: WarmProbe
    coverage: WarmImageCoverage
    def __init__(self, probe: _Optional[_Union[WarmProbe, _Mapping]] = ..., coverage: _Optional[_Union[WarmImageCoverage, _Mapping]] = ...) -> None: ...

class WarmProbe(_message.Message):
    __slots__ = ("id", "node", "round", "duration", "error")
    ID_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    ROUND_FIELD_NUMBER: _ClassVar[int]
    DURATION_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    id: str
    node: str
    round: int
    duration: _duration_pb2.Duration
    error: str
    def __init__(self, id: _Optional[str] = ..., node: _Optional[str] = ..., round: _Optional[int] = ..., duration: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., error: _Optional[str] = ...) -> None: ...

class WarmImageCoverage(_message.Message):
    __slots__ = ("nodes", "wanted", "probes", "failed", "rounds", "complete", "error", "undeleted_probes", "waited")
    NODES_FIELD_NUMBER: _ClassVar[int]
    WANTED_FIELD_NUMBER: _ClassVar[int]
    PROBES_FIELD_NUMBER: _ClassVar[int]
    FAILED_FIELD_NUMBER: _ClassVar[int]
    ROUNDS_FIELD_NUMBER: _ClassVar[int]
    COMPLETE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    UNDELETED_PROBES_FIELD_NUMBER: _ClassVar[int]
    WAITED_FIELD_NUMBER: _ClassVar[int]
    nodes: _containers.RepeatedScalarFieldContainer[str]
    wanted: int
    probes: int
    failed: int
    rounds: int
    complete: bool
    error: str
    undeleted_probes: _containers.RepeatedScalarFieldContainer[str]
    waited: _duration_pb2.Duration
    def __init__(self, nodes: _Optional[_Iterable[str]] = ..., wanted: _Optional[int] = ..., probes: _Optional[int] = ..., failed: _Optional[int] = ..., rounds: _Optional[int] = ..., complete: _Optional[bool] = ..., error: _Optional[str] = ..., undeleted_probes: _Optional[_Iterable[str]] = ..., waited: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class CheckImagePullRequest(_message.Message):
    __slots__ = ("rootfs_image", "template", "atespace", "worker_selector", "probe_timeout")
    class WorkerSelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ROOTFS_IMAGE_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    WORKER_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    PROBE_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    rootfs_image: str
    template: Template
    atespace: str
    worker_selector: _containers.ScalarMap[str, str]
    probe_timeout: _duration_pb2.Duration
    def __init__(self, rootfs_image: _Optional[str] = ..., template: _Optional[_Union[Template, _Mapping]] = ..., atespace: _Optional[str] = ..., worker_selector: _Optional[_Mapping[str, str]] = ..., probe_timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class CheckImagePullResponse(_message.Message):
    __slots__ = ("status", "detail", "node", "duration", "undeleted_actor", "undeleted_template")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    DURATION_FIELD_NUMBER: _ClassVar[int]
    UNDELETED_ACTOR_FIELD_NUMBER: _ClassVar[int]
    UNDELETED_TEMPLATE_FIELD_NUMBER: _ClassVar[int]
    status: PullCheckStatus
    detail: str
    node: str
    duration: _duration_pb2.Duration
    undeleted_actor: str
    undeleted_template: str
    def __init__(self, status: _Optional[_Union[PullCheckStatus, str]] = ..., detail: _Optional[str] = ..., node: _Optional[str] = ..., duration: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., undeleted_actor: _Optional[str] = ..., undeleted_template: _Optional[str] = ...) -> None: ...

class MintPortCapabilityRequest(_message.Message):
    __slots__ = ("id", "atespace", "port", "time_to_live")
    ID_FIELD_NUMBER: _ClassVar[int]
    ATESPACE_FIELD_NUMBER: _ClassVar[int]
    PORT_FIELD_NUMBER: _ClassVar[int]
    TIME_TO_LIVE_FIELD_NUMBER: _ClassVar[int]
    id: str
    atespace: str
    port: int
    time_to_live: _duration_pb2.Duration
    def __init__(self, id: _Optional[str] = ..., atespace: _Optional[str] = ..., port: _Optional[int] = ..., time_to_live: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class MintPortCapabilityResponse(_message.Message):
    __slots__ = ("capability", "expire_time")
    CAPABILITY_FIELD_NUMBER: _ClassVar[int]
    EXPIRE_TIME_FIELD_NUMBER: _ClassVar[int]
    capability: str
    expire_time: _timestamp_pb2.Timestamp
    def __init__(self, capability: _Optional[str] = ..., expire_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...
