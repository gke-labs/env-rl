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

"""Metadata and listing validation and mapping for ``Sandbox`` and ``AsyncSandbox``.

Group M of docs/plans/e2b-runtime-support/acceptance-criteria.md. Validation
runs on the client before any RPC so bad values fail eagerly, consistently on
servers without labels, and without leaking raw ``UnicodeEncodeError``.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import Any

from ate_env_rl import EnvironmentStatus
from e2b import InvalidArgumentException, SandboxQuery, SandboxState

from ._settings import DOC
from ._surface import shown, unsupported

# Group M reserves ate-env.dev/e2b- for internal ate_env_e2b labels and picks
# ate-env.dev/e2b-timeout for timeout restore (E2B-65 owns its value format).
RESERVED_PREFIX = "ate-env.dev/e2b-"
# 32 server max less 1 slot reserved for ate_env_e2b.
MAX_CALLER_LABELS = 31
MAX_KEY_BYTES = 63
MAX_VALUE_BYTES = 256

RUNNING_STATUSES = (
    EnvironmentStatus.RUNNING,
    EnvironmentStatus.RESUMING,
    EnvironmentStatus.UNSPECIFIED,
)
PAUSED_STATUSES = (
    EnvironmentStatus.SUSPENDING,
    EnvironmentStatus.SUSPENDED,
    EnvironmentStatus.PAUSING,
    EnvironmentStatus.PAUSED,
)
ACTIVE_STATUSES = RUNNING_STATUSES + PAUSED_STATUSES

KNOWN_QUERY_FIELDS = frozenset({"metadata", "state"})
KNOWN_STATES = frozenset({SandboxState.RUNNING, SandboxState.PAUSED})


def _truncate(key: str) -> str:
    return key if len(key) <= MAX_KEY_BYTES else key[:MAX_KEY_BYTES] + "..."


def validate_metadata(metadata: Any, *, where: str = "metadata") -> dict[str, str] | None:
    """Validates caller ``metadata`` against Group M limits; returns a fresh dict or None."""
    if metadata is None:
        return None
    if not isinstance(metadata, Mapping):
        raise InvalidArgumentException(
            f"{where} must be a mapping, got {type(metadata).__name__}; see {DOC}"
        )
    if len(metadata) == 0:
        return None
    if len(metadata) > MAX_CALLER_LABELS:
        raise InvalidArgumentException(
            f"{where} has {len(metadata)} entries; at most {MAX_CALLER_LABELS} caller labels are "
            f"allowed (32 server max, 1 reserved for ate_env_e2b); see {DOC}"
        )
    for k, v in metadata.items():
        if not isinstance(k, str):
            raise InvalidArgumentException(
                f"{where} label key {_truncate(repr(k))} must be a str, got {type(k).__name__}; see {DOC}"
            )
        if not isinstance(v, str):
            raise InvalidArgumentException(
                f"{where} label {_truncate(k)!r} value must be a str, got {type(v).__name__}; see {DOC}"
            )
    out: dict[str, str] = {}
    for k in sorted(metadata):
        v = metadata[k]
        if len(k) == 0:
            raise InvalidArgumentException(
                f"{where} has an empty label key (1 to {MAX_KEY_BYTES} bytes required); see {DOC}"
            )
        if any(ord(ch) < 0x20 or ord(ch) > 0x7E for ch in k):
            raise InvalidArgumentException(
                f"{where} label {_truncate(k)!r} key must be printable ASCII (0x20..0x7e); see {DOC}"
            )
        if len(k) > MAX_KEY_BYTES:
            raise InvalidArgumentException(
                f"{where} label {_truncate(k)!r} key is {len(k)} bytes; at most {MAX_KEY_BYTES} "
                f"bytes are allowed; see {DOC}"
            )
        if k.startswith(RESERVED_PREFIX):
            raise InvalidArgumentException(
                f"{where} label {k!r} uses the reserved prefix {RESERVED_PREFIX!r}; see {DOC}"
            )
        try:
            raw = v.encode("utf-8")
        except UnicodeEncodeError:
            raise InvalidArgumentException(
                f"{where} label {k!r} value must be valid UTF-8 (no lone surrogates); see {DOC}"
            ) from None
        if len(raw) > MAX_VALUE_BYTES:
            raise InvalidArgumentException(
                f"{where} label {k!r} value is {len(raw)} UTF-8 bytes; at most {MAX_VALUE_BYTES} "
                f"bytes are allowed; see {DOC}"
            )
        out[k] = v
    return out


def strip_internal_labels(labels: Mapping[str, str] | None) -> dict[str, str]:
    """Drops internal ``ate-env.dev/e2b-*`` labels before returning ``SandboxInfo.metadata``."""
    return {k: v for k, v in (labels or {}).items() if not k.startswith(RESERVED_PREFIX)}


def _plan_states(state: Any) -> tuple[EnvironmentStatus, ...]:
    if state is None:
        return ACTIVE_STATUSES
    if not isinstance(state, (list, tuple)):
        raise InvalidArgumentException(
            f"query.state must be a list or tuple of SandboxState, got {type(state).__name__}; see {DOC}"
        )
    if len(state) == 0:
        return ACTIVE_STATUSES
    wanted: set[SandboxState] = set()
    for item in state:
        if isinstance(item, SandboxState):
            resolved = item
        elif isinstance(item, str):
            try:
                resolved = SandboxState(item)
            except ValueError:
                raise InvalidArgumentException(
                    f"query.state entry {item!r} is not a valid SandboxState; see {DOC}"
                ) from None
        else:
            raise InvalidArgumentException(
                f"query.state entry {item!r} must be SandboxState, got {type(item).__name__}; see {DOC}"
            )
        if resolved not in KNOWN_STATES:
            raise unsupported(f"SandboxState.{resolved.name}")
        wanted.add(resolved)
    statuses: list[EnvironmentStatus] = []
    if SandboxState.RUNNING in wanted:
        statuses.extend(RUNNING_STATUSES)
    if SandboxState.PAUSED in wanted:
        statuses.extend(PAUSED_STATUSES)
    return tuple(statuses)


def plan_list(
    query: Any, limit: Any, next_token: Any, order: Any
) -> tuple[dict[str, str] | None, tuple[EnvironmentStatus, ...], int, str]:
    """Validates ``Sandbox.list`` arguments and returns ``ListEnvironments`` parameters."""
    if order is not None:
        raise unsupported(f"list(order={shown(order)})")
    if limit is None:
        page_size = 0
    elif isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
        raise InvalidArgumentException(
            f"list(limit={limit!r}): want a non-negative int or None; see {DOC}"
        )
    else:
        page_size = limit

    if next_token is None:
        page_token = ""
    elif not isinstance(next_token, str):
        raise InvalidArgumentException(
            f"list(next_token={next_token!r}): want str or None, got {type(next_token).__name__}; "
            f"see {DOC}"
        )
    else:
        page_token = next_token

    if query is None:
        return None, ACTIVE_STATUSES, page_size, page_token
    if not isinstance(query, SandboxQuery):
        raise InvalidArgumentException(
            f"list(query=...): want SandboxQuery or None, got {type(query).__name__}; see {DOC}"
        )
    for field in dataclasses.fields(query):
        if field.name not in KNOWN_QUERY_FIELDS:
            val = getattr(query, field.name)
            if val is not None:
                raise unsupported(f"SandboxQuery.{field.name}={shown(val)}")

    label_selector = validate_metadata(query.metadata, where="query.metadata")
    statuses = _plan_states(query.state)
    return label_selector, statuses, page_size, page_token
