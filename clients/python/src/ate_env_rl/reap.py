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

"""Cross-process reap and verify of fleet environments and snapshots by label (FL-66 to FL-73, FL-85)."""

from __future__ import annotations

import asyncio
import math
import os
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

import grpc

from .client import DEFAULT_ATESPACE, Client
from .config import (
    FLEET_OWNER_LABEL,
    FLEET_RUN_ID_LABEL,
    SecretStr,
    ValidationError,
    validate_label_value,
)
from .errors import NotFoundError, PreflightError, RpcError, SandboxProtocolError
from .types import (
    EnvironmentInfo,
    EnvironmentStatus,
    ReapReport,
    SnapshotInfo,
    TeardownReport,
)

__all__ = [
    "reap_by_label",
    "reap_by_label_async",
    "reap_orphans",
    "reap_orphans_async",
    "reap_snapshots_by_label",
    "reap_snapshots_by_label_async",
    "verify_by_label",
    "verify_by_label_async",
]

_SELECTOR_PAGE_SIZE = 100
_UNFILTERED_PAGE_SIZE = 1000
_DEFAULT_REAP_CONCURRENCY = 16
_DEFAULT_DELETE_TIMEOUT_S = 30.0
_DEFAULT_MIN_AGE_S = 60.0
_DEFAULT_VERIFY_SETTLE_S = 0.0
_DEFAULT_VERIFY_POLL_S = 0.5


def _validate_endpoint(
    endpoint: Any,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
) -> None:
    if isinstance(endpoint, Client):
        if auth_token is not None and auth_token_file is not None:
            raise ValidationError(
                "auth_token and auth_token_file cannot be combined with an existing Client"
            )
        if auth_token is not None:
            raise ValidationError("auth_token cannot be combined with an existing Client")
        if auth_token_file is not None:
            raise ValidationError("auth_token_file cannot be combined with an existing Client")
        return
    if not isinstance(endpoint, str) or not endpoint.strip():
        raise ValidationError(f"endpoint must be a non-empty str or Client, got {endpoint!r}")


def _validate_sync_endpoint(endpoint: Any, async_name: str) -> None:
    if isinstance(endpoint, Client):
        raise ValidationError(
            f"endpoint must be a target string for sync calls; pass a Client to {async_name}"
        )
    if not isinstance(endpoint, str) or not endpoint.strip():
        raise ValidationError(f"endpoint must be a non-empty str, got {endpoint!r}")


def _validate_atespace(atespace: Any) -> str:
    if not isinstance(atespace, str) or not atespace:
        raise ValidationError(f"atespace must be a non-empty str, got {atespace!r}")
    return atespace


def _validate_bool(name: str, value: Any) -> bool:
    if not isinstance(value, bool):
        raise ValidationError(f"{name} must be a bool, got {value!r}")
    return value


def _validate_positive_int(name: str, value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValidationError(f"{name} must be an int >= 1, got {value!r}")
    return value


def _validate_finite_float(
    name: str, value: Any, *, allow_zero: bool = False
) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or (value < 0 if allow_zero else value <= 0)
    ):
        cmp = ">= 0" if allow_zero else "> 0"
        raise ValidationError(f"{name} must be a finite number {cmp}, got {value!r}")
    return float(value)


def _validate_run_id(name: str, value: Any) -> str:
    checked = validate_label_value(name, value)
    if not checked.strip():
        raise ValidationError(f"{name} must not be whitespace-only, got {value!r}")
    return checked


def _validate_min_age(value: Any) -> tuple[float, timedelta]:
    min_age_s = _validate_finite_float("min_age_s", value, allow_zero=True)
    try:
        min_age = timedelta(seconds=min_age_s)
    except OverflowError as e:
        raise ValidationError(
            f"min_age_s must fit in datetime.timedelta "
            f"(below {timedelta.max.total_seconds()} s), got {value!r}"
        ) from e
    return min_age_s, min_age


def _validate_alive_collection(
    name: str,
    values: Any,
    *,
    validator: Callable[[str, Any], str] = validate_label_value,
) -> frozenset[str]:
    if isinstance(values, (str, bytes, bytearray)) or not isinstance(values, Iterable):
        raise ValidationError(
            f"{name} must be a non-empty collection of strings, not {type(values).__name__}"
        )
    items = list(values)
    if not items:
        raise ValidationError(f"{name} must not be empty")
    return frozenset(validator(f"{name} entry", item) for item in items)


def _matches_selector(
    item: EnvironmentInfo | SnapshotInfo, selector: Mapping[str, str]
) -> bool:
    return all(k in item.labels and item.labels[k] == v for k, v in selector.items())


async def _require_server_feature(
    client: Client,
    feature: str,
    description: str,
    *,
    deadline: float | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    call_timeout: float | None = None
    if deadline is not None:
        remaining = deadline - clock()
        if remaining <= 0:
            raise TimeoutError("Timed out before GetServerInfo")
        call_timeout = remaining
    msg = (
        f"Server does not support {description} "
        "(enable --environment-store=configmaps)"
    )
    try:
        if call_timeout is not None:
            info = await client.server_info(timeout=call_timeout)
        else:
            info = await client.server_info()
    except RpcError as e:
        if e.code == grpc.StatusCode.UNIMPLEMENTED:
            raise PreflightError(msg) from e
        if e.code == grpc.StatusCode.DEADLINE_EXCEEDED:
            raise TimeoutError(f"GetServerInfo exceeded deadline: {e}") from e
        raise
    if feature not in info.features:
        raise PreflightError(msg)


async def _require_labels_feature(
    client: Client,
    *,
    deadline: float | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    await _require_server_feature(
        client,
        "labels",
        "environment labels",
        deadline=deadline,
        clock=clock,
    )


async def _list_all_pages(
    client: Client,
    *,
    atespace: str,
    page_size: int,
    label_selector: Mapping[str, str] | None,
    deadline: float | None,
    clock: Callable[[], float],
) -> list[EnvironmentInfo]:
    envs: list[EnvironmentInfo] = []
    token = ""
    while True:
        call_timeout: float | None = None
        if deadline is not None:
            remaining = deadline - clock()
            if remaining <= 0:
                raise TimeoutError("Timed out while listing environments")
            call_timeout = remaining
        try:
            page = await client.list_environments(
                atespace=atespace,
                page_size=page_size,
                page_token=token,
                label_selector=label_selector,
                timeout=call_timeout,
            )
        except RpcError as e:
            if e.code == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError(f"ListEnvironments exceeded deadline: {e}") from e
            raise
        envs.extend(page.environments)
        token = page.next_page_token
        if not token:
            return envs


async def _list_all_snapshot_pages(
    client: Client,
    *,
    atespace: str,
    page_size: int,
    label_selector: Mapping[str, str],
    deadline: float | None,
    clock: Callable[[], float],
) -> list[SnapshotInfo]:
    snapshots: list[SnapshotInfo] = []
    seen_tokens: set[str] = set()
    token = ""
    while True:
        call_timeout: float | None = None
        if deadline is not None:
            remaining = deadline - clock()
            if remaining <= 0:
                raise TimeoutError("Timed out while listing snapshots")
            call_timeout = remaining
        try:
            page = await client.list_snapshots(
                atespace=atespace,
                page_size=page_size,
                page_token=token,
                label_selector=label_selector,
                include_internal=False,
                timeout=call_timeout,
            )
        except RpcError as e:
            if e.code == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError(f"ListSnapshots exceeded deadline: {e}") from e
            raise
        snapshots.extend(page.snapshots)
        token = page.next_page_token
        if not token:
            return snapshots
        if token in seen_tokens:
            raise SandboxProtocolError(f"ListSnapshots repeated next_page_token {token!r}")
        seen_tokens.add(token)


async def _delete_matched(
    client: Client,
    *,
    atespace: str,
    matched_ids: list[str],
    dry_run: bool,
    concurrency: int,
    delete_timeout_s: float,
    deadline: float | None,
    clock: Callable[[], float],
    delete_fn: Callable[[str, float], Awaitable[None]] | None = None,
) -> ReapReport:
    matched = tuple(matched_ids)
    if dry_run:
        return ReapReport(matched=matched, dry_run=True)
    if not matched:
        return ReapReport()

    sem = asyncio.Semaphore(concurrency)
    outcomes: dict[str, tuple[str, str | None]] = {}

    async def _delete_one(env_id: str) -> None:
        async with sem:
            call_timeout = delete_timeout_s
            if deadline is not None:
                remaining = deadline - clock()
                if remaining <= 0:
                    outcomes[env_id] = ("failed", "TimeoutError: deadline exceeded before delete")
                    return
                call_timeout = min(delete_timeout_s, remaining)
            try:
                if delete_fn is not None:
                    await delete_fn(env_id, call_timeout)
                else:
                    await client.delete(env_id, atespace=atespace, timeout=call_timeout)
            except NotFoundError:
                outcomes[env_id] = ("already_gone", None)
            except RpcError as e:
                if e.code == grpc.StatusCode.DEADLINE_EXCEEDED:
                    outcomes[env_id] = ("failed", f"TimeoutError: {e}")
                else:
                    outcomes[env_id] = ("failed", f"{type(e).__name__}: {e}")
            except Exception as e:
                outcomes[env_id] = ("failed", f"{type(e).__name__}: {e}")
            else:
                outcomes[env_id] = ("deleted", None)

    await asyncio.gather(*(_delete_one(eid) for eid in matched))
    deleted = tuple(eid for eid in matched if outcomes[eid][0] == "deleted")
    already_gone = tuple(eid for eid in matched if outcomes[eid][0] == "already_gone")
    failed = {
        eid: outcomes[eid][1] or ""
        for eid in matched
        if outcomes[eid][0] == "failed"
    }
    return ReapReport(
        matched=matched,
        deleted=deleted,
        already_gone=already_gone,
        failed=failed,
        dry_run=False,
    )


async def _with_client(
    endpoint: str | Client,
    auth_token: str | SecretStr | None,
    fn: Callable[[Client], Awaitable[Any]],
    *,
    auth_token_file: str | os.PathLike[str] | None = None,
) -> Any:
    if isinstance(endpoint, Client):
        return await fn(endpoint)
    client = Client(endpoint, auth_token=auth_token, auth_token_file=auth_token_file)
    try:
        return await fn(client)
    finally:
        await client.close()


def _validate_reap_by_label_args(
    endpoint: Any,
    run_id: Any,
    *,
    atespace: Any,
    owner: Any,
    auth_token: str | SecretStr | None,
    auth_token_file: str | os.PathLike[str] | None,
    dry_run: Any,
    concurrency: Any,
    delete_timeout_s: Any,
    deadline_s: Any,
) -> tuple[dict[str, str], float, float | None]:
    _validate_endpoint(endpoint, auth_token, auth_token_file)
    _validate_atespace(atespace)
    _validate_run_id("run_id", run_id)
    if owner is not None:
        validate_label_value("owner", owner)
    _validate_bool("dry_run", dry_run)
    _validate_positive_int("concurrency", concurrency)
    checked_delete_timeout = _validate_finite_float("delete_timeout_s", delete_timeout_s)
    checked_deadline = (
        _validate_finite_float("deadline_s", deadline_s) if deadline_s is not None else None
    )
    selector: dict[str, str] = {FLEET_RUN_ID_LABEL: run_id}
    if owner is not None:
        selector[FLEET_OWNER_LABEL] = owner
    return selector, checked_delete_timeout, checked_deadline


async def reap_by_label_async(
    endpoint: str | Client,
    run_id: str,
    *,
    atespace: str = DEFAULT_ATESPACE,
    owner: str | None = None,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
    dry_run: bool = False,
    concurrency: int = _DEFAULT_REAP_CONCURRENCY,
    delete_timeout_s: float = _DEFAULT_DELETE_TIMEOUT_S,
    deadline_s: float | None = None,
    _clock: Callable[[], float] | None = None,
) -> ReapReport:
    """Async counterpart to :func:`reap_by_label` accepting an endpoint or existing ``Client``.

    Do not pass ``auth_token`` or ``auth_token_file`` when ``endpoint`` is already a ``Client``.

    The pre-delete label check inspects the labels returned by ``ListEnvironments``.
    ``DeleteEnvironment`` has no UID precondition, so an environment recreated with the
    same ID between list and delete would be deleted.

    This function does not check that the target owner is dead. Stop the owner before
    calling. ``deadline_s`` bounds ``GetServerInfo``, ``ListEnvironments``, and
    ``DeleteEnvironment`` RPCs. For recovery after a hard kill, reap, call
    :func:`verify_by_label_async` with ``settle_s`` (recommended ``5.0`` s), and reap
    again if late environments appear.
    """
    selector, delete_timeout_s, deadline_s = _validate_reap_by_label_args(
        endpoint,
        run_id,
        atespace=atespace,
        owner=owner,
        auth_token=auth_token,
        auth_token_file=auth_token_file,
        dry_run=dry_run,
        concurrency=concurrency,
        delete_timeout_s=delete_timeout_s,
        deadline_s=deadline_s,
    )

    clock = _clock or time.monotonic
    deadline = clock() + deadline_s if deadline_s is not None else None

    async def _run(client: Client) -> ReapReport:
        await _require_labels_feature(client, deadline=deadline, clock=clock)
        envs = await _list_all_pages(
            client,
            atespace=atespace,
            page_size=_SELECTOR_PAGE_SIZE,
            label_selector=selector,
            deadline=deadline,
            clock=clock,
        )
        matched_ids = list(
            dict.fromkeys(env.id for env in envs if _matches_selector(env, selector))
        )
        return await _delete_matched(
            client,
            atespace=atespace,
            matched_ids=matched_ids,
            dry_run=dry_run,
            concurrency=concurrency,
            delete_timeout_s=delete_timeout_s,
            deadline=deadline,
            clock=clock,
        )

    return await _with_client(endpoint, auth_token, _run, auth_token_file=auth_token_file)


def reap_by_label(
    endpoint: str,
    run_id: str,
    *,
    atespace: str = DEFAULT_ATESPACE,
    owner: str | None = None,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
    dry_run: bool = False,
    concurrency: int = _DEFAULT_REAP_CONCURRENCY,
    delete_timeout_s: float = _DEFAULT_DELETE_TIMEOUT_S,
    deadline_s: float | None = None,
) -> ReapReport:
    """Reap all environments matching ``run_id`` (and optional ``owner``) by label.

    The pre-delete label check inspects the labels returned by ``ListEnvironments``.
    ``DeleteEnvironment`` has no UID precondition, so an environment recreated with the
    same ID between list and delete would be deleted.

    This function does not check that the target owner is dead. Stop the owner before
    calling. ``deadline_s`` bounds ``GetServerInfo``, ``ListEnvironments``, and
    ``DeleteEnvironment`` RPCs. For recovery after a hard kill, reap, call
    :func:`verify_by_label` with ``settle_s`` (recommended ``5.0`` s), and reap again if
    late environments appear.

    Call :func:`reap_by_label_async` instead when inside a running event loop.
    """
    _validate_sync_endpoint(endpoint, "reap_by_label_async")
    # Safe: _with_client creates and closes a fresh Client inside this event loop.
    return asyncio.run(
        reap_by_label_async(
            endpoint,
            run_id,
            atespace=atespace,
            owner=owner,
            auth_token=auth_token,
            auth_token_file=auth_token_file,
            dry_run=dry_run,
            concurrency=concurrency,
            delete_timeout_s=delete_timeout_s,
            deadline_s=deadline_s,
        )
    )


async def reap_snapshots_by_label_async(
    endpoint: str | Client,
    run_id: str,
    *,
    atespace: str = DEFAULT_ATESPACE,
    owner: str | None = None,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
    dry_run: bool = False,
    concurrency: int = _DEFAULT_REAP_CONCURRENCY,
    delete_timeout_s: float = _DEFAULT_DELETE_TIMEOUT_S,
    deadline_s: float | None = None,
    _clock: Callable[[], float] | None = None,
) -> ReapReport:
    """Async counterpart to :func:`reap_snapshots_by_label` (FL-85).

    Accepts an endpoint target string or an existing ``Client``. Do not pass
    ``auth_token`` or ``auth_token_file`` when ``endpoint`` is already a
    ``Client``. Requires the ``"snapshot_policy"`` feature on ``GetServerInfo``
    and raises ``PreflightError`` when it is absent or ``GetServerInfo`` is
    ``UNIMPLEMENTED``.

    Pages ``Client.list_snapshots`` with ``page_size=100`` and
    ``include_internal=False``, checks that every returned snapshot's labels
    contain every selector entry, and deletes matched snapshots with
    ``force=False`` and bounded ``concurrency`` without retrying failures.
    ``DeleteSnapshot`` has no UID precondition, so a snapshot recreated with
    the same ID between list and delete would be deleted. Stop the target owner
    before calling. ``deadline_s`` bounds ``GetServerInfo``, ``ListSnapshots``,
    and ``DeleteSnapshot`` RPCs.
    """
    selector, delete_timeout_s, deadline_s = _validate_reap_by_label_args(
        endpoint,
        run_id,
        atespace=atespace,
        owner=owner,
        auth_token=auth_token,
        auth_token_file=auth_token_file,
        dry_run=dry_run,
        concurrency=concurrency,
        delete_timeout_s=delete_timeout_s,
        deadline_s=deadline_s,
    )

    clock = _clock or time.monotonic
    deadline = clock() + deadline_s if deadline_s is not None else None

    async def _run(client: Client) -> ReapReport:
        await _require_server_feature(
            client,
            "snapshot_policy",
            "snapshot policy",
            deadline=deadline,
            clock=clock,
        )
        snapshots = await _list_all_snapshot_pages(
            client,
            atespace=atespace,
            page_size=_SELECTOR_PAGE_SIZE,
            label_selector=selector,
            deadline=deadline,
            clock=clock,
        )
        latest_by_id: dict[str, SnapshotInfo] = {}
        for snap in snapshots:
            latest_by_id[snap.id] = snap
        matched_ids = [
            sid for sid, snap in latest_by_id.items() if _matches_selector(snap, selector)
        ]

        async def _delete_snapshot(snap_id: str, call_timeout: float) -> None:
            await client.delete_snapshot(
                snap_id, atespace=atespace, force=False, timeout=call_timeout
            )

        return await _delete_matched(
            client,
            atespace=atespace,
            matched_ids=matched_ids,
            dry_run=dry_run,
            concurrency=concurrency,
            delete_timeout_s=delete_timeout_s,
            deadline=deadline,
            clock=clock,
            delete_fn=_delete_snapshot,
        )

    return await _with_client(endpoint, auth_token, _run, auth_token_file=auth_token_file)


def reap_snapshots_by_label(
    endpoint: str,
    run_id: str,
    *,
    atespace: str = DEFAULT_ATESPACE,
    owner: str | None = None,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
    dry_run: bool = False,
    concurrency: int = _DEFAULT_REAP_CONCURRENCY,
    delete_timeout_s: float = _DEFAULT_DELETE_TIMEOUT_S,
    deadline_s: float | None = None,
) -> ReapReport:
    """Reap all snapshots matching ``run_id`` (and optional ``owner``) by label (FL-85).

    Requires ``"snapshot_policy"`` on ``GetServerInfo``, pages
    ``Client.list_snapshots`` with ``page_size=100`` and
    ``include_internal=False``, confirms each snapshot carries every selector
    label, and deletes matched snapshots with ``force=False`` and bounded
    ``concurrency``. ``DeleteSnapshot`` has no UID precondition, so a snapshot
    recreated with the same ID between list and delete would be deleted. Stop
    the target owner before calling.

    Call :func:`reap_snapshots_by_label_async` instead when inside a running
    event loop.
    """
    _validate_sync_endpoint(endpoint, "reap_snapshots_by_label_async")
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise RuntimeError(
            "reap_snapshots_by_label cannot be called from a running event loop; "
            "call reap_snapshots_by_label_async instead"
        )
    # Safe: _with_client creates and closes a fresh Client inside this event loop.
    return asyncio.run(
        reap_snapshots_by_label_async(
            endpoint,
            run_id,
            atespace=atespace,
            owner=owner,
            auth_token=auth_token,
            auth_token_file=auth_token_file,
            dry_run=dry_run,
            concurrency=concurrency,
            delete_timeout_s=delete_timeout_s,
            deadline_s=deadline_s,
        )
    )


async def reap_orphans_async(
    endpoint: str | Client,
    *,
    atespace: str = DEFAULT_ATESPACE,
    alive_runs: Iterable[str] | None = None,
    run_id: str | None = None,
    alive_owners: Iterable[str] | None = None,
    min_age_s: float = _DEFAULT_MIN_AGE_S,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
    dry_run: bool = False,
    concurrency: int = _DEFAULT_REAP_CONCURRENCY,
    delete_timeout_s: float = _DEFAULT_DELETE_TIMEOUT_S,
    deadline_s: float | None = None,
    _clock: Callable[[], float] | None = None,
    _now: Callable[[], datetime] | None = None,
    _on_unmatched_alive: Callable[[tuple[str, ...]], None] | None = None,
) -> ReapReport:
    """Async counterpart to :func:`reap_orphans` accepting an endpoint or existing ``Client``.

    Do not pass ``auth_token`` or ``auth_token_file`` when ``endpoint`` is already a ``Client``.

    The pre-delete label check inspects the labels returned by ``ListEnvironments``.
    ``DeleteEnvironment`` has no UID precondition, so an environment recreated with the
    same ID between list and delete would be deleted.

    Age filtering compares the caller's UTC clock against each environment's server
    ``create_time``. Collect ``alive_runs`` or ``alive_owners`` less than ``min_age_s``
    before calling, and keep clock skew below ``min_age_s``. ``deadline_s`` bounds
    ``GetServerInfo``, ``ListEnvironments``, and ``DeleteEnvironment`` RPCs. For
    recovery after a hard kill, reap, call :func:`verify_by_label_async` with
    ``settle_s`` (recommended ``5.0`` s), and reap again if late environments appear.
    """
    _validate_endpoint(endpoint, auth_token, auth_token_file)
    _validate_atespace(atespace)
    run_mode = alive_runs is not None and run_id is None and alive_owners is None
    owner_mode = alive_runs is None and run_id is not None and alive_owners is not None
    if not (run_mode or owner_mode):
        raise ValidationError(
            "Pass either alive_runs (run mode) or both run_id and alive_owners (owner mode)"
        )
    if run_mode:
        alive_set = _validate_alive_collection(
            "alive_runs", alive_runs, validator=_validate_run_id
        )
        selector: dict[str, str] | None = None
        page_size = _UNFILTERED_PAGE_SIZE
    else:
        _validate_run_id("run_id", run_id)
        alive_set = _validate_alive_collection("alive_owners", alive_owners)
        selector = {FLEET_RUN_ID_LABEL: run_id}  # type: ignore[dict-item]
        page_size = _SELECTOR_PAGE_SIZE

    min_age_s, min_age = _validate_min_age(min_age_s)
    _validate_bool("dry_run", dry_run)
    _validate_positive_int("concurrency", concurrency)
    delete_timeout_s = _validate_finite_float("delete_timeout_s", delete_timeout_s)
    if deadline_s is not None:
        deadline_s = _validate_finite_float("deadline_s", deadline_s)

    clock = _clock or time.monotonic
    deadline = clock() + deadline_s if deadline_s is not None else None
    now = _now() if _now is not None else datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    async def _run(client: Client) -> ReapReport:
        await _require_labels_feature(client, deadline=deadline, clock=clock)
        envs = await _list_all_pages(
            client,
            atespace=atespace,
            page_size=page_size,
            label_selector=selector,
            deadline=deadline,
            clock=clock,
        )
        matched_ids: list[str] = []
        seen_alive: set[str] = set()
        for env in envs:
            env_run = env.labels.get(FLEET_RUN_ID_LABEL, "")
            env_owner = env.labels.get(FLEET_OWNER_LABEL, "")
            if not env_run or not env_owner:
                continue
            if run_mode:
                if env_run in alive_set:
                    seen_alive.add(env_run)
                    continue
            else:
                if env_run != run_id:
                    continue
                if env_owner in alive_set:
                    seen_alive.add(env_owner)
                    continue
            if env.create_time is None:
                continue
            if min_age_s > 0.0:
                create_time = (
                    env.create_time
                    if env.create_time.tzinfo is not None
                    else env.create_time.replace(tzinfo=timezone.utc)
                )
                if now - create_time < min_age:
                    continue
            matched_ids.append(env.id)

        if _on_unmatched_alive is not None:
            unmatched = tuple(sorted(alive_set - seen_alive))
            if unmatched:
                _on_unmatched_alive(unmatched)

        matched_ids = list(dict.fromkeys(matched_ids))
        return await _delete_matched(
            client,
            atespace=atespace,
            matched_ids=matched_ids,
            dry_run=dry_run,
            concurrency=concurrency,
            delete_timeout_s=delete_timeout_s,
            deadline=deadline,
            clock=clock,
        )

    return await _with_client(endpoint, auth_token, _run, auth_token_file=auth_token_file)


def reap_orphans(
    endpoint: str,
    *,
    atespace: str = DEFAULT_ATESPACE,
    alive_runs: Iterable[str] | None = None,
    run_id: str | None = None,
    alive_owners: Iterable[str] | None = None,
    min_age_s: float = _DEFAULT_MIN_AGE_S,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
    dry_run: bool = False,
    concurrency: int = _DEFAULT_REAP_CONCURRENCY,
    delete_timeout_s: float = _DEFAULT_DELETE_TIMEOUT_S,
    deadline_s: float | None = None,
) -> ReapReport:
    """Sweep orphaned fleet-labeled environments while sparing live runs or owners.

    The pre-delete label check inspects the labels returned by ``ListEnvironments``.
    ``DeleteEnvironment`` has no UID precondition, so an environment recreated with the
    same ID between list and delete would be deleted.

    Age filtering compares the caller's UTC clock against each environment's server
    ``create_time``. Collect ``alive_runs`` or ``alive_owners`` less than ``min_age_s``
    before calling, and keep clock skew below ``min_age_s``. ``deadline_s`` bounds
    ``GetServerInfo``, ``ListEnvironments``, and ``DeleteEnvironment`` RPCs. For
    recovery after a hard kill, reap, call :func:`verify_by_label` with ``settle_s``
    (recommended ``5.0`` s), and reap again if late environments appear.

    Call :func:`reap_orphans_async` instead when inside a running event loop.
    """
    _validate_sync_endpoint(endpoint, "reap_orphans_async")
    # Safe: _with_client creates and closes a fresh Client inside this event loop.
    return asyncio.run(
        reap_orphans_async(
            endpoint,
            atespace=atespace,
            alive_runs=alive_runs,
            run_id=run_id,
            alive_owners=alive_owners,
            min_age_s=min_age_s,
            auth_token=auth_token,
            auth_token_file=auth_token_file,
            dry_run=dry_run,
            concurrency=concurrency,
            delete_timeout_s=delete_timeout_s,
            deadline_s=deadline_s,
        )
    )


async def verify_by_label_async(
    endpoint: str | Client,
    run_id: str,
    *,
    atespace: str = DEFAULT_ATESPACE,
    owner: str | None = None,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
    settle_s: float = _DEFAULT_VERIFY_SETTLE_S,
    poll_s: float = _DEFAULT_VERIFY_POLL_S,
    _clock: Callable[[], float] | None = None,
    _sleep: Callable[[float], Awaitable[None]] | None = None,
) -> TeardownReport:
    """Async counterpart to :func:`verify_by_label` accepting an endpoint or existing ``Client``.

    Do not pass ``auth_token`` or ``auth_token_file`` when ``endpoint`` is already a ``Client``.

    Returned environments are filtered against the selector labels before reporting
    survivors. For recovery after a hard kill, run :func:`reap_by_label_async`, call
    ``verify_by_label_async`` with ``settle_s`` (recommended ``5.0`` s), and reap again
    if late environments appear. ``GetServerInfo`` and ``ListEnvironments`` calls have
    no built-in RPC timeout. Wrap this coroutine in ``asyncio.wait_for`` to bound an
    unresponsive server.
    """
    _validate_endpoint(endpoint, auth_token, auth_token_file)
    _validate_atespace(atespace)
    _validate_run_id("run_id", run_id)
    if owner is not None:
        validate_label_value("owner", owner)
    settle_s = _validate_finite_float("settle_s", settle_s, allow_zero=True)
    poll_s = _validate_finite_float("poll_s", poll_s)

    clock = _clock or time.monotonic
    sleep = _sleep or asyncio.sleep
    selector: dict[str, str] = {FLEET_RUN_ID_LABEL: run_id}
    if owner is not None:
        selector[FLEET_OWNER_LABEL] = owner

    async def _run(client: Client) -> TeardownReport:
        await _require_labels_feature(client)
        end = clock() + settle_s if settle_s > 0.0 else 0.0
        while True:
            read_started = clock()
            envs = await _list_all_pages(
                client,
                atespace=atespace,
                page_size=_SELECTOR_PAGE_SIZE,
                label_selector=selector,
                deadline=None,
                clock=clock,
            )
            matched = [e for e in envs if _matches_selector(e, selector)]
            if matched:
                seen: set[str] = set()
                unique_envs: list[EnvironmentInfo] = []
                for e in matched:
                    if e.id not in seen:
                        seen.add(e.id)
                        unique_envs.append(e)
                surviving = tuple(e.id for e in unique_envs)
                by_status: dict[EnvironmentStatus, int] = {}
                for e in unique_envs:
                    by_status[e.status] = by_status.get(e.status, 0) + 1
                return TeardownReport(
                    checked=len(surviving),
                    surviving=surviving,
                    by_status=by_status,
                )
            if settle_s == 0.0 or read_started >= end:
                return TeardownReport(checked=0)
            remaining = end - clock()
            if remaining > 0.0:
                await sleep(min(poll_s, remaining))

    return await _with_client(endpoint, auth_token, _run, auth_token_file=auth_token_file)


def verify_by_label(
    endpoint: str,
    run_id: str,
    *,
    atespace: str = DEFAULT_ATESPACE,
    owner: str | None = None,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
    settle_s: float = _DEFAULT_VERIFY_SETTLE_S,
    poll_s: float = _DEFAULT_VERIFY_POLL_S,
) -> TeardownReport:
    """Verify no environments matching ``run_id`` (and optional ``owner``) remain.

    Returned environments are filtered against the selector labels before reporting
    survivors. For recovery after a hard kill, run :func:`reap_by_label`, call
    ``verify_by_label`` with ``settle_s`` (recommended ``5.0`` s), and reap again if
    late environments appear. ``GetServerInfo`` and ``ListEnvironments`` calls have no
    built-in RPC timeout. Use :func:`verify_by_label_async` with ``asyncio.wait_for``
    when a wall-clock bound is needed against an unresponsive server.

    Call :func:`verify_by_label_async` instead when inside a running event loop.
    """
    _validate_sync_endpoint(endpoint, "verify_by_label_async")
    # Safe: _with_client creates and closes a fresh Client inside this event loop.
    return asyncio.run(
        verify_by_label_async(
            endpoint,
            run_id,
            atespace=atespace,
            owner=owner,
            auth_token=auth_token,
            auth_token_file=auth_token_file,
            settle_s=settle_s,
            poll_s=poll_s,
        )
    )
