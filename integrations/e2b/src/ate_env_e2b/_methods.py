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

"""The mapped methods of ``Sandbox`` and ``AsyncSandbox``.

Each function here is one public method of the SDK class. It runs in the
thread of the caller: it binds the arguments to the SDK's signature, refuses
what the class cannot honour, captures caller location for warnings, reads the
settings, and returns a coroutine of ``_core``. ``install`` puts them on a
class; the sync class passes a ``run`` that runs the coroutine on its
background loop, and the async class returns the coroutine to ``await``.

The couplings to the SDK are here: its constructor, ``ConnectionConfig`` and
``SandboxInfo``. All are public names of ``e2b``.
"""

from __future__ import annotations

import dataclasses
import datetime
from collections.abc import Awaitable, Callable
from typing import Any

import e2b
from ate_env_rl import EnvironmentInfo
from e2b import ConnectionConfig, SandboxInfo, SandboxState
from packaging.version import Version

from . import _core, _metadata, _network, _timeout
from ._settings import Settings
from ._surface import (
    ALLOWED_OPTS,
    PAGINATOR_ALLOWED,
    PAGINATOR_INHERITED,
    bind,
    dual,
    guard,
    sdk_base,
)

# The envd that integrations/e2b/layer builds. The SDK reads it only to pick
# between old and new envd calls; its newest threshold is 0.6.4.
ENVD_VERSION = Version("0.10.2")

# The API key and the API address of each ConnectionConfig. The class maps or
# refuses each SDK method that calls E2B's API; a path it missed gets no key
# and a name that never resolves (RFC 6761), not the E2B_API_KEY of the program.
UNUSED_API_KEY = "unused"
UNUSED_DOMAIN = "ate-env-e2b.invalid"


@dataclasses.dataclass(frozen=True)
class _State:
    """What a sandbox object keeps for its later calls."""

    settings: Settings
    request_timeout: float | None
    create_timeout: int | None = None


def _config(settings: Settings, env_id: str, values: dict[str, Any]) -> ConnectionConfig:
    """The SDK's connection configuration of one call; raises as the SDK
    does for an option value that it refuses (``http_version="3"``)."""
    return ConnectionConfig(
        domain=UNUSED_DOMAIN,
        debug=False,
        api_key=UNUSED_API_KEY,
        api_url=f"http://{UNUSED_DOMAIN}",
        sandbox_url=settings.sandbox_url,
        extra_sandbox_headers=settings.proxy_headers(env_id),
        request_timeout=values.get("request_timeout"),
        http_version=values.get("http_version"),
        logger=values.get("logger"),
    )


def _attach(
    cls: type,
    settings: Settings,
    env_id: str,
    values: dict[str, Any],
    *,
    create_timeout: int | None = None,
) -> Any:
    """Builds the SDK object for an environment, with no call to it."""
    sandbox = cls(
        sandbox_id=env_id,
        sandbox_domain=None,
        envd_version=ENVD_VERSION,
        envd_access_token=None,
        traffic_access_token=None,
        connection_config=_config(settings, env_id, values),
    )
    sandbox._ate = _State(settings, values.get("request_timeout"), create_timeout)
    return sandbox


def _target(sandbox: Any, values: dict[str, Any]) -> tuple[Settings, str, float | None]:
    """The settings, the environment and the request_timeout of one call.

    Each form of each method checks the options of the call as the SDK
    does, also a form that builds no sandbox object from them.
    """
    if sandbox is None:
        settings = Settings.from_env(values.get("sandbox_url"))
        env_id, request_timeout = values["sandbox_id"], values.get("request_timeout")
    else:
        state = getattr(sandbox, "_ate", None) or _State(Settings.from_env(), None)
        settings = state.settings.with_sandbox_url(values.get("sandbox_url"))
        env_id, request_timeout = sandbox.sandbox_id, values.get("request_timeout")
        if request_timeout is None:
            request_timeout = state.request_timeout
    _config(settings, env_id, values)
    return settings, env_id, request_timeout


def create(cls: type, _sandbox: None, args: tuple, kwargs: dict[str, Any]) -> Awaitable[Any]:
    values = bind(sdk_base(cls), "create", args, kwargs)
    timeout = _timeout.validate_timeout(values["timeout"], allow_none=True, what="create")
    caller = _timeout.caller_location() if timeout is not None else _timeout.UNKNOWN_CALLER
    settings = Settings.from_env(values.get("sandbox_url"))
    _config(settings, "", values)  # an option the SDK refuses creates nothing
    labels = _metadata.validate_metadata(values["metadata"])
    egress = _network.plan(values["allow_internet_access"], values["network"])

    async def go() -> Any:
        env_id = await _core.create(
            settings,
            values["template"],
            values["envs"],
            values.get("request_timeout"),
            egress,
            labels,
            timeout=timeout,
            caller=caller,
        )
        try:
            return _attach(cls, settings, env_id, values, create_timeout=timeout)
        except BaseException as e:
            await _core.discard(settings, env_id, e)
            raise

    return go()


def connect(cls: type, sandbox: Any, args: tuple, kwargs: dict[str, Any]) -> Awaitable[Any]:
    values = bind(sdk_base(cls), "connect", args, kwargs, class_form=sandbox is None)
    timeout = _timeout.validate_timeout(values["timeout"], allow_none=True, what="connect")
    caller = _timeout.caller_location() if timeout is not None else _timeout.UNKNOWN_CALLER
    settings, env_id, request_timeout = _target(sandbox, values)
    create_timeout: int | None = None
    if sandbox is None:
        sandbox = _attach(cls, settings, env_id, values)
    else:
        state = getattr(sandbox, "_ate", None)
        create_timeout = state.create_timeout if state is not None else None

    async def go() -> Any:
        await _core.resume(
            settings,
            env_id,
            request_timeout,
            timeout=timeout,
            create_timeout=create_timeout,
            caller=caller,
        )
        return sandbox

    return go()


def set_timeout(cls: type, sandbox: Any, args: tuple, kwargs: dict[str, Any]) -> Awaitable[None]:
    values = bind(sdk_base(cls), "set_timeout", args, kwargs, class_form=sandbox is None)
    timeout = _timeout.validate_timeout(values["timeout"], allow_none=False, what="set_timeout")
    assert timeout is not None
    caller = _timeout.caller_location()
    settings, env_id, request_timeout = _target(sandbox, values)
    return _core.set_timeout(settings, env_id, timeout, request_timeout, caller=caller)


def _sandbox_info(env_id: str, info: EnvironmentInfo) -> SandboxInfo:
    epoch = datetime.datetime.fromtimestamp(0, datetime.UTC)
    no_deadline = datetime.datetime.max.replace(tzinfo=datetime.UTC)
    known = dict(
        sandbox_id=env_id,
        template_id=info.template.name if info.template else "",
        metadata=_metadata.strip_internal_labels(info.labels),
        started_at=info.create_time if info.create_time is not None else epoch,
        end_at=info.expire_time if info.expire_time is not None else no_deadline,
        state=SandboxState.PAUSED if info.status in _core.PAUSED else SandboxState.RUNNING,
        cpu_count=0,
        memory_mb=0,
        envd_version=str(ENVD_VERSION),
        volume_mounts=[],
    )
    # None for each other field, also one that a newer SDK adds.
    return SandboxInfo(**{f.name: known.get(f.name) for f in dataclasses.fields(SandboxInfo)})


def get_info(cls: type, sandbox: Any, args: tuple, kwargs: dict[str, Any]) -> Awaitable[Any]:
    values = bind(sdk_base(cls), "get_info", args, kwargs, class_form=sandbox is None)
    settings, env_id, request_timeout = _target(sandbox, values)

    async def go() -> SandboxInfo:
        return _sandbox_info(env_id, await _core.info(settings, env_id, request_timeout))

    return go()


def _simple(name: str, call: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
    """A method that is one call of the core with no result to build."""

    def method(cls: type, sandbox: Any, args: tuple, kwargs: dict[str, Any]) -> Awaitable[Any]:
        values = bind(sdk_base(cls), name, args, kwargs, class_form=sandbox is None)
        return call(*_target(sandbox, values))

    return method


def update_network(cls: type, sandbox: Any, args: tuple, kwargs: dict[str, Any]) -> Awaitable[None]:
    values = bind(sdk_base(cls), "update_network", args, kwargs, class_form=sandbox is None)
    settings, env_id, request_timeout = _target(sandbox, values)
    egress = _network.plan_update(values["network"])  # a shape that does not map sends nothing
    return _core.update_network(settings, env_id, request_timeout, egress)


def _is_running(cls: type, sandbox: Any, args: tuple, kwargs: dict[str, Any]) -> Awaitable[bool]:
    if sandbox is None:
        raise TypeError("is_running() is a method of a sandbox object")
    return _core.is_running(*_target(sandbox, bind(sdk_base(cls), "is_running", args, kwargs)))


def _get_host(cls: type, sandbox: Any, args: tuple, kwargs: dict[str, Any]) -> str:
    if sandbox is None:
        raise TypeError("get_host() is a method of a sandbox object")
    values = bind(sdk_base(cls), "get_host", args, kwargs)
    state = getattr(sandbox, "_ate", None) or _State(Settings.from_env(), None)
    return state.settings.host_for_port(sandbox.sandbox_id, values["port"])


METHODS: dict[str, Callable[..., Awaitable[Any]]] = {
    "connect": connect,
    "set_timeout": set_timeout,
    "get_info": get_info,
    "is_running": _is_running,
    "pause": _simple("pause", _core.pause),
    "beta_pause": _simple("beta_pause", _core.pause),
    "kill": _simple("kill", _core.kill),
    "update_network": update_network,
}


@dataclasses.dataclass
class _ListState:
    """Pagination state kept on ``paginator._ate`` without touching SDK private names."""

    settings: Settings
    opts: dict[str, Any]
    run: Callable[[Awaitable[Any]], Any]
    has_next: bool
    next_token: str | None


def _prepare_next_items(
    paginator: Any, args: tuple, kwargs: dict[str, Any]
) -> tuple[Settings, float | None, dict[str, str] | None, tuple, int, str]:
    state: _ListState = paginator._ate
    if not state.has_next:
        raise Exception("No more items to fetch")
    call_values = bind(
        sdk_base(type(paginator)),
        "next_items",
        args,
        kwargs,
        allowed_args=PAGINATOR_ALLOWED["next_items"],
    )
    merged = dict(state.opts)
    merged.update({k: v for k, v in call_values.items() if k in ALLOWED_OPTS and v is not None})
    settings = state.settings.with_sandbox_url(merged.get("sandbox_url"))
    _config(settings, "", merged)
    request_timeout = merged.get("request_timeout")
    _core.limit(request_timeout, _core.SHORT_TIMEOUT_S)
    label_selector, statuses, page_size, page_token = _metadata.plan_list(
        paginator.query, paginator.limit, state.next_token, paginator.order
    )
    return settings, request_timeout, label_selector, statuses, page_size, page_token


async def _fetch_page(
    paginator: Any,
    settings: Settings,
    request_timeout: float | None,
    label_selector: dict[str, str] | None,
    statuses: tuple,
    page_size: int,
    page_token: str,
) -> list[SandboxInfo]:
    page = await _core.list_environments(
        settings,
        request_timeout,
        page_size=page_size,
        page_token=page_token,
        statuses=statuses,
        label_selector=label_selector,
    )
    items = [_sandbox_info(env.id, env) for env in page.environments]
    state: _ListState = paginator._ate
    state.next_token = page.next_page_token or None
    state.has_next = bool(page.next_page_token)
    return items


class _SandboxPaginator(e2b.SandboxPaginator):
    @property
    def has_next(self) -> bool:
        return self._ate.has_next

    @property
    def next_token(self) -> str | None:
        return self._ate.next_token

    def next_items(self, *args: Any, **kwargs: Any) -> list[SandboxInfo]:
        prepared = _prepare_next_items(self, args, kwargs)
        return self._ate.run(_fetch_page(self, *prepared))


class _AsyncSandboxPaginator(e2b.AsyncSandboxPaginator):
    @property
    def has_next(self) -> bool:
        return self._ate.has_next

    @property
    def next_token(self) -> str | None:
        return self._ate.next_token

    async def next_items(self, *args: Any, **kwargs: Any) -> list[SandboxInfo]:
        prepared = _prepare_next_items(self, args, kwargs)
        return await _fetch_page(self, *prepared)


guard(_SandboxPaginator, e2b.SandboxPaginator, inherited=PAGINATOR_INHERITED, label="SandboxPaginator")
guard(
    _AsyncSandboxPaginator,
    e2b.AsyncSandboxPaginator,
    inherited=PAGINATOR_INHERITED,
    label="AsyncSandboxPaginator",
)


def install(run: Callable[[Awaitable[Any]], Any]) -> Callable[[type], type]:
    """A class decorator: the mapped methods, and a refusal for the rest."""

    def decorate(cls: type) -> type:
        base = sdk_base(cls)

        def create_(c: type, *args: Any, **kwargs: Any) -> Any:
            return run(create(c, None, args, kwargs))

        create_.__name__, create_.__doc__ = "create", base.create.__doc__
        cls.create = classmethod(create_)

        def list_(c: type, *args: Any, **kwargs: Any) -> Any:
            values = bind(sdk_base(c), "list", args, kwargs)
            settings = Settings.from_env(values.get("sandbox_url"))
            _config(settings, "", values)
            _core.limit(values.get("request_timeout"), _core.SHORT_TIMEOUT_S)
            _metadata.plan_list(
                values["query"], values["limit"], values["next_token"], values.get("order")
            )
            pag_cls = (
                _SandboxPaginator if issubclass(sdk_base(c), e2b.Sandbox) else _AsyncSandboxPaginator
            )
            pag = pag_cls(
                query=values["query"],
                limit=values["limit"],
                next_token=values["next_token"],
                order=values.get("order"),
            )
            creation_opts = {k: v for k, v in values.items() if k in ALLOWED_OPTS and v is not None}
            pag._ate = _ListState(
                settings=settings,
                opts=creation_opts,
                run=run,
                has_next=True,
                next_token=values["next_token"],
            )
            return pag

        list_.__name__, list_.__doc__ = "list", base.list.__doc__
        cls.list = classmethod(list_)

        cls.get_host = dual("get_host", _get_host, lambda v: v)

        for name, method in METHODS.items():
            setattr(cls, name, dual(name, method, run))
        guard(cls, base)
        return cls

    return decorate
