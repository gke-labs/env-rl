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

"""What the classes take from the SDK: public names only, and nothing by default.

Each public name of the SDK classes is mapped, inherited on purpose or
refused. A method or an argument that a newer SDK adds is refused at run
time; the tests here simulate both.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import pathlib
import subprocess
import sys

import e2b
import pytest
from ate_env_rl import EnvironmentStatus
from e2b import SandboxException

import ate_env_e2b
from ate_env_e2b import AsyncSandbox, Sandbox, _metadata, _methods, _surface
from ate_env_e2b._surface import (
    ALLOWED,
    INHERITED,
    PAGINATOR_ALLOWED,
    PAGINATOR_INHERITED,
    bind,
    guard,
)

CLASSES = [(Sandbox, e2b.Sandbox), (AsyncSandbox, e2b.AsyncSandbox)]
REFUSED_DOC = r"not supported on ate-env; see integrations/e2b/README\.md"

# The control plane is ate-env-api.
MAPPED = set(ALLOWED)
# Refused: what guard() finds at e2b 2.65.
REFUSED = {
    "download_url",
    "upload_url",
    "fork",
    "create_snapshot",
    "list_snapshots",
    "delete_snapshot",
    "get_metrics",
    "get_mcp_url",
    "get_mcp_token",
}
# Refused names that a newer e2b adds, where the installed SDK has them: the
# lock and the drift job run different versions.
NEWER_REFUSED = {"set_paused_retention"}  # e2b 2.67
REFUSED |= {name for name in NEWER_REFUSED if hasattr(e2b.Sandbox, name)}
CONTEXT = {"__enter__", "__exit__", "__aenter__", "__aexit__"}


def _own(cls: type) -> set[str]:
    """What the class body and its decorator define; of the dunder names only
    the ones that would override the SDK's constructor or context manager."""
    sdk_dunders = CONTEXT | {"__init__", "__new__", "__getattr__", "__getattribute__"}
    return {name for name in vars(cls) if not name.startswith("__") or name in sdk_dunders}


@pytest.mark.parametrize(("cls", "base"), CLASSES)
def test_each_public_name_of_the_sdk_class_is_mapped_inherited_or_refused(cls, base):
    public = {name for name in dir(base) if not name.startswith("_")}
    assert public == MAPPED | REFUSED | (INHERITED - CONTEXT)
    assert not (MAPPED & REFUSED or MAPPED & INHERITED or REFUSED & INHERITED)
    # The class defines the mapped and the refused names, and nothing else.
    assert _own(cls) == MAPPED | REFUSED


@pytest.mark.parametrize(("cls", "base"), CLASSES)
def test_the_class_overrides_no_private_name_of_the_sdk(cls, base):
    own = _own(cls)
    assert not {name for name in own if name.startswith("_")}
    # The private names of the SDK class, and its constructor.
    private = {name for name in dir(base) if name.startswith("_") and not name.startswith("__")}
    assert len(private) > 20
    for name in private | {"__init__"}:
        assert inspect.getattr_static(cls, name) is inspect.getattr_static(base, name), name
    # What a sandbox object keeps of its own does not shadow one either.
    assert "_ate" not in dir(base)


def test_the_package_uses_public_names_of_the_sdk_only():
    """E2B-80: each import from e2b is `from e2b import <public name>` or `import e2b`,
    and no attribute that starts with `_` is read from an SDK object."""
    paginator_privates = {
        name
        for pag_cls in (e2b.SandboxPaginator, e2b.AsyncSandboxPaginator)
        for name in (*dir(pag_cls), *vars(pag_cls()))
        if name.startswith("_") and not name.startswith("__")
    }
    private_of_the_sdk = (
        {
            name
            for base in (e2b.Sandbox, e2b.AsyncSandbox, e2b.ConnectionConfig)
            for name in dir(base)
            if name.startswith("_") and not name.startswith("__")
        }
        | paginator_privates
        | {"class_method_variant", "_envd_api"}
    )
    assert {"_envd_api", "_resolve_api_params", "_cls_kill", "_create"} <= private_of_the_sdk
    assert {"_update_pagination", "_has_next", "_next_token", "_opts"} <= private_of_the_sdk
    sources = sorted(pathlib.Path(ate_env_e2b.__file__).parent.glob("*.py"))
    assert len(sources) >= 6
    for source in sources:
        for node in ast.walk(ast.parse(source.read_text())):
            where = f"{source.name}:{getattr(node, 'lineno', 0)}"
            if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "e2b":
                assert node.module == "e2b", f"{where}: from {node.module} import ..."
                for alias in node.names:
                    assert not alias.name.startswith("_") and alias.name in e2b.__all__, where
            if isinstance(node, ast.Import):
                assert not any(a.name.startswith("e2b.") for a in node.names), where
            if isinstance(node, ast.Attribute | ast.Name):
                name = node.attr if isinstance(node, ast.Attribute) else node.id
                assert name not in private_of_the_sdk, f"{where}: {name}"
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert node.value not in private_of_the_sdk, f"{where}: {node.value!r}"


@pytest.mark.parametrize(("cls", "base"), CLASSES)
@pytest.mark.parametrize("name", sorted(REFUSED))
def test_a_refused_method_raises_in_the_class_form_and_names_the_document(cls, base, name):
    with pytest.raises(SandboxException, match=REFUSED_DOC):
        getattr(cls, name)("e2b-0123456789ab")


@pytest.mark.parametrize(("cls", "base"), CLASSES)
def test_a_method_that_a_newer_sdk_adds_is_refused_and_not_inherited(cls, base, monkeypatch):
    def teleport(self_or_id, *args, **kwargs):
        raise AssertionError("the SDK's method ran: it would call E2B's API")

    monkeypatch.setattr(base, "teleport", teleport, raising=False)
    monkeypatch.setattr(base, "teleport_all", classmethod(teleport), raising=False)
    monkeypatch.setattr(base, "region", "eu", raising=False)  # data is not a method

    # As the import of the package does it, with the newer SDK installed.
    @ate_env_e2b._methods.install(lambda awaitable: awaitable)
    class Newer(base):
        pass

    assert set(_own(Newer)) == MAPPED | REFUSED | {"teleport", "teleport_all"}
    for call in (Newer.teleport, Newer.teleport_all):
        with pytest.raises(SandboxException, match=REFUSED_DOC):
            call("e2b-0123456789ab")
    assert Newer.region == "eu"
    # guard() names what it refused, and leaves a mapped method alone.
    assert guard(type("Again", (cls,), {}), base) == ["teleport", "teleport_all"]


@pytest.mark.parametrize(("cls", "base"), CLASSES)
@pytest.mark.parametrize("name", sorted(MAPPED))
def test_an_argument_that_a_newer_sdk_adds_is_refused_when_it_has_a_value(
    cls, base, name, monkeypatch
):
    signature = inspect.signature(getattr(base, name))
    keyword_only, var_keyword = inspect.Parameter.KEYWORD_ONLY, inspect.Parameter.VAR_KEYWORD
    parameters = list(signature.parameters.values())
    newer = signature.replace(
        parameters=[
            *(p for p in parameters if p.kind is not var_keyword),
            inspect.Parameter("region", keyword_only, default=None),
            inspect.Parameter("tier", keyword_only, default="standard"),
            *(p for p in parameters if p.kind is var_keyword),
        ]
    )
    # The public signature of the SDK's method is what bind() reads.
    monkeypatch.setattr(_surface.inspect, "signature", lambda method: newer)

    # The arguments that the method requires: update_network's network, set_timeout's timeout.
    required: dict[str, object] = {}
    if name == "update_network":
        required = {"network": {"allow_internet_access": False}}
    elif name == "set_timeout":
        required = {"timeout": 60}
    elif name == "get_host":
        required = {"port": 8080}
    assert bind(base, name, (), required)["tier"] == "standard"
    assert bind(base, name, (), {**required, "region": None, "tier": "standard"})["region"] is None
    for kwargs in ({**required, "region": "eu"}, {**required, "tier": "fast"}):
        with pytest.raises(SandboxException, match=rf"{name}\((region|tier)=.*{REFUSED_DOC}"):
            bind(base, name, (), kwargs)
        if name not in ("is_running", "get_host"):  # they have no class form
            args = () if name in ("create", "list") else ("e2b-0123456789ab",)
            with pytest.raises(SandboxException, match=REFUSED_DOC):
                getattr(cls, name)(*args, **kwargs)


@pytest.mark.parametrize(("cls", "base"), CLASSES)
def test_the_refusal_table_names_only_arguments_of_the_sdk_signatures(cls, base):
    for name, allowed in ALLOWED.items():
        parameters = inspect.signature(getattr(base, name)).parameters
        extra = set(_surface.CLASS_FORM_ONLY.get(name, ()))
        assert set(allowed) <= set(parameters) | extra, name
        assert "opts" in parameters or name in ("is_running", "get_host"), name
    assert set(_surface.ALLOWED_OPTS) <= set(e2b.ApiParams.__annotations__)


def test_bind_binds_as_the_sdk_does_in_both_forms():
    assert bind(e2b.Sandbox, "connect", (60,), {})["timeout"] == 60
    values = bind(e2b.Sandbox, "connect", ("e2b-1", 60, None), {}, class_form=True)
    assert (values["sandbox_id"], values["timeout"], values["logger"]) == ("e2b-1", 60, None)
    assert bind(e2b.Sandbox, "kill", (), {"sandbox_id": "e2b-1"}, class_form=True) == {
        "sandbox_id": "e2b-1"
    }
    # As Python does for a call that does not fit the signature.
    with pytest.raises(TypeError):
        bind(e2b.Sandbox, "kill", ("e2b-1",), {})
    with pytest.raises(TypeError):
        bind(e2b.Sandbox, "kill", (), {}, class_form=True)


def test_the_package_exports_exist_in_e2b():
    for name in ate_env_e2b.__all__:
        if name not in ("Sandbox", "AsyncSandbox", "TimeoutNotEnforcedWarning"):
            assert getattr(ate_env_e2b, name) is getattr(e2b, name), name


def test_paginator_and_query_surface(monkeypatch):
    """E2B-80: paginator public names, no private overrides, and query/state surface."""
    assert "list" in ALLOWED and "metadata" in ALLOWED["create"]
    assert set(e2b.SandboxState) == {e2b.SandboxState.RUNNING, e2b.SandboxState.PAUSED}
    running = set(_metadata.RUNNING_STATUSES)
    paused = set(_metadata.PAUSED_STATUSES)
    excluded = {EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING}
    assert running | paused | excluded == set(EnvironmentStatus)
    assert running.isdisjoint(paused) and running.isdisjoint(excluded) and paused.isdisjoint(excluded)
    assert {f.name for f in dataclasses.fields(e2b.SandboxQuery)} == {
        "metadata",
        "state",
        "started_after",
        "template",
    }

    for sub_cls, base_cls in (
        (_methods._SandboxPaginator, e2b.SandboxPaginator),
        (_methods._AsyncSandboxPaginator, e2b.AsyncSandboxPaginator),
    ):
        assert {n for n in dir(base_cls) if not n.startswith("_")} == {
            "has_next",
            "next_token",
            "next_items",
        }
        assert set(vars(base_cls())) >= {"query", "limit", "order"}
        assert {n for n in vars(base_cls()) if not n.startswith("_")} == {
            "query",
            "limit",
            "order",
        }
        private = {n for n in dir(base_cls) if n.startswith("_") and not n.startswith("__")}
        for name in private | {"__init__"}:
            assert inspect.getattr_static(sub_cls, name) is inspect.getattr_static(base_cls, name), name
        assert "_ate" not in dir(base_cls) and "_ate" not in vars(base_cls())

        def added_method(self, *args, **kwargs):
            raise AssertionError("SDK paginator method ran")

        monkeypatch.setattr(base_cls, "extra_page", added_method, raising=False)
        newer_cls = type(f"Newer{base_cls.__name__}", (sub_cls,), {})
        assert guard(
            newer_cls, base_cls, inherited=PAGINATOR_INHERITED, label=base_cls.__name__
        ) == ["extra_page"]
        with pytest.raises(SandboxException, match=rf"{base_cls.__name__}\.extra_page is {REFUSED_DOC}"):
            newer_cls().extra_page()

        sig = inspect.signature(base_cls.next_items)
        params = list(sig.parameters.values())
        kw = inspect.Parameter.KEYWORD_ONLY
        vk = inspect.Parameter.VAR_KEYWORD
        newer_sig = sig.replace(
            parameters=[
                *(p for p in params if p.kind is not vk),
                inspect.Parameter("cursor_mode", kw, default=None),
                *(p for p in params if p.kind is vk),
            ]
        )
        monkeypatch.setattr(_surface.inspect, "signature", lambda _m: newer_sig)
        with pytest.raises(SandboxException, match=rf"next_items\(cursor_mode='fast'\).*{REFUSED_DOC}"):
            bind(base_cls, "next_items", (), {"cursor_mode": "fast"}, allowed_args=PAGINATOR_ALLOWED["next_items"])
        monkeypatch.undo()

    @dataclasses.dataclass
    class NewerQuery(e2b.SandboxQuery):
        region: str | None = None

    monkeypatch.setenv("SUBSTRATE_ENV_API", "127.0.0.1:7777")
    with pytest.raises(SandboxException, match=rf"SandboxQuery\.region='eu'.*{REFUSED_DOC}"):
        Sandbox.list(query=NewerQuery(region="eu"))

    script = (
        "import e2b, pytest\n"
        "def extra_page(self, *args, **kwargs):\n"
        "    raise AssertionError('SDK paginator method ran')\n"
        "e2b.SandboxPaginator.extra_page = extra_page\n"
        "e2b.AsyncSandboxPaginator.extra_page = extra_page\n"
        "from ate_env_e2b import _methods\n"
        "for cls, label in ((_methods._SandboxPaginator, 'SandboxPaginator'), "
        "(_methods._AsyncSandboxPaginator, 'AsyncSandboxPaginator')):\n"
        "    with pytest.raises(e2b.SandboxException, "
        "match=rf'{label}\\.extra_page is not supported on ate-env; see integrations/e2b/README\\.md'):\n"
        "        cls().extra_page()\n"
    )
    subprocess.run([sys.executable, "-c", script], check=True)
