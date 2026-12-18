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

import builtins
import os
from enum import Enum
from pathlib import Path

import pytest

from ate_env_rl.config import FleetConfig, SecretStr, ValidationError


def test_unknown_fields_are_rejected():
    # Previously silently dropped by pydantic (e.g. the NeMo/TML doc snippets).
    with pytest.raises(ValidationError, match="warm_pool_size"):
        FleetConfig(warm_pool_size=64)
    with pytest.raises(ValidationError, match="warmpool_replicas"):
        FleetConfig.from_dict({"backend": "mock", "warmpool_replicas": 4})


@pytest.mark.parametrize("kwargs", [
    {"batch_size": 0},
    {"max_concurrent": 0},
    {"max_warmpool_replicas": -1},
    {"acquire_timeout_s": 0},
    {"backend": "kubernetes"},  # only substrate and mock supported
    {"tenancy": "Bad_Name"},
    {"tenancy": "-leading-dash"},
    {"strategy": "rolling"},
    {"data_plane": "invalid_plane"},
    {"grpc_endpoint": "{actor}.svc:50051"},  # unknown field
])
def test_invalid_values_are_rejected(kwargs):
    with pytest.raises(ValidationError):
        FleetConfig(**kwargs)


def test_template_and_image_templates_configured():
    cfg = FleetConfig(template="my-tmpl", image_templates={"python:3.11": "tmpl-python"})
    assert cfg.template == "my-tmpl"
    assert cfg.image_templates["python:3.11"] == "tmpl-python"


def test_auth_token_is_secret_and_round_trips():
    cfg = FleetConfig(auth_token="s3cr3t")
    assert "s3cr3t" not in repr(cfg)
    assert "s3cr3t" not in str(cfg.model_dump())
    # model_dump() -> from_dict() is how configs are shipped to Ray workers.
    again = FleetConfig.from_dict(cfg.model_dump())
    assert again.auth_token.get_secret_value() == "s3cr3t"


def test_ca53_fleet_config_auth_token_file_validation_and_round_trip(monkeypatch):
    """CA-53: FleetConfig normalizes auth_token_file without I/O and rejects conflicts or bad inputs."""
    assert FleetConfig().auth_token_file is None

    class _PathEnum(str, Enum):
        TOK = "/nonexistent/token/path"

    class _FalsyStr(str):
        def __bool__(self) -> bool:
            return False

    class _StrPathLike:
        def __init__(self, path: str) -> None:
            self._path = path

        def __fspath__(self) -> str:
            return self._path

    class _BytesPathLike:
        def __fspath__(self) -> bytes:
            return b"/tmp/token"

    class _IntPathLike:
        def __fspath__(self):
            return 123

    class _RaisingPathLike:
        def __fspath__(self):
            raise TypeError("bad fspath")

    def _forbid_io(*args, **kwargs):
        raise AssertionError("FleetConfig must not perform filesystem I/O at construction")

    with monkeypatch.context() as mp:
        mp.setattr(os, "stat", _forbid_io)
        mp.setattr(builtins, "open", _forbid_io)

        for raw in (
            "/nonexistent/token/path",
            Path("/nonexistent/token/path"),
            _StrPathLike("/nonexistent/token/path"),
            _PathEnum.TOK,
            _FalsyStr("/nonexistent/token/path"),
            _StrPathLike(_PathEnum.TOK),
        ):
            cfg = FleetConfig(auth_token_file=raw)
            assert cfg.auth_token_file == "/nonexistent/token/path"
            assert type(cfg.auth_token_file) is str
            dumped = cfg.to_dict()
            assert dumped["auth_token_file"] == "/nonexistent/token/path"
            assert type(dumped["auth_token_file"]) is str
            round_tripped = FleetConfig.from_dict(dumped)
            assert round_tripped.auth_token_file == "/nonexistent/token/path"
            assert round_tripped.auth_token is None

        # Conflict with auth_token (including empty strings, SecretStr(""), and bad auth_token_file).
        for tok, file_arg in (
            ("s3cr3t", "/tmp/token"),
            ("", "/tmp/token"),
            (SecretStr("s3cr3t"), "/tmp/token"),
            (SecretStr(""), "/tmp/token"),
            ("s3cr3t", ""),
            ("s3cr3t", 123),
        ):
            with pytest.raises(ValidationError, match="auth_token.*auth_token_file"):
                FleetConfig(auth_token=tok, auth_token_file=file_arg)  # type: ignore[arg-type]

        # Invalid types and empty path.
        for bad in (
            b"/tmp/token",
            bytearray(b"/tmp/token"),
            123,
            _BytesPathLike(),
            _IntPathLike(),
            _RaisingPathLike(),
            "",
            _StrPathLike(""),
        ):
            with pytest.raises(ValidationError, match="auth_token_file"):
                FleetConfig(auth_token_file=bad)  # type: ignore[arg-type]
