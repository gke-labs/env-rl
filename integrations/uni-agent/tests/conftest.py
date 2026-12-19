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

import pytest

from ._stack import Fakes, serve_fakes

__all__ = ["Fakes", "fake_stack", "serve_fakes"]


@pytest.fixture(autouse=True)
def _clear_ambient_substrate_env(monkeypatch):
    """Keep host SUBSTRATE_ENV_AUTH_TOKEN* and SUBSTRATE_ENV_TLS_* variables from affecting hermetic tests."""
    for name in (
        "SUBSTRATE_ENV_AUTH_TOKEN",
        "SUBSTRATE_ENV_AUTH_TOKEN_FILE",
        "SUBSTRATE_ENV_TLS_CA_FILE",
        "SUBSTRATE_ENV_TLS_SERVER_NAME",
        "SUBSTRATE_ENV_TLS_CLIENT_CERT",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
async def fake_stack():
    """An in-process grpc.aio server with the fake services, plus a Client bound to it."""
    async with serve_fakes() as stack:
        yield stack
