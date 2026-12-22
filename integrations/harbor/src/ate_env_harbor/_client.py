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

"""One ``ate_env_rl.Client`` per (endpoint, token) per event loop.

Harbor runs every trial of a job as an asyncio task on one loop, thus a job
at ``-n 50`` shares one gRPC channel instead of opening fifty. The channel
is bound to the loop it was created on, which is why the loop is part of
the key. ``server_features`` reads the server's features once per client.
``close_all`` is registered with ``atexit`` and closes what it can.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import os

import grpc
from ate_env_rl import Client, RpcError

_TOKEN_FILE_ENV = "SUBSTRATE_ENV_AUTH_TOKEN_FILE"
_Key = tuple[str, str | None, str | None, int]
_clients: dict[_Key, tuple[Client, asyncio.AbstractEventLoop]] = {}
# One read of server_info().features per shared client; trials that start
# together await the same read, and a failed read is retried by the next call.
_features: dict[_Key, asyncio.Task[frozenset[str]]] = {}
# The bound on one read; a hung read would otherwise hold every later start.
_FEATURES_TIMEOUT = 15.0


def _cache_key(endpoint: str, token: str | None, loop: asyncio.AbstractEventLoop) -> _Key:
    token_file = (
        (os.environ.get(_TOKEN_FILE_ENV) or "").strip() or None if token is None else None
    )
    return (endpoint, token, token_file, id(loop))


def shared_client(endpoint: str, token: str | None) -> Client:
    """The shared client for ``endpoint`` and ``token`` on the running loop."""
    loop = asyncio.get_running_loop()
    # Loops come and go (asyncio.run per preflight, per test); drop the
    # entries of closed ones so the cache does not grow with them.
    for stale in [k for k, (_, bound) in _clients.items() if bound.is_closed()]:
        del _clients[stale]
        _features.pop(stale, None)
    key = _cache_key(endpoint, token, loop)
    entry = _clients.get(key)
    if entry is None:
        entry = (Client(endpoint, auth_token=token), loop)
        _clients[key] = entry
    return entry[0]


async def server_features(endpoint: str, token: str | None) -> frozenset[str]:
    """The features of the server at ``endpoint``, read once per shared client.

    A server from before GetServerInfo lists none.
    """
    client = shared_client(endpoint, token)
    key = _cache_key(endpoint, token, asyncio.get_running_loop())
    read = _features.get(key)
    if read is None or (read.done() and (read.cancelled() or read.exception() is not None)):
        read = asyncio.ensure_future(_read_features(client))
        # Retrieve a failure even when every waiter was cancelled.
        read.add_done_callback(lambda t: t.cancelled() or t.exception())
        _features[key] = read
    # A cancelled caller must not cancel the read the other trials await.
    return await asyncio.shield(read)


async def _read_features(client: Client) -> frozenset[str]:
    try:
        info = await asyncio.wait_for(client.server_info(), _FEATURES_TIMEOUT)
    except RpcError as e:
        if e.code == grpc.StatusCode.UNIMPLEMENTED:
            return frozenset()
        raise
    return frozenset(info.features)


async def close_current_loop_clients() -> None:
    """Close the clients bound to the running loop (tests call this)."""
    loop = asyncio.get_running_loop()
    for key in [k for k, (_, bound) in _clients.items() if bound is loop]:
        client, _ = _clients.pop(key)
        _features.pop(key, None)
        with contextlib.suppress(Exception):
            await client.close()


def close_all() -> None:
    """Best effort at interpreter exit: close channels whose loop still runs tasks."""
    for client, loop in list(_clients.values()):
        if loop.is_closed() or loop.is_running():
            continue
        with contextlib.suppress(Exception):
            loop.run_until_complete(client.close())
    _clients.clear()
    _features.clear()


atexit.register(close_all)
