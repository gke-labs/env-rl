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

"""Environment labels and label_selector against the fake API."""

from __future__ import annotations

import pytest

from ate_env_rl import EnvironmentStatus
from ate_env_rl.errors import FailedPreconditionError, InvalidArgumentError


async def test_labels_create_get_and_set_time_to_live(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    assert "labels" in (await client.server_info()).features

    labels = {"run": "r1", "stage": "train", "flag": ""}
    env = await client.create("env-1", labels=labels, time_to_live=120)
    assert dict(fakes.environments.last_create_request.labels) == labels

    info = await env.info()
    assert info.labels == labels
    assert (await client.get("env-1")).labels == labels
    # EnvironmentInfo stays hashable even with non-empty labels.
    assert hash(info) == hash(await client.get("env-1"))

    # set_time_to_live (set/move and clear) preserves labels.
    moved = await env.set_time_to_live(3600)
    assert moved.labels == labels
    assert moved.expire_time is not None
    cleared = await env.set_time_to_live(None)
    assert cleared.labels == labels
    assert cleared.expire_time is None


async def test_labels_list_selector_paging_and_statuses(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    await client.create("env-4", labels={"run": "r1", "stage": "train"})
    await client.create("env-1", labels={"run": "r1", "stage": "train", "flag": ""})
    await client.create("env-3", labels={"run": "r1", "stage": "eval"})
    await client.create("env-2", labels={"run": "r1", "stage": "train"})
    await client.create("env-5", labels={"run": "r2", "stage": "train"})
    await client.create("env-other", atespace="other", labels={"run": "r1", "stage": "train"})
    await client.create("env-plain")

    # Multi-key exact filtering and empty-string value vs absent key.
    page = await client.list_environments(label_selector={"run": "r1", "stage": "train"})
    assert [e.id for e in page.environments] == ["env-1", "env-2", "env-4"]
    assert page.next_page_token == ""

    flag_page = await client.list_environments(label_selector={"flag": ""})
    assert [e.id for e in flag_page.environments] == ["env-1"]

    other_page = await client.list_environments(atespace="other", label_selector={"run": "r1"})
    assert [e.id for e in other_page.environments] == ["env-other"]

    # ID-based paging with page_size and next_page_token.
    p1 = await client.list_environments(label_selector={"run": "r1"}, page_size=2)
    assert [e.id for e in p1.environments] == ["env-1", "env-2"]
    assert p1.next_page_token == "env-2"
    p2 = await client.list_environments(
        label_selector={"run": "r1"}, page_size=2, page_token=p1.next_page_token
    )
    assert [e.id for e in p2.environments] == ["env-3", "env-4"]
    assert p2.next_page_token == ""

    # Status filter combined with label_selector preserves next_page_token.
    await client.suspend("env-3")
    await client.suspend("env-4")
    fp1 = await client.list_environments(
        label_selector={"run": "r1"},
        page_size=2,
        statuses=[EnvironmentStatus.SUSPENDED],
    )
    assert fp1.environments == ()
    assert fp1.next_page_token == "env-2"
    fp2 = await client.list_environments(
        label_selector={"run": "r1"},
        page_size=2,
        page_token=fp1.next_page_token,
        statuses=[EnvironmentStatus.SUSPENDED],
    )
    assert [e.id for e in fp2.environments] == ["env-3", "env-4"]
    assert fp2.next_page_token == ""

    # Non-DNS-label page_token (e.g. an opaque Substrate cursor) is InvalidArgument.
    with pytest.raises(InvalidArgumentError):
        await client.list_environments(label_selector={"run": "r1"}, page_token="eyJvZmZzZXQiOjF9")


async def test_labels_refused_without_store(fake_stack):
    client, fakes = fake_stack
    assert "labels" not in (await client.server_info()).features

    with pytest.raises(FailedPreconditionError):
        await client.create("env-off", labels={"run": "r1"})
    assert ("ate-env", "env-off") not in fakes.environments.environments

    with pytest.raises(FailedPreconditionError):
        await client.list_environments(label_selector={"run": "r1"})


@pytest.mark.parametrize(
    "bad",
    [
        {f"k{i:02d}": "v" for i in range(33)},
        {"": "v"},
        {"a" * 64: "v"},
        {"bad\nkey": "v"},
        {"café": "v"},
        {"k": "x" * 257},
        # 129 runes (under 256 chars) but 258 UTF-8 bytes (over 256-byte limit).
        {"k": "é" * 129},
    ],
)
async def test_labels_invalid_arguments(fake_stack, bad):
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    with pytest.raises(InvalidArgumentError):
        await client.create("bad-env", labels=bad)
    with pytest.raises(InvalidArgumentError):
        await client.list_environments(label_selector=bad)


async def test_oversized_key_and_page_token_are_truncated_over_grpc(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    for bad_key, want_bytes, want_prefix in [
        ("a" * 20_000, "20000 bytes", "a" * 63 + "..."),
        ("é" * 32, "64 bytes", "é" * 31 + "..."),
    ]:
        with pytest.raises(InvalidArgumentError) as create_exc:
            await client.create("e-long", labels={bad_key: "v"})
        create_msg = str(create_exc.value)
        assert want_bytes in create_msg
        assert want_prefix in create_msg
        assert len(create_msg) < 512

        with pytest.raises(InvalidArgumentError) as list_key_exc:
            await client.list_environments(label_selector={bad_key: "v"})
        list_key_msg = str(list_key_exc.value)
        assert want_bytes in list_key_msg
        assert want_prefix in list_key_msg
        assert len(list_key_msg) < 512

        with pytest.raises(InvalidArgumentError) as token_exc:
            await client.list_environments(label_selector={"run": "r1"}, page_token=bad_key)
        token_msg = str(token_exc.value)
        assert want_bytes in token_msg
        assert want_prefix in token_msg
        assert len(token_msg) < 512
