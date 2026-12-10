# Plan: per-task egress policies in the Python fleet

Status: proposal, 2026-12-01, checked against `main` at `e69bcfc8`. The criteria are rows FL-20 to
FL-35 of [acceptance-criteria.md](./acceptance-criteria.md). All rows are met: FL-20 and FL-21 by
#111, FL-30 by #110, FL-22 to FL-29 and FL-34 by #133, FL-31 by #153 (completing FL-27 and FL-35),
and FL-32 and FL-33 by #155. Issues: #44, #48. It builds on the
[per-environment egress plan](../egress-policy/README.md) (`EG-1` to `EG-16`, met) and leaves the
server-wide default to the default policy plan of #49.

## 1. Goal

- CUJ 1: As a trainer whose tasks need different hosts (one task installs from PyPI, another clones
  from GitHub), I should be able to give each `Task` its egress policy, so that each sandbox reaches
  only the hosts its task needs.
- CUJ 2: As a trainer that warms pools, I should get warm sandboxes that already enforce the task's
  policy on their first command, so that the first `pip install` neither fails nor reaches more than
  the policy allows.
- CUJ 3: As a harness with an agent phase and a verifier phase, I should be able to change the
  policy of a sandbox I hold, so that the verifier runs with less network.
- CUJ 4: As a grader on R2E-Gym, I should get a grading environment with no network unless I ask for
  one, so that grading cannot fetch a fix.
- CUJ 5: As a caller who sets no policy, I should see no change outside R2E-Gym grading (CUJ 4).

## 2. What the code does today

- `Task` has `id`, `image`, `metadata` and `template`. It has no egress field.
- `SubstrateBackendDriver._acquire_internal` claims a warm actor from `_warm_paused_pool`, keyed by
  `(template_id, rootfs_image)`, or cold-creates one with `Client.create`. Neither path passes
  `egress_policy`. The warm fill (`_warm_pool_internal`) calls `create` the same way and then
  `suspend`.
- A warm create that fails with anything other than `NotFoundError` or `FailedPreconditionError` is
  logged and skipped, and the pool stays short. A cold create retries such an error 4 times and then
  raises `SandboxStartError`.
- `release_async(recycle=True)` suspends the actor and appends it to the pool of its instance's
  `(template_id, rootfs_image)`. `_make_instance` builds every instance (warm claim, cold create,
  owned warm actors).
- `unwarm_pool(template, None)` drains every pool of the template. An image mapped through
  `image_templates` has `rootfs_image` None.
- `Client.create(egress_policy=)`, `Client.set_egress_policy`, `Client.get_egress_policy`,
  `Env.set_egress_policy` and `Env.egress_policy` exist (`EG-16`). An environment created without a
  policy has none, and Substrate denies all of its egress. #49 plans a server default that the
  server writes on such a create.
- `SandboxHandle` reaches its environment through its runtime (`SubstrateEnvClientRuntime` wraps an
  `Env`). It has no egress method. `SandboxHandle.recycle` calls the backend's
  `release(recycle=True)` itself, besides `SandboxFleet.recycle`.
- `plan()`, `FleetPlan.for_image`, `image_counts`, `warm_images`, `warm_image`, `set_pool_replicas`,
  `unwarm_image`, `pool_size`, `acquired_count`, `_warm_targets` and `wait_pools_ready` key
  everything by image. `LookaheadWarmer` reads `acquired_count(image)` and calls
  `set_pool_replicas(image, n)`. The `run()` strategies (`sliding`, `pipelined`) call
  `warm_images(batch)` and `unwarm_image(image)` per window.
- `AsyncSandboxFleet` wraps a `SandboxFleet` but has its own `_acquire_task`, `warm_images`,
  `_warm_many`, `set_pool_replicas` and `unwarm_image`.
- `fresh_eval_env` acquires the grading environment with `fleet.acquire(handle.task)`, from the same
  pool as the task.

## 3. Design

### Effective policy

A task's effective policy is `Task.egress_policy` when set, else `FleetConfig.egress_policy` when
set, else none. With none, the fleet sends no `egress_policy`, and the server applies its default
(#49) or Substrate denies all egress. An explicit fleet default overrides the server default because
it is an explicit policy on the create. A task cannot ask for the server default while the fleet
default is set.

A caller acquires with another policy by acquiring a copy of the task,
`dataclasses.replace(task, egress_policy=P)`. `acquire` gains no keyword.

### Policy key

The pool key of an effective policy is a canonical `EgressPolicy`:

- `http` ports default to `(80,)` and `https` ports to `(443,)`, as the server stores them
  (`EG-13`).
- Port numbers and the hostnames of each rule are sorted. Rules are sorted by their deterministic
  proto serialization, since `EgressRule` is not orderable.

Building the key converts the policy to the proto, so a rule that the client refuses (more than one
protocol, `ValueError`) fails at acquire or warm time, before any create.

`EgressPolicy` and its parts are frozen dataclasses of tuples, so the canonical value is hashable
and is the key. Two policies with the same rules in any order get the same key, close to the set
comparison #49 proposes for `matches_server_default` (`EG-J`). Two policies that allow the same
hosts with different rule shapes (one rule with two hostnames, or two rules) get different keys.
They then use separate pools, which costs warm replicas and is never wrong. No policy keys as
`None`, and a policy with no rules (deny-all) keys as `EgressPolicy()`. The two differ because a
server default can allow hosts.

### Warm pools per policy

The Substrate backend keys `_warm_paused_pool`, `_pool_gens` and `_warm_inflight` by
`(template_id, rootfs_image, policy_key)`. The warm fill sends the policy on each `create`, so the
policy exists before the actor's first wake (`EG-2`). A claim takes a sandbox only from the pool of
the task's key and makes no egress call. `unwarm_pool` and `resize_pool` with a policy act on that
one key, also when `rootfs_image` is None. With `egress_policy=None` (including when the fleet omits
it for a no-policy pool), `unwarm_pool(template, None)` also matches only `policy_key is None`,
leaving pools that have a policy untouched even for an `image_templates`-mapped image
(`rootfs_image=None`).

The fleet does not set the policy on claim. A claimed actor that wakes right after a set can run
with the old policy for about the gateway's cache TTL plus 4 seconds (14 seconds with the default
`--egress-policy-cache-ttl`), and its DNS relay can answer from the old policy for about 7 seconds
([enforcement plan](../egress-policy/enforcement.md#substrate-v100)). A first `pip install` in that
window fails under a stale deny, or reaches hosts it should not under a stale allow.

`BackendDriver.acquire`, `warm_pool`, `resize_pool`, `unwarm_pool` and `pool_size` take an
`egress_policy` keyword. The fleet passes it only when the key is not None, so a custom driver
without the keyword keeps working for tasks without a policy (while
`SubstrateBackendDriver.unwarm_pool` with `egress_policy=None` matches only `policy_key is None`).
`_make_instance` takes the policy, and `RawSandboxInstance` records it on every path (warm claim,
cold create, owned warm actors), so a recycle finds the pool. `MockBackendDriver` takes the keyword
and keys its counters by policy. Its pools are counters that a claim does not take from, so the pool
rows are tested on `SubstrateBackendDriver` with a fake client, as `test_warm_pool_accounting.py`
does.

### Fleet API

- `image_counts` stays per image. A new internal count per image and effective key sizes the pools,
  and `plan()` makes one `PlanEntry` per image and effective key, with a new `egress_policy` field.
  A task whose own policy equals the fleet default shares the default's entry. Sizing shares
  `max_concurrent` among the entries as it shares it among images today. `setup()` warms each
  entry's pool with its policy. `FleetPlan.for_image(image, egress_policy=None)` returns the entry
  of that key, resolving `None` to `FleetConfig.egress_policy` when set (matching `pool_size` and
  `warm_image`).
- `warm_images`, `warm_image`, `set_pool_replicas`, `unwarm_image`, `pool_size` and `acquired_count`
  take an `egress_policy` keyword. `None` means the fleet default (or no policy), so a fleet that
  sets no policy calls them as today. `warm_images` without `replicas` sizes the pools from the
  count of that key.
- `_warm_targets` is keyed by image and policy key. `wait_pools_ready` keeps one entry per image. It
  waits until each pool of the image holds its target. The entry's `ready` sums each pool's ready
  count capped at its target (None when any pool cannot tell), and `target` sums the targets, so
  `met` holds only when each pool is met.
- `LookaheadWarmer(fleet, egress_policy=P)` sizes only the pools of `P`. A trainer with several
  policies runs one warmer per policy.
- The `run()` strategies warm and unwarm, per window, the pool of each image and effective key among
  the window's tasks. The fleet keeps the task count of each pool as tasks load and are added, so a
  window's warm builds no key of the loaded tasks. Those counts read each task at `load_tasks` and
  `add_tasks`, so a change to a loaded task needs a new `load_tasks`. They warm through
  `warm_images`, so a caller that wraps it still sees each window: one call for a window of one key,
  as before, and for a window of several keys one call per policy and replica count, with the pools
  sized together. Those calls run in parallel, up to `warm_parallelism` pools at once.

### Recycle

`recycle` returns a sandbox to the pool of its effective policy. The driver computes the key once,
before the create or the claim, and keeps it on `RawSandboxInstance.egress_policy_key`: a key
computed again at release would follow a list in the caller's policy object that changed after the
create, and a later claim would get a sandbox with more access than its policy permits. A sandbox
whose policy was changed through `SandboxHandle.set_egress_policy` or `set_egress_policy_async` is
deleted instead: its policy no longer matches its pool, and restoring the pool's policy before the
next claim has the same propagation window as a set on claim. The handle marks itself changed before
the RPC, so a set that raises after the server stored the policy still counts. This holds for
`SandboxFleet.recycle`, `AsyncSandboxFleet.recycle`, `SandboxHandle.recycle` and
`SandboxHandle.recycle_async` (covering both `_release_sync` and `_release_async`), and the fleet
records the delete as a `release` phase. A change made outside the handle (with
`Client.set_egress_policy`, or with `handle.runtime.set_egress_policy`, which skips the handle) is
not seen. The handle docs say so.

### Per-phase changes

`SandboxHandle.set_egress_policy(policy)` and `get_egress_policy()`, with `_async` forms, call the
runtime, which calls `Env.set_egress_policy` and `Env.egress_policy`. Both return the stored policy
with the port defaults (the set in an `EgressPolicyUpdate`) and raise the client's errors. A runtime
without egress support raises `NotImplementedError`. A set returns once the policy is stored, and a
running sandbox applies it within seconds. `wait=True` of the
[enforcement plan](../egress-policy/enforcement.md) (`EG-46`) waits until the access the change
removes is enforced.

### Refused policies

A server that refuses the policy (an invalid rule, or a server that predates the field) answers
`InvalidArgumentError` and creates nothing. For a create that sends a policy, both create paths add
`InvalidArgumentError` to the errors that fail at once: the cold create raises `SandboxStartError`
after one call, and the warm fill raises it instead of logging each actor, because every create of
the pool would fail the same way. A create without a policy keeps today's handling (CUJ 5), since an
unpinned image is also `InvalidArgumentError` and a strategy's warm call would then stop the run.

### R2E-Gym grading

`fresh_eval_env` takes an `egress_policy` keyword whose default is `EgressPolicy()` (deny-all). It
acquires `dataclasses.replace(handle.task, egress_policy=...)`. Grading applies a patch and runs the
tests, which need no network. A grade that can fetch could download a fix, so the safe default is no
network. The grading environment does not inherit the task's policy: an agent phase often needs
PyPI, and grading should not.

This changes callers who set no policy: their grading environment comes from the deny-all pool
instead of the task's pool, and cold-creates unless that pool is warm. A trainer warms it with
`warm_image(image, egress_policy=EgressPolicy())`. A caller who wants today's behavior passes
`egress_policy=None`, which acquires `handle.task` unchanged (preserving
`handle.task.egress_policy`) rather than calling
`dataclasses.replace(handle.task, egress_policy=None)`.

### Async fleet

`AsyncSandboxFleet` gets the `egress_policy` keyword on `warm_images`, `warm_image`,
`set_pool_replicas`, `unwarm_image`, `pool_size` and `acquired_count` (`wait_pools_ready` keeps one
entry per image across all warmed pools and takes no `egress_policy` keyword). Its own `setup`,
`_warm_pool_for_template`, `_acquire_task`, `warm_images`, `_warm_many`, `set_pool_replicas` and
`unwarm_image` bodies in `async_fleet.py` thread `egress_policy` and the policy key as the sync ones
do.

## 4. Decisions

- **EF-A:** The policy is per task (`Task.egress_policy`), sent on create.
- **EF-B:** Warm pools are keyed by policy, and the policy is written at fill. The fleet never sets
  it on claim.
- **EF-C:** The policy key is the canonical `EgressPolicy` (port defaults applied, everything
  sorted).
- **EF-D:** `FleetConfig.egress_policy` is the default for tasks without one. It overrides the
  server default.
- **EF-E:** A recycle deletes a sandbox whose policy the handle changed.
- **EF-F:** R2E-Gym grading defaults to deny-all, also for tasks without a policy.

## 5. Out of scope

- A `Task.egress_policy` read from a dict task source (`load_tasks(image_field=...)`). Callers build
  `Task` objects.
- A wait for enforcement on `SandboxHandle.set_egress_policy` (enforcement plan).
- The server default (#49).
- E2B and Harbor network mappings (#47).

## 6. Pull requests

| Pull request | Content                                                                                         | After |
| ------------ | ----------------------------------------------------------------------------------------------- | ----- |
| this         | This plan and FL-20 to FL-35                                                                    |       |
| 1            | Policy key, `Task.egress_policy` on a cold create (FL-20, FL-21)                                | this  |
| 2            | `SandboxHandle` egress methods (FL-30)                                                          | this  |
| 3            | Pools per policy, plan, warm API, recycle, refused policies, strategies (FL-22 to FL-29, FL-34) | 1, 2  |
| 4            | `FleetConfig.egress_policy` (FL-31)                                                             | 3     |
| 5            | `fresh_eval_env` deny-all and `LookaheadWarmer` per policy (FL-32, FL-33)                       | 3     |

Each pull request adds the `AsyncSandboxFleet` tests of its rows (FL-35).

Pull request 3 replaces the interim of #111, where a task with a policy always cold-created and a
recycle deleted its sandbox, with the pools keyed by policy.
