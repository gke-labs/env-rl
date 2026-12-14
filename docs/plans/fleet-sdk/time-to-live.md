# Plan: time to live and renewal on fleet environments

Status: proposal, 2026-12-09, checked against `main` at `3d004b32`. The criteria are rows FL-36 to
FL-52 of [acceptance-criteria.md](./acceptance-criteria.md). Decisions `TL-A` to `TL-H` are
proposals until the review. Issue: #132. It builds on the server time to live and deadline sweep of
[environment-metadata.md](../ate-env-api/environment-metadata.md) (`EM-9` to `EM-16`, #36).

## Goal

A caller sets a time to live `T` on `FleetConfig`. The Python fleet passes `T` on every environment
create and renews each environment while it owns it, so a hard kill leaves no leaked environments
after the deadline.

In the worst case after a hard kill (`SIGKILL` or node preemption), an environment stays alive for
at most `T` plus one server sweep interval (`envstore.SweepInterval`, 30 s) plus delete time. One
sweep deletes up to 16 environments concurrently until its 30 s context ends. Environments that the
sweep does not finish before that 30 s context ends wait for the next sweep.

- CUJ 1: As a trainer on preemptible workers, I should be able to set a fleet time to live, so that
  environments from a hard-killed process expire after the deadline.
- CUJ 2: As a trainer with long rollouts and warm pools, I should have the fleet renew owned
  environments, so that live or pooled sandboxes stay alive while it runs.
- CUJ 3: As an operator running without the environment store, I should get one clear error before
  creates start, instead of one error per rollout.
- CUJ 4: As a caller who leaves the time to live unset, I should see no change in RPCs, store
  writes, or custom driver compatibility.

## Background

Currently, when a process running a Python fleet is hard-killed (`SIGKILL` or a node preemption),
every environment it created stays until someone deletes it. We saw this on Tunix: after a hard kill
of a rollout worker, its environments remained minutes later and held a worker slot. This means that
a long training run loses capacity with each crash or preemption.

The fleet's existing cleanup paths do not cover a hard kill:

- Exit hooks (`FL-5` to `FL-7`) run only with `FleetConfig.exit_hooks=True` (default `False`), on
  `SandboxFleet` only, and at interpreter exit or `SIGINT`/`SIGTERM`.
- `teardown()` and `teardown(verify=True)` (`FL-18`, `FL-19`) work from ids held in process memory,
  which are lost with the process.
- Cross-process reap by label (#137): server-side labels (`CreateEnvironmentRequest.labels` and
  `label_selector`, issue #29) landed in #144, but the Python fleet does not send labels yet (#148
  plans fleet labeling and reap by label).

However, `ate-env-api` already supports an environment time to live (#36). An environment created
with `time_to_live` receives `expire_time = create_time + time_to_live`, and
`SetEnvironmentTimeToLive` moves `expire_time` to the server's call time plus `time_to_live`. Each
replica sweeps expired environments every `envstore.SweepInterval` (30 s) in any status (`RUNNING`,
`SUSPENDED`, `PAUSED`). The store is opt-in (`--environment-store=configmaps`), and its Kubernetes
client defaults to `defaultEnvironmentStoreQPS` (50) and `defaultEnvironmentStoreBurst` (100).

What the Python code does today:

- `Client.create`, `Client.set_time_to_live`, and `Client.server_info` already expose server time to
  live and the `time_to_live` feature (`EM-16`). `Client.set_time_to_live` takes no `timeout`
  argument.
- `FleetConfig` has no time to live field. `SubstrateBackendDriver` calls `Client.create` without
  `time_to_live` in `acquire_async` and `warm_pool_async`.
- Both create paths wrap `FailedPreconditionError` from `Client.create` into a `SandboxStartError`
  whose message blames a missing `ActorTemplate`.
- `SandboxFleet.__init__` and `AsyncSandboxFleet.__init__` are synchronous and make no RPCs.
  `AsyncSandboxFleet` binds its gRPC clients lazily to the caller's loop.

`SubstrateBackendDriver` tracks live actors in `_owned_actors` and idle warm actors in
`_warm_paused_pool` (keyed by `(template_id, rootfs_image, egress_policy_key)` since #133, with
fleet default policies from #153). Two lifecycle windows leave an actor out of `_owned_actors`:
`release_async(recycle=True)` pops the actor while `suspend()` runs (for all recycled sandboxes,
including those with an egress policy), and `warm_pool_async` (for both `wait=True` and
`wait=False`) inserts warm actors only after `suspend()` finishes. In `acquire_async`, a warm claim
whose `get()` returns `NotFoundError` drops the actor from `_owned_actors` without calling
`delete()`.

## Design

### Configuration

`FleetConfig` gains `time_to_live_s: float | None = None`, matching its `*_s` duration convention
(`acquire_timeout_s`, `ready_timeout_s`, `step_timeout_s`).

- `FleetConfig.__init__` validates `time_to_live_s` synchronously. It raises `ValidationError` for a
  bool, non-number, `NaN`, infinity, or value below `MIN_TIME_TO_LIVE_S`.
- `MIN_TIME_TO_LIVE_S` is a module constant set to `90.0` seconds (three times
  `envstore.SweepInterval`, which is 30 s).
- With `time_to_live_s` unset (`None`), the fleet sends no `time_to_live` on `CreateEnvironment`,
  skips the feature check, and starts no renewal task.
- With `time_to_live_s` set, `SubstrateBackendDriver` sends it on cold creates (`acquire_async`) and
  warm-pool creates (`warm_pool_async`, across egress policies), and `MockBackendDriver` records it.

The Python client holds a copy of `envstore.SweepInterval` (30 s) in `MIN_TIME_TO_LIVE_S`. If the
server sweep interval ever changes, both constants must change together.

We choose `90.0` s as the floor constant because `ate-env-api` sweeps deadlines every 30 s and each
environment renews every `T / 3`. At `T = 90` s, one renewal interval equals one sweep interval. A
lower floor would renew faster than the server sweeps, adding ConfigMap writes without meaningfully
faster cleanup. The floor does not need to exceed `ready_timeout_s` (180 s) because
`CreateEnvironment` returns the suspended actor before boot waits begin, so the renewal loop already
covers `ready_timeout_s`.

In steady state, a renewal at `t0` sets `expire_time = t0 + T`. Without retries inside the interval,
the next scheduled renewals at `t0 + T / 3`, `t0 + 2T / 3`, and `t0 + T` leave `T / 3` (30 s) after
one missed renewal and 0 s after two, racing the sweep on the third attempt. In order to tolerate an
outage up to nearly `2T / 3` in steady state, a failed renewal retries with jittered, capped backoff
inside the interval (see Cadence, retries, and concurrency below).

### Unsupported server check and driver contract

A server without `--environment-store=configmaps` refuses every `CreateEnvironment` that carries
`time_to_live` with `FailedPrecondition`. In order to fail once with a clear error instead of once
per rollout, the fleet checks server support before creating environments.

The check does not run in `SandboxFleet.__init__` or `AsyncSandboxFleet.__init__`. Both constructors
are synchronous and make no RPCs, and `AsyncSandboxFleet` binds its driver's gRPC clients lazily to
the caller's running event loop.

- When `time_to_live_s` is set, `preflight()` and `setup()` check server support before any create
  or warm runs.
- When both were skipped, the first cold create or warm (`acquire`, `warm_image`, `warm_images`,
  `set_pool_replicas`) runs the check before creating anything.
- Once the check passes, later creates reuse the result without repeating `GetServerInfo`.

On `SubstrateBackendDriver`, the check calls `GetServerInfo` and verifies that `time_to_live` is in
`features`. If it is missing, or if an older server answers `UNIMPLEMENTED`, the check raises
`PreflightError` naming `--environment-store=configmaps`. If the server restarts without the store
after the upfront check has already passed, a subsequent `FailedPreconditionError` from
`CreateEnvironment` whose error mentions the environment store or `time_to_live` raises
`SandboxStartError` with that store message instead of blaming a missing `ActorTemplate`.

Treating `UNIMPLEMENTED` as a failure differs from `FL-3`, which marks image and placement checks
`skipped` on `UNIMPLEMENTED`. We do this because silently skipping here would start a run with no
hard-kill cleanup. When `time_to_live_s` is set, `preflight_report()` adds a `time_to_live` check:

- If `connectivity` fails, `time_to_live` is marked `skipped` (matching `image:*` and `placement`).
- Otherwise `time_to_live` is `ok` or `failed` (never `skipped` on `UNIMPLEMENTED`), and
  `preflight_report(strict=True)` raises `PreflightError` naming it when failed.
- `preflight_report()` calls only `check_time_to_live` (or `check_time_to_live_async`) and never
  calls `configure_time_to_live` or mutates driver state.

#### Driver contract

`BackendDriver` adds two non-abstract methods so existing subclasses keep working:

```python
class BackendDriver(ABC):
    def check_time_to_live(self) -> None:
        """Verify that the backend and server support environment TTL."""
        raise NotImplementedError(f"{type(self).__name__} does not support time_to_live_s")

    def configure_time_to_live(self, time_to_live_s: float) -> None:
        """Enable TTL creation and background renewal on this driver."""
        raise NotImplementedError(f"{type(self).__name__} does not support time_to_live_s")
```

- Async-capable drivers (such as `SubstrateBackendDriver`) also provide
  `async def check_time_to_live_async(self) -> None`. `AsyncSandboxFleet` discovers it via
  `hasattr`, falling back to `asyncio.to_thread` on `check_time_to_live`, matching how
  `async_fleet.py` calls other `*_async` methods.
- Built-in drivers (`SubstrateBackendDriver` and `MockBackendDriver`) implement both methods and
  also accept optional `time_to_live_s: float | None = None` in `__init__`. Both `__init__` and
  `configure_time_to_live` validate `time_to_live_s` with the same rule as `FleetConfig` (raising
  `ValidationError` for a bool, non-number, `NaN`, infinity, or value below `MIN_TIME_TO_LIVE_S`).
  When a fleet calls `configure_time_to_live(time_to_live_s)`, that value overrides any
  `time_to_live_s` passed to the driver's `__init__`. When `FleetConfig.time_to_live_s` is `None`,
  the fleet calls neither method, and a built-in driver constructed with its own `time_to_live_s`
  keeps that value and runs its own `GetServerInfo` check lazily before its first create or warm.
- Fleet `__init__` never calls `check_time_to_live` or `configure_time_to_live` on an injected
  driver. Instead, when `time_to_live_s` is set, `preflight()`, `setup()`, and the first create or
  warm check `hasattr` for both methods, call `check_time_to_live` (or `check_time_to_live_async`),
  and then call `configure_time_to_live(time_to_live_s)`. `preflight_report()` checks `hasattr` and
  calls only `check_time_to_live` (or `check_time_to_live_async`).
- Both a `BackendDriver` subclass that does not override these methods (raising
  `NotImplementedError`) and a duck-typed driver that defines neither attribute (matching
  `fleet.py`'s `hasattr` convention for optional methods) keep working when `time_to_live_s` is
  unset, and raise `PreflightError` (or report a failed `time_to_live` check in
  `preflight_report()`) when `time_to_live_s` is set.

### Ownership and the renewal set

How does the renewal loop know which environments the fleet owns?

2 options were considered:

- OwnedMap: Scan `SubstrateBackendDriver._owned_actors` on each renewal tick.
- RenewalSet: Keep a dedicated set of environment ids in the driver, updated at create return and
  before delete.

| **Properties ↓ Option →**                                        | **OwnedMap**                                                                     | **RenewalSet**                                                                       |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| **Covers warm `suspend()` and recycle `suspend()`?**             | No. An actor is absent from `_owned_actors` during both windows.                 | Yes. The id enters when `create()` returns and stays across `suspend()`.             |
| **Covers pooled environments without reading warm pool queues?** | Partial. Relies on warm actors staying in `_owned_actors` on every pool path.    | Yes. Pooled and active ids follow one membership rule.                               |
| **Stops renewing before `DeleteEnvironment` is sent?**           | Partial. Drained warm actors stay in `_owned_actors` until their deletes finish. | Yes. The id leaves just before the delete is sent.                                   |
| **Decoupled from claim and reap updates to `_owned_actors`?**    | No. Claim rewrites entries and recycle pops them while renewal iterates.         | Yes. Only create return, delete start, `NotFoundError`, and teardown update the set. |

Evaluation: OwnedMap misses suspend windows and keeps drained warm actors in scope until deletes
finish.

Decision (proposed, `TL-D`): RenewalSet.

This document reflects the RenewalSet option.

Suppose a fleet creates an on-demand sandbox `sb-1` and a warm sandbox `warm-1`. `CreateEnvironment`
returns the suspended actor and sets the first deadline (`create_time + time_to_live_s`), so the
only uncovered window is while `CreateEnvironment` itself is in flight.

- As soon as `create()` returns, `sb-1` and `warm-1` enter the renewal set, before warm `suspend()`
  or readiness waits (`ready_timeout_s`).
- `warm-1` stays in the set through warm `suspend()`, idle time in `_warm_paused_pool`, claim,
  active rollout, and `recycle()` (`suspend()` and return to the pool).
- Just before any mid-run `DeleteEnvironment` is sent (such as `release(recycle=False)`,
  `unwarm_pool`, pool shrink, or a failed `suspend()`), the driver removes the id.
- If a mid-run delete fails, the id returns to the set (matching `_owned_actors`) and is scheduled
  for immediate renewal so it does not wait a full interval without a schedule.
- On `acquire_async`'s warm-claim `NotFoundError` path (where `_owned_actors.pop` drops a vanished
  warm actor without deleting), the driver also removes that id from the renewal set and counts it
  once as a lost pooled environment.
- Each renewal-set entry records whether the id is currently held by a rollout or idle in a warm
  pool, so warnings and counters distinguish active losses from pooled losses. Teardown removes the
  exact id list that `_reap_actors` builds for deletion.

### Cadence, retries, and concurrency

Each `SetEnvironmentTimeToLive` call performs at minimum one Substrate `Get` and one Kubernetes
ConfigMap `Update` on `ate-env-api`. When the informer is behind or another writer races the object,
the server also reads from the Kubernetes API server and tries up to three times (`storeWriteTries`
= 3). Renewing hundreds of active and pooled environments on one shared tick would burst ConfigMap
writes.

Instead, each environment renews on its own schedule at `T / 3`, staggered with per-environment
jitter from its create time. Spreading the first renewal across `[T / 6, T / 3)` avoids both an
immediate duplicate write right after create and a burst after warm-pool fills. In order to test
jitter and retries deterministically without sleeping, `SubstrateBackendDriver` accepts optional
`clock: Callable[[], float]` (default `time.monotonic`) and `rng: random.Random` constructor
dependencies (matching `AGENTS.md`).

- `SubstrateBackendDriver` applies a per-call timeout of `RENEWAL_CALL_TIMEOUT_S = 10.0` seconds
  (strictly less than `MIN_TIME_TO_LIVE_S / 3`, which is 30 s) by wrapping `Client.set_time_to_live`
  in `asyncio.wait_for` (matching how `substrate.py` wraps `Client.get`).
  `Client.set_time_to_live`'s public signature stays unchanged.
- When a renewal fails with any error other than `NotFoundError`, the driver retries before the next
  `T / 3` interval without failing any rollout using capped exponential backoff (`1 s, 2 s, 4 s`,
  capped at `RENEWAL_MAX_BACKOFF_S = 5.0` seconds, strictly less than `MIN_TIME_TO_LIVE_S / 3`).
  Each backoff delay is jittered uniformly in `[0.5 * delay, delay]` (staying at or below `5.0` s).
  Retries continue at jittered `5.0` s indefinitely until a renewal succeeds, returns
  `NotFoundError`, or the id leaves the renewal set. An isolated environment hitting a permanent
  non-`NotFoundError` error (such as `UNIMPLEMENTED` or `FailedPreconditionError`) therefore keeps
  retrying at roughly 0.27 RPC/s with one rate-limited fleet `WARNING` per `T / 3` until removed,
  which is acceptable at single-environment volume. When `min(max_inflight, N)` (minimum 2) distinct
  environments fail without an intervening success, counting only each environment's first failure
  unless no renewal across the fleet has succeeded within `2T / 3`, the controller enters a
  fleet-wide shared outage backoff for retries (`consecutive_failures >= 1`). First attempts
  (`consecutive_failures == 0`) are never held back and keep dispatching at normal concurrency,
  while retries are limited to one probe in flight at a time (choosing the ready retry with the
  fewest consecutive failures and breaking ties by live deadline ahead of already-expired entries
  and then earliest deadline, on the same jittered `1 s, 2 s, 4 s, 5 s` schedule). That caps a full
  outage to one first attempt per environment at the steady-state rate and below 1 RPC/s afterward,
  while preventing permanently failing environments (even starting earlier or arriving in a later
  wave) from holding back healthy ones. The first successful renewal (or `NotFoundError`) clears the
  shared backoff immediately, resumes full concurrency for retries, and marks tracked environments
  so their next post-recovery renewal re-staggers across `[T / 6, T / 3)` instead of staying locked
  in phase across later `T / 3` cycles.
- Failure logs are rate-limited at the fleet level: the driver logs the first failure immediately,
  then emits at most one fleet-level summary `WARNING` per `T / 3` interval (reporting the number of
  failing environments, total failed attempts since the last summary, and one representative error,
  with per-environment details at `DEBUG`) so a large fleet in an outage does not flood logs. Once
  all failing environments succeed again, the driver logs one fleet-level recovery line at `INFO`.
- In-flight `SetEnvironmentTimeToLive` calls are bounded by a concurrency cap (default 16, matching
  `_REAP_CONCURRENCY`). When the cap holds multiple ready or late renewals, the loop dispatches them
  in earliest-deadline-first order so the environments closest to expiring renew first after an
  outage.
- For a fleet of `N` environments on one `ate-env-api` replica, the longest safe server outage or
  network partition is `2T / 3 - timeout - max_backoff - max(0, N - burst) / QPS` (with `timeout` =
  10 s and `max_backoff` = 5 s). At `T = 90` s with the default 50 QPS and 100 burst, the full
  single-environment bound (45 s) holds up to `N <= burst` (100 environments). Above `burst`, the
  recovery drain `(N - burst) / QPS` reduces the safe outage continuously: 30 s at 850 environments,
  27 s at 1,000 environments, and 17 s at 1,500 environments.
- If a renewal starts or completes late (elapsed time since create or last successful renewal
  exceeds `2T / 3`), the driver increments `ate_env_fleet_ttl_late_renewals_total` (label
  `("backend",)`), increments `RunReport.ttl_late_renewals`, and emits a fleet-level rate-limited
  `WARNING` (first late renewal immediately, then at most one summary `WARNING` per `T / 3`
  interval, with per-environment details at `DEBUG`).

### Lost environment visibility and observability contract

If a renewal races a delete and lands after `DeleteEnvironment`, `ate-env-api`'s
`SetEnvironmentTimeToLive` returns `NotFound` before any store write, so the race is harmless.
Because `call_soon_threadsafe` does not block waiting for an in-flight RPC to cancel, a renewal that
was already in flight during a mid-run delete or `teardown()` can receive `NotFoundError` after its
id was removed from the renewal set. When an id is no longer in the renewal set, `NotFoundError`
logs no warning and increments no counter.

However, `NotFoundError` for an id still in the renewal set (either in the renewal loop or on
`acquire_async`'s warm-claim `get()`) means the environment vanished while owned:

- The driver removes that id from the renewal set so no further renewal or duplicate warning fires.
- The driver logs once at `WARNING` with a distinct message depending on whether the id is held by
  an active rollout or sitting in a warm pool.
- The driver increments `ate_env_fleet_ttl_lost_environments_total` (labels `("backend", "state")`,
  with `state` in `{"held", "pooled"}`) on `Observer`, and increments `RunReport.ttl_lost_held` or
  `RunReport.ttl_lost_pooled`.

#### `RunReport.to_dict()` and Prometheus series contract

- Prometheus series and labels (added to `FLEET_LABELS` in
  `clients/python/tests/test_observability.py` in the implementation pull request):
  - `ate_env_fleet_ttl_late_renewals_total`: `("backend",)`
  - `ate_env_fleet_ttl_lost_environments_total`: `("backend", "state")`
- `RunReport` carries dataclass attributes `ttl_late_renewals: int = 0`, `ttl_lost_held: int = 0`,
  and `ttl_lost_pooled: int = 0`.
- `RunReport.to_dict()` keeps all ten `AC-7` keys unchanged (preserving
  `internal/fleetsite/runpages.go`) and adds one nested top-level `"ttl"` object:
  `{"late_renewals": self.ttl_late_renewals, "lost_held": self.ttl_lost_held, "lost_pooled": self.ttl_lost_pooled}`.
  This matches the additive nested-object pattern in #151 (`AC-23`). The implementation pull request
  updates `REPORT_KEYS` in `clients/python/tests/test_observability.py` and notes the additive
  `"ttl"` key in `AC-7`.

Active rollout liveness notification (stopping or failing a running episode immediately when its
sandbox disappears) is tracked separately in issue #140. Until #140 lands, a rollout discovers a
swept environment on its next call to `SandboxHandle`:

- `exec` and `exec_async` raise `SandboxUnavailableError` (when `UNAVAILABLE` hits a cached
  `--reactive-wake` route or when `NotFoundError` mentions `environment` or `actor`, including
  `ACTOR_STATE_DELETING`) or `CommandStartError` (when Substrate's `NotFound` detail contains
  neither word).
- `write_file_async` and `stream_process_async` raise `SandboxUnavailableError`.
- `read_file_bytes_async` raises `FileNotFoundError` on `NotFoundError` and
  `SandboxUnavailableError` on `UNAVAILABLE`.

### Renewal loop placement and failure resilience

Should a dedicated thread with its own client send renewals for both fleets, or should
`AsyncSandboxFleet` renew on the caller's event loop?

Currently, `AsyncSandboxFleet` binds its driver's gRPC clients lazily to the caller's running event
loop, and `SubstrateBackendDriver` also accepts an injected `client` (used for custom TLS channels
and test fakes). However, if a trainer blocks the caller's event loop longer than the safe outage
window (e.g, during compilation or a model step), a renewal task on that loop cannot run and the
server deletes live environments.

3 options were considered:

- `CallerLoop`: Run renewals on the driver's `LoopRunner` for `SandboxFleet` and on the caller's
  event loop for `AsyncSandboxFleet`.
- `DedicatedThread`: Run renewals on a dedicated `LoopRunner` thread with its own gRPC client for
  both fleets, and refuse or wrap injected clients.
- `OwnedThreadWithFallback`: Run renewals on a dedicated `LoopRunner` thread with its own gRPC
  client whenever the driver owns its clients (`client is None`), and fall back to the caller's loop
  only when a caller injects `client`.

| **Properties ↓ Option →**                                        | **CallerLoop**                                                          | **DedicatedThread**                                             | **OwnedThreadWithFallback**                                     |
| ---------------------------------------------------------------- | ----------------------------------------------------------------------- | --------------------------------------------------------------- | --------------------------------------------------------------- |
| **Safe when a trainer blocks `AsyncSandboxFleet`'s event loop?** | No. Blocking past the fleet safe outage window loses live environments. | Yes. Renewals run on their own thread and loop.                 | Yes, for every production fleet that constructs its own client. |
| **Works with injected `client` (custom TLS or test fakes)?**     | Yes. Uses the injected `client` directly.                               | No, unless callers pass a client factory instead of a `Client`. | Yes. Injected clients stay on their own loop.                   |
| **Needs closed-loop recovery across `AsyncSandboxFleet` loops?** | Yes. The task dies when the caller's loop closes.                       | No. The driver owns the renewal loop until `close()`.           | Only for injected clients.                                      |
| **Adds a background thread and gRPC channel per fleet?**         | No. Reuses the existing client and loop.                                | Yes. Closed in `close()` and `close_async()`.                   | Yes, when the driver owns its clients.                          |

Evaluation: `CallerLoop` puts `AsyncSandboxFleet` rollouts at risk whenever the loop thread blocks.
`DedicatedThread` breaks the existing `SubstrateBackendDriver(client=...)` contract.
`OwnedThreadWithFallback` protects production fleets while keeping injected clients working.

Decision (proposed, `TL-H`): `OwnedThreadWithFallback`.

This document reflects the `OwnedThreadWithFallback` option.

#### Lifecycle, cancellation, and recovery

- **Owned client path (default for both `SandboxFleet` and `AsyncSandboxFleet`):** When the first id
  enters the renewal set, `SubstrateBackendDriver` starts a dedicated `LoopRunner` thread
  (`ate-substrate-driver-ttl`) with its own `Client` bound to that loop. Blocking the caller's event
  loop on `AsyncSandboxFleet` does not delay renewals. However, the dedicated Python thread still
  needs the GIL, so native C/C++ code that holds the GIL longer than the fleet safe outage window
  can still pause renewals.
- **Injected client fallback (`SubstrateBackendDriver(client=...)`):** On `SandboxFleet`, renewals
  run on the driver's `LoopRunner` (or caller-supplied `loop_runner`). On `AsyncSandboxFleet`,
  renewals start lazily on the caller's running event loop, so blocking that loop longer than the
  fleet safe outage window (`2T / 3 - timeout - max_backoff - max(0, N - burst) / QPS`) risks losing
  live environments. If that event loop closes and the caller later uses the fleet on a new running
  loop, the driver detects the closed loop, logs an `ERROR`, and starts a fresh renewal task on the
  new loop for any remaining ids.
- **Thread-safe mutation serialization and signal-handler safety (`FL-6`):** The renewal loop owns
  the renewal set exclusively. All mutations from other threads (adds, removals, held/pooled state
  updates, teardown drops, and cancellation) are posted onto the renewal loop via
  `loop.call_soon_threadsafe(...)`. Because no lock guards the renewal set, a signal handler calling
  `SandboxFleet.teardown()` on the main thread acquires neither `SandboxFleet._lock` nor
  `SubstrateBackendDriver._lock`.
- **Exception isolation and `done`-callback restart:** The renewal loop catches every `Exception`
  from a single environment's renewal, logs it, and continues renewing remaining ids. The driver
  attaches a `done` callback (`task.add_done_callback`) to the renewal task: if the task exits
  unexpectedly (not cancelled by `teardown()` or `close()`, and its loop is open) while ids remain,
  the callback logs an `ERROR` and schedules a replacement renewal task immediately without waiting
  for the next fleet call.
- **Teardown and close:** `SandboxFleet.teardown()` (which `SandboxFleet.close()` also calls) and
  `AsyncSandboxFleet.teardown()` remove every id that `_reap_actors` targets for deletion (ids
  matching the reaped `run_id`, `WARM_POOL_RUN_ID`, and every pooled id in `_warm_paused_pool` of
  any `run_id`) before sending teardown deletes. If the renewal set becomes empty, teardown cancels
  the renewal task explicitly by reference (so renewals stop even on a caller-supplied
  `loop_runner`, where `_quiesce` runs with `cancel_calls=False`). If active non-pooled ids of a
  different `run_id` remain in the set on a shared driver, the renewal task keeps running for those
  remaining ids. Both `SubstrateBackendDriver.close()` (called by `SandboxFleet.close()`) and
  `AsyncSandboxFleet`'s `close_async()` and `close()` (which do not call `teardown()`) drop all
  remaining ids, cancel the renewal task unconditionally, stop the dedicated renewal `LoopRunner`
  thread, and close its `Client` before closing backend channels.
- **Reuse after teardown:** Because teardown drops the reaped run's ids before sending teardown
  deletes, environments whose teardown delete fails are never renewed again. If the fleet is reused
  after `teardown()` without calling `close()`, the next create restarts renewal lazily for new
  creates only.

### Capacity limits, store write cost, and documentation

With `time_to_live_s` set, the environment store takes one ConfigMap write per create, one per
delete, and at least one per renewal. Jitter and the concurrency cap smooth bursts, but they do not
reduce total write volume.

`ate-env-api` has no batch renewal RPC: each environment sends one `SetEnvironmentTimeToLive` call
every `T / 3`, for a steady-state mean rate of `3N / T` writes per second across `N` environments.
Because initial renewals stagger across the half-period `[T / 6, T / 3)`, a warm pool created all at
once renews within one half of each `T / 3` period at roughly twice the mean rate (`6N / T`, e.g.,
~67 writes/s with ~85 writes/s 1-second peaks for 1,000 environments at `T = 90` s);
`defaultEnvironmentStoreBurst` (100) absorbs short bursts within the 25 writes/s warning threshold.
Because one `ate-env-api` replica defaults to `defaultEnvironmentStoreQPS` = 50 (burst 100), one
replica supports at most `N <= QPS * T / 3` environments with zero headroom for creates and deletes:

- At `T = 90` s and 50 QPS, one replica holds at most 1,500 environments before counting creates or
  deletes (1,000 environments take 33 writes/s, and 10,000 take 333 writes/s and require `T >= 600`
  s on one replica).
- With the 16 in-flight renewal cap, keeping up requires average renewal RPC latency below `480` ms
  at 1,000 environments (`T = 90` s) and below `320` ms at 10,000 environments (`T = 600` s,
  `16 * 600 / 30000`). Once the store client queues, call latency rises, the concurrency cap queues
  renewals further, and late renewals let the sweep delete live environments.

In order to catch an undersized `time_to_live_s` before creates start, the fleet checks the planned
renewal rate `3N / T` in both `setup()` and `run()` (covering `SandboxFleet.run()` strategies that
skip `setup()`, including default `"sliding"`, `"pipelined"`, and `"none"`, as well as
`AsyncSandboxFleet.run()`, which never calls `setup()` and has no `plan`). To avoid double-counting
claimed warm replicas, the fleet estimates `N` as:

- In `setup()`: `N = max(max_concurrent, sum(entry.replicas for entry in plan.entries))`.
- In `SandboxFleet.run()` (for strategies that skip `setup()`): let
  `c = concurrency or min(max_concurrent, len(tasks))` (or `max_concurrent` when empty), and use
  `N = max(c, sum(entry.replicas for entry in plan.entries))` for `sliding`/`pipelined` or
  `N = max(c, sum(self._warm_targets.values()))` for `none`. `run_naive` calls `setup()` and checks
  once.
- In `AsyncSandboxFleet.run()`: let `c = concurrency or min(max_concurrent, len(tasks) or 1)` and
  use `N = max(c, sum(self._fleet._warm_targets.values()))`.

When `3N / T` exceeds 25 writes/s (half the default single-replica 50 QPS limit), the fleet logs a
`WARNING` noting that the threshold assumes one default `ate-env-api` replica so operators on
multi-replica or raised-QPS clusters know why it fired.

The [environment metadata plan](../ate-env-api/environment-metadata.md) deferred cluster latency
measurement (store on against store off) to the pull request that writes objects, and #36 left it
open. The implementation pull request records two live cluster runs and updates the README:

- **End-to-end hard-kill run (`FL-50`):** `SIGKILL` a process running a fleet of 16 environments (8
  active and 8 warm-pooled, fitting in one concurrent sweep batch) with `T = 90` s against
  `ate-env-api --environment-store=configmaps` and confirm every environment is gone within
  `T + 30 s` plus a 30 s delete margin (`T + 60 s`).
- **Store latency and over-limit capacity run (`FL-51`):** Run (1) at half of the single-replica
  limit (for example, `N = 750` at `T = 90` s against the default 50 QPS, or `N = 250` at `T = 90` s
  with `--environment-store-qps=17`), plus a create burst above `defaultEnvironmentStoreQPS`,
  reporting p50 and p95 create and delete latency (TTL set against unset) with 0 live environments
  swept. Run (2) in a sustained overload above `QPS * T / 3` (for example, `N = 100` at `T = 90` s
  with `--environment-store-qps=2 --environment-store-burst=4` for at least `2T` = 180 s so the
  burst does not mask the overload), verifying that the late-renewal warning and counter fire and
  recording how many live environments the sweep deletes.
- **Fleet README (`FL-52`):** Update `clients/python/README.md` with `FleetConfig.time_to_live_s`,
  the `--environment-store=configmaps` requirement, the `3N / T` rate and `N <= QPS * T / 3`
  per-replica limit, the fleet-wide safe outage formula
  (`2T / 3 - timeout - max_backoff - max(0, N - burst) / QPS`), the GIL pause limit for the
  dedicated renewal thread, and the longest safe caller-loop block time when using
  `AsyncSandboxFleet` with an injected `client`.

## Decisions

Proposed, to be decided in the review:

- **TL-A:** `FleetConfig.time_to_live_s` (`float | None = None`), keeping the `*_s` convention and
  validating synchronously against the `MIN_TIME_TO_LIVE_S` constant (`90.0` s).
- **TL-B:** Check `time_to_live` via `GetServerInfo` in `preflight()`, `setup()`, and before the
  first create or warm, rather than in `__init__`. Treat `UNIMPLEMENTED` as unsupported.
- **TL-C:** Add non-abstract `check_time_to_live` and `configure_time_to_live` methods on
  `BackendDriver` raising `NotImplementedError`, and check via `hasattr` for duck-typed drivers.
- **TL-D:** Track renewed ids in a dedicated set owned by the renewal loop (serialized via
  `call_soon_threadsafe`, entered at create return, removed before mid-run delete or warm-claim
  `NotFoundError`, restored on failed mid-run delete with immediate renewal), decoupled from
  `_owned_actors`.
- **TL-E:** Renew each environment on a staggered `T / 3` schedule with jittered, capped backoff
  retries continuing at `RENEWAL_MAX_BACKOFF_S` (`5.0` s) until success or `NotFoundError`,
  `asyncio.wait_for` timeout `RENEWAL_CALL_TIMEOUT_S` (`10.0` s), fleet-level failure log rate
  limiting, and earliest-deadline ordering under a 16 in-flight cap.
- **TL-F:** Isolate and retry renewal errors without failing rollouts. On `NotFoundError` for a
  tracked id, log once at `WARNING` (distinguishing held vs pooled), emit Prometheus counters
  (`("backend",)` and `("backend", "state")`) plus a nested `"ttl"` object in `RunReport.to_dict()`,
  and stop renewing that id.
- **TL-G:** Warn in `setup()` and `run()` when planned `3N / T` exceeds 25 writes/s (using
  `max(concurrency, warm_replicas)` and noting the single-replica default assumption), record live
  `SIGKILL` and capacity runs in the implementation pull request, and document limits in
  `clients/python/README.md`.
- **TL-H:** `OwnedThreadWithFallback`: run renewals on a dedicated `LoopRunner` thread with its own
  `Client` when the driver owns its clients, and fall back to the caller's loop only for injected
  clients.

## Out of scope

- Fleet-side labeling and cross-process reap or verify by label (#137, planned in #148 on top of
  server labels from issue #29 / #144). A time to live cleans up after a timeout, while reap by
  label cleans up one run at once.
- Derived templates and crashed snapshot actors left behind by a create with a missing image.
- Active rollout liveness checks and immediate episode notification when a sandbox disappears
  (#140).
- Batch renewal RPC on `ate-env-api`.
- A fleet in Go (#119).

## Pull requests

| Pull request | Content                                                                                                                                                    | After |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------- | ----- |
| this         | This plan and `FL-36` to `FL-52`                                                                                                                           |       |
| 1            | `FleetConfig.time_to_live_s`, `BackendDriver`, `SubstrateBackendDriver`, `MockBackendDriver`, sync and async fleets (`FL-36` to `FL-52`), and fleet README | this  |
