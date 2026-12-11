# Plan: reap and verify fleet environments by label

Status: proposal, 2026-12-10, checked against `main` at `2767ac08`. The criteria are rows FL-59 to
FL-79 of [acceptance-criteria.md](./acceptance-criteria.md). Decisions `RL-A` to `RL-J` are
proposals until review. Issue: #137. It builds on environment labels and `label_selector` on
`ListEnvironments` in [environment-metadata.md](../ate-env-api/environment-metadata.md) (`EM-1` to
`EM-8`, #29, merged in #144), and complements the fleet time to live plan in
[time-to-live.md](./time-to-live.md) (#132, merged in #145).

## Goal

A caller opts a Python fleet into server-side labeling on `FleetConfig`. The fleet attaches its run
id and an owner identity to environments it creates, so any process or CLI command can reap a dead
worker, reap an aborted run, sweep orphans, or verify cleanup by label without touching other runs
or live sibling workers.

- CUJ 1: As a trainer running several workers in one run, I should be able to reap one dead worker's
  environments from another process, so that its slots return at once while sibling workers keep
  running.
- CUJ 2: As a launcher cleaning up after an aborted run on a shared cluster, I should be able to
  reap and verify the run by label from a CLI command, so that no environment of that run stays
  behind and no other run is touched.
- CUJ 3: As a cluster operator sweeping leaked sandboxes, I should be able to reap orphans given the
  live runs or live owners and a minimum age, so that unlabeled environments, live workloads, and
  newly started workers stay safe.
- CUJ 4: As a caller who leaves labeling unset, I should see no change in RPCs, store writes, or
  custom driver compatibility on a server without the environment store.

## Background

Currently, the Python fleet cleans up only what its own process created. Reap and verify read from
in-memory lists (`SubstrateBackendDriver._owned_actors` and `_reap_targets`, `FL-18`, `FL-19`). When
a process is hard-killed (`SIGKILL` or a node preemption), those lists are lost. We saw this on
Tunix: after a hard kill of a rollout worker, its environments stayed behind and held a worker slot.

Existing cleanup mechanisms leave three gaps:

- A fleet time to live (#132) cleans up after a hard kill, but only after a timeout. A launcher that
  already knows a worker died or a run was aborted needs immediate cleanup.
- `FleetConfig.run_id` stays in the client. The fleet puts it on handles, spans, and `RunReport`,
  but does not send it to `ate-env-api`.
- Nothing separates one process of a run from another on the server. A reap by `run_id` alone after
  one worker dies would delete environments of live sibling workers in the same run.

This plan also closes row 7 of #9 (run isolation). On `agent-sandbox-rl`, Tunix and `trellis_env`
share one namespace and group resources by name prefix. On Substrate, a team's runs share one
atespace (#44), and run and owner labels provide per-run and per-worker attribution without needing
one atespace per run. The atespace and bearer token remain the authorization boundary.

### What the code on `main` does today (`3d004b32`)

- `ate-env-api` (#29, merged in #144) supports `labels` on `CreateEnvironment` and `Environment`,
  `label_selector` on `ListEnvironments`, and `"labels"` (`FeatureLabels`) on `GetServerInfo` when
  `--environment-store=configmaps` is enabled. Without the store, `labels` or `label_selector`
  returns `FailedPrecondition`.
- Server label validation (`internal/apiservice/labels.go`): at most 32 labels, keys of 1 to 63
  bytes of printable ASCII, values of at most 256 bytes of UTF-8, and no reserved key prefix.
- `ListEnvironments` checks `-list-environments-atespaces` (`AE-11`, `ate-env` by default) before
  checking the store (`internal/apiservice/server.go`), and returns `PermissionDenied` for unlisted
  atespaces. When `label_selector` is set, it reads from each replica's ConfigMap informer (`EM-D`,
  `EM-G`) and fetches one `GetActor` per matched object in the page.
- `ForkEnvironment` copies receive no labels (`proto/ateenv/v1alpha/env.proto`: copies start with
  empty labels).
- `internal/envstore` stores caller labels as JSON under ConfigMap `data["labels"]` in the
  `ate-env-api` namespace, with only `ate-env.dev/atespace` and `ate-env.dev/deadline` as Kubernetes
  labels.
- `FleetConfig.run_id` stays in `SandboxFleet` and `SubstrateBackendDriver` (cold and warm creates
  send no labels). `FleetConfig.labels` goes only to `RawSandboxInstance.metadata["labels"]`.
- `SubstrateBackendDriver` tracks created environments in `_owned_actors` and `_reap_targets` in
  process memory. `AsyncSandboxFleet` wraps `SandboxFleet` and exposes neither `run_id` nor `owner`
  properties.
- Python `Client.list_environments` and `Client.delete` (`clients/python/src/ate_env_rl/client.py`)
  take no `timeout` argument yet (`_grpc_timeout` exists for other RPCs).
- `clients/python/pyproject.toml` defines no `[project.scripts]` entry point (`hypothesis` is
  already in the `dev` extra). `Client` reads the bearer token from `SUBSTRATE_ENV_AUTH_TOKEN`.

## Design

### Opt-in configuration and server-without-labels behavior

How should a fleet behave against a server without `--environment-store=configmaps`?

3 options were considered:

- AlwaysOn: Every fleet sends run and owner labels and fails when the server lacks the store.
- AutoDisable: Every fleet checks `GetServerInfo` and skips labeling when the store is off.
- OptIn: Labeling is controlled by `FleetConfig.label_environments` (default `False`). When unset,
  the fleet runs as today. When set, it fails loudly without the store.

| **Properties ↓ Option →**                                        | **AlwaysOn**                             | **AutoDisable**                                                 | **OptIn**                                                       |
| ---------------------------------------------------------------- | ---------------------------------------- | --------------------------------------------------------------- | --------------------------------------------------------------- |
| **Existing fleets keep working without the store?**              | No. Every fleet fails without the store. | Yes.                                                            | Yes.                                                            |
| **Fails loudly when caller expects reap by label?**              | Yes.                                     | No. A missing server flag silently starts a run with no labels. | Yes. Fails before creates start when `label_environments=True`. |
| **Avoids extra store writes when labels are unused?**            | No. Every create writes a ConfigMap.     | No, whenever the store is on for another caller.                | Yes.                                                            |
| **Matches `FleetConfig.time_to_live_s` (#132) opt-in behavior?** | No.                                      | No.                                                             | Yes.                                                            |

Evaluation: AlwaysOn breaks fleets on servers without the store, and AutoDisable silently drops
labels when `--environment-store=configmaps` is omitted.

Decision (proposed, `RL-A`): OptIn.

This document reflects the OptIn option.

`FleetConfig` gains two fields:

- `label_environments: bool = False`: turns on server-side labeling for environments the fleet
  creates.
- `owner: str | None = None`: optional owner identity for one process start (e.g.,
  `<pod-name>-<start-id>`, where `<start-id>` is a random suffix generated by the launcher at each
  process start), so a launcher can name a dead worker.

**`owner` uniqueness per process start:** When set explicitly, `owner` must be unique per process
start and must never be reused across container restarts. Reusing a bare Kubernetes pod name across
a restart gives both the dead process and the live restarted process the same `run_id` and `owner`,
so `reap_by_label(owner=...)` deletes the live process's environments and
`reap_orphans(alive_owners=...)` misses the dead process's environments. Leaving `owner=None`
generates a fresh id per fleet instance and avoids this hazard.

`FleetConfig.__init__` validates these synchronously and raises `ValidationError` when:

- `label_environments` is not a `bool`.
- `owner` is set while `label_environments` is `False` (so an explicit `owner` is never silently
  ignored).
- `owner` is not a non-empty `str` or exceeds 256 UTF-8 bytes (the server's label value limit).
- `FleetConfig.labels` contains either reserved fleet label key (below).
- `label_environments` is `True` and `FleetConfig.labels` violates the server's label limits (keys
  of 1 to 63 printable ASCII bytes, values up to 256 UTF-8 bytes, and at most 30 custom keys so the
  total with the two fleet labels stays within 32).

When `label_environments` is `True` and `owner` is `None`, the fleet generates one unique owner
identity per fleet instance with format `owner-<12 lowercase hex>` using random bytes
(`uuid.uuid4().hex[:12]`, matching `fleet.run_id`, 18 ASCII characters, e.g., `owner-a1b2c3d4e5f6`,
never derived from PID, hostname, or clock), exposed as `fleet.owner` alongside `fleet.run_id`. Both
`SandboxFleet` and `AsyncSandboxFleet` expose `@property def run_id` and `@property def owner`. When
`label_environments` is `False`, `fleet.owner` is `None`, no `GetServerInfo` check runs for
`labels`, and no `labels` are sent on `CreateEnvironment`.

When `label_environments` is `True`, `setup()` logs one `INFO` line naming `run_id`, `owner`, and
`atespace` so operators and launcher logs record the generated identities.

### Reserved label keys, attribution, creates, and known limits

The fleet reserves two label keys under the `ate-env.dev/` prefix:

- `FLEET_RUN_ID_LABEL = "ate-env.dev/run-id"`
- `FLEET_OWNER_LABEL = "ate-env.dev/owner"`

`FleetConfig.__init__` rejects collisions with either reserved key in `FleetConfig.labels`.

**Attribution rather than authorization:** `FleetConfig.__init__` validates only one fleet config,
and `validateLabels` reserves no key prefix. Any caller holding the bearer token can pass
`ate-env.dev/run-id` through `Client.create(labels=...)` or reap any run in an atespace it can list.
The atespace and bearer token are the authorization boundary. Two runs using the same `run_id` in
one atespace count as one run for a reap (`fleet.run_id` defaults to 12 hex characters with no
uniqueness check).

**Environment creation:** With `label_environments=True`, `SubstrateBackendDriver` sends
`{**config.labels, "ate-env.dev/run-id": fleet.run_id, "ate-env.dev/owner": fleet.owner}` on cold
creates (`acquire_async`) and warm-pool creates (`warm_pool_async`, across egress policies,
including `setup`, `warm_images`, `warm_image`, and `set_pool_replicas`). `MockBackendDriver`
records the same labels on its instances and warm-pool entries. If a create receives
`FailedPreconditionError` naming the store or `labels` after the upfront check (for example, if the
server restarts without the store), `SandboxStartError` keeps that message instead of blaming a
missing `ActorTemplate` (matching `FL-37` in [time-to-live.md](./time-to-live.md), merged in #145).

**Explicit scope limits:**

- **`preflight_images` probes:** Probes created by `WarmImage` are managed inside `ate-env-api` and
  are outside the scope of fleet labels.
- **`ForkEnvironment` copies (`RL-H`):** `ForkEnvironment` gives copies no labels
  (`proto/ateenv/v1alpha/env.proto`: copies start with empty labels). A rollout that forks its
  environment leaves copies that label reap and verify do not see. This limitation is documented in
  this plan and in `clients/python/README.md`.
- **JSON in ConfigMap data instead of Kubernetes labels:** `envstore` stores caller labels as JSON
  under ConfigMap `data["labels"]`, while Kubernetes labels hold only `ate-env.dev/atespace` and
  `ate-env.dev/deadline`. Running `kubectl get -l` finds nothing. Operators use
  `ate-env-fleet verify --run-id <id> --json` or `ate-env-fleet runs --atespace <a>`, or read-only
  `kubectl` against ConfigMap data when they hold no API token.

### Unsupported server and custom driver check

When `label_environments` is `True`, the fleet checks server support using the same lifecycle as
`time_to_live_s` (`FL-38` to `FL-40` in [time-to-live.md](./time-to-live.md), merged in #145):

- Neither `SandboxFleet.__init__` nor `AsyncSandboxFleet.__init__` makes an RPC.
- `preflight()`, `setup()`, and (when both were skipped) the first cold create or warm (`acquire`,
  `warm_image`, `warm_images`, `set_pool_replicas`) check `GetServerInfo` for `"labels"` in
  `features`.
- If `"labels"` is absent, or an older server answers `UNIMPLEMENTED`, the check raises
  `PreflightError` naming `--environment-store=configmaps` before any create runs.
- Once the check passes, later creates reuse the cached result without repeating `GetServerInfo`.
- When `label_environments=True`, `preflight_report()` adds a `labels` check (`ok` or `failed`,
  never `skipped` on `UNIMPLEMENTED`), and `preflight_report(strict=True)` raises `PreflightError`
  naming it when failed.
- In a separate criterion (`FL-63`, completed once both #132 and #137 land), when both
  `time_to_live_s` (#145) and `label_environments` are set, the driver reads `GetServerInfo` once
  and evaluates both features from that single response.

`BackendDriver` adds two non-abstract methods raising `NotImplementedError` by default:

- `check_labels(self) -> None` (with `check_labels_async(self) -> None` on `SubstrateBackendDriver`)
- `configure_labels(self, run_id: str, owner: str, labels: Mapping[str, str]) -> None`

Because the fleet guards optional driver methods with `hasattr`, both `BackendDriver` subclasses
without overrides and duck-typed custom drivers lacking these attributes work when
`label_environments` is `False`, never fail in `__init__`, and fail the check with `PreflightError`
instead of `AttributeError` when `label_environments` is `True` (matching `FL-40` in #145).
`MockBackendDriver` implements both methods.

### In-process teardown scope

In-process `teardown()` (and `SandboxFleet.close()`, which calls `teardown()`) keeps its existing
process-local scope (`FL-18`, `FL-19`).

Suppose a run `job-1` has two rollout workers, `worker-a` and `worker-b`, sharing `run_id="job-1"`
with `owner="worker-a-1"` and `owner="worker-b-1"`. When `worker-a` finishes or catches `SIGTERM`
and calls `fleet.teardown()`, it deletes only the environments owned by `worker-a-1` and leaves
`worker-b`'s environments untouched. Deleting the whole run belongs to cross-process
`reap_by_label(run_id="job-1")`.

### Cross-process reap by label

Any process can reap a run or one owner of a run without holding the creating fleet:

```python
reap_by_label(
    endpoint,
    run_id,
    *,
    atespace=DEFAULT_ATESPACE,
    owner=None,
    auth_token=None,
    dry_run=False,
    concurrency=16,
    delete_timeout_s=30.0,
    deadline_s=None,
) -> ReapReport
```

An async counterpart `reap_by_label_async(...)` takes either `endpoint` or an existing `Client`, so
callers inside an event loop (e.g., `AsyncSandboxFleet` users) never call `asyncio.run()`. Pull
request 1 adds `timeout: float | timedelta | None = None` to `Client.list_environments` and
`Client.delete` using `_grpc_timeout` so `delete_timeout_s` and the remaining `deadline_s` budget
are enforced on the wire.

Behavior and guards:

- **Pre-RPC validation:** Validates `run_id` (non-empty `str`, `<= 256` UTF-8 bytes), optional
  `owner` (non-empty `str`, `<= 256` UTF-8 bytes), `concurrency >= 1`, positive finite
  `delete_timeout_s`, and optional positive finite `deadline_s` with `ValidationError` before any
  RPC. An empty or non-string selector can never reach the server.
- **Server check and single-pass selector list:** Calls `GetServerInfo` and raises `PreflightError`
  naming `--environment-store=configmaps` when `"labels"` is absent or `GetServerInfo` returns
  `UNIMPLEMENTED`. Builds `label_selector = {"ate-env.dev/run-id": run_id}`, adding
  `"ate-env.dev/owner": owner` when `owner` is set, and pages
  `ListEnvironments(atespace=atespace, label_selector=selector, page_size=100)` once to completion.
  Using `page_size=100` (`DefaultListPageSize`, `AE-7`) keeps each selector page bounded because
  `listEnvironmentsByLabels` performs one Substrate `GetActor` call per matched object
  (`internal/apiservice/labels.go`).
- **Pre-delete label check:** Before sending `DeleteEnvironment` for each matched environment, the
  client verifies that the environment's returned `labels` contain every `(key, value)` pair from
  `label_selector`. Any environment missing a selector entry is skipped without sending a delete.
- **Dry run and concurrency:** With `dry_run=True`, sends no `DeleteEnvironment` calls and returns
  `ReapReport(matched=..., dry_run=True)`. With `dry_run=False`, deletes matched environments with
  at most `concurrency` deletes in flight (default 16, matching `_REAP_CONCURRENCY`).
- **Timeouts, retries, and idempotency:** Each `DeleteEnvironment` call uses `delete_timeout_s`
  (default `30.0` s) capped by remaining `deadline_s`. `deadline_s`, when set, covers both listing
  and deletes: if it expires during listing (between pages or via gRPC `DEADLINE_EXCEEDED`), the
  call raises `TimeoutError`, and if it expires during deletes any remaining unattempted or
  timed-out ids are recorded in `ReapReport.failed`. Failed deletes (`ResourceExhausted`,
  `Unavailable`, or `FailedPreconditionError` on a `CRASHED` actor under #58) have no implicit retry
  (matching `SubstrateBackendDriver.reap_async`). `NotFoundError` counts in
  `ReapReport.already_gone` rather than `failed`, and other errors record in `ReapReport.failed`
  while continuing through remaining matched environments. A second `reap_by_label` call for the
  same run is safe and idempotent.
- **No UID precondition on `DeleteEnvironment`:** `DeleteEnvironment` deletes by id without a `uid`
  precondition. If a caller creates a new environment with the exact same id between list and
  delete, that new environment would be deleted. Fleet-generated ids are random, keeping collision
  risk negligible.
- **Live-owner semantics:** `reap_by_label` does not verify that the run or owner is dead. This is
  intended so callers can force cleanup. The caller must stop the owner first. Reaping a live owner
  deletes sandboxes under running tasks: the live fleet receives `NotFoundError` on its next call to
  a deleted environment and keeps creating new environments with the same labels.
- **Recovery after `SIGKILL`:** Because an in-flight create at `SIGKILL` can complete after
  `reap_by_label`'s single list pass, the recovery procedure is: reap, call `verify_by_label` with
  `settle_s` (recommended `5.0` s), and if survivors appear, reap again and re-verify until
  `clean=True`.

`ReapReport` is a frozen dataclass with `matched: tuple[str, ...]`, `deleted: tuple[str, ...]`,
`already_gone: tuple[str, ...]`, `failed: Mapping[str, str]`, `dry_run: bool`, and property
`ok -> bool` (`not self.failed`). Top-level errors (invalid arguments, missing `"labels"` feature,
or `ListEnvironments` failure such as `PermissionDenied`) raise immediately.

### Cross-process reap of orphans and safety guards

Any process can sweep orphaned fleet environments while sparing live runs or live owners:

```python
reap_orphans(
    endpoint,
    *,
    atespace=DEFAULT_ATESPACE,
    alive_runs=None,
    run_id=None,
    alive_owners=None,
    min_age_s=60.0,
    auth_token=None,
    dry_run=False,
    concurrency=16,
    delete_timeout_s=30.0,
    deadline_s=None,
) -> ReapReport
```

An async counterpart `reap_orphans_async(...)` accepts either `endpoint` or a `Client`.

In order to prevent accidental data loss on a shared cluster, `reap_orphans` enforces five guards:

1. **Server support check:** Calls `GetServerInfo` and fails loudly if `"labels"` is absent or
   `UNIMPLEMENTED`. Without this check, an unfiltered `ListEnvironments` against a store-off server
   would return empty labels on every environment and silently report zero orphans.
2. **Scope and strict alive-collection validation:** Accepts exactly one of two modes and raises
   `ValidationError` before any RPC otherwise:
   - Run mode: `alive_runs` is passed (`run_id` and `alive_owners` are `None`). Pages unfiltered
     `ListEnvironments` with `page_size=1000`.
   - Owner mode: both `run_id` and `alive_owners` are passed (`alive_runs` is `None`, and `run_id`
     is a non-empty `str` of at most 256 UTF-8 bytes). Owner mode passes
     `label_selector={"ate-env.dev/run-id": run_id}` to `ListEnvironments` (`EM-G`, `page_size=100`)
     so other runs' actors are never read.
   - Both `alive_runs` and `alive_owners` must be non-string collections
     (`not isinstance(val, (str, bytes))`) containing at least one item, where every element is a
     non-empty `str` of at most 256 UTF-8 bytes. Passing a bare `str` (which would iterate
     characters) or an empty element raises `ValidationError` before any RPC.
   - Callers that intentionally want to delete an entire dead run use `reap_by_label(run_id=...)`.
3. **Fleet-labeled environments only:** An environment is eligible only if its `labels` contain both
   `ate-env.dev/run-id` and `ate-env.dev/owner` with non-empty values. Unlabeled environments and
   environments carrying only non-fleet labels are never orphans.
4. **Fail-safe age guard, clock skew, and alive-list freshness:** `min_age_s` defaults to `60.0` s
   so concurrent runs or workers starting after the caller built its alive list are spared by
   default. Callers may pass `0.0` explicitly. `min_age_s` must be a non-bool finite number `>= 0`
   (`ValidationError` otherwise). Every environment with `create_time is None` is spared, even when
   `min_age_s == 0`. When `min_age_s > 0`, any environment with
   `now - create_time < timedelta(seconds=min_age_s)` is spared. Because this compares the caller's
   UTC clock against the server's `create_time`, protection is lost if clock skew exceeds
   `min_age_s`. Callers must build their alive list less than `min_age_s` before calling
   `reap_orphans`.
5. **Dry run, timeouts, and partial delete tolerance:** `dry_run=True` reports eligible orphans in
   `ReapReport.matched` without deleting. `dry_run=False` applies the same bounded concurrency,
   `delete_timeout_s`, `deadline_s` (covering listing and deletes), no-UID-precondition delete, no
   implicit retry, `NotFoundError` handling, and continue-on-error behavior as `reap_by_label`.

Because `reap_orphans` combines several safety invariants over mixed atespaces, the criteria include
a Hypothesis property-based test (`FL-72`) generating mixed unlabeled, non-fleet-labeled, multi-run,
multi-owner, missing-`create_time`, boundary-age, and failing-delete environments.

### Cross-process verify by label and eventual consistency

Any process can verify that no environments of a run (or one owner of a run) remain:

```python
verify_by_label(
    endpoint,
    run_id,
    *,
    atespace=DEFAULT_ATESPACE,
    owner=None,
    auth_token=None,
    settle_s=0.0,
    poll_s=0.5,
) -> TeardownReport
```

An async counterpart `verify_by_label_async(...)` takes either `endpoint` or a `Client`.

Behavior:

- Validates `run_id`, optional `owner` (non-empty `str`, `<= 256` UTF-8 bytes), `settle_s >= 0`
  (non-bool finite number), and `poll_s > 0` (non-bool finite number) with `ValidationError` before
  any RPC.
- Checks `GetServerInfo` for `"labels"` (failing when absent or `UNIMPLEMENTED`).
- When `settle_s == 0.0`, pages `ListEnvironments(page_size=100)` with the `run_id` (and optional
  `owner`) selector once.
- When `settle_s > 0`, performs an initial read at `t = 0`, sleeps `min(poll_s, remaining)`, and
  performs the final read at or after `t = settle_s` (so at least two reads occur even when
  `0 < settle_s < poll_s`, using injectable clock/sleep for deterministic tests). If any read finds
  matching environments, it returns at once with those survivors, catching an in-flight create or
  delayed informer watch event that appears after the first read. It returns `clean=True` only if
  every read across the settle window is empty. Callers verifying after a `SIGKILL` or reap should
  use `settle_s=5.0` s (recommended) so ConfigMap watch events propagate across replicas, and reap
  again if late environments appear.
- **Crash-between-writes limit:** If `ate-env-api` crashes between Substrate's `CreateActor` and
  writing the ConfigMap object (`EM-E`), that actor has no labels. Neither `reap_by_label` nor
  `verify_by_label` can find it (fleet TTL #132 covers labeled environments, while unlabeled crash
  remnants require an unfiltered admin sweep).
- Returns `TeardownReport` with `surviving`, `by_status`, `checked=len(surviving)`, and
  `clean=(len(surviving) == 0)`. Pull request 1 updates `TeardownReport`'s docstring (`types.py`) so
  `checked` documents both `teardown(verify=True)` (targeted ids) and `verify_by_label` (matched
  surviving environments).

### Command-line entry point

`clients/python/pyproject.toml` exposes `ate-env-fleet = "ate_env_rl.cli:main"` under
`[project.scripts]` (also runnable via `python -m ate_env_rl.cli`), implemented with Python's
standard library `argparse` so no runtime dependencies are added.

Subcommands:

- `ate-env-fleet reap --run-id <id> [--owner <owner>] [--dry-run] [--json]`
- `ate-env-fleet reap-orphans (--alive-run <id> ... | --run-id <id> --alive-owner <owner> ...) [--min-age-s <sec>] [--dry-run] [--json]`
  (`--min-age-s` defaults to `60.0`)
- `ate-env-fleet verify --run-id <id> [--owner <owner>] [--settle-s <sec>] [--json]` (`--settle-s`
  defaults to `0.0`)
- `ate-env-fleet check --atespace <a>`: `ListEnvironments` checks `-list-environments-atespaces`
  before checking the store (`internal/apiservice/server.go`), so a single failing
  `ListEnvironments` hides a disabled store. Therefore, `check` runs `GetServerInfo` (checking
  `"labels"`) and
  `ListEnvironments(atespace=<a>, label_selector={"ate-env.dev/run-id": "__ate_env_fleet_check__"}, page_size=1)`
  independently. If `"labels"` is missing, it prints `--environment-metadata` /
  `--environment-store=configmaps`. If `ListEnvironments` returns `PermissionDenied`, it prints
  `--list-environments-atespaces`. If the store is off and `<a>` is in the atespace allowlist, the
  probe list returns `FailedPrecondition`, which `check` deduplicates into the same missing-store
  report rather than printing a second failure. When both settings are missing, it prints both flag
  names. It exits `0` when both pass and `2` when either fails.
- `ate-env-fleet runs --atespace <a> [--json]`: checks `GetServerInfo` for `"labels"`, pages an
  unfiltered `ListEnvironments(page_size=1000)`, groups fleet-labeled environments by
  `(run-id, owner)` while ignoring unlabeled and non-fleet-labeled environments, and prints
  `run_id`, `owner`, count, and oldest `create_time`.

Common flags: `--endpoint` (defaults to `ATE_ENV_API_TARGET`, then `127.0.0.1:7777`), `--atespace`
(defaults to `ate-env`), and `--auth-token-file` or `SUBSTRATE_ENV_AUTH_TOKEN` (matching `Client`
and `ate-env` CLI, avoiding secrets on the command line).

Exit codes:

- `0`: `reap` or `reap-orphans` had no delete failures (or `--dry-run`), `verify` found zero
  surviving environments, `check` passed, or `runs` succeeded.
- `1`: `reap` or `reap-orphans` had one or more per-environment delete failures, or `verify` found
  surviving environments.
- `2`: invalid arguments, unsupported server (`"labels"` missing or `UNIMPLEMENTED`), or RPC failure
  (e.g., `PermissionDenied` from `-list-environments-atespaces`).

### Server setup and documentation

Pull request 2 adds a server setup section to the deployment guide in root `README.md` showing one
`ate-env manifest` command with `--environment-metadata`,
`--list-environments-atespaces=<atespace>`, and `--network-policy-kube-api` (when `--network-policy`
is set), and links to it from the teardown section of `clients/python/README.md`.

The teardown section of `clients/python/README.md` also documents:

- Setting `FleetConfig.run_id` explicitly in launchers so recovery knows the run id without listing,
  and requiring `FleetConfig.owner` to be unique per process start (never reusing a bare pod name
  across container restarts, and recommending `owner=None` when generated ids suffice).
- Opt-in `FleetConfig.label_environments` and `FleetConfig.owner`.
- Cross-process `reap_by_label`, `reap_orphans` (including clock skew and alive-list freshness),
  `verify_by_label` (`settle_s`, recommended `5.0` s), the reap -> verify -> re-reap recovery loop,
  and all five `ate-env-fleet` subcommands.
- Attribution rather than authorization, and live-owner reap behavior.
- Informer eventual consistency (`EM-D`, `EM-G`), server crash-between-writes limit (`EM-E`), and
  `ForkEnvironment` copies carrying no labels (`proto/ateenv/v1alpha/env.proto`).
- Why `kubectl get -l` finds no caller labels (stored in ConfigMap `data["labels"]` JSON), plus the
  read-only fallback for operators without an API token (note that `.metadata.name` is the ConfigMap
  object name of the form `ate-env.<atespace>.<id>`, rather than the raw environment id):
  ```bash
  kubectl -n <ate-env-api-namespace> get configmaps -l ate-env.dev/atespace=<atespace> -o json \
    | jq -r '.items[] | (.data.labels // "{}" | fromjson) as $l | select($l["ate-env.dev/run-id"] == "<run-id>") | [.metadata.name, ($l["ate-env.dev/owner"] // "")] | @tsv'
  ```

## Decisions

Proposed, to be decided in the review:

- **RL-A:** Opt-in labeling via `FleetConfig.label_environments: bool = False` and
  `FleetConfig.owner: str | None = None` (`owner-<12 lowercase hex>` when generated, or unique per
  process start when explicit), raising `ValidationError` if `owner` is set while
  `label_environments` is `False`. When unset, a fleet behaves as today.
- **RL-B:** Check `"labels"` via `GetServerInfo` in `preflight()`, `setup()`, and before the first
  create or warm, rather than in `__init__` (with a separate criterion `FL-63` for sharing one
  `GetServerInfo` call once `time_to_live_s` also lands). Add non-abstract `check_labels` and
  `configure_labels` on `BackendDriver` and guard with `hasattr` so duck-typed drivers fail with
  `PreflightError` instead of `AttributeError`.
- **RL-C:** Reserve `ate-env.dev/run-id` and `ate-env.dev/owner` as fleet label keys, reject
  collisions in `FleetConfig.labels`, and document attribution vs authorization boundaries.
- **RL-D:** Keep in-process `teardown()` scoped to this fleet instance's own environments (`owner`),
  and state plainly that `reap_by_label` does not verify owner liveness.
- **RL-E:** Enforce all `reap_orphans` safety guards: reject bare `str`/`bytes` and empty or
  oversized elements in `alive_runs` and `alive_owners`, require `run_id` with `alive_owners`,
  require both fleet label keys to qualify as an orphan, spare `create_time is None`, default
  `min_age_s` to `60.0` (CLI `--min-age-s` `60.0`), document clock skew and alive-list freshness,
  and support `dry_run`.
- **RL-F:** Validate selector strings before any RPC, confirm returned labels contain selector
  entries before each delete, add `timeout` to `Client.list_environments` and `Client.delete`,
  enforce `delete_timeout_s=30.0` and optional `deadline_s` (covering listing and deletes) with no
  implicit retry, page selector queries at `100`, continue past per-environment delete failures,
  document no-UID-precondition delete, and return `ReapReport`.
- **RL-G:** Add `settle_s` / `poll_s` repeat-until-empty verification (final read at or after
  `settle_s`, recommended `5.0` s) and reap -> verify -> re-reap recovery guidance, document the
  crash-between-writes limit, and reuse `TeardownReport` (`checked=len(surviving)`).
- **RL-H:** Document `ForkEnvironment` copies carrying no labels (`proto/ateenv/v1alpha/env.proto`)
  as a known limitation rather than blocking on label propagation in `ForkEnvironment`.
- **RL-I:** Ship `ate-env-fleet` (`reap`, `reap-orphans`, `verify`, `check`, `runs`) in
  `clients/python/pyproject.toml` using stdlib `argparse` with `SUBSTRATE_ENV_AUTH_TOKEN`, exit
  codes `0` / `1` / `2`, and deployment setup + `kubectl` fallback docs in `README.md` and
  `clients/python/README.md`.
- **RL-J:** Include a Hypothesis property-based test (`FL-72`) covering `reap_orphans` safety
  invariants and a live cluster `SIGKILL` verification criterion (`FL-78`).

## Out of scope

- Copying labels in `ForkEnvironment` (`proto/ateenv/v1alpha/env.proto`, deferred).
- Fleet environment time to live and background renewal (#132, [time-to-live.md](./time-to-live.md),
  merged in #145).
- `ate_env_openhands.agent_sandbox_rl` compatibility shim passthrough or `reap` helper (Tunix calls
  `ate_env_rl` directly, so any compat-shim addition is a separate follow-up under
  `integrations/openhands`).
- `preflight_images` (`WarmImage`) probes managed by `ate-env-api`.
- One atespace per run as an isolation mode (team atespace plus run and owner labels replace it).
- Derived templates and their cleanup (#44), shared cross-process warm pools, and a Go fleet (#119).

## Pull requests

| Pull request | Content                                                                                                                                                                                                                                                                          | After                  |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- |
| this         | This plan and `FL-59` to `FL-79`                                                                                                                                                                                                                                                 |                        |
| 1            | `Client` `timeout` (`server_info`, `list_environments`, `delete`), `FleetConfig` labeling, `BackendDriver`, `SubstrateBackendDriver`, `MockBackendDriver`, sync/async fleets, `TeardownReport` docstring, cross-process reap and verify (`FL-59` to `FL-62`, `FL-64` to `FL-74`) | this                   |
| 2            | `ate-env-fleet` CLI (`reap`, `reap-orphans`, `verify`, `check`, `runs`), deployment setup in `README.md`, and `clients/python/README.md` teardown docs (`FL-75` to `FL-77`, `FL-79`)                                                                                             | 1                      |
| 3            | Shared single `GetServerInfo` call when both `time_to_live_s` (#132) and `label_environments` are set (`FL-63`, landed by whichever of #132 and #137 merges second)                                                                                                              | 1, #132 implementation |
| 4            | Live-cluster `SIGKILL` verification run (`FL-78`)                                                                                                                                                                                                                                | 1                      |
