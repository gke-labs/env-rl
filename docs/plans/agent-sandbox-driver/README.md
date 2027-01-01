# agent-sandbox driver for the fleet SDK

Status: plan, 2026-12-17, checked against `main` at `3fef899f` and Agent Sandbox at `ebff9e3b`.
Nothing here is on `main`. The criteria are in [acceptance-criteria.md](./acceptance-criteria.md)
(`AD-1` to `AD-52`), all open.

## Goal

The Python fleet SDK (`ate_env_rl.SandboxFleet`, `SandboxHandle`) gets
[Agent Sandbox](https://github.com/kubernetes-sigs/agent-sandbox) as a second backend, next to
Substrate. A program written against the fleet SDK then runs on Agent Sandbox with no change other
than the driver.

Through that backend the program gets the sandbox types that Agent Sandbox serves and that Substrate
does not serve yet: Firecracker and Kata microVMs, GPU shapes, arm64, Android and Windows. Agent
Sandbox provides these types through the pod template of its `SandboxTemplate`. The plan adds no
sandbox type that neither Agent Sandbox nor Substrate serves. A new fleet driver creates the Agent
Sandbox objects and runs commands through the Kubernetes pod exec API.

The change stays behind the client. `ate-env-api`, the guest, the protos and the Go client do not
change. The `ate_env_rl` core gets two small changes, each in its own pull request: one optional
driver method (PR 1a, see [Preflight](#preflight)) and the report label of a custom driver (PR 1b,
see [Backend label](#backend-label)). The plan has no other core change.

## Non-goals

- No change to `ate-env-api`, `ate-env-guest`, the protos or `clients/go`.
- No change to Substrate or to Agent Sandbox.
- No sandbox type that Agent Sandbox does not serve.
- No fleet and no warm pool that two runs or two clients share (see
  [What a client-side driver trades](#what-a-client-side-driver-trades)).
- No coverage for the E2B, Harbor, NeMo Gym, OpenHands and uni-agent integrations. They use the gRPC
  client, not a fleet driver.
- No memory suspend, fork, golden snapshot, wake on request, resumable output, port proxy or egress
  policy by hostname on this driver.
- No daemon in the sandbox.

## What exists

- `SandboxFleet(driver=...)` accepts a `BackendDriver`
  ([`backend/base.py`](../../../clients/python/src/ate_env_rl/backend/base.py)). The driver owns the
  lifecycle: `preflight`, `ensure_template`, `warm_pool`, `unwarm_pool`, `acquire`, `release`,
  `reap`. The hooks for time to live, labels, pool size and teardown checks are optional.
- The fleet does not call `ensure_template`. `SandboxFleet._ensure_template_for_image` maps an image
  to `(template_id, rootfs_image)` in the client:
  `(FleetConfig.template or "default-template", image)`, or
  `(FleetConfig.image_templates[image], None)`. A task with `Task.template` gives
  `(Task.template, None)`. The fleet passes the pair to `warm_pool`, `resize_pool`, `unwarm_pool`,
  `pool_size` and `acquire`. `AsyncSandboxFleet` uses the same mapping.
- `BackendDriver.preflight()` has no arguments. `SandboxFleet(driver=...)` stores the driver and
  gives it no `FleetConfig`, and `build_runtime` receives the instance and the data plane name only.
  The fleet passes `egress_policy` to the pool calls and to `acquire`, only for a pool or a task
  with a policy.
- The strategies are `none`, `naive`, `sliding` and `pipelined`. None of them calls suspend or fork.
  The fleet reaches suspend only through `recycle`, which calls `release(recycle=True)`.
- `run(strategy="none")` calls no `setup()` and no `preflight()`. `_ensure_server_features()` calls
  the label and time-to-live hooks of the driver. `preflight()`, each acquire, and each warm call
  with more than zero replicas call that function. `SandboxFleet.run()` calls it only with a loaded
  task, and only with `strategy="none"` or `FleetConfig.preflight`. Its other strategies call
  `setup()` or `preflight()`. `AsyncSandboxFleet.run()` calls it only with a loaded task.
  `preflight_report()` calls the hooks through `_server_feature_preflight_checks()`. Both functions
  return early when neither feature is on.
- `warm_pool` and `acquire` receive the run ID. `resize_pool`, `unwarm_pool` and `pool_size` do not.
- `SandboxHandle` calls only a `RuntimeGuestHook`
  ([`runtime/base.py`](../../../clients/python/src/ate_env_rl/runtime/base.py)): `exec`,
  `write_file`, `read_file_bytes`, `initialize`, `is_alive`, `close`, the egress methods
  (`set_egress_policy`, `get_egress_policy`, `check_egress`) and the `*_async` variants. The handle
  does not call `stream_process`. That method is abstract in the hook, and a caller reaches it
  through `handle.runtime`. The driver returns the hook from `build_runtime`.
- `ate_env_rl` imports only the standard library, `grpcio` and `protobuf` at module level
  (`hack/verify/layers.py`). A package with other dependencies is its own distribution under
  `integrations/`.
- The rule `integration-isolation` of `hack/verify/layers.py` rejects each import of an
  `integrations/` package from `clients/`. An import in a function is rejected too.
- `SandboxFleet` uses `driver.backend_name` as its backend label only when the name is in
  `ALLOWED_BACKENDS` (`substrate`, `mock`). For each other name the label is `FleetConfig.backend`,
  which is `substrate` by default. The fleet's phases, its metrics and `RunReport.environment` use
  that label, and `describe_environment` adds the Substrate `endpoint` for the label `substrate`.
  The driver's own claim and warm-replica events use `driver.backend_name` directly.
- Agent Sandbox serves `v1beta1` only: `Sandbox` (`agents.x-k8s.io`), and `SandboxTemplate`,
  `SandboxWarmPool` and `SandboxClaim` (`extensions.agents.x-k8s.io`). The template's pod spec
  passes to the pod without overrides: runtime class, node selector, tolerations, resource limits,
  DRA claims and devices. The pod has the name of its `Sandbox`.

## Alternatives

Three ways to put Agent Sandbox behind the fleet SDK. This plan proposes B. The choice is open for
review.

**A. Import `agent-sandbox-rl`.** The driver wraps the `agent_sandbox_rl` package of the Agent
Sandbox repository (`examples/agent-sandbox-rl`). That package already writes templates, warm pools
and claims, and has pre-pull, run isolation, a reaper, placement over more than one cluster, and an
exec through the pod exec API.

**B. Create the objects directly.** The driver writes `SandboxTemplate`, `SandboxWarmPool` and
`SandboxClaim` with the `kubernetes` client. The rest of this plan describes B.

**C. Add a service.** A server speaks the env API (`proto/ateenv/v1alpha`) and creates the Agent
Sandbox objects. Two shapes: a second control plane in `ate-env-api` next to Substrate, or a
separate server for Agent Sandbox only. `ate-env-guest` runs in each sandbox, as on Substrate.

|                                              | A. Import `agent-sandbox-rl`                                                                                                                    | B. Objects directly                                                               | C. Service                                                                             |
| -------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| New code                                     | Smallest: a driver and a runtime                                                                                                                | A driver, a runtime, and the object calls (about 1,000 lines in the package of A) | Largest: `apiservice` uses Substrate types directly and has no control-plane interface |
| Changes outside the new package              | Two small changes in `ate_env_rl` (PR 1a, PR 1b)                                                                                                | Two small changes in `ate_env_rl` (PR 1a, PR 1b)                                  | `ate-env-api` or a new server, manifests, the threat model                             |
| Dependencies                                 | `agent-sandbox-rl` (version `0.1.0.dev0`, an example with no release, installed from a git path), `k8s-agent-sandbox`, `kubernetes`, `pydantic` | `kubernetes`                                                                      | The Agent Sandbox Go API types or a dynamic client, in the server                      |
| Exposure to upstream change                  | The Python API of an example, plus the `v1beta1` objects                                                                                        | The `v1beta1` objects only                                                        | The `v1beta1` objects only                                                             |
| Who can use the new types                    | The Python fleet SDK                                                                                                                            | The Python fleet SDK                                                              | Each client and integration: Go, Python, E2B, Harbor, NeMo Gym, OpenHands, uni-agent   |
| Credentials                                  | Kubernetes credentials at the caller, with `pods/exec`                                                                                          | Same as A                                                                         | A token for the server; only the server has Kubernetes rights                          |
| Commands and files                           | Pod exec; the exit code, split streams and the timeout need our own stream code                                                                 | Same as A                                                                         | The guest: resumable output, process handles, the port proxy                           |
| Authorization, telemetry, time-to-live sweep | Client side only                                                                                                                                | Client side only                                                                  | Server side, as on Substrate                                                           |
| Fleets and warm pools shared between clients | No. Each run owns its objects                                                                                                                   | No. Each run owns its objects                                                     | Possible: the server owns the pools                                                    |
| Cleanup after a client that died             | A reap by run label from any machine, the claim's shutdown time, or an administrator                                                            | Same as A                                                                         | The server's time-to-live sweep                                                        |
| Windows containers                           | A command form; no daemon                                                                                                                       | Same as A                                                                         | A Windows port of `ate-env-guest`                                                      |
| Android, a VM in a pod                       | A command prefix and a readiness command                                                                                                        | Same as A                                                                         | Same as A, with the guest next to the VM                                               |
| Pre-pull, breaker, more than one cluster     | Included                                                                                                                                        | Not in this plan                                                                  | Not in this plan                                                                       |
| Suspend, fork, wake on request               | Not supported (GKE Pod Snapshots are a possible later option, the package of A has the calls)                                                   | Not supported                                                                     | Not supported; the server refuses by capability                                        |

Why B is the proposal:

- The change stays in one new package and two small core changes. C changes the server before the
  first sandbox runs.
- B depends on one released library. A depends on an example that has no release and a long
  changelog, and it brings a second fleet layer under the env-rl fleet.
- The runtime is the same work in A and B, because the env-rl command contract needs the exit code,
  split streams and a timeout that the exec of A does not return.

When to take a different one:

- A, if pre-pull, the breaker or placement over more than one cluster are necessary early. The
  driver interface is the same, thus B can change to A later with no change for callers.
- C, if the integrations or the Go client need the new types, or if callers must not hold Kubernetes
  credentials. The sandbox types and the criteria of groups C to F stay valid; the objects move from
  the client to the server.

## Design

### What a client-side driver trades

The driver logic runs in the process of the caller. No server owns the objects. The plan accepts
these consequences:

- **Each fleet belongs to one run.** The templates, the pools and the claims of a run have the run
  ID in their names and labels (see [Objects are per run](#objects-are-per-run)). A different run
  does not use them. Only processes that set the same `FleetConfig.run_id` share them.
- **No warm pool is shared.** Two runs with the same image fill two pools. A run does not start on
  the warm replicas of an earlier run, and no team-wide pool exists. Each run pays its own pool fill
  and gives the capacity back at its reap.
- **No central control.** Admission, quota, authorization, telemetry and the time-to-live sweep are
  not at a server. Each caller holds Kubernetes credentials with rights on the objects and on
  `pods/exec`. The shared controls are those of the cluster: RBAC, `ResourceQuota` and namespaces.
- **Cleanup needs a client or an administrator.** No server deletes the objects of a client that
  died (see [Cleanup when the client dies](#cleanup-when-the-client-dies)).

What the plan gets for this: no server change before the first sandbox runs, no daemon in the
sandbox, and no port of the guest to Windows. Alternative C does not have these limits, at the cost
that the table shows.

### One package

`integrations/agent-sandbox/` holds the distribution `ate-env-agent-sandbox` (module
`ate_env_agent_sandbox`). Its only dependencies are `ate-env-rl` and the `kubernetes` client.

```python
from ate_env_rl import FleetConfig, SandboxFleet
from ate_env_agent_sandbox import AgentSandboxDriver, SandboxType

driver = AgentSandboxDriver(
    namespace="rl-run",
    sandbox_type=SandboxType.linux(runtime_class="kata-fc"),
)
fleet = SandboxFleet(FleetConfig(...), driver=driver)
```

The caller constructs the driver and gives it to the fleet with `SandboxFleet(..., driver=driver)`.
This is the only way to select the driver. `FleetConfig.backend` does not get a new value, because
the core cannot import the package (see [What exists](#what-exists)). A name in
`FleetConfig.backend` needs a driver registry in the core, for example entry points. That registry
is not in this plan.

Three parts:

| Part                 | Role                                                                                                                                                            |
| -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `resources`          | Creates, reads and deletes `SandboxTemplate`, `SandboxWarmPool` and `SandboxClaim` objects with the `kubernetes` client. No other Agent Sandbox client library. |
| `AgentSandboxDriver` | The `BackendDriver`. Maps fleet calls to the objects.                                                                                                           |
| `PodExecRuntime`     | The `RuntimeGuestHook`. Runs commands and moves files through pod exec.                                                                                         |

### Objects

| Fleet call                 | Objects                                                                                                                                                                             |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `warm_pool`, `resize_pool` | The first-use step (below), then the pool's `replicas`. `resize_pool` with zero replicas runs no first-use step. It sets zero `replicas` on a pool that exists and creates nothing. |
| `unwarm_pool`              | Zero `replicas` on a pool that exists. It creates nothing.                                                                                                                          |
| `pool_size`                | The pool's ready count, or 0 with no pool. It creates nothing.                                                                                                                      |
| `acquire`                  | The first-use step, then one `SandboxClaim` on the pool. An empty pool gives a cold start. The driver waits for the claim's sandbox and for a ready pod, and records the pod UID.   |
| `ensure_template`          | The first-use step for the image of the `EnvironmentSpec`. It returns the template name.                                                                                            |
| `release`                  | Deletes the claim. `recycle=True` is refused.                                                                                                                                       |
| `reap`, `verify_teardown`  | Each object the driver creates has the run ID as a label and in its name hash. A reap deletes the run's claims, pools and templates, and no object of a different run.              |
| time to live               | The claim's `lifecycle.shutdownTime` with the shutdown policy `Delete`, renewed by the driver (see [Labels and time to live](#labels-and-time-to-live)).                            |
| labels                     | The run label on each object. With the fleet labels on, the owner label on each claim, pool and derived template, and the custom labels on each claim. Pod labels are optional.     |

### Templates and pools on first use

The fleet never calls `ensure_template` (see [What exists](#what-exists)). Thus the driver must not
depend on it. `warm_pool`, `resize_pool` with more than zero replicas, and `acquire` run one
first-use step before their own work. `ensure_template` runs the same step and nothing else.

`resize_pool` with zero replicas runs no first-use step. `SandboxFleet.set_pool_replicas(image, 0)`
makes this call, and not `unwarm_pool`, when the driver has `resize_pool`. The call sets zero
`replicas` on a pool that exists. With no pool, or with no run ID in the driver, it returns and
creates nothing, as `unwarm_pool` does.

The key of the step is `(run ID, template_id, rootfs_image, sandbox type)`:

- **With `rootfs_image`.** The driver renders one `SandboxTemplate` for the image from the sandbox
  type. The template name comes from a hash of the four values. `template_id` is the base name of
  the fleet (`FleetConfig.template` or `default-template`). It is an input of the hash only, and no
  object with that name is necessary.
- **Without `rootfs_image`.** `template_id` is the name of a `SandboxTemplate` that exists in the
  namespace. This is the path of `FleetConfig.image_templates`, of `Task.template`, and of a name
  that `ensure_template` returned. The driver does not create or change that template. A reap
  deletes it only when it is a derived template of the run, which has the run label. A missing
  template raises an error that names it.

In both cases the driver creates one `SandboxWarmPool` with zero replicas for the template. The pool
name comes from a hash of the run ID and the template name.

- The step is idempotent. On `AlreadyExists` from the API server the driver reads the object. An
  object with the run label of this run is success. An object with a different run label or with
  none raises an error, and the driver does not change it. The step never changes the `replicas` of
  a pool that exists.
- The driver records each key that it has ensured. Later calls with the key make no API request for
  the step, until `reap(run_id)`. Concurrent first calls for one key create each object one time.
- `reap(run_id)` clears the records, before it deletes an object. The next `warm_pool`,
  `resize_pool` with more than zero replicas, or `acquire` thus runs the step again and creates the
  template and the pool again. Both fleets support a `setup()` or a `run()` after `teardown()`, and
  `teardown()` calls `reap`. The records are in the memory of the driver instance, thus only a
  `reap` through that instance clears them. A name that `ensure_template` returned before the reap
  names a deleted template, and a call with it raises the missing-template error. A call that
  overlaps the reap is in [Calls that overlap a teardown](#calls-that-overlap-a-teardown).
- `ensure_template(env)` uses `env.image` as `rootfs_image` and `default-template` as `template_id`.
  A later call with the returned name and no `rootfs_image` uses the same template and pool.

### Objects are per run

The names of the derived templates and of the pools include the run ID. Thus two runs do not share
an object, and the reap of one run cannot delete the objects of a different run.

- A driver instance serves one run. It takes the run ID from `AgentSandboxDriver(run_id=...)`, which
  is optional. Without it, the first `warm_pool`, `acquire` or `configure_labels` binds the driver
  to its `run_id`. A later one of these calls with a different run ID raises before it writes.
- The three calls bind the driver after all their checks that need no write, just before their first
  write. A call that raises before that, for a policy, a missing template or a label that is not
  valid, binds and stores nothing. A call whose write fails keeps the bind.
- `reap` and `verify_teardown` accept each run ID and do not bind the driver. One driver without a
  run ID can thus reap two runs in sequence (see
  [Cleanup when the client dies](#cleanup-when-the-client-dies)). A `reap` of a run that is not the
  run of the driver does not change the first-use records of the driver.
- Two runs in one namespace with the same image and the same sandbox type get two templates and two
  pools. Each run fills its own pool and resizes only its own pool.
- `AlreadyExists` thus comes only from the same run: a retry, a second thread, or a second process
  with the same `FleetConfig.run_id`. Processes with one run ID are one run and share its objects,
  as on Substrate. A reap from one of them deletes the objects of all of them.
- `reap(run_id)` selects by the run label. It deletes the claims, the pools and the derived
  templates of the run. It does not delete a template that the driver did not create. The driver
  keeps its run ID after a reap and clears its first-use records (see
  [Templates and pools on first use](#templates-and-pools-on-first-use)). How it lists and deletes
  is in [Reap of a large run](#reap-of-a-large-run).
- `resize_pool`, `unwarm_pool`, `pool_size` and `ensure_template` carry no run ID. They use the run
  ID of the driver. With none, a step that must create an object raises before it writes. This is
  the case of `SandboxFleet.set_pool_replicas` with more than zero replicas on a new image before
  any other call, with `label_environments=False`. With `label_environments=True` the fleet calls
  `configure_labels` first, which binds the run ID. `resize_pool` with zero replicas, `unwarm_pool`
  and `pool_size` find no pool and create nothing.

Pools are not shared between runs. A run does not get the warm replicas of an earlier run, and each
run pays its own pool fill. The alternative is a pool that outlives a run, with a reap that deletes
claims only (see [Open decisions](#open-decisions)).

### Reap of a large run

A run has one derived template and one pool for each image, plus its claims. A run with tens of
thousands of images thus has tens of thousands of objects of each kind. `reap(run_id)` and
`verify_teardown(run_id)` must stay inside the request limits for such a run:

- **Paginated lists.** Each list has the label selector of the run, a `limit` (500 by default) and
  the `continue` token of the page before. Neither call makes a list without a limit. When the API
  server reports that the token expired (`410`), the list of that kind starts again (see the next
  item).
- **Bounded restarts.** The list of a kind starts again at most 5 times in one call. After that
  `reap` continues with the next kind, then raises an error that names the kind with the incomplete
  list. `verify_teardown` raises the same error, because a partial report can read as a clean
  teardown.
- **One attempt for each object.** An object whose delete failed, or that has a `deletionTimestamp`
  and a finalizer, is in the new list again. `reap` keeps the UIDs of the objects that it tried in
  this call. It does not try, count or report one of them a second time. A retry after a `429` is a
  part of one attempt. `verify_teardown` drops the names of a kind when the list of that kind starts
  again, thus it reports each object one time.
- **One page at a time.** `reap` deletes the objects of a page before it reads the next page. It
  does not hold the objects of the run in memory, only their UIDs.
- **Bounded concurrent deletes.** At most `delete_concurrency` delete requests are in flight, an
  argument of `AgentSandboxDriver` with the default 16. Not found from a delete is success.
- **Order.** Claims, then pools, then derived templates. The pods of the claims and the warm
  replicas of the pools thus go first.
- **Failures.** A delete that fails does not stop the other deletes. `reap` tries each object, then
  raises an error that gives the number of objects that are left. A `429` tries again with a
  backoff.
- **A second reap is safe.** A reap that stopped, by an error, a timeout or a dead process,
  continues with a second `reap(run_id)` from any process. The second call lists what is left.
- **`verify_teardown(run_id)`** reads the same paginated lists and deletes nothing. It keeps the
  names of the objects that are left, not the objects.

`reap` returns the number of objects that it deleted. As arithmetic, not as a measurement: 30,000
objects with 16 deletes in flight and 50 ms per request take about 94 s.

The alternative is one `deletecollection` request for each kind (see
[Open decisions](#open-decisions)). It is one request, but it needs the `deletecollection` right on
the three resources, it returns no count, and a timeout of the request leaves a part of the objects
with no report of which. The plan thus uses lists and deletes, which need only the `list` and
`delete` rights that the driver has already.

### Calls that overlap a teardown

A `warm_pool`, a `resize_pool` with more than zero replicas, an `ensure_template` or an `acquire`
can run at the same time as `reap(run_id)` or `close()`. Without a rule it can create a pool after
the reap listed the pools, and that pool keeps its warm replicas until a second reap.

The driver has one teardown counter for each run ID. `reap(run_id)` adds one to the counter of
`run_id` when it starts. `close()` adds one to all counters. The four calls read the counter of
their run ID at their start. They read it again before each write, after each write, and while they
wait for a pod or a replica. A call is stale when the counter changed or when a reap of its run ID
or a `close()` is in progress. The Substrate driver has the same check (`_run_reaped_since`,
`_may_pool` and `_ttl_reap_seq` in
[`backend/substrate.py`](../../../clients/python/src/ate_env_rl/backend/substrate.py)).

- **A stale call** sends no create and no change of `replicas`, records no first-use key, starts no
  renewal, and raises `SandboxStartError` with `retryable=False`. A stale `acquire` deletes its
  claim first. A call that starts while the reap or the close is in progress is stale too.
- **`reap(run_id)`** does these steps in order: it adds one to the counter, stops the renewals,
  clears the first-use records, waits for the writes of the driver for that run that are in flight,
  then lists. Each write has a request timeout, which bounds the wait. The lists thus contain each
  object that a stale call created.
- **`close()`** waits until the stale calls end, then ends the renewal thread. A template or a pool
  that a stale call created before the close stays until a reap, as each other pool does.
- **After the teardown.** A call that starts after `reap` or `close()` returned is not stale. It
  runs the first-use step, and an `acquire` with a time to live starts the renewal thread again. The
  Substrate driver also takes calls after `close()`. The claims that were held at the `close()` get
  no renewal again.
- **A reap of a different run** changes only the counter of that run. It stops no call and no
  renewal of the run of the driver.

What stays open:

- A write that passes its request timeout can still reach the API server after the lists of the
  reap. `verify_teardown(run_id)` reports the object, and a second reap deletes it.
- The counters are in the memory of the driver instance. A reap from a different process does not
  stop the calls of this one. Stop the other processes of a run before the reap.

### Labels and time to live

`AgentSandboxDriver` implements the four optional hooks of `BackendDriver`: `check_labels`,
`configure_labels`, `check_time_to_live` and `configure_time_to_live`. The fleet calls them from
`_ensure_server_features()`, before the first warm call and the first acquire.

**The run label does not depend on `label_environments`.** Each object that the driver creates has
the label `ate-env.dev/run-id` (the key of `FLEET_RUN_ID_LABEL`) with the run ID of the driver. The
run ID comes from the `run_id` argument of `warm_pool` and `acquire`, which the fleet always sends.
With `label_environments=False`, the default, the fleet calls no label hook. The objects then have
the run label and no other label of the fleet, and `reap`, `verify_teardown` and `AD-10` work as
with labels on.

**With `label_environments=True`:**

- `check_labels()` returns. It makes no write.
- `configure_labels(run_id, owner, labels)` binds a driver that has no run ID to `run_id`, and
  stores the owner and the custom labels. `fleet.preflight()` makes this call before any `warm_pool`
  or `acquire`, thus the driver usually has no run ID at that time. Each claim that the driver
  creates afterward has `ate-env.dev/owner` and the custom labels in its `metadata.labels`, next to
  the run label.
- Each pool and each derived template that the driver creates afterward has `ate-env.dev/owner` too,
  next to the run label. They are per run, and after the claims of a dead client expire they are the
  objects that an administrator must attribute (see
  [Cleanup when the client dies](#cleanup-when-the-client-dies)). They do not get the custom labels.
- The fleet calls `configure_labels` before its first warm call and its first acquire, thus before
  the first-use step. An object from a direct driver call before `configure_labels` has no owner
  label. The driver does not change the labels of an object that exists. A pool thus keeps the owner
  of the process that created it, also when a second process with the same run ID has a different
  owner.
- `configure_labels` raises before any write for a `run_id` that conflicts with the run ID that the
  driver already has, and for a key or a value that is not a valid Kubernetes label. A call that
  raises binds and stores nothing. A Kubernetes label value has at most 63 characters. The limit of
  the fleet is 256 bytes, which is the limit of `ate-env-api`.

**Labels on the pod.** The labels of a claim identify the environment for `reap`, for
`verify_teardown` and for an administrator. Labels on the pod are an option:
`AgentSandboxDriver(label_pods=True)`, off by default. With it the driver also sends the labels in
the claim's `spec.additionalPodMetadata`. The driver does not patch a pod, thus it needs no `patch`
right on `pods`.

What Agent Sandbox does with that field was read at `dced311e` of its `main`, an earlier commit than
the `ebff9e3b` of this plan. It was not run:

- The claim controller merges `additionalPodMetadata` into the pod template metadata of the
  `Sandbox` that the claim adopts from the warm pool. The `Sandbox` controller then applies the
  labels to the pod that already runs. Labels in the claim's `metadata.labels` do not go to the pod.
- The claim controller accepts a pod label only when its key has a domain prefix from an allowlist.
  The list is the key `allowed-label-domains` of the ConfigMap `agent-sandbox-config`, and the
  default is `sandbox.users.io`. A claim with a different key fails.

Thus `label_pods=True` needs `ate-env.dev` in that allowlist, and each custom label needs a key in
an allowed domain. With a key that the controller refuses, `acquire` raises a start error with the
message of the controller, and deletes the claim. With `label_pods=True`, `acquire` returns after
the pod has the labels.

**Time to live.**

- `check_time_to_live()` returns. It makes no write.
- `configure_time_to_live(time_to_live_s)` stores the value. Each claim that the driver creates
  afterward has `lifecycle.shutdownTime` at that time from now, and `lifecycle.shutdownPolicy`
  `Delete`. A thread of the driver moves `shutdownTime` forward while the fleet holds the instance
  (see [Renewal of the time to live](#renewal-of-the-time-to-live)).
- The upstream default policy is `Retain`, which keeps an expired claim. The driver sets `Delete`,
  thus an expired claim goes away with its sandbox and its pod.
- Only a claim has a time to live. A `SandboxWarmPool` and a `SandboxTemplate` have no expiry field
  at `dced311e`. They stay until a reap (see
  [Cleanup when the client dies](#cleanup-when-the-client-dies)).
- Without `time_to_live_s` the fleet calls no time-to-live hook, and a claim has no shutdown time.

To verify in the Kind job with the pinned release (PR 4), before these are facts:

- After `acquire` from a warm pool with `label_pods=True`, the pod that ran before the claim has the
  labels.
- A claim with a label key outside the allowlist fails with a message that `acquire` can report.
- A claim past its `shutdownTime` with the policy `Delete` is deleted with its sandbox and its pod,
  with no call from the client.
- What the controller does with a renewal that arrives after the `shutdownTime` and before the
  delete.

When the pinned release does not apply the labels to a running pod, the option changes to a pod
patch by the driver after `acquire` (see [Open decisions](#open-decisions)).

### Renewal of the time to live

The renewal has the schedule of the Substrate driver
([`backend/_ttl.py`](../../../clients/python/src/ate_env_rl/backend/_ttl.py)). The requests go to
the Kubernetes API server and not to `ate-env-api`.

- **One write per claim.** A renewal is one merge `PATCH` of the claim's `lifecycle.shutdownTime` to
  the time to live from now. The Kubernetes API has no write for more than one object, thus the
  driver does not batch renewals.
- **Only held claims.** The driver renews a claim from its create in `acquire` until the driver
  deletes it or closes (see the list below). A warm replica has no claim and no renewal. Thus `n`,
  the number of renewed claims, is at most the number of instances that the fleet holds, which
  `FleetConfig.max_concurrent` bounds.
- **Schedule.** Each claim is due one third of the time to live after its last renewal that
  succeeded. One thread of the driver holds the queue, ordered by the earliest `shutdownTime`. The
  first due time of a claim has a random offset, thus the claims of one burst of acquires do not
  come due together.
- **Bounded concurrency.** At most `renewal_concurrency` requests are in flight, an argument of
  `AgentSandboxDriver` with the default 16 of the Substrate driver. The connection pool of the
  renewal client has that size. Each request has a timeout of the smaller of 10 s and one third of
  the time to live.
- **Rate.** The driver sends `3 * n / ttl` writes per second. This is the estimate of
  `_warn_ttl_capacity` in the fleet. With the minimum time to live of 90 s, 1,000 held claims are 33
  writes per second and 10,000 are 333.
- **Bound.** With `c` requests in flight and a request time of `L`, the driver completes `c / L`
  renewals per second. The renewals keep their schedule while `3 * n / ttl` is not more than
  `c / L`, thus while `n` is not more than `c * ttl / (3 * L)`. As arithmetic, not as a measurement:
  16 requests in flight, 50 ms per request and 90 s give 9,600 claims.

The driver stops the renewal of a claim before it sends the delete of that claim. A claim that the
driver deletes on purpose thus gives no `ttl_lost` event. This is the order of the Substrate driver:

- **`release`** stops the renewal of its claim, then deletes the claim. When the delete fails, the
  renewal starts again, unless a `reap` of the run or a `close()` started in the meantime.
- **An `acquire` that fails** (a timeout, a claim that the controller refuses, a cancel) stops the
  renewal of its claim, then deletes the claim.
- **`reap(run_id)`** with the run ID of the driver stops the renewal of all claims of the driver
  before it lists an object. A reap of a different run stops no renewal. When a delete of the reap
  fails, the renewal does not start again, thus the claim expires at its `shutdownTime`.
- **`close()`** stops the renewal of all claims and ends the renewal thread. It deletes no claim
  that the fleet holds. `SandboxFleet.close()` calls `teardown()` first. `AsyncSandboxFleet.close()`
  does not, thus a claim that is left expires at its `shutdownTime`.
- **An `acquire` in progress** when the `reap` or the `close()` starts gets no renewal. It deletes
  its claim and raises (see [Calls that overlap a teardown](#calls-that-overlap-a-teardown)).
- **A request in flight** when its renewal stops has no effect on the driver: it gives no event, no
  warning and no retry, for each result.

A renewal that is late:

- A claim expires one time to live after its last renewal that succeeded. Thus two due times in
  sequence can pass with no success before the claim is at risk.
- A renewal that fails, a `429` from the API server included, tries again after a backoff of at most
  5 s. The claims with the earliest `shutdownTime` go first.
- When a claim has no success two thirds of the time to live after its last one, the driver logs a
  warning and records the event `ttl_late_renewal`, as the Substrate driver does. The renewal
  continues.
- When a claim has no success for the full time to live, the claim controller deletes the claim, its
  sandbox and its pod, also while a command runs. The driver does not prevent this and does not
  create the claim again.
- The next renewal of that claim gets not found. The driver stops the renewal of the claim and
  records the event `ttl_lost`. Only a claim whose renewal the driver did not stop gives this event.
  A command that runs loses its stream, and the pod read gives `SandboxLostError` with the reason
  `deleted` (see [Pod identity](#pod-identity)). `is_alive()` returns false. The task fails as a
  lost sandbox, not as an exit code.
- The driver computes `shutdownTime` from the clock of the client. A client clock that is behind the
  clock of the controller makes each claim expire that much earlier.

The ceiling on the cluster side is in [Risks](#risks). The warning of `_warn_ttl_capacity` fires
above 25 writes per second and its text names `ate-env-api`. That number is for the store of
`ate-env-api` and is not a limit of this path. The plan does not change the warning.

### Cleanup when the client dies

A client that dies runs no teardown. Its claims, its pools and its derived templates stay in the
cluster, with the pods of the claims and the warm replicas of the pools. No server deletes them (see
[What a client-side driver trades](#what-a-client-side-driver-trades)). The plan has four means of
cleanup. None of them needs the memory of the dead client.

1. **The run label and the owner label.** Each object has `ate-env.dev/run-id`. With
   `label_environments=True` each claim, each pool and each derived template also has
   `ate-env.dev/owner`. A caller that sets `FleetConfig.owner` thus names its team or its job on
   each object of the run, and the list command below shows it for the pools that are left after the
   claims expire. Without `label_environments=True` no object has an owner label. Set
   `label_environments=True` and `FleetConfig.owner` for each run on this driver.
2. **A reap from any machine.** `AgentSandboxDriver(namespace=...).reap(run_id)` selects the objects
   by the run label and reads no local state. A new process with Kubernetes credentials for the
   namespace can run it, and `verify_teardown(run_id)` reports what is left. A job that starts again
   with the same `FleetConfig.run_id` gets the same result from `fleet.teardown()`.
3. **The time to live of a claim.** With `FleetConfig.time_to_live_s`, the renewals stop when the
   client dies. The claim controller then deletes each claim, with its sandbox and its pod, at the
   `shutdownTime` of the claim. That is no later than one time to live after the last renewal.
   Without a time to live a claim does not expire. Set a time to live for each run on this driver.
4. **An administrator, without the client.** The cluster administrator lists and deletes by label
   with `kubectl`. The commands need the `list` and `delete` rights on the three resources.

```bash
# The objects of all runs, in all namespaces, with the run, the owner and the age.
kubectl get sandboxclaims,sandboxwarmpools,sandboxtemplates --all-namespaces \
  -l ate-env.dev/run-id -L ate-env.dev/run-id,ate-env.dev/owner

# The objects of one run.
kubectl -n <namespace> delete sandboxclaims,sandboxwarmpools,sandboxtemplates \
  -l ate-env.dev/run-id=<run ID>
```

The controllers of Agent Sandbox delete the sandboxes and the pods of a deleted claim or pool. The
page of the package gives these commands.

What stays open:

- **Pools and templates do not expire.** A `SandboxWarmPool` has no expiry field (see
  [Labels and time to live](#labels-and-time-to-live)). The pool of a dead run keeps its warm
  replicas, and their nodes, until a reap or an administrator deletes it. This is the largest cost
  of a dead client.
- **The objects do not say that the client is alive.** With a time to live, a claim whose
  `shutdownTime` moves forward has a live client. A pool has no such sign. An old
  `creationTimestamp` is not proof of a dead run.
- **No scheduled sweep.** The plan has no job in the cluster that deletes old runs. The alternative
  is in [Open decisions](#open-decisions).

To verify in the Kind job with the pinned release (PR 4), before these are facts:

- After the delete command, no claim, pool, derived template, sandbox or pod of the run is left.
- After a client that the test kills, each claim of the run is gone at its `shutdownTime`.

### Preflight

The driver cannot see the `FleetConfig` or the tasks at `preflight()` (see
[What exists](#what-exists)). Two checks cover the features that the driver does not support:

- **In the driver, no core change.** Each call that carries `egress_policy` (`warm_pool`,
  `resize_pool`, `unwarm_pool`, `pool_size`, `acquire`) raises `SandboxProtocolError` with a message
  that names the feature. It does not raise `NotImplementedError`, because the fleet reads that
  error from `resize_pool` as "the driver cannot resize" and then calls `warm_pool`. The check runs
  before the first-use step, thus the call creates no object. Objects of earlier calls for pools
  without a policy can exist. A reap removes them.
- **In the fleet, one core change (PR 1a).** `BackendDriver` gets one optional method,
  `check_egress_policy()`. The default returns, thus the Substrate and mock drivers do not change.
  `AgentSandboxDriver.check_egress_policy()` raises `NotImplementedError` with a message that names
  the feature, as the base hooks `check_labels` and `check_time_to_live` do. It makes no API
  request.

The fleet calls the hook where it calls the label and time-to-live hooks, when
`FleetConfig.egress_policy` is set or a loaded task has a policy:

| Function of both fleets                                                          | Paths that it covers                                                                                                                                | Result with this driver                                                                                                                                                            |
| -------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `_ensure_server_features()`, `_ensure_server_features_async()`                   | `preflight()`, `setup()`, each warm call with more than zero replicas, each acquire, and `run()` with a loaded task, with each strategy, `none` too | `PreflightError` with the message of the hook, as for the label and time-to-live hooks. No object exists.                                                                          |
| `_server_feature_preflight_checks()`, `_server_feature_preflight_checks_async()` | `preflight_report()`                                                                                                                                | A check with the name `egress_policy` and the status `failed`, or `skipped` after a failed connectivity check. With `failed`, `strict=True` raises `PreflightError` that names it. |

PR 1a also changes how the two functions return:

- The first return, for a fleet with no labels and no time to live, gets the policy condition.
- `_ensure_server_features_async()` has a second return, in its retry loop, when no label check and
  no time-to-live check is pending (`not check_labels_now and not check_ttl_now`). It gets the
  policy condition too. Without it, an `AsyncSandboxFleet` with labels or a time to live that are
  already checked returns there, and a task with a policy that `add_tasks` loads after `preflight()`
  does not reach the hook. `_ensure_server_features()` of `SandboxFleet` has no such return.
- The egress check is not part of the combined path. For a driver with `verify_server_features` or
  `check_server_features`, the functions make one call for labels and time to live together.
  `_server_feature_preflight_checks()` returns from that path. The egress check runs on that path
  too, and with only one of the two features on.
- After a failed connectivity check, `_server_feature_preflight_checks()` calls no hook and reports
  each check as `skipped`. The `egress_policy` check is `skipped` there too.

A fleet with `strategy="none"` and a loaded task thus fails in `run()` before the first acquire,
with no call of `preflight()` by the caller. A task with a policy that `add_tasks` loads after
preflight fails at the next acquire or warm call, in `_ensure_server_features()`, before the call
reaches the driver. The driver check stays as the guard for a direct driver call and for a fleet
without PR 1a.

PR 1a does not change the conditions on which the fleet calls `_ensure_server_features()`. They are
those of the label and time-to-live hooks. Thus these paths do not get the `PreflightError` of the
fleet check:

- **`run()` with no loaded task.** `AsyncSandboxFleet.run()` skips the function with each strategy.
  `SandboxFleet.run()` skips it with `none`; its other strategies call `preflight()` and raise
  `PreflightError`. A run that skips the function makes no warm call and no acquire, creates no
  object and returns an empty list.
- **A policy that only the call carries.** The condition of the hook reads
  `FleetConfig.egress_policy` and the loaded tasks. It does not read the arguments of a call. An
  `acquire` of a task with a policy that is not loaded, or an `egress_policy=` argument of
  `warm_images`, `warm_image` or `set_pool_replicas`, calls the function, which does not call the
  hook. The driver check then raises `SandboxProtocolError` (`AD-32`) and not `PreflightError`
  (`AD-21`).
- **Calls with zero replicas, `unwarm_image` and `pool_size`.** `warm_images(..., replicas=0)` makes
  no driver call. `set_pool_replicas(image, 0)` calls the driver. `unwarm_image` and `pool_size`
  call it for an image that the fleet has a template for. With a policy, the driver check refuses
  each of these calls (`AD-32`).

No path thus creates an object for a policy. The alternative is a check of
`FleetConfig.egress_policy` in each `run()`, also with no task (see
[Open decisions](#open-decisions)).

No strategy check is necessary, because no value of `FleetConfig.strategy` needs suspend or fork.
`release(recycle=True)` is refused (`AD-9`).

Without PR 1a the driver check still holds (`AD-32`), and `AD-21`, `AD-31` and `AD-42` do not.

### Backend label

On `main`, a fleet with this driver reports the backend `substrate` (see
[What exists](#what-exists)). The run report then has a `substrate` block with the `ate-env-api`
endpoint of the `FleetConfig`, and the fleet's metrics count the run as Substrate. The driver's own
events have the label `agent-sandbox`, thus one run has two backend labels.

PR 1b changes the label rule in `fleet.py`. A driver that the caller passes with `driver=` keeps its
`backend_name` as the backend label. `AgentSandboxDriver.backend_name` is `agent-sandbox`.
`FleetConfig.backend` keeps its two values and its validation. The reports of the Substrate and mock
drivers do not change (`AD-41`).

PR 1a and PR 1b are the only changes to `ate_env_rl` source in this plan.

### Commands and files

`PodExecRuntime` opens the exec stream itself and gives the env-rl contract:

- `ExecResult` with the exit code from the stream's status channel, and separate stdout and stderr.
- `timeout_s` ends the command in the sandbox and returns `timed_out=True` (see
  [Timeouts](#timeouts)).
- `cwd` and `env` apply through a wrapper command.
- `write_file` and `read_file_bytes` use the stdin and stdout of an exec, with a documented size
  limit.
- A pod that is gone or replaced raises `SandboxLostError`. An API server failure raises an
  infrastructure error. Neither becomes an exit code (see [Pod identity](#pod-identity)).

### Pod identity

The pod exec API addresses a pod by name and has no precondition on the pod UID. A pod that the
controller creates again has the name of its `Sandbox`, thus the same name and a new UID.

- `acquire` records the pod UID.
- `exec`, `stream_process`, `write_file` and `read_file_bytes` do not read the pod before the exec.
  A call that succeeds makes one API request.
- When the exec fails to start, or its stream ends with no status, the runtime reads the pod one
  time. A missing pod raises `SandboxLostError` with the reason `deleted`. A different UID raises it
  with the reason `replaced`. The same UID raises an infrastructure error.
- `PodExecRuntime` overrides `is_alive(timeout: float | timedelta | None = None)`, with the
  signature of `RuntimeGuestHook.is_alive`. `SandboxHandle.is_alive` passes `timeout=` by keyword,
  thus an override without the parameter raises `TypeError`. The default of `RuntimeGuestHook`
  returns true and reads nothing, thus a replaced pod reads as alive. The override reads the pod one
  time and runs no command.
  - `timeout`, in seconds or as a `timedelta`, is the request timeout of the pod read. `None` uses
    the default request timeout of the runtime. A negative, NaN or infinite value raises
    `ValueError` before the request, as on the Substrate runtime.
  - It returns false for a missing pod and for a different UID.
  - For the recorded UID it returns false when the pod phase is `Failed` or `Succeeded`, or when the
    pod has a `deletionTimestamp` (a pod that terminates). No container of such a pod takes a new
    exec, or the pod goes away soon.
  - For the recorded UID it returns true in each other case. It does not read the `Ready` condition,
    because a pod that is not ready can become ready again.
  - An API server failure and a read that passes `timeout` raise an infrastructure error, thus a
    failed read does not read as a dead sandbox.
  - On a closed runtime it returns false and makes no request.
  - `is_alive_async` has the same parameter and the same results.

The window that stays open is in [Risks](#risks).

### Timeouts

The pod exec API has no call that signals or ends the remote process. A closed exec stream does not
end it reliably, and it does not end its children. Thus the runtime does not use the stream to end a
command. The sandbox ends it, in two steps:

1. **Deadline in the sandbox.** The wrapper command records the ID of the command, starts it, and
   ends it at `timeout_s`. The wrapper reports the expiry apart from the exit code of the command.
2. **Second exec from the client.** The client waits `timeout_s` plus a short grace period for the
   exec status. With no status, the runtime runs a second exec that ends the command by the recorded
   ID, then closes the stream. The call returns `timed_out=True` when the second exec succeeds, and
   raises an infrastructure error when it fails. A command that already ended is success, because
   the command is gone. An exec that does not start, a missing record, and each error of the kill
   other than "no such process" are failures.

A `stream_process` iterator that the caller closes before the process exits uses the second exec of
step 2, with the same rule for a process that already ended.

**The life of the record.** The client gives each exec a unique ID. The record is one small file
with that ID in its name, in the temporary directory of the container:

- **Before the command.** The process that becomes the command writes its process ID and its start
  time to the record, then starts the command in its place. Thus each command that ran has a record.
  When the write fails, the command does not start and the call raises an infrastructure error. A
  Windows process cannot start a command in its place. There the wrapper writes a record with no
  process ID first, starts the command, then adds the ID and the start time. It holds the handle of
  the process until the record says `ended`, thus Windows does not use the ID again. A second exec
  that finds a record with no process ID is a failure.
- **When the command ends**, by itself or by a kill, the wrapper does not remove the record. It
  changes the record to `ended`.
- **The second exec** reads the record. `ended` is success, and it sends no signal. Otherwise it
  compares the start time of the process that has the recorded ID now. A different start time or no
  process is a command that ended: it is success, and it sends no signal. Only the same start time
  gets the kill. A process ID that the system used again thus gets no kill. No record means that the
  command did not start or that the container started again, which is a failure.
- **Removal.** The client needs a record until it has the exec status or until the second exec
  succeeds. After that it sends the ID with a later exec of the sandbox, at most 100 IDs in one
  exec, and the wrapper of that exec removes the files. No removal makes an API request of its own.
  The files that are left go away with the pod.

The Substrate guest has the same rule: its tracker keeps the state of a process that ended and sends
no signal to it (`Signal` in [`guest/process/tracker.go`](../../../guest/process/tracker.go)). The
tracker keeps the last 100 such processes. This driver removes by ID and not by count, thus a record
that a call can still need is always there.

| Command form                                   | How the command ends                                                                                                                                                 | What `AD-15` promises                                                                                            | Out of scope                                                                                                                                                                   |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `bash -c` (arm64, Kata, Firecracker, GPU)      | The wrapper makes the command the leader of a new process group. At the deadline it sends `SIGKILL` to the group. The second exec sends `SIGKILL` to the same group. | No process of the group is in the pod. This is the rule of the Substrate guest, which signals the process group. | A process that left the group (its own session, a daemon). A child that still runs after the command ended by itself: the Substrate guest also stops its timeout at that time. |
| `cmd /c`, `pwsh -Command` (Windows containers) | A PowerShell wrapper starts the command and waits. At the deadline it ends the process tree (`taskkill /T /F`). The second exec does the same by process ID.         | The command and the children that the tree walk finds are gone.                                                  | A child whose parent exited before the kill. An image without PowerShell has no deadline in the sandbox.                                                                       |
| `adb shell` (Android)                          | The `bash -c` rule applies to the `adb` client in the pod. On the device, the command runs under the device's `timeout` with `SIGKILL`.                              | The `adb` client is gone from the pod, and the command is gone from the device.                                  | Children of the command on the device.                                                                                                                                         |

The wrapper needs `bash` in a Linux image, which the string command contract needs already. It uses
`setsid` when the image has it, and bash job control otherwise.

To verify in the contract tests and the Kind job, before these are facts:

- The second exec sees the process IDs, the start times and the record of the first exec, on runc
  and on Kata.
- The Windows tree kill ends each child, and the base images have PowerShell (PR 7).
- The device ends the command when the `adb` client ends, and the device's `timeout` is in each
  supported system image (PR 6).

### Sandbox types

A `SandboxType` is the pod template settings plus the command form.

| Type               | Template settings                           | Command form                | Notes                                               |
| ------------------ | ------------------------------------------- | --------------------------- | --------------------------------------------------- |
| arm64              | node selector for the architecture          | `bash -c`                   | Task images must have an arm64 variant.             |
| Kata, Firecracker  | runtime class                               | `bash -c`                   |                                                     |
| GPU                | resource limits or DRA claims               | `bash -c`                   |                                                     |
| Windows containers | node selector for the OS, keepalive command | `cmd /c` or `pwsh -Command` | Pod exec works on Windows nodes. No daemon to port. |
| Android            | emulator image, KVM device                  | `adb shell` prefix          | Readiness command: boot complete.                   |

In the env-rl contract a string command means `bash -c`. The runtime maps it to the command form of
the type. `RuntimeGuestHook.initialize()` runs `["bash", "-c", init_script]` as a list, which no
command form maps. Thus `PodExecRuntime` must override `initialize()` and send `init_script` as a
string command (`AD-23`). The R2E-Gym and SWE-bench adapters assume bash and stay Linux-only.

The GPU page has one template for each GPU shape that it documents, a shape being a GPU model and a
count. For each shape it states the isolation, the snapshot support (none on this driver) and the
limits of that isolation layer that a run confirmed. A limit that no run confirmed is named as not
verified. PR 5 selects the shapes.

Isolation is the isolation of the pod. A Windows container shares the kernel of its node, and a pod
with a KVM device has more privilege than a gVisor pod. Each type's page states its isolation.

## What does not carry over

| Fleet SDK feature                                           | On this driver                                                                                                              |
| ----------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| Suspend, fork, golden snapshots, wake on request            | Not supported. No fleet strategy needs them. `recycle` is refused.                                                          |
| Output that resumes after a client disconnect               | Not supported. Output after a lost stream is lost. The command can continue in the pod (see [Risks](#risks)).               |
| Port proxy                                                  | Not supported.                                                                                                              |
| Egress policy by hostname                                   | Not supported. A fleet or a loaded task with a policy fails at preflight (PR 1a). A call with a policy fails in the driver. |
| Server-side authorization, telemetry and time-to-live sweep | Not present. The caller holds Kubernetes credentials with rights on the objects and on `pods/exec`.                         |

## Pull requests

| #   | Content                                                                                                                                                                                                                                                                                                                                                                                       |
| --- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 0   | This plan and the criteria.                                                                                                                                                                                                                                                                                                                                                                   |
| 1   | A contract test suite for `BackendDriver` and `RuntimeGuestHook` in `clients/python/tests`, run against the mock driver.                                                                                                                                                                                                                                                                      |
| 1a  | Core: the optional `BackendDriver.check_egress_policy()` with a default that returns, and the calls from both fleets (see [Preflight](#preflight)). Its own pull request, a prerequisite of `AD-21`, `AD-31` and `AD-42` only.                                                                                                                                                                |
| 1b  | Core: a driver passed with `driver=` keeps its `backend_name` as the backend label of the fleet (see [Backend label](#backend-label)). Its own pull request, a prerequisite of `AD-41` only. PR 1a and PR 1b are the only changes to `ate_env_rl` source.                                                                                                                                     |
| 2   | `integrations/agent-sandbox`: `resources`, the driver, `PodExecRuntime` with the Linux command form, the rule for calls that overlap a teardown (`AD-62` to `AD-64`), unit tests on a fake Kubernetes API, CI job, and what the rule `integration-shape` of `hack/verify/layers.py` needs: a member of the `uv` workspace in the root `pyproject.toml` and a row in `integrations/README.md`. |
| 3   | A Kind job with a pinned Agent Sandbox release: acquire, exec, files, release, reap.                                                                                                                                                                                                                                                                                                          |
| 4   | Time to live and its renewal (`AD-50`, `AD-51`, `AD-58` to `AD-61`, `AD-65`), labels, `verify_teardown`, the reap of a large run (`AD-52`), and the cleanup without the client (`AD-45` to `AD-47`).                                                                                                                                                                                          |
| 5   | Linux type presets and pages: arm64, Kata and Firecracker, GPU.                                                                                                                                                                                                                                                                                                                               |
| 6   | Android: preset, readiness, `adb` command form, example.                                                                                                                                                                                                                                                                                                                                      |
| 7   | Windows containers: preset, command form, file transfer, example.                                                                                                                                                                                                                                                                                                                             |

## Risks

- **API drift.** The driver writes `v1beta1` objects itself. Each Agent Sandbox release can change
  defaults or fields. The Kind job pins a release, and a bump is its own pull request.
- **Pod exec at scale.** Each exec is a websocket through the API server. Measure before a large
  run. A held-open session per sandbox is the known mitigation.
- **Time-to-live renewal at scale.** The driver sends `3 * n / ttl` writes per second to the
  Kubernetes API server for `n` held claims, and each write starts one reconcile in the claim
  controller. With the minimum time to live of 90 s, 10,000 held claims are 333 writes per second.
  The driver keeps its schedule up to `c * ttl / (3 * L)` claims (see
  [Renewal of the time to live](#renewal-of-the-time-to-live)). The limit of the API server and of
  the controller is not measured. A renewal that stays late for one time to live lets the controller
  delete a sandbox in use. Measure before a large run. The mitigation is a longer time to live: 900
  s with 10,000 claims are 33 writes per second.
- **A process ID that is used again.** The second exec compares the start time, then sends the
  signal. The two steps are not atomic. A command that ends between them, with its ID in use again
  before the signal, gives a kill of a different process. The time between the steps is short.
- **Commands after a lost stream.** A lost exec stream does not end the command. The deadline in the
  sandbox ends it at `timeout_s`. A `stream_process` call has no deadline, thus its process can run
  until the release deletes the pod.
- **A replaced pod that answers.** The UID check runs only after a failed exec. When a pod is
  replaced under its name and the next exec succeeds, the command runs in the new pod and returns a
  normal result. The new pod has none of the earlier state, thus the task usually fails as a scored
  exit code. A read before each call does not close this window, and it doubles the API requests.
- **Two drivers, one contract.** Timeouts, exit codes, file limits and lost-sandbox errors must be
  the same on both drivers. The contract suite of PR 1 is the guard.
- **Credentials at the client.** This is a different trust model from a token for `ate-env-api`.
- **A client that dies.** Its pools keep their warm replicas until a reap or an administrator
  deletes them (see [Cleanup when the client dies](#cleanup-when-the-client-dies)).
- **A reap of a large run.** The reap is one delete request for each object, 16 at a time by default
  (see [Reap of a large run](#reap-of-a-large-run)). The time of a reap grows with the number of
  images of the run, and the pools hold their warm replicas until their delete. The time is not
  measured.
- **Cold start.** An image with no warm replica is a cold pod start. Warm pools cover fixed image
  sets.

## Open decisions

- Alternative A, B or C (see [Alternatives](#alternatives)). The plan proposes B.
- Order of the types after arm64.
- Windows as containers (this plan) or as a VM in a pod.
- Templates and pools per run (this plan), or shared between runs. Shared: the names omit the run
  ID, `reap(run_id)` deletes the claims only, and a different call or an administrator deletes the
  pools and the templates. Shared pools keep warm replicas across runs. They also need a rule for
  two runs that resize one pool.
- Pod labels through the claim's `additionalPodMetadata`, opt-in (this plan), or a pod patch by the
  driver after `acquire`. The patch needs no allowlist entry in the controller and takes each label
  key. It needs the `patch` right on `pods` for the caller.
- Paginated lists and bounded concurrent deletes in `reap` (this plan), or one `deletecollection`
  request for each kind. The second is fewer requests. It needs one more right for the caller and
  gives no count of the deleted objects.
- No scheduled sweep (this plan), or a heartbeat and a sweep job. The driver writes a heartbeat time
  on each pool while the client runs. A documented `CronJob` deletes the objects of a run whose
  heartbeat is old. This closes the gap of the pools of a dead client, and adds a component in the
  cluster.
- PR 1a (this plan), or no core change. Without PR 1a a policy fails at the first driver call that
  carries it, and `AD-21`, `AD-31` and `AD-42` drop.
- With no loaded task and an egress policy, `AsyncSandboxFleet.run()` with each strategy and
  `SandboxFleet.run(strategy="none")` return an empty list (this plan), or raise `PreflightError`.
  The second needs a check in `run()` of both fleets that is not on the path of the label and
  time-to-live hooks. The other strategies of `SandboxFleet.run()` call `setup()` or `preflight()`
  and raise `PreflightError` in both cases (see [Preflight](#preflight)).
- PR 1b (this plan), or no label change. Without PR 1b the run report and the fleet's metrics name
  the backend `substrate`, and `AD-41` drops.
