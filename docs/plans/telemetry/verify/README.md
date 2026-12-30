# Dafny models

Hand-written [Dafny](https://dafny.org) models of the telemetry code's pure functions, of
`SubstrateBackendDriver`'s warm-pool bookkeeping and time-to-live renewal state, and of the loop
that resumes a process's output stream in both clients. The first two back the properties in
[../properties.md](../properties.md), the time-to-live model also FL-100 of the
[fleet SDK criteria](../../fleet-sdk/acceptance-criteria.md), and the third the criteria of
[resumable exec](../../resumable-exec/acceptance-criteria.md). CI's `Dafny models` job runs them
(`make ci-dafny` locally) and checks the results against this file. Dafny does not read the Python
or Go code. A second check, `make verify-dafny-drift`, fails when a function a model describes
changes (see [Drift check](#drift-check)).

## Models

| File                        | Models                                                                                                                                                                                                                                                                                                                                                                                 | Expected result        |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- |
| `telemetry.dfy`             | `repo_family`'s reserved-name rename and `_bounded_family` (P-1 to P-3), `inject_metadata` (P-4 to P-7), `RunReport.add_phase` with the negative-duration clamp (P-8)                                                                                                                                                                                                                  | 14 verified, 0 errors  |
| `warm_pool.dfy`             | Warm-pool bookkeeping with one teardown that ends the driver. Module `WarmPool` is the design #221 ships; module `WarmPoolBefore` is the code before #221 (P-9 to P-11)                                                                                                                                                                                                                | 16 verified, 3 errors  |
| `warm_pool_generations.dfy` | Teardowns that bump a generation (`_teardowns`) and do not end the driver, a warm claim in two steps, ghost current and stale reservations, and the generation each pooled actor entered in                                                                                                                                                                                            | 32 verified, 3 errors  |
| `warm_pool_drain.dfy`       | #221's third review round and AC-15.8 to AC-15.10. Module `WarmPoolDrain`: `unwarm_pool` and a shrinking `resize_pool` that start a pool generation (`_pool_gens`), P-9, P-11 and DRAIN. Module `WarmPoolRunIds`: run ids, `reap(run)`, failed and cancelled deletes, `release`, a cancelled `warm_pool`, a cold `acquire` (ORPHAN, TRACKED)                                           | 65 verified, 10 errors |
| `output_resume.dfy`         | The follow loop of `clients/go/follow.go` and `clients/python/src/ate_env_rl/follow.py` with the guest's `StreamProcessOutput` as the server: spools that only grow, messages lost when a stream breaks, reopens from the received offsets, the budget of 11 attempts, the wait, the resume count and the window (RS-3, RS-10, RS-11, RS-13, RS-14, RS-18, RS-21, RS-23, RS-24, RS-38) | 76 verified, 0 errors  |
| `warm_pool_ttl.dfy`         | The time-to-live renewal state of #189 and #190: which actors `_TtlRenewalController` renews and in which state, across acquire, `warm_pool`, a warm claim, release, recycle, a failed delete, a reap and an expiry on the server, with each awaited controller call as a step that lands later (FL-41, FL-42, FL-45, FL-48)                                                           | 104 verified, 0 errors |

Each piece of code between two `await`s is one atomic action on a shared state. Proving that every
action keeps the invariant proves it for every interleaving of any number of concurrent calls.

### Lemmas that fail by design

| File                        | Lemma                               | Why it fails                                                                                                                                                                                       |
| --------------------------- | ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `warm_pool.dfy`             | `RecycleFinishNowSafe`              | Before #221 a recycle that awaited `suspend()` across a reap pools its actor after the teardown (P-10). One error.                                                                                 |
| `warm_pool.dfy`             | `WarmPlanNowSafe`                   | Before #221 `warm_pool` ignores reservations of overlapping calls (P-11). Two errors.                                                                                                              |
| `warm_pool_generations.dfy` | `PlanFirstCovers`                   | Bug A in #221's first version: reap kept the reservation counter, so a `warm_pool` started after the teardown counted it and returned short.                                                       |
| `warm_pool_generations.dfy` | `ClaimFailPutBackSafe`              | Bug B in #221's first version: a failed warm claim put its actor back in the pool after a teardown.                                                                                                |
| `warm_pool_generations.dfy` | `ClaimOkReturnsLive`                | Before #239 (AC-15.7): a warm claim whose `get()` succeeded after an overlapping reap deleted the actor handed the caller a deleted environment.                                                   |
| `warm_pool_drain.dfy`       | `CommitStaleBeforeSafe`             | Before the third round, a `warm_pool` call planned before an `unwarm_pool` pooled its actors afterwards (DRAIN).                                                                                   |
| `warm_pool_drain.dfy`       | `ResizeBeforeSafe`                  | Before the third round, a `resize_pool` below pooled plus in flight left the calls in flight free to fill the pool past the new size (P-11).                                                       |
| `warm_pool_drain.dfy`       | `DeleteFailBeforeSafe`              | Before the third round, a delete that failed after the run's reap kept the reaped run id (ORPHAN).                                                                                                 |
| `warm_pool_drain.dfy`       | `WarmCancelledBeforeSafe`           | Before #240 (AC-15.8): a `warm_pool` cancelled during its `create()` calls left the actors it had created alive and untracked (TRACKED).                                                           |
| `warm_pool_drain.dfy`       | `WarmSuspendFailedBeforeSafe`       | Before #240 (AC-15.8): a warm actor whose `suspend()` failed (`wait=True`) was neither pooled, returned nor owned, so it stayed alive and untracked (TRACKED).                                     |
| `warm_pool_drain.dfy`       | `WarmCommitDrainedBeforeSafe`       | Before #238 (AC-15.9): a `warm_pool` call torn down or drained owned its actors under its run id, so a cancel before its deletes started left them under the reaped run id (ORPHAN).               |
| `warm_pool_drain.dfy`       | `RecycleSuspendCancelledBeforeSafe` | Before #238 (AC-15.9): a recycle cancelled in `suspend()` after a reap went back under the reaped run id (ORPHAN).                                                                                 |
| `warm_pool_drain.dfy`       | `AcquireCommitBeforeSafe`           | Before #242 (AC-15.10): a cold `acquire` whose create overlapped its own run's reap stayed under the reaped run id (ORPHAN).                                                                       |
| `warm_pool_drain.dfy`       | `DeleteCancelledSafe`               | Before #238 (AC-15.9): a cleanup delete (`_delete_unpooled`) cancelled after the run's reap left the actor under the reaped run id (ORPHAN).                                                       |
| `warm_pool_drain.dfy`       | `ReleaseDeleteFailSafe`             | Before #238 (AC-15.9): a `release` whose delete failed or was cancelled while a reap ran put the actor back under the reaped run id, unless it was a recycle that saw the teardown first (ORPHAN). |

In `warm_pool_generations.dfy`, `PlanFixedSafe` (including "after a plan, the pool plus the current
generation's reservations covers `R`"), `CommitCurrentSafe`, `CommitStaleFixedSafe`,
`ReapFixedSafe`, `ClaimStartSafe` and `ClaimFailFixedSafe` verify the #221 design; `ClaimOkSafe` and
`ClaimOkFixedReturnsLive` verify #239's fix for AC-15.7 (a claim hands out its actor only if no reap
ran since the pop, so what it hands out is live, and otherwise deletes what is still owned;
`ClaimOkOtherRunWitness` checks the trace where a reap of another run kept the actor). `BugAWitness`
and `BugBWitness` verify concrete traces of bugs A and B.

In `warm_pool_drain.dfy`, `PlanDrainSafe`, `CommitCurrentDrainSafe`, `CommitStaleDrainSafe`,
`UnwarmFixedSafe` and `ResizeFixedSafe` verify the generations #221 ships; `ReapSafe`,
`StartDeleteSafe`, `DeleteOkSafe`, `DeleteFailFixedSafe`, `ReleaseStartSafe`, `ReleaseDeleteOkSafe`
and `AnyReapDeletesRetagged` verify the re-tag. `DeleteCancelledFixedSafe`, `WarmCommitDrainedSafe`
and `ReturnPoppedSafe` verify #238's fix for AC-15.9: a cancelled delete re-tags, a torn-down or
drained `warm_pool` owns its actors under `WARM_POOL_RUN_ID` from the start, and a release that pops
an actor and does not delete it (failed or cancelled delete, or a recycle cancelled in `suspend()`)
re-tags it whenever `_teardowns` changed since the pop (`_return_popped`, one atomic step under the
lock). `WarmCancelledFixedSafe` and `WarmSuspendFailedSafe` verify #240's fix for AC-15.8: a
cancelled `warm_pool` owns what it sent a `create()` for under `WARM_POOL_RUN_ID`, and an actor
whose `suspend()` fails is owned the same way and deleted. `AcquireCommitSafe` verifies #242's fix
for AC-15.10: a cold `acquire` whose run was reaped during its create owns the actor under
`WARM_POOL_RUN_ID`. `UnwarmRefillWitness`, `ResizeOverfillWitness` and `ReleaseOrphanWitness` verify
concrete traces.

In `warm_pool_ttl.dfy` the controller's table (`entries`) holds the renewed actors. A track, a
restore, the removal for a teardown and the removal before a delete each land as a step of their
own, with the `_ttl_reap_seq` and `_teardowns` the driver read before the await. `torn` is a ghost
set: the actors a reap took in its snapshot, and the actors a call gave up because a teardown ran
since the call started. `held` is a ghost set: the actors a caller holds, from an acquire or a warm
claim until a release or a delete of the actor starts. The `...Safe` lemmas prove that each action
keeps three properties:

- STOPPED: a torn actor is renewed only while a removal for it is on its way. After the removal
  lands it does not enter renewal again, by a track or restore in flight or after a failed delete.
  `QuietMeansStopped`, `NoRestoreOfTorn` and `NoRestoreOfTornRelease` state the consequences.
  `BackgroundDeleteNeverRestores`: a background delete that fails sends no restore, also with no
  teardown since its start.
- OWNED: a renewed actor is owned by the driver, is in a `warm_pool` or release call in flight, or
  has a removal on its way.
- STATE: a renewed actor in the pool, in a warm claim before its `get()` returns, or in a
  `warm_pool` call is in state `pooled`. A renewed actor that a caller holds is in state `held`,
  with the run that owns it, or with no run under `WARM_POOL_RUN_ID` (FL-45). `ClaimedIsHeld` states
  it for a warm claim.

The three are safety properties. They do not say that the driver tracks each actor it creates, or
that it restores each entry after a failed delete (the other half of FL-41 and FL-42). The witnesses
show that for single traces only.

`LateTrackWitness` and `EarlyTrackWitness` verify the two orders of a track call and the removal of
its run's reap; the second follows the reap to its end. `PoolCycleWitness` follows one actor from
`warm_pool` through a claim and a recycle and reads its state at each step. `FailedDeleteWitness`
and `FailedReleaseWitness` show that the entry goes back after a failed delete, and that it does not
after a reap or after a background delete. `DeletedWitness` shows a delete and a release that land.
`WarmClaimEndsWitness` and `WarmAbandonedWitness` show the ends of a warm actor that no caller gets:
a claim that fails, a claim that finds the actor gone, and a `warm_pool` call whose suspend fails,
with and without a teardown. `RecycleCancelledNoTeardownWitness` shows that a recycle cancelled with
no teardown gives the actor back to its caller with its entry.
`RecycleCancelledAfterTeardownWitness` shows the removal after a recycle that is cancelled once a
teardown ran. `ExpireHeldWitness` shows a held actor whose renewal entry leaves when the environment
expires on the server. Each of the 25 actions is in one witness or more.

In `output_resume.dfy` each action is one step of the process (`Write`, `ProcessExit`), the guest
(`Open`, `Send`, `SendExit`) or the client (`Recv`, `EndAttempt`, `Cancel`), and an attempt can end
after any step with its sent and unread messages lost. A ghost `history` lists the attempts that
ended, each with how it ended and whether it delivered a message. `TrailingDry`, `WaitAfter` and
`Reopens` are functions of that list, and the invariant compares the code's counters with them. An
open attempt has two more ghost fields: `delivered`, the number of messages the client read on it,
and `startReceived`, the received count at its open. The `...Safe` lemmas prove that each action
keeps the invariant, which holds seven properties:

- WINDOW: the bytes the client kept on a stream are the spool's bytes from the first offset to the
  request offset. No byte is lost, repeated or out of order.
- COMPLETE: when the client has the exit message, the request offsets are at or past the ends of the
  spools. `DoneHasAllOutput` concludes that the client kept each byte from the first offset on. With
  the exit message the follow returns however the attempt ends (`ExitThenAnyEndIsDone`, `RS-13`,
  `RS-23`).
- BUDGET: the count the code keeps equals `TrailingDry(history)`, the attempts at the end of the
  history that broke with no message. A message or a window end starts the count again (`RS-38`).
  The loop fails at 11 and does not continue past 10 (`BudgetBounds`). `ElevenDryBreaksEndIt` proves
  the sequence from a count of zero: each of the first ten dry breaks leaves the loop running and
  adds one resume, and the eleventh ends it. `EleventhDryBreakEndsIt` proves the last step alone
  from any state with a count of ten.
- WAIT: the wait equals `WaitAfter(history)`: the lower bound after a window end, and after a break
  twice the wait before it (the lower bound when the attempt delivered a message), up to the upper
  bound.
- RESUMES: the resume count equals `Reopens(history)`: the breaks that passed the budget check. Both
  clients count the break before the backoff. Thus a break whose backoff the caller cancels counts
  too, with no reopen after it. A window end and the break that ends the budget do not count.
- RECEIVED: the byte count that a `ProcessLostError` reports is the number of bytes kept.
- PROGRESS: the flag that an attempt reports is set exactly when the client read a message on it
  (`delivered > 0`): a message of either stream or the exit message, with or without bytes, as
  `outputAttempt` and `_attempt` set it after each read. An attempt that added a byte to the
  received count thus has the flag. BUDGET, WAIT and RESUMES take the flag into `history`, so
  without this property a `Recv` that does not set it passes them.

Five lemmas verify concrete traces. `BreakBeforeReadWitness`: a break after the guest sent two bytes
and before the client read them, then a reopen that delivers them once and sets the flag (a break at
that point starts the count and the wait again), then a stream failure after the exit message.
`WaitFromPastTheEndWitness`: a follow from an offset past the end of both spools. `LostExitWitness`:
an exit message lost on the wire. `ResetWitness`: a break after a stderr message and a window end
start the count and the wait again, and a cancel during a backoff keeps the resume of the break
before it. `WaitCapWitness`: the wait doubles to its upper bound.

## Run

```bash
dafny verify telemetry.dfy                # 14 verified, 0 errors
dafny verify warm_pool.dfy                # 16 verified, 3 errors, all in WarmPoolBefore
dafny verify warm_pool_generations.dfy    # 32 verified, 3 errors: the three lemmas above
dafny verify warm_pool_drain.dfy          # 65 verified, 10 errors: the ten lemmas above
dafny verify output_resume.dfy            # 76 verified, 0 errors
dafny verify warm_pool_ttl.dfy            # 104 verified, 0 errors
```

## CI

[hack/verify/dafny.py](../../../../hack/verify/dafny.py) runs `dafny verify` on every `.dfy` file
here and fails unless each file is in the Run block above, its verified and error counts match that
block, and its errors fall in exactly the lemmas the "Lemmas that fail by design" table lists for
it. So a change that makes a listed lemma verify (a fix), or breaks one that verified, has to update
this file in the same pull request. CI runs it in the `.#dafny` devShell, whose Dafny comes from the
pinned nixpkgs; `make ci-dafny` does the same locally, and `hack/verify/dafny.py --dafny <path>`
uses any other Dafny binary.

Checked with Dafny 4.11.0, the version the pinned nixpkgs packages. The GitHub release zip for
Ubuntu is self-contained and runs without a separate .NET install; nixpkgs also packages `dafny`.
Dafny is not a dependency of the repository.

To see a finding come back, revert its amendment in `telemetry.dfy` and run `dafny verify` again:

- In `BoundedFamily`, replace `var name := Unreserve(candidate);` with `var name := candidate;`.
  `BoundedFamily` then fails (two errors), with a repo named `other` as the counter-example (P-3).
- In `AddPhase`, replace the clamp with `var d := dur;`. The P-8 proof then fails on a negative
  duration.

## Drift check

[modelled-code.json](./modelled-code.json) lists the code each model describes. Each entry is a
function, method or constant of a Python or Go source file, the models that describe it, and a
SHA-256 fingerprint of its source.
[hack/verify/dafny_drift.py](../../../../hack/verify/dafny_drift.py) (`make verify-dafny-drift`, in
the Go CI job, no Dafny needed) fails when:

- a listed symbol has a fingerprint other than the recorded one;
- a listed file or symbol no longer exists;
- an entry names no model, or a model that does not exist;
- a `.dfy` file here is named by no entry;
- the manifest has a key twice, or `models` is not a list of `.dfy` file names of this directory;
- a listed file is not a relative path inside the repository (no `..`, no link that leaves it).

For Python, the fingerprint covers the symbol's source lines without comments, docstrings, blank
lines and trailing whitespace. A change of only those keeps it. A change of layout does not.

For Go, [hack/verify/godecls](../../../../hack/verify/godecls/main.go) reads the file with
`go/parser` and the fingerprint covers the tokens of the declaration. Comments, blank lines and
indentation are not tokens, thus a change of only those keeps it. A line break changes it where Go
adds a semicolon or the wrap needs a last comma: `func f() int { return 1 }` and its form on three
lines differ. A directive (`//go:embed`, `//go:build`) is a comment, thus a change of it keeps the
fingerprint. Each name of a declaration with more than one name (`a, b = 1, 2`) has the same
fingerprint. In a constant group that uses `iota` or leaves out a value, each member has the
fingerprint of the full group, because its value depends on the members before it. A manifest that
lists a Go file needs `go` on `PATH`.

When the check fails on a changed symbol:

1. Read the models the message names against the new code.
2. Change the model, and this file, when the behavior the model describes changed.
3. Run `hack/verify/dafny_drift.py --update` and commit the manifest with the code change.
   `--update` writes nothing while one of the other failures remains.

A new model needs entries for the code it describes. Code that a model starts to describe needs an
entry too.

## Limits

- The models are hand-written from reading the code. The drift check shows that modelled code
  changed. It does not show that the model still agrees with the code: that is a reading by the
  author and the reviewer.
- The drift check sees only the listed symbols. A change in a helper that a listed function calls,
  or in new code that touches the same state, does not fail it.
- The fingerprints were first recorded on 2026-12-15 with no new reading of the four models that
  existed then. Those models last changed with #242. Since then the ten telemetry symbols did not
  change, and 11 of the 19 `substrate.py` symbols they list changed and four are new.
- `warm_pool_ttl.dfy` has no `close()`, no `unwarm_pool` or `resize_pool`, and only the `wait=True`
  path of `warm_pool`. The eviction of old run generations (`_MAX_TRACKED_RUN_TEARDOWN_GENS`) and
  the renewal schedule are not modelled. `ReapSnapshot` joins the first lock hold of
  `_reap_internal` and the snapshot of `_reap_actors`.
- Delivery to the controller in `warm_pool_ttl.dfy`. A controller call that the driver awaits (a
  track, a restore, the two removals) lands as a later step. That is the default, where the driver
  and the controller run on two event loops (`_owns_client=True`). On one loop those calls run with
  no await, thus the model has more orders than the code. Three differences from the two-loop code
  remain:
  - `set_state_nowait` takes effect at once in the model. On two loops it is queued
    (`call_soon_threadsafe`): a recycled actor stays `held` and a claimed actor stays `pooled` until
    the queue drains. STATE is proved for the drained state.
  - `restore_after_failed_delete_nowait` is a call on its way, like the awaited restore. The model
    starts no release or delete of the actor while a call for it is on its way (`!HasOp`). On two
    loops the code can.
  - Calls on their way land in any order. The first-in-first-out order of the queue is not modelled.
- The cancel handler of a recycle in `warm_pool_ttl.dfy`. `RecycleCancelled` models the single lock
  hold of `_return_popped`: the handler uses the boolean returned by `_return_popped` directly (as
  of #296) and calls `remove_nowait` only when `_return_popped` re-tagged the actor under
  `WARM_POOL_RUN_ID`. A concurrent reap of another run after `_return_popped` releases the lock no
  longer drops the renewal entry of an actor that stays owned under its run.
- Cancellation in `warm_pool_ttl.dfy`. A removal that is on its way always lands. Outside the model:
  a background delete that never runs (no running loop, or cancelled before its first step); and a
  cancel of `_delete_abandoned`, `_delete_unpooled_after_teardown` or `_delete_unpooled` while it
  awaits its removal outside `close()` without a teardown, after which no `remove_nowait` and no
  background delete follows (after a teardown with `torn_down=True`, `_delete_abandoned` and
  `_delete_unpooled_after_teardown` drop TTL immediately via `remove_nowait` and #297 starts a
  deduplicated background delete). In both un-deleted cases the code keeps the actor owned under
  `WARM_POOL_RUN_ID` until the next reap or `close()`. A cancel of `release` or `_delete_unpooled`
  after its removal ran on the controller but before the caller received the entry is outside it too
  (#277): `remove_for_delete_async` puts the entry back itself with the `_ttl_reap_seq` the driver
  read when the driver saw no closing and no active or prior teardown before the removal
  (`_may_pool(teardowns)` in `_release_internal`; `not _reaping` and the actor still owned in
  `_delete_unpooled`), and refuses the restore on the controller while closing or after a newer
  teardown generation. A reap ends only after its removal landed: a reap cancelled before that is
  outside the model. So is the `is_tracked_async` check of a recycle, which deletes an actor whose
  entry such a reap removed (#287): `RecycleDone` pools an actor with or without an entry. A
  `track_async` that raises or is cancelled (`CancelledError`, which the handler takes as a
  `BaseException`) is outside it too: `WarmCommit` and `WarmAbandoned` need the track to have
  landed, and the handler's `remove_nowait` is not modelled.
- `output_resume.dfy` covers a follow only. The Go read without `follow` (`RS-15`) is outside it.
  Which failure is resumable is an input of the model: `unresumable` and `_unresumable` are not
  modelled, and `ProcessLostError`, a closed channel and the caller's cancel are one `Stopped`
  state. The window end is an input too. Thus the rule that a stream never ends before its response
  headers is not covered, and neither is the order in which a client reads a window end and a
  failure that arrive together. Both clients take that failure as the attempt's end, not as a window
  end (`RS-14`); in Go a `Canceled` status from the server at that instant still reads as the window
  end. Offsets and the received count are unbounded: the clamp at `2**63 - 1` (offsets in both
  clients, the received count in Go only) is not modelled. Waits have no jitter. In Go, a writer
  error stops the follow without a reopen (outside the model, like `Stopped`), and the disconnect
  and reconnect hooks observe resumable failures that pass the budget check and reopened headers
  without changing the loop state.
- In `output_resume.dfy` the spools only grow. The guest removes the spools of an exited process
  after the retention period (`Tracker.pruneExpired`) or past the retained count
  (`Tracker.trimRetained` at each exit, `WF-31`), and `ReadSpool` reads a removed spool as an end
  with no bytes. A follow that has not read each spool to the size it had at the removal then fails
  with `NotFound` before its exit message (`RS-48`). The model does not cover this.
- In `output_resume.dfy` the guest sends no message with no bytes (`outputCursor.send`), so `Send`
  needs at least one byte. The clients count any message as progress, also one with no bytes or with
  an unknown field. `RecvSafe` covers a wire that holds an empty message, and PROGRESS holds for it,
  but no action puts one there. `ate-env-api` between the client and the guest only forwards
  messages by default. Its `WF-11` retry before the first forwarded message and its opt-in
  `-stream-output-resume` server-side mid-stream reopen (`RS-33` to `RS-36`, `RS-43`, `RS-44`) are
  not modelled in `output_resume.dfy`.
- `telemetry.dfy` models the rename of the bare reserved names only. `main` escapes `other` or
  `unknown` followed by any number of `_repo` (`other_repo` becomes `other_repo_repo`), which keeps
  the mapping one-to-one; the model does not cover that step. It models parseable inputs only:
  `LabelStream` proves `MAX_FAMILIES + 1` labels, and `unknown` adds the second value in P-1.
- `telemetry.dfy` is sequential. `_bounded_family`'s double-checked locking is not covered. Dafny
  `real` is exact; Python `float` is not.
- The warm-pool models cover one pool key and one event loop, interleaving only at `await`s. Calls
  from two threads or two loops are outside them. After planning a reservation (`WarmPlan`/`Plan`),
  the models cover only a `create()` that returned (or a cancelled `warm_pool` in `WarmPoolRunIds`),
  so failed `create()`s, retries, error mapping, and the `refused` shortcut in `_warm_pool_internal`
  are outside them. Refused creates (`FL-29`, `FL-37`, `FL-60`, `FL-111`, `FL-113`) raise before
  ownership and `track_async`. Before raising, `_warm_pool_internal` releases reservations for
  uncreated replicas and owns created siblings for `wait=True` (or on teardown or drain). For
  `wait=False` without teardown or drain, it hands created siblings to background
  `_suspend_and_pool` tasks that keep their reservations until `suspend()` settles.
- Snapshot-keyed warm pools (`FL-81`, `FL-86`) use a sentinel-tagged key
  `(_SNAPSHOT_POOL_TAG, source_snapshot, policy_key)` in `_acquire_internal`, `_warm_pool_internal`,
  `resize_pool_async`, `unwarm_pool_async`, and `_release_internal`. That key stays disjoint from
  every string template key, so each snapshot pool follows the same single-key transitions and
  `_reap_actors` drains it with every other pool. Refused `source_snapshot` creates follow the same
  pre-ownership `refused` path as `FL-29`. Cold snapshot-seeded and forked instances carry
  `metadata["recyclable"] = False`, so `_release_internal` skips `suspend()` and takes the existing
  `recycle=False` delete path. `fork_async` (`FL-82`) is outside `modelled-code.json`: it reads
  `_teardowns` and the monotonic `_closes` counter (bumped under `_lock` on entry and exit of
  `close()` and `close_async()`, alongside `_active_closes` counting close calls in progress) before
  `ForkEnvironment`, owns returned copies under `WARM_POOL_RUN_ID` when `_closing`,
  `_active_closes > 0`, `_closes != entry_closes`, or `_run_reaped_since` holds (matching
  `AcquireCommitSafe`, including a close in `_ttl` shutdown, overlapping closes, and a close that
  finishes mid-RPC), and never adds copies to `_TtlRenewalController` because `ForkEnvironment` sets
  no environment deadline. A `fork_async` cancelled mid-RPC cannot record or delete copy IDs because
  the server chooses random IDs by default and caller-supplied `ids` may belong to pre-existing
  environments.
- `warm_pool.dfy` makes a teardown permanent (`closed`). Its invariant `closed ==> pending == 0` and
  `Reap`'s `pending := 0` say a reap drops reservations, so modelling #221's first version (reap
  keeps them) against it fails at that clause. It cannot express bug A's symptom (a `warm_pool`
  after the teardown) or bug B (its `Acquire` is one step with no await or put-back).
  `warm_pool_generations.dfy` was written after review found both.
- `Reap` is one atomic step in `warm_pool.dfy`, `warm_pool_generations.dfy` and
  `warm_pool_drain.dfy` (`warm_pool_ttl.dfy` splits it into the snapshot, the removal, the deletes
  and the end). So none of the three covers work that runs while `reap` waits on its deletes
  (`_reaping`, from the second review of #221), and a `warm_pool` cancelled during its `create()`
  calls is one step (`WarmCancelledFixed`) taken after all its creates ended; the leak
  `WarmCancelledBefore` models is the code before #240. Nor does any model order a reap's snapshot
  against that step: the case where the run's reap snapshots before the cancel handler runs, which
  the handler covers by deleting the actors itself, is checked by a test only. `warm_pool_drain.dfy`
  also models a delete in flight that ends without deleting.
- `WarmPoolDrain` folds `_teardowns` and the pool generation into one counter and has no reap or
  claim; those are in `warm_pool_generations.dfy`. `WarmPoolRunIds` has no pool, and a reap's own
  failed deletes are outside it (the code drops those actors and raises `InfrastructureError` with
  their ids). The gauge update inside `reap` is covered by the plain tests only.
