// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Model of the time-to-live renewal state that SubstrateBackendDriver keeps
// for the environments it owns (#189, #190): which environments the renewal
// controller renews, in which state (held or pooled), across acquire,
// warm_pool, a warm claim, release, recycle, a delete that fails, a reap, and
// an environment that expires on the server.
//
// Code: clients/python/src/ate_env_rl/backend/substrate.py (the driver) and
// backend/_ttl.py (_TtlRenewalController). Spec:
// ../../fleet-sdk/acceptance-criteria.md (FL-41, FL-42, FL-45, FL-48).
//
// As in the other warm-pool models, each action is the code of the driver
// between two awaits, on the driver's event loop. A call into the controller
// that the driver awaits (track, restore, the removal for a teardown, the
// removal before a delete) is an action of its own: it lands after any
// number of other actions, with the values the driver read before the await.
// That is the case where the controller runs on a loop of its own. The
// README lists what the model leaves out of that case.
//
// `entries` is the controller's table: an actor in it is renewed. `torn` is a
// ghost set: the actors a reap took in its snapshot, and the actors a call
// gave up (owned under WARM_POOL_RUN_ID, or sent to a delete) because a
// teardown ran since the call started. `held` is a ghost set: the actors a
// caller holds.
//
//   STOPPED   a torn actor is renewed only while a removal for it is still
//             on its way. Once the removal lands, the actor never enters
//             renewal again: not by a track or a restore that was in flight,
//             and not after a delete that fails
//   OWNED     a renewed actor is owned by the driver, or is in a warm_pool or
//             release call in flight, or has a removal on its way. The
//             controller renews nothing the driver has forgotten
//   STATE     a renewed actor in the pool, in a warm claim before its get()
//             returns, or in a warm_pool call is in state `pooled`. A renewed
//             actor that a caller holds (after acquire or a warm claim, until
//             its release or delete starts) is in state `held`, with the run
//             that owns it, or with no run under WARM_POOL_RUN_ID (FL-45)
//
// The three properties are safety properties. That the driver tracks each
// actor it creates and restores each entry after a failed delete (the other
// half of FL-41 and FL-42) is not an invariant here: the witnesses at the end
// show it for one acquire, one warm_pool call, one failed delete and one
// failed release.

module WarmPoolTtl {

  type Actor = nat
  type Run = nat
  const WARM: Run := 0      // WARM_POOL_RUN_ID

  datatype Option<T> = None | Some(v: T)

  datatype TtlState = Held | Pooled

  // _RenewalEntry: the state, and the run of a held actor.
  datatype Entry = Entry(state: TtlState, run: Option<Run>)

  // A track_async or restore_after_failed_delete_async call on its way, with
  // the _ttl_reap_seq the driver read (`gen`).
  datatype TrackOp = TrackOp(a: Actor, state: TtlState, run: Option<Run>, gen: nat)

  // A reap between its snapshot and its end. `landed`: its
  // remove_for_teardown_async call ran on the controller.
  datatype Reap = Reap(targets: set<Actor>, run: Run, landed: bool)

  // A release or a _delete_unpooled in flight: _teardowns and _ttl_reap_seq
  // as read at the start, whether remove_for_delete_async ran, and the entry
  // it took.
  // `held`: a caller held the actor at the start of a release, which gives
  // the actor back to the caller when it ends with no teardown and no
  // delete. A _delete_unpooled never does, so DeleteStart records false.
  datatype Del = Del(run: Run, t: nat, gen: nat, landed: bool, removed: Option<Entry>, restore: bool,
                     ghost held: bool)

  // The run a held entry carries: none under WARM_POOL_RUN_ID.
  function RunOf(r: Run): Option<Run> {
    if r == WARM then None else Some(r)
  }

  datatype State = State(
    owned: map<Actor, Run>,       // _owned_actors, with each actor's run id
    pool: set<Actor>,             // _warm_paused_pool (one key)
    teardowns: nat,               // _teardowns
    rseq: nat,                    // _ttl_reap_seq
    reaps: map<nat, Reap>,        // reaps in flight, by the seq of their snapshot (_reaping)
    entries: map<Actor, Entry>,   // the controller's _entries
    minPool: nat,                 // _min_pool_teardown_gen
    minRun: map<Run, nat>,        // _min_run_teardown_gen
    tracks: set<TrackOp>,         // track and restore calls on their way
    warming: map<Actor, nat>,     // created by a warm_pool call, not owned yet; its `teardowns`
    claiming: map<Actor, nat>,    // popped by a warm claim, in get(); its `teardowns`
    releasing: map<Actor, Del>,   // popped by release
    deleting: map<Actor, Del>,    // in _delete_unpooled
    removing: set<Actor>,         // a removal before a delete after a teardown, on its way
    ghost torn: set<Actor>,
    ghost held: set<Actor>,
    ghost used: set<Actor>        // every actor id ever made
  )

  // _may_pool: no reap is running, and none ran since the caller read `t`.
  predicate MayPool(s: State, t: nat) {
    s.reaps == map[] && s.teardowns == t
  }

  // _is_stale_teardown, for the op's state and run.
  predicate Stale(s: State, op: TrackOp) {
    if op.run.None? then op.gen < s.minPool
    else op.gen < (if op.run.v in s.minRun then s.minRun[op.run.v] else 0)
  }

  predicate HasOp(s: State, a: Actor) {
    exists op :: op in s.tracks && op.a == a
  }

  ghost predicate ReapRemoves(s: State, g: nat, a: Actor) {
    g in s.reaps && !s.reaps[g].landed && a in s.reaps[g].targets
  }

  // A removal of `a` from renewal is on its way.
  ghost predicate PendingRemoval(s: State, a: Actor) {
    a in s.removing || exists g :: ReapRemoves(s, g, a)
  }

  // ---------------------------------------------------------------- invariant
  ghost predicate Stopped(s: State) {
    forall a :: a in s.torn && a in s.entries ==> PendingRemoval(s, a)
  }

  ghost predicate Owned(s: State) {
    forall a :: a in s.entries ==>
      a in s.owned || a in s.warming || a in s.releasing || PendingRemoval(s, a)
  }

  ghost predicate StateOk(s: State) {
    forall a :: a in s.entries && (a in s.pool || a in s.claiming || a in s.warming) ==>
      s.entries[a] == Entry(Pooled, None)
  }

  // FL-45: the entry of an actor a caller holds, and each call on its way
  // for it, has state `held` and the run of the owner. A release keeps that
  // entry, or took it, until it ends.
  ghost predicate HeldOk(s: State) {
    && s.held <= s.owned.Keys
    && s.held !! s.pool && s.held !! s.claiming.Keys && s.held !! s.deleting.Keys
    && (forall a :: a in s.held && a in s.entries ==> s.entries[a] == Entry(Held, RunOf(s.owned[a])))
    && (forall op :: op in s.tracks && op.a in s.held ==>
          op.state.Held? && op.run == RunOf(s.owned[op.a]))
    && (forall a :: a in s.releasing && s.releasing[a].held ==>
          && (a in s.entries ==> s.entries[a] == Entry(Held, RunOf(s.releasing[a].run)))
          && (s.releasing[a].removed.Some? ==>
                s.releasing[a].removed.v == Entry(Held, RunOf(s.releasing[a].run))))
  }

  // A call on its way to the controller.
  ghost predicate OpOk(s: State, op: TrackOp) {
    && op.gen <= s.rseq
    && (op.state.Pooled? ==> op.run.None?)
    && op.a !in s.pool && op.a !in s.claiming && op.a !in s.releasing
    && op.a !in s.deleting && op.a !in s.removing
    && (op.a in s.owned || op.a in s.warming || op.a in s.torn)
    && (op.a in s.warming ==> op.state.Pooled?)
    && (op.run.Some? ==> op.run.v != WARM && (op.a in s.owned ==> s.owned[op.a] == op.run.v))
    && (op.a in s.torn ==> Covered(s, op))
  }

  // When the call lands for a torn actor, the controller refuses it, or the
  // reap's removal lands later, takes the entry out and makes the call stale.
  ghost predicate Covered(s: State, op: TrackOp) {
    Stale(s, op) || exists g :: CoveredBy(s, op, g)
  }

  ghost predicate CoveredBy(s: State, op: TrackOp, g: nat) {
    ReapRemoves(s, g, op.a) && op.gen < g && (op.run.Some? ==> s.reaps[g].run == op.run.v)
  }

  ghost predicate DelOk(s: State, a: Actor, d: Del) {
    && d.t <= s.teardowns && d.gen <= s.rseq
    && (d.landed ==> a !in s.entries)
    && (!d.landed ==> d.removed.None?)
    // An entry taken from a torn actor is never restored: a reap was running
    // when it was taken, and that reap's end is a teardown since `t`.
    && (d.removed.Some? && a in s.torn ==> s.reaps != map[] || s.teardowns > d.t)
  }

  ghost predicate Flights(s: State) {
    && s.pool <= s.owned.Keys
    && s.warming.Keys !! s.owned.Keys && s.releasing.Keys !! s.owned.Keys
    && s.warming.Keys !! s.releasing.Keys
    && s.claiming.Keys !! s.pool && s.claiming.Keys !! s.deleting.Keys
    && s.claiming.Keys !! s.releasing.Keys && s.claiming.Keys !! s.warming.Keys
    && s.claiming.Keys !! s.removing
    && s.deleting.Keys !! s.pool && s.deleting.Keys !! s.removing
    && s.deleting.Keys !! s.releasing.Keys && s.deleting.Keys !! s.warming.Keys
    && s.removing !! s.pool && s.removing !! s.releasing.Keys && s.removing !! s.warming.Keys
    && (forall a :: a in s.warming ==> s.warming[a] <= s.teardowns)
    && (forall a :: a in s.claiming ==> s.claiming[a] <= s.teardowns)
    // A claim keeps its actor owned unless a reap ran since the pop.
    && (forall a :: a in s.claiming ==> a in s.owned || s.teardowns > s.claiming[a])
    // While a reap runs, the pool is empty and every claim is older than it.
    && (s.reaps != map[] ==> s.pool == {} && forall a :: a in s.claiming ==> s.teardowns > s.claiming[a])
    && (forall g :: g in s.reaps ==> g <= s.rseq && s.reaps[g].targets <= s.torn)
    && s.owned.Keys <= s.used && s.warming.Keys <= s.used && s.releasing.Keys <= s.used
    && s.entries.Keys <= s.used && s.torn <= s.used
    && s.claiming.Keys <= s.used && s.deleting.Keys <= s.used && s.removing <= s.used
    && (forall op :: op in s.tracks ==> op.a in s.used)
  }

  ghost predicate Inv(s: State) {
    && Stopped(s) && Owned(s) && StateOk(s) && HeldOk(s) && Flights(s)
    && (forall op :: op in s.tracks ==> OpOk(s, op))
    && (forall a :: a in s.deleting ==> DelOk(s, a, s.deleting[a]))
    && (forall a :: a in s.releasing ==> DelOk(s, a, s.releasing[a]))
  }

  // --------------------------------------------------------------- acquire
  // A cold acquire for run r: create() returned, and the driver owns the
  // actor and reads _ttl_reap_seq in one lock hold. `reaped` is
  // _run_reaped_since: the run's reap overlapped the create, so the actor
  // goes under WARM_POOL_RUN_ID and is tracked with no run (AC-15.10). The
  // track call is on its way.
  function AcquireOwn(s: State, a: Actor, r: Run, reaped: bool): State
    requires a !in s.used
  {
    var owner := if reaped then WARM else r;
    s.(owned := s.owned[a := owner],
       tracks := s.tracks + {TrackOp(a, Held, RunOf(owner), s.rseq)},
       held := s.held + {a}, used := s.used + {a})
  }

  // _track_on_loop and _restore_on_loop: refuse a stale call, else renew.
  function TrackLands(s: State, op: TrackOp): State
    requires op in s.tracks
  {
    if Stale(s, op) then s.(tracks := s.tracks - {op})
    else s.(tracks := s.tracks - {op}, entries := s.entries[op.a := Entry(op.state, op.run)])
  }

  // -------------------------------------------------------------- warm_pool
  // One create() of a warm_pool call returned. The call read `t` when it
  // planned. It tracks the actor as pooled if no teardown ran since.
  function WarmCreated(s: State, a: Actor, t: nat): State
    requires a !in s.used && t <= s.teardowns
  {
    s.(warming := s.warming[a := t], used := s.used + {a},
       tracks := if MayPool(s, t) then s.tracks + {TrackOp(a, Pooled, None, s.rseq)} else s.tracks)
  }

  // After suspend(): pool the actor under run r, or after a teardown own it
  // under WARM_POOL_RUN_ID and remove it from renewal before its delete
  // (_delete_abandoned).
  function WarmCommit(s: State, a: Actor, r: Run): State
    requires a in s.warming && !HasOp(s, a)
  {
    if MayPool(s, s.warming[a]) then
      s.(warming := s.warming - {a}, owned := s.owned[a := r], pool := s.pool + {a})
    else
      s.(warming := s.warming - {a}, owned := s.owned[a := WARM],
         torn := s.torn + {a}, removing := s.removing + {a})
  }

  // suspend() failed, or the call was cancelled: own the actor under
  // WARM_POOL_RUN_ID. After a teardown, remove it from renewal first
  // (_delete_unpooled_after_teardown, or the background delete).
  function WarmAbandoned(s: State, a: Actor): State
    requires a in s.warming && !HasOp(s, a)
  {
    if MayPool(s, s.warming[a]) then
      s.(warming := s.warming - {a}, owned := s.owned[a := WARM])
    else
      s.(warming := s.warming - {a}, owned := s.owned[a := WARM],
         torn := s.torn + {a}, removing := s.removing + {a})
  }

  // remove_for_delete_async, or remove_for_teardown_async of a call that is
  // not a reap, lands.
  function RemovalLands(s: State, a: Actor): State
    requires a in s.removing
  {
    s.(removing := s.removing - {a}, entries := s.entries - {a})
  }

  // ------------------------------------------------------- _delete_unpooled
  // Read _teardowns and _ttl_reap_seq. `restore` is false for a background
  // delete, which never restores. No caller holds the actor from here on:
  // the driver deletes an actor that it gave up, and a delete that fails
  // leaves the actor under WARM_POOL_RUN_ID for a reap.
  function DeleteStart(s: State, a: Actor, restore: bool): State
    requires a in s.owned && a !in s.pool && a !in s.claiming && a !in s.deleting
    requires a !in s.removing && !HasOp(s, a)
  {
    s.(deleting := s.deleting[a := Del(s.owned[a], s.teardowns, s.rseq, false, None, restore, false)],
       held := s.held - {a})
  }

  // remove_for_delete_async lands and returns the entry.
  function DeleteRemove(s: State, a: Actor): State
    requires a in s.deleting && !s.deleting[a].landed
  {
    var removed := if a in s.entries then Some(s.entries[a]) else None;
    s.(deleting := s.deleting[a := s.deleting[a].(landed := true, removed := removed)],
       entries := s.entries - {a})
  }

  // The delete landed, or the actor was not found.
  function DeleteGone(s: State, a: Actor): State
    requires a in s.deleting && s.deleting[a].landed
  {
    s.(deleting := s.deleting - {a}, owned := s.owned - {a})
  }

  // The delete failed: _keep_for_any_reap, then _restore_ttl_params. The
  // restore call goes out only with no teardown since the start.
  function DeleteFail(s: State, a: Actor): State
    requires a in s.deleting && s.deleting[a].landed
  {
    var d := s.deleting[a];
    var owned := if a in s.owned then s.owned[a := WARM] else s.owned;
    if d.removed.Some? && d.restore && MayPool(s, d.t) && a in s.owned then
      s.(deleting := s.deleting - {a}, owned := owned,
         tracks := s.tracks + {TrackOp(a, d.removed.v.state, None, d.gen)})
    else
      s.(deleting := s.deleting - {a}, owned := owned)
  }

  // ---------------------------------------------------------------- release
  // Pop the actor from the owned actors and read _teardowns and _ttl_reap_seq.
  function ReleaseStart(s: State, a: Actor): State
    requires a in s.owned && a !in s.pool && a !in s.claiming && a !in s.deleting
    requires a !in s.removing && !HasOp(s, a)
  {
    s.(owned := s.owned - {a}, held := s.held - {a},
       releasing := s.releasing[a := Del(s.owned[a], s.teardowns, s.rseq, false, None, true, a in s.held)])
  }

  // recycle: suspend() returned with no teardown since the pop. Pool the
  // actor and set its entry to pooled, in one lock hold.
  function RecycleDone(s: State, a: Actor): State
    requires a in s.releasing && !s.releasing[a].landed && MayPool(s, s.releasing[a].t)
  {
    s.(releasing := s.releasing - {a}, owned := s.owned[a := s.releasing[a].run],
       pool := s.pool + {a},
       entries := if a in s.entries then s.entries[a := Entry(Pooled, None)] else s.entries)
  }

  // recycle cancelled in suspend(): _return_popped, in its lock hold. After
  // a teardown the actor goes under WARM_POOL_RUN_ID, and remove_nowait is
  // on its way (RemovalLands). With no teardown the caller holds the actor
  // again, under its run, and the entry stays.
  //
  // The handler uses the boolean returned by _return_popped under the same
  // lock hold (fixed in #296): when no teardown ran, it does not re-read
  // _may_pool and does not call remove_nowait, so a concurrent reap of
  // another run cannot drop the held actor's renewal entry.
  function RecycleCancelled(s: State, a: Actor): State
    requires a in s.releasing && !s.releasing[a].landed
  {
    var d := s.releasing[a];
    if MayPool(s, d.t) then
      s.(releasing := s.releasing - {a}, owned := s.owned[a := d.run],
         held := if d.held then s.held + {a} else s.held)
    else
      s.(releasing := s.releasing - {a}, owned := s.owned[a := WARM],
         removing := s.removing + {a}, torn := s.torn + {a})
  }

  // The delete path: remove_for_delete_async lands.
  function ReleaseRemove(s: State, a: Actor): State
    requires a in s.releasing && !s.releasing[a].landed
  {
    var removed := if a in s.entries then Some(s.entries[a]) else None;
    s.(releasing := s.releasing[a := s.releasing[a].(landed := true, removed := removed)],
       entries := s.entries - {a})
  }

  function ReleaseGone(s: State, a: Actor): State
    requires a in s.releasing && s.releasing[a].landed
  {
    s.(releasing := s.releasing - {a})
  }

  // The delete failed or was cancelled: _return_popped, then the restore
  // call when no teardown ran since the pop.
  function ReleaseFail(s: State, a: Actor): State
    requires a in s.releasing && s.releasing[a].landed
  {
    var d := s.releasing[a];
    if MayPool(s, d.t) then
      var run := if d.run == WARM || d.removed.None? || d.removed.v.state.Pooled? then None else Some(d.run);
      s.(releasing := s.releasing - {a}, owned := s.owned[a := d.run],
         held := if d.held then s.held + {a} else s.held,
         tracks := if d.removed.Some? then s.tracks + {TrackOp(a, d.removed.v.state, run, d.gen)}
                   else s.tracks)
    else
      s.(releasing := s.releasing - {a}, owned := s.owned[a := WARM], torn := s.torn + {a})
  }

  // ------------------------------------------------------------- warm claim
  // Pop a pool actor and read _teardowns, then await get().
  function ClaimPop(s: State, a: Actor): State
    requires a in s.pool
  {
    s.(pool := s.pool - {a}, claiming := s.claiming[a := s.teardowns])
  }

  // get() answered NotFound: the actor expired in the pool.
  // report_warm_claim_not_found_async, then drop it.
  function ClaimNotFound(s: State, a: Actor): State
    requires a in s.claiming
  {
    s.(claiming := s.claiming - {a}, entries := s.entries - {a}, owned := s.owned - {a})
  }

  // get() returned. With no teardown since the pop, own the actor for run r
  // (or WARM_POOL_RUN_ID when `runReaped`) and set its entry to held, in one
  // lock hold. After a teardown, an actor that is still owned is removed
  // from renewal and deleted.
  function ClaimOk(s: State, a: Actor, r: Run, runReaped: bool): State
    requires a in s.claiming
  {
    if MayPool(s, s.claiming[a]) then
      var run := if runReaped || r == WARM then None else Some(r);
      s.(claiming := s.claiming - {a}, owned := s.owned[a := if runReaped then WARM else r],
         held := s.held + {a},
         entries := if a in s.entries then s.entries[a := Entry(Held, run)] else s.entries)
    else if a in s.owned then
      s.(claiming := s.claiming - {a}, torn := s.torn + {a}, removing := s.removing + {a})
    else
      s.(claiming := s.claiming - {a})
  }

  // get() failed or was cancelled: put the actor back with no teardown since
  // the pop, else remove it from renewal and delete it. `retag`: the cancel
  // handler owns it under WARM_POOL_RUN_ID.
  function ClaimFail(s: State, a: Actor, retag: bool): State
    requires a in s.claiming
  {
    if MayPool(s, s.claiming[a]) then
      s.(claiming := s.claiming - {a}, pool := s.pool + {a})
    else if a in s.owned then
      s.(claiming := s.claiming - {a}, owned := if retag then s.owned[a := WARM] else s.owned,
         torn := s.torn + {a}, removing := s.removing + {a})
    else
      s.(claiming := s.claiming - {a})
  }

  // ------------------------------------------------------------------- reap
  // _reap_internal and the lock hold of _reap_actors: a teardown, the
  // snapshot of the run's actors, WARM_POOL_RUN_ID's and the pool, and the
  // next _ttl_reap_seq. The removal for the teardown is on its way.
  function ReapSnapshot(s: State, r: Run): State {
    var targets := set a | a in s.owned && (s.owned[a] == r || s.owned[a] == WARM || a in s.pool);
    s.(pool := {}, teardowns := s.teardowns + 1, rseq := s.rseq + 1,
       reaps := s.reaps[s.rseq + 1 := Reap(targets, r, false)],
       torn := s.torn + targets)
  }

  // _remove_for_teardown_coro: record the generation, drop the entries.
  function ReapRemovalLands(s: State, g: nat): State
    requires g in s.reaps && !s.reaps[g].landed
  {
    var rp := s.reaps[g];
    var prev := if rp.run in s.minRun then s.minRun[rp.run] else 0;
    s.(reaps := s.reaps[g := rp.(landed := true)],
       entries := s.entries - rp.targets,
       minPool := if g > s.minPool then g else s.minPool,
       minRun := s.minRun[rp.run := if g > prev then g else prev])
  }

  // _reap_one: after the delete, also one that failed, the actor leaves the
  // owned actors.
  function ReapDeleted(s: State, g: nat, a: Actor): State
    requires g in s.reaps && s.reaps[g].landed && a in s.reaps[g].targets
  {
    s.(owned := s.owned - {a}, held := s.held - {a})
  }

  // The reap returns: one more teardown.
  function ReapEnd(s: State, g: nat): State
    requires g in s.reaps && s.reaps[g].landed
  {
    s.(reaps := s.reaps - {g}, teardowns := s.teardowns + 1)
  }

  // -------------------------------------------------------------- the server
  // The environment expired: a renewal answers NotFound and the controller
  // drops the entry (ttl_lost). The driver still lists the actor until a
  // claim, a release or a reap finds it gone.
  function Expire(s: State, a: Actor): State {
    s.(entries := s.entries - {a})
  }

  // ------------------------------------------- the proof: every action is safe
  ghost predicate Init(s: State) {
    && s.owned == map[] && s.pool == {} && s.reaps == map[] && s.entries == map[]
    && s.tracks == {} && s.warming == map[] && s.claiming == map[]
    && s.releasing == map[] && s.deleting == map[] && s.removing == {}
    && s.torn == {} && s.held == {} && s.used == {}
  }

  lemma InitSafe(s: State)
    requires Init(s)
    ensures Inv(s)
  {}

  // An action that leaves the reaps and the recorded generations alone keeps
  // every removal that is on its way and every cover of a call.
  lemma Frame(s: State, t: State)
    requires t.reaps == s.reaps && s.removing <= t.removing
    requires t.minPool == s.minPool && t.minRun == s.minRun
    ensures forall a :: PendingRemoval(s, a) ==> PendingRemoval(t, a)
    ensures forall op :: Covered(s, op) ==> Covered(t, op)
  {
    forall a | PendingRemoval(s, a) ensures PendingRemoval(t, a) {
      if a !in s.removing { var g :| ReapRemoves(s, g, a); assert ReapRemoves(t, g, a); }
    }
    forall op | Covered(s, op) ensures Covered(t, op) {
      if !Stale(s, op) { var g :| CoveredBy(s, op, g); assert CoveredBy(t, op, g); }
    }
  }

  lemma AcquireOwnSafe(s: State, a: Actor, r: Run, reaped: bool)
    requires Inv(s) && a !in s.used
    ensures Inv(AcquireOwn(s, a, r, reaped))
  {
    Frame(s, AcquireOwn(s, a, r, reaped));
  }

  lemma TrackLandsSafe(s: State, op: TrackOp)
    requires Inv(s) && op in s.tracks
    ensures Inv(TrackLands(s, op))
  {
    var t := TrackLands(s, op);
    Frame(s, t);
    assert OpOk(s, op);
    if !Stale(s, op) && op.a in s.torn {
      var g :| CoveredBy(s, op, g);
      assert ReapRemoves(t, g, op.a);
    }
  }

  lemma WarmCreatedSafe(s: State, a: Actor, t0: nat)
    requires Inv(s) && a !in s.used && t0 <= s.teardowns
    ensures Inv(WarmCreated(s, a, t0))
  {
    Frame(s, WarmCreated(s, a, t0));
  }

  lemma WarmCommitSafe(s: State, a: Actor, r: Run)
    requires Inv(s) && a in s.warming && !HasOp(s, a)
    ensures Inv(WarmCommit(s, a, r))
  {
    Frame(s, WarmCommit(s, a, r));
  }

  lemma WarmAbandonedSafe(s: State, a: Actor)
    requires Inv(s) && a in s.warming && !HasOp(s, a)
    ensures Inv(WarmAbandoned(s, a))
  {
    Frame(s, WarmAbandoned(s, a));
  }

  lemma RemovalLandsSafe(s: State, a: Actor)
    requires Inv(s) && a in s.removing
    ensures Inv(RemovalLands(s, a))
  {
    var t := RemovalLands(s, a);
    forall b | b != a && PendingRemoval(s, b) ensures PendingRemoval(t, b) {
      if b !in s.removing { var g :| ReapRemoves(s, g, b); assert ReapRemoves(t, g, b); }
    }
    forall op | Covered(s, op) ensures Covered(t, op) {
      if !Stale(s, op) { var g :| CoveredBy(s, op, g); assert CoveredBy(t, op, g); }
    }
  }

  lemma DeleteStartSafe(s: State, a: Actor, restore: bool)
    requires Inv(s) && a in s.owned && a !in s.pool && a !in s.claiming && a !in s.deleting
    requires a !in s.removing && !HasOp(s, a)
    ensures Inv(DeleteStart(s, a, restore))
  {
    Frame(s, DeleteStart(s, a, restore));
  }

  lemma DeleteRemoveSafe(s: State, a: Actor)
    requires Inv(s) && a in s.deleting && !s.deleting[a].landed
    ensures Inv(DeleteRemove(s, a))
  {
    var t := DeleteRemove(s, a);
    Frame(s, t);
    assert DelOk(s, a, s.deleting[a]);
    if a in s.entries && a in s.torn {
      assert PendingRemoval(s, a);
      var g :| ReapRemoves(s, g, a);
    }
  }

  lemma DeleteGoneSafe(s: State, a: Actor)
    requires Inv(s) && a in s.deleting && s.deleting[a].landed
    ensures Inv(DeleteGone(s, a))
  {
    Frame(s, DeleteGone(s, a));
    assert DelOk(s, a, s.deleting[a]);
  }

  lemma DeleteFailSafe(s: State, a: Actor)
    requires Inv(s) && a in s.deleting && s.deleting[a].landed
    ensures Inv(DeleteFail(s, a))
  {
    Frame(s, DeleteFail(s, a));
    assert DelOk(s, a, s.deleting[a]);
  }

  lemma ReleaseStartSafe(s: State, a: Actor)
    requires Inv(s) && a in s.owned && a !in s.pool && a !in s.claiming && a !in s.deleting
    requires a !in s.removing && !HasOp(s, a)
    ensures Inv(ReleaseStart(s, a))
  {
    Frame(s, ReleaseStart(s, a));
  }

  lemma RecycleDoneSafe(s: State, a: Actor)
    requires Inv(s) && a in s.releasing && !s.releasing[a].landed && MayPool(s, s.releasing[a].t)
    ensures Inv(RecycleDone(s, a))
  {
    Frame(s, RecycleDone(s, a));
    assert DelOk(s, a, s.releasing[a]);
  }

  lemma RecycleCancelledSafe(s: State, a: Actor)
    requires Inv(s) && a in s.releasing && !s.releasing[a].landed
    ensures Inv(RecycleCancelled(s, a))
  {
    Frame(s, RecycleCancelled(s, a));
    assert DelOk(s, a, s.releasing[a]);
  }

  lemma ReleaseRemoveSafe(s: State, a: Actor)
    requires Inv(s) && a in s.releasing && !s.releasing[a].landed
    ensures Inv(ReleaseRemove(s, a))
  {
    var t := ReleaseRemove(s, a);
    Frame(s, t);
    assert DelOk(s, a, s.releasing[a]);
    if a in s.entries && a in s.torn {
      assert PendingRemoval(s, a);
      var g :| ReapRemoves(s, g, a);
    }
  }

  lemma ReleaseGoneSafe(s: State, a: Actor)
    requires Inv(s) && a in s.releasing && s.releasing[a].landed
    ensures Inv(ReleaseGone(s, a))
  {
    Frame(s, ReleaseGone(s, a));
    assert DelOk(s, a, s.releasing[a]);
  }

  lemma ReleaseFailSafe(s: State, a: Actor)
    requires Inv(s) && a in s.releasing && s.releasing[a].landed
    ensures Inv(ReleaseFail(s, a))
  {
    Frame(s, ReleaseFail(s, a));
    assert DelOk(s, a, s.releasing[a]);
  }

  lemma ClaimPopSafe(s: State, a: Actor)
    requires Inv(s) && a in s.pool
    ensures Inv(ClaimPop(s, a))
  {
    Frame(s, ClaimPop(s, a));
  }

  lemma ClaimNotFoundSafe(s: State, a: Actor)
    requires Inv(s) && a in s.claiming
    ensures Inv(ClaimNotFound(s, a))
  {
    Frame(s, ClaimNotFound(s, a));
  }

  lemma ClaimOkSafe(s: State, a: Actor, r: Run, runReaped: bool)
    requires Inv(s) && a in s.claiming
    ensures Inv(ClaimOk(s, a, r, runReaped))
  {
    if MayPool(s, s.claiming[a]) { ClaimOkLiveSafe(s, a, r, runReaped); }
    else { ClaimOkReapedSafe(s, a, r, runReaped); }
  }

  lemma ClaimOkLiveSafe(s: State, a: Actor, r: Run, runReaped: bool)
    requires Inv(s) && a in s.claiming && MayPool(s, s.claiming[a])
    ensures Inv(ClaimOk(s, a, r, runReaped))
  {
    Frame(s, ClaimOk(s, a, r, runReaped));
  }

  lemma ClaimOkReapedSafe(s: State, a: Actor, r: Run, runReaped: bool)
    requires Inv(s) && a in s.claiming && !MayPool(s, s.claiming[a])
    ensures Inv(ClaimOk(s, a, r, runReaped))
  {
    Frame(s, ClaimOk(s, a, r, runReaped));
  }

  lemma ClaimFailSafe(s: State, a: Actor, retag: bool)
    requires Inv(s) && a in s.claiming
    ensures Inv(ClaimFail(s, a, retag))
  {
    var t := ClaimFail(s, a, retag);
    Frame(s, t);
    if MayPool(s, s.claiming[a]) {
      assert a in s.owned && t.pool == s.pool + {a};
    } else if a in s.owned {
      assert a in t.removing && PendingRemoval(t, a);
    }
  }

  lemma ExpireSafe(s: State, a: Actor)
    requires Inv(s)
    ensures Inv(Expire(s, a))
  {
    Frame(s, Expire(s, a));
  }

  lemma ReapSnapshotSafe(s: State, r: Run)
    requires Inv(s)
    ensures Inv(ReapSnapshot(s, r))
  {
    var t := ReapSnapshot(s, r);
    var n := s.rseq + 1;
    assert n !in s.reaps;
    forall g, a | ReapRemoves(s, g, a) ensures ReapRemoves(t, g, a) {}
    forall a | PendingRemoval(s, a) ensures PendingRemoval(t, a) {
      if a !in s.removing { var g :| ReapRemoves(s, g, a); assert ReapRemoves(t, g, a); }
    }
    forall a | a in t.torn && a in t.entries ensures PendingRemoval(t, a) {
      if a !in s.torn { assert ReapRemoves(t, n, a); }
    }
    forall op | op in t.tracks ensures OpOk(t, op) {
      assert OpOk(s, op);
      if op.a in t.torn {
        if op.a in s.torn {
          if !Stale(s, op) { var g :| CoveredBy(s, op, g); assert CoveredBy(t, op, g); }
        } else {
          assert CoveredBy(t, op, n);
        }
      }
    }
    forall a | a in t.deleting ensures DelOk(t, a, t.deleting[a]) {
      assert DelOk(s, a, s.deleting[a]);
    }
    forall a | a in t.releasing ensures DelOk(t, a, t.releasing[a]) {
      assert DelOk(s, a, s.releasing[a]);
    }
  }

  lemma ReapRemovalLandsSafe(s: State, g: nat)
    requires Inv(s) && g in s.reaps && !s.reaps[g].landed
    ensures Inv(ReapRemovalLands(s, g))
  {
    var t := ReapRemovalLands(s, g);
    var rp := s.reaps[g];
    forall h, a | h != g && ReapRemoves(s, h, a) ensures ReapRemoves(t, h, a) {}
    forall a | a !in rp.targets && PendingRemoval(s, a) ensures PendingRemoval(t, a) {
      if a !in s.removing { var h :| ReapRemoves(s, h, a); assert ReapRemoves(t, h, a); }
    }
    forall op | op in t.tracks ensures OpOk(t, op) {
      assert OpOk(s, op);
      if op.a in s.torn {
        if Stale(s, op) {
          assert Stale(t, op);
        } else {
          var h :| CoveredBy(s, op, h);
          if h == g { assert Stale(t, op); } else { assert CoveredBy(t, op, h); }
        }
      }
    }
    forall a | a in t.deleting ensures DelOk(t, a, t.deleting[a]) {
      assert DelOk(s, a, s.deleting[a]);
    }
    forall a | a in t.releasing ensures DelOk(t, a, t.releasing[a]) {
      assert DelOk(s, a, s.releasing[a]);
    }
  }

  lemma ReapDeletedSafe(s: State, g: nat, a: Actor)
    requires Inv(s) && g in s.reaps && s.reaps[g].landed && a in s.reaps[g].targets
    ensures Inv(ReapDeleted(s, g, a))
  {
    Frame(s, ReapDeleted(s, g, a));
  }

  lemma ReapEndSafe(s: State, g: nat)
    requires Inv(s) && g in s.reaps && s.reaps[g].landed
    ensures Inv(ReapEnd(s, g))
  {
    var t := ReapEnd(s, g);
    forall h, a | ReapRemoves(s, h, a) ensures ReapRemoves(t, h, a) {}
    forall a | PendingRemoval(s, a) ensures PendingRemoval(t, a) {
      if a !in s.removing { var h :| ReapRemoves(s, h, a); assert ReapRemoves(t, h, a); }
    }
    forall op | op in t.tracks ensures OpOk(t, op) {
      assert OpOk(s, op);
      if op.a in s.torn && !Stale(s, op) {
        var h :| CoveredBy(s, op, h); assert CoveredBy(t, op, h);
      }
    }
    forall a | a in t.deleting ensures DelOk(t, a, t.deleting[a]) {
      assert DelOk(s, a, s.deleting[a]);
    }
    forall a | a in t.releasing ensures DelOk(t, a, t.releasing[a]) {
      assert DelOk(s, a, s.releasing[a]);
    }
  }

  // ------------------------------------------------- what the invariant gives
  // STOPPED, when nothing is on its way: no torn actor is renewed.
  lemma QuietMeansStopped(s: State)
    requires Inv(s) && s.removing == {}
    requires forall g :: g in s.reaps ==> s.reaps[g].landed
    ensures s.torn !! s.entries.Keys
  {
    forall a | a in s.torn && a in s.entries ensures false {
      assert PendingRemoval(s, a);
      var g :| ReapRemoves(s, g, a);
    }
  }

  // A restore after a failed delete never goes out for a torn actor.
  lemma NoRestoreOfTorn(s: State, a: Actor)
    requires Inv(s) && a in s.deleting && s.deleting[a].landed && a in s.torn
    ensures DeleteFail(s, a).tracks == s.tracks
  {
    assert DelOk(s, a, s.deleting[a]);
  }

  // A background delete never restores (`background` in _delete_unpooled):
  // when it fails, no call goes out, also with no teardown since its start.
  lemma BackgroundDeleteNeverRestores(s: State, a: Actor)
    requires a in s.deleting && s.deleting[a].landed && !s.deleting[a].restore
    ensures DeleteFail(s, a).tracks == s.tracks
  {}

  // The same for a release whose delete fails.
  lemma NoRestoreOfTornRelease(s: State, a: Actor)
    requires Inv(s) && a in s.releasing && s.releasing[a].landed && a in s.torn
    ensures ReleaseFail(s, a).tracks == s.tracks
  {
    assert DelOk(s, a, s.releasing[a]);
  }

  // STATE for a warm claim (FL-45): once get() returns with no teardown
  // since the pop, a renewed actor is held for the run that owns it.
  lemma ClaimedIsHeld(s: State, a: Actor, r: Run, runReaped: bool)
    requires Inv(s) && a in s.claiming && MayPool(s, s.claiming[a])
    ensures var t := ClaimOk(s, a, r, runReaped);
            a in t.entries ==> t.entries[a] == Entry(Held, RunOf(t.owned[a]))
  {}

  // A track that was on its way across the reap of its run is refused.
  // Run 1 acquires actor 5 and the track call is on its way. Run 1's reap
  // takes its snapshot and its removal lands. Then the track lands: the
  // controller refuses it, and actor 5 is not renewed.
  lemma LateTrackWitness()
  {
    var s0 := Empty();
    assert Init(s0);
    var op := TrackOp(5, Held, Some(1), 0);
    var s1 := AcquireOwn(s0, 5, 1, false);
    assert s1.tracks == {op};
    var s2 := ReapSnapshot(s1, 1);
    assert 5 in s1.owned && s1.owned[5] == 1;
    assert s2.reaps[1].targets == {5};
    var s3 := ReapRemovalLands(s2, 1);
    assert s3.minRun[1] == 1 && Stale(s3, op);
    var s4 := TrackLands(s3, op);
    assert 5 !in s4.entries && s4.tracks == {};
  }

  // The same calls in the other order: the track lands first, and the reap's
  // removal takes the entry out. The reap then deletes the actor and ends.
  lemma EarlyTrackWitness()
  {
    var s0 := Empty();
    var op := TrackOp(5, Held, Some(1), 0);
    var s1 := AcquireOwn(s0, 5, 1, false);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.entries == map[5 := Entry(Held, Some(1))];
    var s3 := ReapSnapshot(s2, 1);
    assert 5 in s2.owned && s2.owned[5] == 1;
    assert s3.reaps[1].targets == {5};
    var s4 := ReapRemovalLands(s3, 1);
    assert 5 !in s4.entries;
    var s5 := ReapDeleted(s4, 1, 5);
    assert s5.owned == map[] && s5.held == {} && s5.entries == map[];
    var s6 := ReapEnd(s5, 1);
    assert s6.reaps == map[] && s6.teardowns == 2 && 5 in s6.torn;
  }

  ghost function Empty(): State {
    State(map[], {}, 0, 0, map[], map[], 0, map[], {}, map[], map[], map[], map[], {}, {}, {}, {})
  }

  // A warm_pool call creates actor 7 and tracks it as pooled. Run 2 claims
  // it: the entry is held for run 2. Run 2 releases it and the recycle pools
  // it: the entry is pooled again.
  lemma PoolCycleWitness()
  {
    var s0 := Empty();
    var s1 := WarmCreated(s0, 7, 0);
    var op := TrackOp(7, Pooled, None, 0);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.entries == map[7 := Entry(Pooled, None)] && s2.tracks == {};
    assert !HasOp(s2, 7);
    var s3 := WarmCommit(s2, 7, WARM);
    assert s3.pool == {7};
    var s4 := ClaimPop(s3, 7);
    var s5 := ClaimOk(s4, 7, 2, false);
    assert s5.entries[7] == Entry(Held, Some(2)) && s5.owned[7] == 2 && 7 in s5.held;
    assert !HasOp(s5, 7);
    var s6 := ReleaseStart(s5, 7);
    var s7 := RecycleDone(s6, 7);
    assert s7.entries[7] == Entry(Pooled, None) && s7.pool == {7} && s7.held == {};
  }

  // A delete of actor 5 fails. With no teardown since its start the entry
  // goes back, with no run (the actor is now under WARM_POOL_RUN_ID). With
  // the reap of run 1 in between, no restore goes out. A background delete
  // that fails restores nothing, also with no teardown.
  lemma FailedDeleteWitness()
  {
    var op := TrackOp(5, Held, Some(1), 0);
    var s1 := AcquireOwn(Empty(), 5, 1, false);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.tracks == {} && !HasOp(s2, 5);
    var s3 := DeleteStart(s2, 5, true);
    var s4 := DeleteRemove(s3, 5);
    assert s4.deleting[5].removed == Some(Entry(Held, Some(1))) && 5 !in s4.entries;

    var back := DeleteFail(s4, 5);
    assert back.tracks == {TrackOp(5, Held, None, 0)} && back.owned[5] == WARM;

    var s5 := ReapSnapshot(s4, 1);
    assert s5.reaps[1].targets == {5};
    var s6 := ReapRemovalLands(s5, 1);
    var s7 := DeleteFail(s6, 5);
    assert s7.tracks == {} && 5 !in s7.entries;

    var b3 := DeleteStart(s2, 5, false);
    var b4 := DeleteRemove(b3, 5);
    assert b4.deleting[5].removed == Some(Entry(Held, Some(1))) && MayPool(b4, b4.deleting[5].t);
    var b5 := DeleteFail(b4, 5);
    assert b5.tracks == {} && 5 !in b5.entries && b5.owned[5] == WARM;
  }

  // The same for a release whose delete fails: the entry goes back for run
  // 1, or after a reap the actor goes under WARM_POOL_RUN_ID with no entry.
  lemma FailedReleaseWitness()
  {
    var op := TrackOp(5, Held, Some(1), 0);
    var s1 := AcquireOwn(Empty(), 5, 1, false);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.tracks == {} && !HasOp(s2, 5);
    var s3 := ReleaseStart(s2, 5);
    var s4 := ReleaseRemove(s3, 5);
    assert s4.releasing[5].removed == Some(Entry(Held, Some(1)));

    var back := ReleaseFail(s4, 5);
    assert back.tracks == {TrackOp(5, Held, Some(1), 0)} && back.owned[5] == 1 && 5 in back.held;

    var s5 := ReapSnapshot(s4, 1);
    assert s5.reaps[1].targets == {};
    var s6 := ReleaseFail(s5, 5);
    assert s6.tracks == {} && 5 !in s6.entries && s6.owned[5] == WARM && 5 in s6.torn;
  }

  // A recycle of actor 5 of run 1 is cancelled in suspend() with no
  // teardown since the release popped it. The caller holds the actor again
  // under run 1, the entry stays, and no removal is on its way.
  lemma RecycleCancelledNoTeardownWitness()
  {
    var op := TrackOp(5, Held, Some(1), 0);
    var s1 := AcquireOwn(Empty(), 5, 1, false);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.tracks == {} && !HasOp(s2, 5);
    var s3 := ReleaseStart(s2, 5);
    assert s3.held == {} && 5 !in s3.owned && s3.releasing[5].held;
    var s4 := RecycleCancelled(s3, 5);
    assert 5 in s4.held && s4.owned[5] == 1 && s4.releasing == map[];
    assert s4.entries[5] == Entry(Held, Some(1)) && s4.removing == {} && s4.torn == {};
  }

  // A delete and a release of actor 5 that land: the entry is gone, and the
  // driver forgets the actor.
  lemma DeletedWitness()
  {
    var op := TrackOp(5, Held, Some(1), 0);
    var s1 := AcquireOwn(Empty(), 5, 1, false);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.tracks == {} && !HasOp(s2, 5);

    var d3 := DeleteStart(s2, 5, true);
    var d4 := DeleteRemove(d3, 5);
    var d5 := DeleteGone(d4, 5);
    assert d5.owned == map[] && d5.entries == map[] && d5.deleting == map[] && d5.held == {};

    var r3 := ReleaseStart(s2, 5);
    var r4 := ReleaseRemove(r3, 5);
    var r5 := ReleaseGone(r4, 5);
    assert r5.owned == map[] && r5.entries == map[] && r5.releasing == map[] && r5.held == {};
  }

  // The ends of a warm actor that no caller gets. Actor 7 is in the pool
  // and renewed as pooled. A claim whose get() fails puts it back: the entry
  // stays pooled. A claim whose get() answers NotFound drops the entry and
  // the actor. A claim whose get() fails after the reap of run 1 started
  // gives the actor up: its entry leaves with the reap's removal or with
  // the removal before its delete.
  lemma WarmClaimEndsWitness()
  {
    var s1 := WarmCreated(Empty(), 7, 0);
    var op := TrackOp(7, Pooled, None, 0);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.tracks == {} && !HasOp(s2, 7);
    var s3 := WarmCommit(s2, 7, WARM);
    var s4 := ClaimPop(s3, 7);
    assert s4.pool == {} && s4.claiming == map[7 := 0];

    var back := ClaimFail(s4, 7, false);
    assert back.pool == {7} && back.claiming == map[] && back.entries[7] == Entry(Pooled, None);

    var gone := ClaimNotFound(s4, 7);
    assert gone.entries == map[] && gone.owned == map[] && gone.claiming == map[];

    var t5 := ReapSnapshot(s4, 1);
    assert 7 in s4.owned && s4.owned[7] == WARM;
    assert t5.reaps[1].targets == {7};
    var t6 := ClaimFail(t5, 7, true);
    assert t6.pool == {} && t6.owned[7] == WARM && 7 in t6.removing && 7 in t6.torn;
    var t7 := RemovalLands(t6, 7);
    assert 7 !in t7.entries;
  }

  // A warm_pool call whose suspend() fails. With no teardown since its plan
  // the driver owns actor 7 under WARM_POOL_RUN_ID and the entry stays until
  // the delete. After a teardown no track went out, and the removal before
  // the delete is on its way.
  lemma WarmAbandonedWitness()
  {
    var s1 := WarmCreated(Empty(), 7, 0);
    var op := TrackOp(7, Pooled, None, 0);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.tracks == {} && !HasOp(s2, 7);
    var s3 := WarmAbandoned(s2, 7);
    assert s3.owned[7] == WARM && s3.warming == map[] && s3.pool == {} && s3.removing == {};
    assert s3.entries[7] == Entry(Pooled, None);

    var t1 := ReapSnapshot(Empty(), 1);
    var t2 := WarmCreated(t1, 7, 0);
    assert t2.tracks == {} && !HasOp(t2, 7);
    var t3 := WarmAbandoned(t2, 7);
    assert t3.owned[7] == WARM && 7 in t3.torn && t3.removing == {7} && t3.entries == map[];
  }

  // A recycle of actor 5 is cancelled in suspend() after the reap of its
  // run ended. The reap did not see the actor (the release had popped it),
  // so its entry is still there. The actor goes under WARM_POOL_RUN_ID and
  // remove_nowait takes the entry out.
  lemma RecycleCancelledAfterTeardownWitness()
  {
    var op := TrackOp(5, Held, Some(1), 0);
    var s1 := AcquireOwn(Empty(), 5, 1, false);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.tracks == {} && !HasOp(s2, 5);
    var s3 := ReleaseStart(s2, 5);
    var s4 := ReapSnapshot(s3, 1);
    assert s4.reaps[1].targets == {};
    var s5 := ReapRemovalLands(s4, 1);
    var s6 := ReapEnd(s5, 1);
    assert 5 in s6.entries && s6.reaps == map[];
    var s7 := RecycleCancelled(s6, 5);
    assert s7.owned[5] == WARM && 5 in s7.torn && 5 in s7.removing && 5 in s7.entries;
    var s8 := RemovalLands(s7, 5);
    assert 5 !in s8.entries && s8.removing == {};
  }

  // An actor owned by run 1 expires on the server: the renewal controller
  // drops the entry while the driver still lists the actor until a later
  // release or reap observes it gone.
  lemma ExpireHeldWitness()
  {
    var op := TrackOp(5, Held, Some(1), 0);
    var s1 := AcquireOwn(Empty(), 5, 1, false);
    assert s1.tracks == {op};
    var s2 := TrackLands(s1, op);
    assert s2.entries == map[5 := Entry(Held, Some(1))] && s2.tracks == {};
    var s3 := Expire(s2, 5);
    assert 5 !in s3.entries && s3.owned[5] == 1 && 5 in s3.held;
  }
}
