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

// Model of the resume loop that follows a process's output: one model for
// the Go client (clients/go/follow.go, followOutput and outputAttempt) and
// the Python client (clients/python/src/ate_env_rl/follow.py, follow_output
// and _attempt), with the guest's side of StreamProcessOutput
// (guest/process/service.go) as the server.
//
// Spec: ../../resumable-exec/acceptance-criteria.md (RS-3, RS-10, RS-11,
// RS-13, RS-14, RS-18, RS-21, RS-23, RS-24, RS-38).
//
// The state has three parts. The guest holds one spool per stream, which only
// grows and stops at the process's exit. An open attempt has the server's
// cursors and the messages sent and not yet received (`wire`). The client has
// its request offsets, the bytes it kept, and the budget's count and wait.
// Each action is one step of one side. An attempt can end after any step, and
// the messages on the wire are then lost. Proving that every action keeps the
// invariant proves it for every order of writes, sends, receives and breaks.
//
// `history` is a ghost list of the attempts that ended, each with how it
// ended and whether it delivered a message. BUDGET, WAIT and RESUMES compare
// what the code keeps with functions of that list. An open attempt has two
// more ghost fields, the number of messages the client read on it and the
// byte count at its open. PROGRESS compares the code's flag with them, so the
// list gets a flag that the model checked.
//
//   WINDOW    the bytes the client kept on a stream are the spool's bytes from
//             the first offset to the request offset: no byte is lost,
//             repeated or out of order, whatever breaks
//   COMPLETE  when the client has the exit message, the request offsets are
//             at or past the ends of the spools: with WINDOW, it kept every
//             byte from the first offset on. The follow then returns, however
//             the attempt ends
//   BUDGET    the count the code keeps equals the number of attempts at the
//             end of the history that broke with no message. A message or a
//             window end starts the count again. The follow fails when the
//             count reaches 11 and never continues past 10
//   WAIT      the wait is the lower bound after a window end, and after a
//             break it is twice the wait before it (the lower bound when the
//             attempt delivered a message), up to the upper bound
//   RESUMES   the resume count is the number of breaks that passed the budget
//             check. The code counts the break before the backoff, thus a
//             break whose backoff the caller then cancels counts too, with
//             no reopen after it. A window end and the break that ends the
//             budget do not count
//   RECEIVED  the byte count a ProcessLostError reports is the bytes kept
//   PROGRESS  the flag an attempt reports is set exactly when the client read
//             a message on it: any message, of either stream or the exit
//             message, with or without bytes (`progress = true` after each
//             read in outputAttempt and _attempt). Thus an attempt that added
//             a byte to the received count has the flag

module OutputResume {

  type Byte = nat

  datatype Msg = Stdout(data: seq<Byte>) | Stderr(data: seq<Byte>) | Exit

  datatype Attempt = Attempt(
    curOut: nat,          // the guest's outputCursor.stdout
    curErr: nat,          // the guest's outputCursor.stderr
    wire: seq<Msg>,       // sent by the guest, not yet received by the client
    progress: bool,       // the attempt delivered a message
    exit: bool,           // the client has the exit message (out.exit is set)
    ghost delivered: nat,       // the messages the client read on this attempt
    ghost startReceived: nat    // `received` when the attempt opened
  )

  datatype Option<T> = None | Some(v: T)

  datatype Status =
    | Following           // the loop runs
    | Done                // the follow returned with the exit message
    | Stopped             // an unresumable failure, a closed channel or the caller's cancel
    | OutOfBudget         // ATTEMPTS attempts in a row delivered nothing

  // How an attempt ends.
  datatype End =
    | Broken              // a resumable status, or EOF before the exit message
    | Window              // the client ended the stream at its window
    | Unresumable

  // An attempt that ended without the exit message.
  datatype Ended = Ended(end: End, progress: bool)

  const ATTEMPTS: nat := 11   // outputAttempts, _OUTPUT_ATTEMPTS

  datatype State = State(
    spoolOut: seq<Byte>,  // the guest's stdout spool
    spoolErr: seq<Byte>,  // the guest's stderr spool
    exited: bool,         // the process exited: the spools no longer grow
    att: Option<Attempt>, // the open attempt
    start: nat,           // the offset the follow started from, on both streams
    offOut: nat,          // req.stdout_offset
    offErr: nat,          // req.stderr_offset
    out: seq<Byte>,       // out.stdout
    err: seq<Byte>,       // out.stderr
    received: nat,
    failed: nat,
    wait: nat,
    resumes: nat,         // out.resumes
    status: Status,
    minWait: nat,
    maxWait: nat,
    ghost history: seq<Ended>
  )

  // ------------------------------------------------- the spec of the counters
  // BUDGET: the attempts at the end of the history that broke with no message.
  function TrailingDry(h: seq<Ended>): nat {
    if h == [] then 0
    else if h[|h| - 1].end.Broken? && !h[|h| - 1].progress then 1 + TrailingDry(h[..|h| - 1])
    else 0
  }

  // RESUMES: the breaks that passed the budget check. The follow opens again
  // after each of them unless Cancel ends its backoff.
  function Reopens(h: seq<Ended>): nat {
    if h == [] then 0
    else Reopens(h[..|h| - 1])
         + (if h[|h| - 1].end.Broken? && TrailingDry(h) < ATTEMPTS then 1 else 0)
  }

  function Twice(w: nat, maxWait: nat): nat {
    if w * 2 <= maxWait then w * 2 else maxWait
  }

  // WAIT: the wait before the reopen after the next break with no message.
  function WaitAfter(h: seq<Ended>, minWait: nat, maxWait: nat): nat {
    if h == [] then minWait
    else
      var last := h[|h| - 1];
      match last.end
      case Window => minWait
      case Unresumable => WaitAfter(h[..|h| - 1], minWait, maxWait)
      case Broken =>
        Twice(if last.progress then minWait else WaitAfter(h[..|h| - 1], minWait, maxWait), maxWait)
  }

  // The bytes of one stream in a sequence of messages, in order.
  function Bytes(wire: seq<Msg>, stdout: bool): seq<Byte> {
    if wire == [] then []
    else Chunk(wire[0], stdout) + Bytes(wire[1..], stdout)
  }

  function Chunk(m: Msg, stdout: bool): seq<Byte> {
    if stdout && m.Stdout? then m.data
    else if !stdout && m.Stderr? then m.data
    else []
  }

  predicate NoExit(wire: seq<Msg>) {
    forall i :: 0 <= i < |wire| ==> !wire[i].Exit?
  }

  // The exit message is the last one the guest sends.
  predicate ExitLast(wire: seq<Msg>) {
    wire == [] || NoExit(wire[..|wire| - 1])
  }

  // `got` is the spool's bytes from `from` on.
  ghost predicate Covers(got: seq<Byte>, spool: seq<Byte>, from: nat) {
    got == [] || (from + |got| <= |spool| && got == spool[from..from + |got|])
  }

  // COMPLETE's condition on the offsets.
  ghost predicate AtEnd(s: State) {
    s.exited && s.offOut >= |s.spoolOut| && s.offErr >= |s.spoolErr|
  }

  ghost predicate Inv(s: State) {
    && 0 < s.minWait <= s.maxWait
    && s.offOut == s.start + |s.out| && Covers(s.out, s.spoolOut, s.start) // WINDOW
    && s.offErr == s.start + |s.err| && Covers(s.err, s.spoolErr, s.start)
    && s.received == |s.out| + |s.err|                                    // RECEIVED
    && (s.status.Done? ==> AtEnd(s))                                      // COMPLETE
    && Counters(s)
    && (!s.status.Following? ==> s.att.None?)
    && (s.att.Some? ==>
          var a := s.att.v;
          // What is on the wire continues what the client kept.
          && a.curOut == s.offOut + |Bytes(a.wire, true)|
          && Covers(Bytes(a.wire, true), s.spoolOut, s.offOut)
          && a.curErr == s.offErr + |Bytes(a.wire, false)|
          && Covers(Bytes(a.wire, false), s.spoolErr, s.offErr)
          && ExitLast(a.wire)
          && (!NoExit(a.wire) ==>
                s.exited && a.curOut >= |s.spoolOut| && a.curErr >= |s.spoolErr|)
          && (a.exit ==> a.wire == [] && a.progress && AtEnd(s))
          && (a.progress <==> a.delivered > 0)                            // PROGRESS
          && s.received >= a.startReceived
          && (s.received > a.startReceived ==> a.progress))
  }

  // The counters against the history. Opaque, so the proofs about bytes do
  // not carry it: a lemma that needs it says `reveal Counters()`.
  opaque ghost predicate Counters(s: State) {
    && s.resumes == Reopens(s.history)                                    // RESUMES
    && (s.status.Following? ==>
          && s.failed < ATTEMPTS
          && s.wait == WaitAfter(s.history, s.minWait, s.maxWait)         // WAIT
          // BUDGET. The code resets `failed` when the attempt ends, the spec
          // at the message.
          && (s.att.None? || !s.att.v.progress ==> s.failed == TrailingDry(s.history)))
    && (s.status.OutOfBudget? ==> s.failed == ATTEMPTS == TrailingDry(s.history))
  }

  ghost predicate Init(s: State) {
    && s.att.None? && s.status.Following?
    && s.offOut == s.start == s.offErr
    && s.out == [] && s.err == [] && s.received == 0
    && s.failed == 0 && s.resumes == 0 && s.history == []
    && 0 < s.minWait == s.wait <= s.maxWait
  }

  // ------------------------------------------------------------ the process
  // The process writes to a spool. Spools are append-only (the guest's
  // reaper brings the output into them and closes them to its writers
  // before it marks the process exited).
  function Write(s: State, d: seq<Byte>, stdout: bool): State
    requires !s.exited
  {
    if stdout then s.(spoolOut := s.spoolOut + d) else s.(spoolErr := s.spoolErr + d)
  }

  function ProcessExit(s: State): State {
    s.(exited := true)
  }

  // -------------------------------------------------------------- the guest
  // StreamProcessOutput starts its cursors at the request offsets.
  function Open(s: State): State
    requires s.status.Following? && s.att.None?
  {
    s.(att := Some(Attempt(s.offOut, s.offErr, [], false, false, 0, s.received)))
  }

  // outputCursor.send: the next bytes of one spool after the cursor. It sends
  // no message with no bytes. An offset past the end of the spool (Wait opens
  // at the maximum) sends nothing.
  function Send(s: State, n: nat, stdout: bool): State
    requires s.att.Some? && NoExit(s.att.v.wire) && !s.att.v.exit && n > 0
    requires if stdout then s.att.v.curOut + n <= |s.spoolOut| else s.att.v.curErr + n <= |s.spoolErr|
  {
    var a := s.att.v;
    if stdout then
      s.(att := Some(a.(curOut := a.curOut + n,
                        wire := a.wire + [Stdout(s.spoolOut[a.curOut..a.curOut + n])])))
    else
      s.(att := Some(a.(curErr := a.curErr + n,
                        wire := a.wire + [Stderr(s.spoolErr[a.curErr..a.curErr + n])])))
  }

  // The exit message: only after the process exited and both cursors reached
  // the ends of their spools.
  function SendExit(s: State): State
    requires s.att.Some? && NoExit(s.att.v.wire) && !s.att.v.exit && s.exited
    requires s.att.v.curOut >= |s.spoolOut| && s.att.v.curErr >= |s.spoolErr|
  {
    s.(att := Some(s.att.v.(wire := s.att.v.wire + [Exit])))
  }

  // ------------------------------------------------------------- the client
  // on_msg / the onMsg closure: keep the bytes and move the request offset.
  // The attempt sets `progress` at each message it reads, before the closure
  // looks at it. After the exit message the client reads no more.
  function Recv(s: State): State
    requires s.att.Some? && s.att.v.wire != [] && !s.att.v.exit
  {
    var a := s.att.v;
    var m := a.wire[0];
    var rest := a.(wire := a.wire[1..], progress := true, delivered := a.delivered + 1);
    match m
    case Stdout(d) =>
      s.(att := Some(rest), out := s.out + d, offOut := s.offOut + |d|,
         received := s.received + |d|)
    case Stderr(d) =>
      s.(att := Some(rest), err := s.err + d, offErr := s.offErr + |d|,
         received := s.received + |d|)
    case Exit =>
      s.(att := Some(rest.(exit := true)))
  }

  // The attempt ends, and what is on the wire is lost. The body of the loop
  // after the attempt returns, up to the next open. The loop looks at the
  // exit message first: with it the follow returns, whatever `e` is (a
  // failure of the stream after the exit message, RS-13 and RS-23).
  function EndAttempt(s: State, e: End): State
    requires s.att.Some?
  {
    var a := s.att.v;
    if a.exit then s.(att := None, status := Done)
    else
      var h := s.history + [Ended(e, a.progress)];
      match e
      case Window =>
        s.(att := None, failed := 0, wait := s.minWait, history := h)
      case Unresumable =>
        s.(att := None, status := Stopped, history := h)
      case Broken =>
        var failed := if a.progress then 0 else s.failed + 1;
        var wait := if a.progress then s.minWait else s.wait;
        if failed >= ATTEMPTS then
          s.(att := None, failed := failed, wait := wait, status := OutOfBudget, history := h)
        else
          // Count the resume, sleep `wait`, then double it up to the bound.
          // The count comes before the sleep (out.resumes++, out.resumes += 1).
          s.(att := None, failed := failed, resumes := s.resumes + 1, history := h,
             wait := if wait * 2 <= s.maxWait then wait * 2 else s.maxWait)
  }

  // The caller's cancel, or a closed channel, during a backoff. The break
  // before it is already in `resumes`.
  function Cancel(s: State): State
    requires s.status.Following? && s.att.None?
  {
    s.(status := Stopped)
  }

  // ---------------------------------------------------- facts about Bytes
  lemma BytesAppend(wire: seq<Msg>, m: Msg, stdout: bool)
    ensures Bytes(wire + [m], stdout) == Bytes(wire, stdout) + Chunk(m, stdout)
  {
    if wire == [] {
      assert wire + [m] == [m];
    } else {
      assert (wire + [m])[1..] == wire[1..] + [m];
      BytesAppend(wire[1..], m, stdout);
    }
  }

  lemma ExitFirstIsAlone(wire: seq<Msg>)
    requires wire != [] && wire[0].Exit? && ExitLast(wire)
    ensures wire == [Exit]
  {
    if |wire| > 1 {
      assert wire[..|wire| - 1][0] == wire[0];
    }
  }

  // `a` then `b` continue each other in the spool.
  lemma CoversJoin(a: seq<Byte>, b: seq<Byte>, spool: seq<Byte>, from: nat)
    requires Covers(a, spool, from) && Covers(b, spool, from + |a|)
    ensures Covers(a + b, spool, from)
  {
    if a == [] {
      assert a + b == b;
    } else if b == [] {
      assert a + b == a;
    } else {
      assert a + b == spool[from..from + |a| + |b|];
    }
  }

  lemma CoversSplit(a: seq<Byte>, b: seq<Byte>, spool: seq<Byte>, from: nat)
    requires Covers(a + b, spool, from)
    ensures Covers(a, spool, from) && Covers(b, spool, from + |a|)
  {
    if a + b != [] {
      assert a == (a + b)[..|a|];
      assert b == (a + b)[|a|..];
    }
  }

  // WAIT's function stays between the bounds.
  lemma WaitInBounds(h: seq<Ended>, minWait: nat, maxWait: nat)
    requires 0 < minWait <= maxWait
    ensures minWait <= WaitAfter(h, minWait, maxWait) <= maxWait
  {
    if h != [] { WaitInBounds(h[..|h| - 1], minWait, maxWait); }
  }

  // The three functions of the history after one more ended attempt.
  lemma HistoryStep(h: seq<Ended>, x: Ended, minWait: nat, maxWait: nat)
    ensures TrailingDry(h + [x]) == if x.end.Broken? && !x.progress then 1 + TrailingDry(h) else 0
    ensures Reopens(h + [x])
         == Reopens(h) + (if x.end.Broken? && TrailingDry(h + [x]) < ATTEMPTS then 1 else 0)
    ensures WaitAfter(h + [x], minWait, maxWait)
         == match x.end
            case Window => minWait
            case Unresumable => WaitAfter(h, minWait, maxWait)
            case Broken => Twice(if x.progress then minWait else WaitAfter(h, minWait, maxWait), maxWait)
  {
    var g := h + [x];
    assert g[..|g| - 1] == h && g[|g| - 1] == x;
  }

  // ------------------------------------------- the proof: every action is safe
  lemma InitSafe(s: State)
    requires Init(s)
    ensures Inv(s)
  {
    reveal Counters();
  }

  lemma WriteSafe(s: State, d: seq<Byte>, stdout: bool)
    requires Inv(s) && !s.exited
    ensures Inv(Write(s, d, stdout))
  {
    reveal Counters();
  }

  lemma ProcessExitSafe(s: State)
    requires Inv(s)
    ensures Inv(ProcessExit(s))
  {
    reveal Counters();
  }

  lemma OpenSafe(s: State)
    requires Inv(s) && s.status.Following? && s.att.None?
    ensures Inv(Open(s))
  {
    reveal Counters();
  }

  lemma SendSafe(s: State, n: nat, stdout: bool)
    requires Inv(s) && s.att.Some? && NoExit(s.att.v.wire) && !s.att.v.exit && n > 0
    requires if stdout then s.att.v.curOut + n <= |s.spoolOut| else s.att.v.curErr + n <= |s.spoolErr|
    ensures Inv(Send(s, n, stdout))
  {
    reveal Counters();
    var a := s.att.v;
    var t := Send(s, n, stdout);
    var m := t.att.v.wire[|a.wire|];
    assert t.att.v.wire == a.wire + [m];
    BytesAppend(a.wire, m, true);
    BytesAppend(a.wire, m, false);
    CoversJoin(Bytes(a.wire, true), Chunk(m, true), s.spoolOut, s.offOut);
    CoversJoin(Bytes(a.wire, false), Chunk(m, false), s.spoolErr, s.offErr);
    assert t.att.v.wire[..|t.att.v.wire| - 1] == a.wire;
    assert NoExit(t.att.v.wire);
  }

  lemma SendExitSafe(s: State)
    requires Inv(s) && s.att.Some? && NoExit(s.att.v.wire) && !s.att.v.exit && s.exited
    requires s.att.v.curOut >= |s.spoolOut| && s.att.v.curErr >= |s.spoolErr|
    ensures Inv(SendExit(s))
  {
    reveal Counters();
    var a := s.att.v;
    BytesAppend(a.wire, Exit, true);
    BytesAppend(a.wire, Exit, false);
    assert (a.wire + [Exit])[..|a.wire|] == a.wire;
  }

  // The wire after its first message, when that is not the exit message.
  lemma WireTail(wire: seq<Msg>)
    requires wire != [] && !wire[0].Exit? && ExitLast(wire)
    ensures ExitLast(wire[1..]) && (NoExit(wire) ==> NoExit(wire[1..]))
    ensures !NoExit(wire[1..]) ==> !NoExit(wire)
  {
    var rest := wire[1..];
    if !NoExit(rest) {
      var i :| 0 <= i < |rest| && rest[i].Exit?;
      assert wire[i + 1].Exit?;
    }
    if rest != [] {
      assert rest[..|rest| - 1] == wire[..|wire| - 1][1..];
    }
  }

  // One stream when the client reads `chunk`: what it kept grows by it, and
  // the rest of the wire continues from the new offset.
  lemma StreamStep(got: seq<Byte>, chunk: seq<Byte>, rest: seq<Byte>, spool: seq<Byte>, start: nat)
    requires Covers(got, spool, start) && Covers(chunk + rest, spool, start + |got|)
    ensures Covers(got + chunk, spool, start) && Covers(rest, spool, start + |got| + |chunk|)
  {
    CoversSplit(chunk, rest, spool, start + |got|);
    CoversJoin(got, chunk, spool, start);
  }

  // A received message changes no counter and sets `progress`.
  lemma RecvKeepsCounters(s: State)
    requires Counters(s) && s.att.Some? && s.att.v.wire != [] && !s.att.v.exit
    ensures Counters(Recv(s))
  {
    reveal Counters();
  }

  lemma RecvBytesSafe(s: State, stdout: bool)
    requires Inv(s) && s.att.Some? && s.att.v.wire != [] && !s.att.v.exit
    requires if stdout then s.att.v.wire[0].Stdout? else s.att.v.wire[0].Stderr?
    ensures Inv(Recv(s))
  {
    RecvKeepsCounters(s);
    var a := s.att.v;
    var m := a.wire[0];
    var rest := a.wire[1..];
    var t := Recv(s);
    WireTail(a.wire);
    assert Bytes(a.wire, true) == Chunk(m, true) + Bytes(rest, true);
    assert Bytes(a.wire, false) == Chunk(m, false) + Bytes(rest, false);
    if stdout {
      StreamStep(s.out, m.data, Bytes(rest, true), s.spoolOut, s.start);
      assert [] + Bytes(rest, false) == Bytes(rest, false);
      assert t.out == s.out + m.data && t.err == s.err;
    } else {
      StreamStep(s.err, m.data, Bytes(rest, false), s.spoolErr, s.start);
      assert [] + Bytes(rest, true) == Bytes(rest, true);
      assert t.err == s.err + m.data && t.out == s.out;
    }
  }

  lemma RecvExitSafe(s: State)
    requires Inv(s) && s.att.Some? && s.att.v.wire != [] && !s.att.v.exit
    requires s.att.v.wire[0].Exit?
    ensures Inv(Recv(s))
  {
    RecvKeepsCounters(s);
    ExitFirstIsAlone(s.att.v.wire);
    assert s.att.v.wire[1..] == [];
  }

  lemma RecvSafe(s: State)
    requires Inv(s) && s.att.Some? && s.att.v.wire != [] && !s.att.v.exit
    ensures Inv(Recv(s))
  {
    match s.att.v.wire[0] {
      case Stdout(_) => RecvBytesSafe(s, true);
      case Stderr(_) => RecvBytesSafe(s, false);
      case Exit => RecvExitSafe(s);
    }
  }

  // The counters after an attempt ends. A lemma of its own, with only the
  // facts the counters need: the proof about the history then does not carry
  // the byte facts of Inv, and the solver does not search through them.
  lemma EndAttemptCounters(s: State, e: End)
    requires s.att.Some? && s.status.Following? && Counters(s)
    requires 0 < s.minWait <= s.maxWait
    ensures Counters(EndAttempt(s, e))
  {
    reveal Counters();
    var a := s.att.v;
    if !a.exit {
      HistoryStep(s.history, Ended(e, a.progress), s.minWait, s.maxWait);
      WaitInBounds(s.history, s.minWait, s.maxWait);
    }
  }

  lemma EndAttemptSafe(s: State, e: End)
    requires Inv(s) && s.att.Some?
    ensures Inv(EndAttempt(s, e))
  {
    EndAttemptCounters(s, e);
  }

  lemma CancelSafe(s: State)
    requires Inv(s) && s.status.Following? && s.att.None?
    ensures Inv(Cancel(s))
  {
    reveal Counters();
  }

  // ------------------------------------------------- what the invariant gives
  // COMPLETE: a follow that returns has every byte of both spools from its
  // first offset on, and nothing else.
  lemma DoneHasAllOutput(s: State)
    requires Inv(s) && s.status.Done?
    ensures s.start <= |s.spoolOut| ==> s.out == s.spoolOut[s.start..]
    ensures s.start >= |s.spoolOut| ==> s.out == []
    ensures s.start <= |s.spoolErr| ==> s.err == s.spoolErr[s.start..]
    ensures s.start >= |s.spoolErr| ==> s.err == []
  {
    reveal Counters();
  }

  // RS-13, RS-23: with the exit message the follow returns, however the
  // attempt ends, and the counters do not change.
  lemma ExitThenAnyEndIsDone(s: State, e: End)
    requires Inv(s) && s.att.Some? && s.att.v.exit
    ensures EndAttempt(s, e).status.Done?
    ensures EndAttempt(s, e).resumes == s.resumes && EndAttempt(s, e).history == s.history
  {
    reveal Counters();
  }

  // BUDGET: the loop never runs on after ATTEMPTS - 1 dry attempts in a row,
  // the next dry break ends it, and it opens no further attempt.
  lemma BudgetBounds(s: State, e: End)
    requires Inv(s) && s.att.Some?
    ensures EndAttempt(s, e).status.Following? ==> TrailingDry(EndAttempt(s, e).history) < ATTEMPTS
    ensures e.Broken? && !s.att.v.progress && TrailingDry(s.history) == ATTEMPTS - 1 ==>
              EndAttempt(s, e).status.OutOfBudget? && EndAttempt(s, e).resumes == s.resumes
  {
    reveal Counters();
    EndAttemptSafe(s, e);
  }

  // WAIT: the wait is always between the bounds.
  lemma WaitBounds(s: State)
    requires Inv(s) && s.status.Following?
    ensures s.minWait <= s.wait <= s.maxWait
  {
    reveal Counters();
    WaitInBounds(s.history, s.minWait, s.maxWait);
  }

  // ------------------------------------ concrete traces (these verify)
  function Fresh(start: nat): State {
    State([], [], false, None, start, start, start, [], [], 0, 0, 50, 0, Following, 50, 2000, [])
  }

  // The process writes "ab". The guest sends both bytes, the stream breaks
  // before the client reads them, and the client reopens from offset 0. The
  // second attempt delivers "ab" and the exit message. The client has "ab"
  // once, and one resume.
  lemma BreakBeforeReadWitness()
  {
    var s0 := Fresh(0);
    assert Init(s0);
    var s1 := ProcessExit(Write(s0, [7, 8], true));
    var s2 := Send(Open(s1), 2, true);
    var s3 := EndAttempt(s2, Broken);
    assert s3.out == [] && s3.offOut == 0 && s3.failed == 1 && s3.resumes == 1 && s3.wait == 100;
    var s4 := Send(Open(s3), 2, true);
    assert s1.spoolOut == [7, 8] && s1.spoolOut[0..2] == [7, 8];
    assert s4.att.v.wire == [] + [Stdout([7, 8])] == [Stdout([7, 8])];
    var s5 := Recv(s4);
    assert s5.out == [7, 8] && s5.offOut == 2 && s5.att.v.wire == [];
    assert s5.att.v.progress && s5.received == 2;
    // A break here is after a stdout message: the count and the wait start again.
    var b := EndAttempt(s5, Broken);
    assert b.failed == 0 && b.wait == 100 && b.resumes == 2;
    var s6 := Recv(SendExit(s5));
    assert s6.att.v.exit && s6.status.Following?;
    var s7 := EndAttempt(s6, Unresumable);
    assert s7.status.Done? && s7.out == [7, 8] && s7.resumes == 1;
  }

  // Wait and Kill follow from an offset past the end of both spools. The
  // guest sends no bytes, also for stderr, and then the exit message.
  lemma WaitFromPastTheEndWitness()
  {
    var s0 := Fresh(1000);
    var s1 := ProcessExit(Write(Write(s0, [1], true), [2, 3], false));
    assert s1.spoolErr == [2, 3] && s1.spoolOut == [1];
    var s2 := SendExit(Open(s1));
    assert s2.att.v.wire == [] + [Exit] == [Exit];
    var s3 := EndAttempt(Recv(s2), Broken);
    assert s3.status.Done? && s3.out == [] && s3.err == [] && s3.received == 0 && s3.resumes == 0;
  }

  // The guest sends the exit message and the stream breaks before the client
  // reads it. The follow goes on: it counts the break and opens again.
  lemma LostExitWitness()
  {
    var s0 := Fresh(0);
    var s1 := SendExit(Open(ProcessExit(s0)));
    var s2 := EndAttempt(s1, Broken);
    assert s2.status.Following? && s2.failed == 1 && s2.resumes == 1;
    var s3 := SendExit(Open(s2));
    assert s3.att.v.wire == [] + [Exit] == [Exit];
    var s4 := EndAttempt(Recv(s3), Window);
    assert s4.status.Done? && s4.resumes == 1;
  }

  // A break after a message and a window end both start the count and the
  // wait again, and a window end is no resume. Stderr bytes are kept too.
  lemma ResetWitness()
  {
    var s0 := Fresh(0);
    var s1 := Write(s0, [9], false);
    assert s1.spoolErr == [9] && s1.spoolErr[0..1] == [9];
    var s2 := EndAttempt(Open(s1), Broken);
    var s3 := EndAttempt(Open(s2), Broken);
    assert s3.failed == 2 && s3.wait == 200 && s3.resumes == 2;
    var s4 := Send(Open(s3), 1, false);
    assert s4.att.v.wire == [] + [Stderr([9])] == [Stderr([9])];
    var s5 := EndAttempt(Recv(s4), Broken);
    assert s5.err == [9] && s5.offErr == 1 && s5.failed == 0 && s5.wait == 100 && s5.resumes == 3;
    var s6 := EndAttempt(Open(s5), Broken);
    assert s6.failed == 1 && s6.wait == 200 && s6.resumes == 4;
    var s7 := EndAttempt(Open(s6), Window);
    assert s7.failed == 0 && s7.wait == 50 && s7.resumes == 4 && s7.status.Following?;
    var s8 := EndAttempt(Open(s7), Unresumable);
    assert s8.status.Stopped? && s8.resumes == 4;
    assert Cancel(s7).status.Stopped?;
    // A cancel during the backoff after the fourth break: that break counts.
    assert Cancel(s6).status.Stopped? && Cancel(s6).resumes == 4;
  }

  // The wait doubles from 50 up to the bound of 2000 and stays there.
  lemma WaitCapWitness()
  {
    var s0 := Fresh(0);
    var s1 := EndAttempt(Open(s0), Broken);
    var s2 := EndAttempt(Open(s1), Broken);
    var s3 := EndAttempt(Open(s2), Broken);
    var s4 := EndAttempt(Open(s3), Broken);
    var s5 := EndAttempt(Open(s4), Broken);
    var s6 := EndAttempt(Open(s5), Broken);
    var s7 := EndAttempt(Open(s6), Broken);
    assert s5.wait == 1600 && s6.wait == 2000 && s7.wait == 2000 && s7.failed == 7;
  }

  // One attempt that opens and breaks with no message.
  function DryBreak(s: State): State
    requires s.status.Following? && s.att.None?
  {
    EndAttempt(Open(s), Broken)
  }

  // `n` dry breaks in a row, while the budget allows them.
  function DryBreaks(s: State, n: nat): State
    requires s.status.Following? && s.att.None? && s.failed + n < ATTEMPTS
    ensures DryBreaks(s, n).status.Following? && DryBreaks(s, n).att.None?
    ensures DryBreaks(s, n).failed == s.failed + n
    ensures DryBreaks(s, n).resumes == s.resumes + n
    decreases n
  {
    if n == 0 then s else DryBreaks(DryBreak(s), n - 1)
  }

  lemma DryBreaksSafe(s: State, n: nat)
    requires Inv(s) && s.status.Following? && s.att.None? && s.failed + n < ATTEMPTS
    ensures Inv(DryBreaks(s, n))
    decreases n
  {
    if n > 0 {
      OpenSafe(s);
      EndAttemptSafe(Open(s), Broken);
      DryBreaksSafe(DryBreak(s), n - 1);
    }
  }

  // Dry breaks from the start of the loop, or from any state with a count of
  // zero: each of the first ten leaves the loop running and adds one resume,
  // and the eleventh ends it. The follow fails with ten resumes more than
  // before the first break.
  lemma ElevenDryBreaksEndIt(s: State)
    requires Inv(s) && s.status.Following? && s.att.None? && s.failed == 0
    ensures forall n: nat :: n <= 10 ==>
              DryBreaks(s, n).status.Following? && DryBreaks(s, n).failed == n
              && DryBreaks(s, n).resumes == s.resumes + n
    ensures Inv(DryBreaks(s, 10))
    ensures DryBreak(DryBreaks(s, 10)).status.OutOfBudget?
    ensures DryBreak(DryBreaks(s, 10)).failed == ATTEMPTS
    ensures DryBreak(DryBreaks(s, 10)).resumes == s.resumes + 10
  {
    DryBreaksSafe(s, 10);
  }

  // The last step alone, from any state of the loop with a count of ten: the
  // next dry break ends the follow and adds no resume.
  lemma EleventhDryBreakEndsIt(s: State)
    requires Inv(s) && s.status.Following? && s.att.None? && s.failed == 10
    ensures EndAttempt(Open(s), Broken).status.OutOfBudget?
    ensures EndAttempt(Open(s), Broken).failed == ATTEMPTS
    ensures EndAttempt(Open(s), Broken).resumes == s.resumes
  {
    reveal Counters();
  }
}
