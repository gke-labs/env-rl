# Plan: resumable exec streams

Status: proposal, 2026-12-07, checked against `main` at `27f4031` and Substrate `v1.0.0`. The
criteria are rows `RS-1` to `RS-47` of [acceptance-criteria.md](./acceptance-criteria.md): `RS-1`,
`RS-2` and `RS-46` are met by #129; `RS-3` to `RS-17`, `RS-28` and `RS-39` are met by #203; `RS-18`
to `RS-27`, `RS-40`, `RS-41` and `RS-45` are met by #204; `RS-29`, `RS-38` and `RS-42` are met by
#203 (Go) and #204 (Python); `RS-30` to `RS-32` are met by #213; `RS-37` is met by #342; `RS-33` to
`RS-36`, `RS-43` and `RS-44` are met by #388 (opt-in behind `-stream-output-resume`). Decisions
`RS-A` to `RS-I` are proposals until the review, and `RS-J` is decided. Issue: the "Resumable exec
streams" item of the production-readiness issue #44.

## Goal

A command that a caller runs with Go `Run` or Python `Env.shell()` returns its full output and exit
status when the output stream breaks while the command runs. The SDK reopens `StreamProcessOutput`
from the byte offsets it has already received.

- CUJ 1: As a trainer whose test command runs longer than the router's five-minute route timeout, I
  should get the whole output and the exit code from the streaming `Run` or `shell()`, so that I do
  not need to switch to `ShellRequest.Poll` or lose the result.
- CUJ 2: As a harness whose environment is suspended and resumed while a command runs (by an idle
  timeout, another replica or the fleet), I should get the output once, without a gap or a repeated
  byte, so that the grader sees what the command printed.
- CUJ 3: As a caller on a flaky network or behind an `ate-env-api` rollout, I should not lose a
  command to one dropped connection, and I should get a clear error when the guest no longer has the
  command.
- CUJ 4: As a caller of the raw `Process.Output` / `Process.output()` stream, I should keep handling
  failures myself. Only the message sizes change (see "Guest: bounded reads").

## Background

### Substrate `v1.0.0`

Paths below are relative to the module `go.ate.dev/substrate@v1.0.0`.

- The router's Envoy route has an end-to-end timeout of five minutes by default
  (`cmd/atenet/internal/router/xds.go:140-158`, flag `--route-timeout` in
  `cmd/atenet/internal/router/cmd.go:104`). It bounds one request, so it also bounds a
  server-streaming call such as `StreamProcessOutput`. When Envoy cuts a stream, the client sees
  `Internal` if the stream already sent a message and `Unavailable` if it sent none (see "Testing",
  route-timeout status). Both are resumable under `RS-C`.
- Under gVisor, suspend and resume checkpoint and restore the sandboxed process tree
  (`docs/concepts/architecture.md:345`). A running command and the guest's spool survive a suspend
  in memory and on the rootfs. A resume can cold-boot without memory instead: after a template
  change while suspended, for a snapshot without memory, when no worker offers the snapshot's
  runtime version (`docs/concepts/architecture.md:538-543`), or when an upgrade drops the sandbox
  version (`docs/guides/upgrade.md:233`). The guest then starts with an empty process table.

### env-rl today

- **Guest.** `StreamProcessOutput` takes `stdout_offset`, `stderr_offset` and `follow`
  (`proto/ateenv/v1alpha/guest.proto:216-229`). The guest reads from those offsets in the spool
  files and never sends a byte before them (`guest/process/service.go:131-177`,
  `guest/process/tracker.go:880-908`). The offsets are byte positions in each spool file, so the
  bytes a client received on one stream are exactly the offset to resume from. A follow stream ends
  with one `exit` message after all output (`guest.proto:232-242`, `service.go:156-165`). Process
  IDs are 96 random bits (`tracker.go:312-326`), so a cold-booted guest practically never reuses
  one. The guest keeps an exited process and its spool for one hour and at most 100 exited processes
  (`tracker.go:46-49`, `tracker.go:842-878`), then answers `NotFound` with the message
  `process "<id>" not found` (`service.go:315`).
- **Guest reads.** `ReadSpool` allocates and reads everything from the offset to the end of the file
  (`tracker.go:903-908`), and `outputCursor.flush` sends it as one message (`service.go:187-210`). A
  spool holds about 10 MiB per stream (`tracker.go:43`, plus a truncation notice at
  `tracker.go:369`), and a PTY spool has no cap (`tracker.go:478-480`). No client or proxy raises
  gRPC's default 4 MiB receive limit: not the guest dials of `ate-env-api` (`server.go:1089-1125`),
  the Go SDK (`clients/go/client.go:194-206`) or the Python SDK
  (`clients/python/src/ate_env_rl/client.py:259-267`). Only `internal/ate/client.go:187` raises it,
  for the control plane. Any read that finds more than 4 MiB since the last one fails with
  `ResourceExhausted` today: a stream opened after `cat big`, the single read of `ShellRequest.Poll`
  (`clients/go/env.go:371-398`), or a reopen after a long suspend.
- **ate-env-api.** `StreamProcessOutput` forwards one guest stream
  (`internal/apiservice/server.go:839-897`). Under `-reactive-wake` it reopens the guest stream once
  on a fast-path `Unavailable`, only before the first message (`server.go:868-885`, criterion
  `WF-11`, threat model row at `docs/security/threat-model.md:104`). A failure after the first
  message reaches the caller as the guest leg's status. Without `-reactive-wake` it never reopens.
  Neither `ate-env-api` nor the guest calls `SendHeader` (`server.go:839-897`,
  `service.go:131-177`), so the caller gets the response headers with the first output message.
  Until then a wait in `ensureAwake`, up to `DefaultWakeBudget` of five minutes
  (`internal/apiservice/wakeretry.go:51`), looks the same as a silent command.
- **Go SDK.** `Run` starts the process and, by default, follows one stream (`runStreamed`,
  `clients/go/env.go:236-277`). Any stream error fails the `Run` (`env.go:255-257`), and a stream
  that ends without an exit message fails it too (`env.go:268-270`). The process keeps running, and
  its result is lost to the caller. `ShellRequest.Poll` avoids the long stream: it polls
  `GetProcess` with 10 tolerated transient failures and a 50 ms to 2 s backoff, then reads the
  output once (`env.go:279-365`, `clients/go/types.go:43-52`). The SWE-bench loader uses `Poll`
  because the route timeout cut the streamed `Run` (`benchmarking/swebench/README.md:764-767`,
  `internal/benchmarking/swebench/backend.go:589-596`). `Process.Wait` follows with offsets at
  `MaxInt64` and fails on any stream error (`clients/go/process.go:80-101`). `Retryable` classifies
  errors for a retry on a fresh environment (`clients/go/errors.go:120-147`), and a `StartError` is
  marked by a trailer whatever its code (`errors.go:83-101`).
- **Python SDK.** `Env.shell()` starts the process and follows one stream
  (`clients/python/src/ate_env_rl/env.py:229-337`, loop at `env.py:291-301`). A stream error raises,
  and a stream without an exit raises `RuntimeError`. `Process.wait()` follows with offsets past the
  end (`env.py:528-539`). `SubstrateEnvClientRuntime.exec_async` runs a string through `shell()` and
  an argv list through its own copy of the loop, both under an outer `timeout_s + 5` deadline
  (`runtime/substrate_env_client.py:209-260`). When it fires, only the argv path kills the process,
  because only it sets `active_proc` (`substrate_env_client.py:214`), and that `kill()` has no
  timeout of its own. `SandboxHandle.exec` goes through it. Python has no polling mode.
- **Prior art.** The uni-agent provider already re-attaches with `stdout_offset=len(out)`: it ends
  each stream after a window below the route timeout, re-attaches on `RpcError` up to a retry count,
  and backs off (`integrations/uni-agent/src/uni_agent_substrate/provider.py:530-560`). The plan
  moves that logic into the SDKs.
- **StartProcess.** Neither SDK sets `StartProcessRequest.request_id` (`clients/go/env.go:166-175`,
  `env.py:180-186`). Under `-reactive-wake`, `ate-env-api` adds one and retries a `StartProcess` to
  a guest that advertised `start-request-id` (`server.go:750-794`).

### What happens today

| Event during a streamed `Run` / `shell()`                    | Today                                                                                                          |
| ------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------- |
| Route timeout (five minutes)                                 | The stream fails with the guest leg's status. `Run` / `shell()` fails. The command keeps running in the guest. |
| Suspend (idle timeout, another replica, an explicit suspend) | The guest leg breaks. `Run` / `shell()` fails. A later call wakes the environment, and the command continues.  |
| `ate-env-api` restart, load balancer reset, client network   | The client stream fails. `Run` / `shell()` fails.                                                              |
| More than 4 MiB of output between two reads                  | The stream fails with `ResourceExhausted`.                                                                     |
| Resume with a cold boot                                      | The command is gone. A later `GetProcess` or `StreamProcessOutput` returns `NotFound`.                         |

## Design

### Where the resume runs

Three options were considered:

- **Client:** each SDK counts the bytes it received per stream and reopens with them as offsets.
- **Server:** `ate-env-api` counts the bytes it forwarded and reopens the guest leg mid-stream.
- **Poll only:** keep the status quo and tell callers to use `ShellRequest.Poll`.

| **Properties ↓ Option →**                                 | **Client**                                   | **Server**                                           | **Poll only**                      |
| --------------------------------------------------------- | -------------------------------------------- | ---------------------------------------------------- | ---------------------------------- |
| **Covers the route timeout and a suspend (guest leg)?**   | Yes.                                         | Yes, with the same set of resumable codes.           | Yes, in Go only.                   |
| **Covers an `ate-env-api` restart or a client network?**  | Yes.                                         | No. The client leg is the one that broke.            | Yes, within 10 poll failures.      |
| **Needs an SDK upgrade?**                                 | Yes.                                         | No. Raw `Process.Output` callers benefit too.        | No, but Python has no poll mode.   |
| **Live output?**                                          | Yes.                                         | Yes.                                                 | No. Output arrives after the exit. |
| **Implementations**                                       | Two (Go, Python), pinned by a parity vector. | One.                                                 | None.                              |
| **Changes the `WF-11` replay rule and the threat model?** | No. Each reopen is a new call.               | Yes. A replay after the first message, with offsets. | No.                                |

Evaluation: only the client sees every break, including the ones between the client and
`ate-env-api`. The server option repairs the guest leg for every client, but it cannot stand alone.
Poll only leaves Python without a fix and gives up live output.

Decision (proposed, `RS-A`): Client resume in both SDKs. Server resume is an optional later pull
request (see "ate-env-api mid-stream resume"), decided after the client pull requests land.

### Client resume loop

One private helper per SDK follows a process's output and owns the loop. `Run` (streaming), Go's
`Poll` output read, `Process.Wait`, `shell()`, `Process.wait()` and the argv path of `exec_async`
call it. The first open goes through the same loop as every reopen.

1. Open `StreamProcessOutput` with the current offsets (0 and 0 for a full read, `MaxInt64` for a
   wait) and the call's `follow`.
2. For each `stdout` or `stderr` message, append the bytes and add their length to that stream's
   offset. Offsets saturate at `2^63 - 1` in both SDKs. An `exit` message ends the call with that
   exit status, and a failure after it is ignored.
3. On a planned window end or a resumable failure, go to step 1 with the advanced offsets. The guest
   never sends a byte before an offset, and the client counts only whole messages it received, so
   the result has no gap and no repeated byte without any dedupe step (`RS-B`). This holds while the
   spool only grows. An actor restored to an earlier snapshot can leave the spool shorter than the
   offset, and that case is a known limit (see "Out of scope"). A message boundary carries no
   meaning.

**Stream window** (`RS-H`): the helper ends each follow stream itself 4 minutes after the open,
below the router's default five-minute route timeout, and reopens at once, as the uni-agent provider
does. It never ends a stream before the stream's response headers arrive (Go `ClientStream.Header`,
Python `await call.initial_metadata()`). When the headers arrive after 4 minutes, it ends the stream
once they arrive. A silent command then never meets the route timeout, and a window end does not
count against the budget. It counts as progress instead (see "Budget"). Open question 4 asks whether
4 minutes fits an operator that lowered `--route-timeout`.

**Eager headers** (`RS-H`): `ate-env-api`'s `StreamProcessOutput` calls `stream.SendHeader` once
`guestSession` and the guest `StreamProcessOutput` open return without error, before it forwards a
message. The headers then mean that `ensureAwake` has finished. A window that started at the open
would cut a wake wait at 4 minutes, and the reopen would start a new five-minute `ensureAwake` wait
outside the budget, so a caller without its own deadline (`Env.shell()`, `Process.wait()`,
`Run(context.Background(), ...)`) would loop forever and `WF-5` would no longer bound the wait.
Waiting for the headers keeps every wake wait inside one attempt, and an attempt that fails before
its headers counts against the budget. Under `-reactive-wake` a fast-path guest leg can fail after
the headers, and the `WF-11` replay then wakes inside the window. Its `Unavailable` has already
removed the `boundedAwakeCache` entry (`WF-12`), so a window end during that wait leads to a reopen
that waits in `ensureAwake` before its headers.

**Older servers** (`RS-H`): an `ate-env-api` without eager headers sends them with the first
message. The helper keeps the same rule: it does not end a stream before the headers. Against an
older server a stream that has delivered no message has no window, so the route timeout cuts it.
That cut is a resumable failure (`Unavailable`, as the manual run in "Testing" recorded), and it
counts against the budget. A wake wait never loops and `WF-5` holds. The cost is that on an older
server a command silent from the start for about 11 route timeouts (55 minutes by default) fails
with the budget error. Starting the window at the open against older servers was rejected, because
the helper cannot tell a wake wait from a silent command.

**Resumable failures** (`RS-C`): checked in this order.

1. A `StartError` (the start-failure trailer, any code) is never resumed. It ends the call as today.
2. A closed client (Go `Client.Close`, a closed Python channel) and the caller's own cancel or
   deadline are never resumed. Closing a channel fails its active calls with `Canceled`, and neither
   client records that it closed, so before it resumes a `Canceled` the helper checks the connection
   state (Go `ClientConn.GetState() == connectivity.Shutdown`, Python
   `channel.get_state() == ChannelConnectivity.SHUTDOWN`). In Go, the caller's context counts as
   done when `ctx.Err()` is set or its deadline has passed, as `ctxErr` decides (`env.go:207-218`).
   In Python, `asyncio.CancelledError` always propagates, and the helper sets no RPC deadline of its
   own.
3. `NotFound` whose message names the environment or the actor (the rule `Retryable` uses) ends the
   call with the existing environment error. Any other `NotFound` is a lost process (`RS-E`).
4. `Unavailable`, `DeadlineExceeded`, `Internal`, `Aborted`, `Canceled` and `Unknown`, and a follow
   stream that ends without an exit message, are resumable. Envoy and proxies reset a stream with
   any of these. A persistent guest read error (`Internal` from `ReadSpool`) costs the whole budget,
   about 11 s, before it fails.
5. Every other code ends the call at once with the mapped error, as today.

**Budget** (`RS-D`): a call makes at most 11 consecutive `StreamProcessOutput` attempts that deliver
no message, the first open included: 10 reopens, as `Poll` tolerates 10 failures. The wait before
reopen `n` is 50 ms doubling to 2 s (the client's poll bounds), with ±20% jitter so an `ate-env-api`
rollout does not make every client reopen at the same instant. An attempt that makes progress resets
the count and the wait. Two signals count as progress: the attempt delivers a message, or it stays
open until its window end. When the budget runs out, the call fails with an error that wraps the
last failure, so the SDK's error mapping and `Retryable` read it as before, and that names the
process and the attempt count. Python raises the last failure's mapped type with its `code`. The
Python helper bounds the window with `asyncio.wait(..., timeout=)`, which Python 3.10 has.

The window-end signal covers a silent stream. `Process.Wait` follows with offsets at `MaxInt64`
(`clients/go/process.go:81-85`), so it receives no message before the exit, and a command that
writes only to a file is the same. With messages as the only signal, the 11 attempts would be a
total for the whole call, and a fleet that parks the environment between steps would fail a long
`Wait` at the eleventh park. An attempt that reaches its window end held the stream open for 4
minutes, so each reset costs at least one window, and a call still ends with its process. The
arrival of the response headers is not a progress signal. A proxy that accepts a stream and then
resets it at once would reset the count on every attempt, and the call would loop with no bound.
Against an older `ate-env-api` a silent stream has no window (see "Older servers"), so there its
breaks count against the budget as before.

**Wake wait**: a reopen that finds the environment suspended waits in `ate-env-api` for the wake, up
to its wake budget, as every guest call does. A wake that runs out of budget fails with
`Unavailable` and no start-failure trailer (`internal/apiservice/wakeretry.go:334-338`), so `RS-C`
resumes it. A caller with no deadline can thus wait up to 11 wake budgets, 55 minutes with the
default `DefaultWakeBudget` of 5 minutes, where today the call fails after one error. Callers bound
the wait with a deadline: a Go context, a Python `asyncio` timeout, or the outer deadline of
`exec_async`.

**Process lost** (`RS-E`): a `NotFound` for the process on any attempt means the guest no longer has
it: a cold boot on resume, or the retention prune. The call fails with a new lost-process error, Go
`*ProcessLostError` and Python `ProcessLostError`, that says how many output bytes it received
before the loss. It returns no partial result, because the exit status is unknown. Its message names
the process and contains neither `environment` nor `actor`. The error is retryable, because a fresh
sandbox can run the command again after a cold boot or a prune.

- Go: `ProcessLostError` holds the process ID and the bytes received, and unwraps to the mapped
  not-found error, so `errors.Is(err, ErrNotFound)` and `status.Code` still hold, as `StartError`
  unwraps to its mapped error (`clients/go/errors.go:83-118`). `Retryable` returns true for it
  through `errors.As`, before its `NotFound` message rule (`errors.go:127-147`).
- Python: `ProcessLostError(InfrastructureError, NotFoundError)` in
  `clients/python/src/ate_env_rl/errors.py`, with `default_retryable = True`. It subclasses
  `NotFoundError` as the Go type unwraps to `ErrNotFound`, so a handler that catches `NotFoundError`
  still catches it, as `CommandTimeoutError(CommandExecutionError, TimeoutError)` does for its two
  bases (`errors.py:302`). `Env.shell()` and `Process.wait()` raise it. `guest_infra_error` checks
  `InfrastructureError` before `NotFoundError` and returns it through that branch
  (`substrate_env_client.py:64-65`), so `SandboxHandle.exec` raises `ProcessLostError`. Today the
  same `NotFound` maps to `CommandStartError` (`substrate_env_client.py:70-74`), which means that
  the guest could not start the command and is not retryable (`errors.py:206-209`).
- Parity: `proto/testdata/client-parity/error_mapping.json` gains a row of kind `process_lost`, with
  code 5 and `retryable` true, for a process `NotFound` during an output follow. The existing
  `no such process` row stays: a process `NotFound` from any other call keeps its mapping.

**Exit status and duration**: the exit code and `timed_out` come from the exit message. `Run`'s
`Duration`, `ExecResult.duration_s` and the exec metrics keep their meaning: wall time from the
start to the exit message, which now includes any time spent in a suspend, a wake or a backoff. The
`exit_code == 137 && duration >= timeout` heuristic applies only to guests that predate
`Process.timed_out`, so its over-report after a resume is limited to them (`RS-I`). The span of the
call adds `ate_env.output_resumes`, the number of reopens after a failure, when it is above zero,
also when the call then fails. In Go that is the `exec` span of `Run`. In Python it is the `shell`
span, or the handle's `exec` span when `SandboxHandle.exec` or `exec_async` suppresses the `shell`
span through `in_handle_span`, also for the argv path of `exec_async`.

**Unchanged:** the raw `Process.Output` (Go) and `Process.output()` (Python) streams surface every
failure to their caller, who passes offsets in (`RS-F`). The streamed `Run` still does not kill the
process on a caller cancel. `exec_async` keeps its outer `timeout_s + 5` deadline: a suspend and
wake that push the command past it still return `timed_out=True`, and only the argv path kills the
process. That `kill()` waits through the same resume, so `exec_async` bounds it at 30 s: when the
bound expires, it logs a warning and still returns `timed_out=True` (changed with #204, approved in
its review). The resume makes `SandboxHandle.exec` survive a break, and the deadline still bounds
it.

### Guest: bounded reads

`ReadSpool` reads at most 1 MiB per call, and the guest sends each read as one message (`RS-G`). A
10 MiB backlog then arrives as about 10 messages under the 4 MiB receive limit of every hop, and the
guest never allocates more than 1 MiB per read, also for an uncapped PTY spool. `outputCursor.flush`
alternates one read of stdout and one of stderr until both reads of a round return less than 1 MiB,
so a busy stdout does not hold back stderr. Without the loop, a `follow=false` read or the final
flush after the exit would send only the first 1 MiB and drop the rest. The offset semantics do not
change, and older clients concatenate the chunks as they do now. This also fixes the single read of
`ShellRequest.Poll` and any first stream over 4 MiB. Raw-stream callers that decode each message on
its own (for example `stream_process_async` with `errors="replace"`, `substrate_env_client.py:315`)
can now see a multibyte character split across two messages, as they already could at any 4 KiB pipe
boundary.

A `follow=false` read stops at the sizes of the two spools at its first read. Otherwise a process
that writes 1 MiB or more per round, faster than the client reads, keeps the read open until it
exits. The bound protects the direct `follow=false` reads, Go `Process.Output` and Python
`Process.output()`. `ShellRequest.Poll` reads only after the process exited, so its read always
ends. When the process exits during the read, the guest reads the rest of the spools, which no
longer grow, and sends the `exit` message, as a read of an exited process does.

### StartProcess stays unretried

`Run` and `shell()` send one `StartProcess` and do not retry it. The resume starts only once a
process ID exists, and that ID makes every reopen idempotent. Retrying `StartProcess` with a client
`request_id` would need the guest's `start-request-id` capability, which only `ate-env-api` observes
today, and an older guest would run the command twice. Open question 2 asks whether to add it later.

### ate-env-api mid-stream resume (optional)

Gated behind `-stream-output-resume` (`ATE_ENV_STREAM_OUTPUT_RESUME`, off by default) so resuming
SDKs keep a single retry budget, per-reopen caller authentication and atespace authorization stay
intact by default, and `Process.Attach` still observes guest cuts (`AT-38`, `AT-9`, `AT-34`). When
enabled and the guest leg fails with a resumable failure of `RS-C` (live caller context) after
`ate-env-api` forwarded at least one message, `ate-env-api` waits a jittered backoff and reopens the
guest stream through `guestSession` with a wake. It sets each offset to the request's offset plus
the bytes it forwarded on that stream, saturating at `2^63 - 1`. It allows at most 3 consecutive
reopens that forward no non-empty output or `exit` (zero-byte frames do not reset the counter). It
never reopens after it forwarded an `exit` message, which would send a second `exit` on the same
stream. An EOF without an `exit` message is resumable only when `req.GetFollow()` is true, because a
`follow=false` stream ends that way by design. The caller sees one stream. This holds with and
without `-reactive-wake`. `ate-env-api` keeps two counters for the life of one call and no process
state, so it stays an unbuffered adapter. The pull request updates `WF-9`, `WF-11`, and the threat
model rows at `docs/security/threat-model.md`.

## Compatibility

- No proto field, RPC, or default changes (`-stream-output-resume` / `ATE_ENV_STREAM_OUTPUT_RESUME`
  is opt-in and off by default). Every guest on `main` supports offsets.
- The eager headers change no message. Older clients ignore them, and a new SDK against an older
  `ate-env-api` gets no window before the first message (see "Older servers").
- A new SDK works against an older `ate-env-api` and guest. The guest ships in task images, so the
  bounded reads reach an environment only once its image carries the new guest. Until then a reopen
  after more than 4 MiB of output still fails with `ResourceExhausted`, which is not resumable.
- Callers see fewer failures and lose fail-fast. A `Run` that used to fail at once on `Unavailable`
  now tries for up to about 11 s of backoff plus the wake waits. A wake timeout is resumable (see
  "Wake wait"), so a caller with no deadline can wait up to 11 wake budgets, 55 minutes by default,
  where today the call fails after one error. Such a caller bounds it with a deadline. Callers with
  their own retry around `Run` or `exec` (the fleet, `SubstrateEnvClientRuntime` callers, uni-agent)
  multiply it: up to 11 attempts for each outer attempt. Uni-agent can drop its own re-attach loop
  once it uses `shell()`.
- A follow attempt that stays open until its window end resets the budget, so a silent `Run`,
  `Process.Wait` or `Process.wait()` survives any number of breaks spaced more than one window
  apart. It runs until its process exits or the caller's deadline ends it. Against an older
  `ate-env-api` without eager headers a silent stream has no window, so its breaks count against the
  budget.
- New public error types: Go `ProcessLostError` and Python `ProcessLostError`. A lost process during
  `Run`, `Process.Wait`, `Env.shell()`, `Process.wait()` or `SandboxHandle.exec` raises them. In Go
  the error still matches `ErrNotFound`, and `Retryable` changes from false to true for it. In
  Python `Env.shell()` and `Process.wait()` raise `ProcessLostError` where they raised
  `NotFoundError`. It is a `NotFoundError` subclass, so existing handlers still catch it.
  `SandboxHandle.exec` raises it where it raised `CommandStartError`, and its `retryable` changes
  from false to true.
- `ShellRequest.Poll` stays. Its output read gains the resume.
  `TestRunPollOutputReadErrorMappedOnce` (`clients/go/run_test.go:365`) changes: its fake fails
  every read with `Unavailable`, so the read now exhausts the budget, and the test checks one `env:`
  prefix and `Retryable(err)` on the budget error. The `Poll` doc (`types.go:43-52`) drops "in one
  call".
- `TestErrorMappingParity` (`clients/go/parity_test.go:255`) and
  `TestUnmarkedGuestCallsKeepTheirMapping` (`clients/go/errors_test.go:307`) call `Process.Wait` on
  `failingGuest`, which fails every stream. For the resumable codes `Wait` now exhausts the budget,
  so pull request 2 runs them with the backoff shortened through `export_test.go`.

## Security

- No new surface by default. Each client-side reopen is an ordinary authenticated
  `StreamProcessOutput` for a process ID the caller already holds. When opt-in
  `-stream-output-resume` is enabled on `ate-env-api`, server-side mid-stream reopens stay inside
  the single already-authorized incoming RPC without re-running caller authentication or atespace
  authorization.
- A reopen wakes a suspended environment, as every guest call does. Without `-reactive-wake` each
  reopen costs one `ensureAwake` control-plane read. Under `-reactive-wake` one attempt can be two
  guest calls: `WF-11` replays it once before its first message, and `WF-12` evicts the cache so the
  next attempt takes the `ensureAwake` path. The budget and the jitter bound the load one call adds.
- A fleet that parks an environment while a `Run` follows it gets the environment woken again by the
  reopen (`RS-J`). A caller that suspends on purpose cancels its `Run` first.
- The client option leaves the threat model unchanged. The optional server pull request updates the
  `-reactive-wake` row: `StreamProcessOutput` also replays after the first message, with offsets
  advanced past the forwarded bytes, which cannot duplicate or skip output.

## Out of scope

- Retrying `StartProcess` and the stdin write.
- Resuming `WriteProcessInput` and PTY input.
- Resume inside the raw `Process.Output` / `output()` streams and the loops built on them:
  `stream_process_async`, the NeMo Gym provider's `_collect`
  (`integrations/nemo-gym/src/nemo_gym_substrate/provider.py:1269`), the MCP `exec` tool
  (`internal/mcp/tools.go:240-262`) and `examples/python-quickstart`.
- Raising the router's route timeout or the gRPC receive limits.
- Keeping a lost process's spool across a cold boot.
- Detecting a restore to an earlier snapshot. Substrate can restore an actor to an earlier memory
  snapshot (`RevertActor`, `docs/concepts/architecture.md:529` in Substrate `v1.0.0`), and a node
  lost after a `SUSPEND_MODE_LOCAL` suspend is one cause (`proto/ateenv/v1alpha/env.proto:191-197`).
  The process keeps its ID and runs again from the snapshot point, so its spool can become shorter
  than the client's offset. `ReadSpool` sends nothing until the spool grows past the offset
  (`guest/process/tracker.go:897-901`). The reopen then returns the bytes of the second execution
  after the offset and its `exit`, with no error, and the result joins two executions. Detection
  needs a guest value that changes on a restore, a restore or boot generation, which needs a proto
  field that this plan does not add. That field and its check are the follow-up.

## Decisions

Proposed, to be decided in the review:

- **RS-A:** Both SDKs resume on the client. The `ate-env-api` mid-stream resume is optional and
  later.
- **RS-B:** The offsets are the bytes received per stream. There is no dedupe step. A spool that
  becomes shorter after a restore to an earlier snapshot is a known limit (see "Out of scope").
- **RS-C:** The resumable failures are the ordered rules above: never a `StartError`, a closed
  client or the caller's cancel, environment `NotFound` as today, then `Unavailable`,
  `DeadlineExceeded`, `Internal`, `Aborted`, `Canceled`, `Unknown` and a follow stream without an
  exit.
- **RS-D:** 11 attempts without progress, 50 ms to 2 s backoff with ±20% jitter. A delivered message
  or an attempt that stays open until its window end resets the count and the wait. A wake timeout
  is resumable, so a caller without a deadline can wait up to 11 wake budgets.
- **RS-E:** Process `NotFound` fails the call with a retryable lost-process error (Go
  `ProcessLostError`, Python `ProcessLostError`) that still matches not-found in both SDKs, with no
  partial result.
- **RS-F:** The raw output streams do not resume.
- **RS-G:** The guest reads and sends at most 1 MiB per message. A `follow=false` read stops at the
  spool sizes of its first read.
- **RS-H:** A follow stream ends itself 4 minutes after the open, never before its response headers,
  and reopens outside the budget. `ate-env-api` sends the headers once the guest stream opens.
  Against an older server the window starts with the first message.
- **RS-I:** `Duration` keeps counting wall time across a resume.

Decided in the review (2026-12-07):

- **RS-J:** A reopen wakes an environment that someone suspended on purpose while a `Run` followed
  it, as every guest call does. A caller that suspends on purpose cancels its `Run` first. A
  `GetEnvironment` check before each reopen, which would fail the call on `SUSPENDED`, was rejected:
  it adds a control-plane read to every reopen, and it would fail the parks of CUJ 2 that the resume
  exists to survive. `RS-31` relies on this decision. It was open question 1.

## Testing

- Go: the `fakeProcesses` server in `clients/go/run_test.go` gains a script of streams: messages,
  then a status, a trailer or an EOF. Tests assert the offsets of every reopen and the exact output,
  with the poll bounds and the window shortened through `export_test.go`.
- Python: `clients/python/tests/fakes.py` gains the same script. Tests in `test_env_process.py` and
  `test_substrate_env_client.py`.
- Parity: one vector file `proto/testdata/client-parity/output_resume.json` drives both SDKs, as
  `error_mapping.json` does. It covers the exit-then-failure case and each rule of `RS-C`. Each
  vector lists `attempts` (`messages` of `stdout`, `stderr` or `exit_code`, then an `end`: a `code`
  with an optional start-failure `trailer`, `eof`, or `cancel` and `close`, where the test cancels
  the call or closes the client while the attempt is open; `repeat` plays an attempt again) and
  `want`: the `offsets` of each open, then `stdout`, `stderr` and `exit_code`, or an `error`. Its
  `kind` is `start_error`, `cancelled` (Go `context.Canceled`, Python `asyncio.CancelledError`, so
  its `code` is not checked), `client_closed` (the close's `CANCELLED` status error), `not_found`,
  `process_lost` (with `received` bytes), `invalid_argument` or `rpc` (no sentinel, as in
  `error_mapping.json`).
- Spans: pull request 2 adds a `spans.json` vector `exec/output_resumes` whose input breaks the
  stream once, with `ate_env.output_resumes` under `go_only`, so the Python parity test still passes
  on the base attributes. Pull request 3 moves the attribute to `expected_attributes` and drives the
  break through `SandboxHandle.exec_async`, as the `exec` vectors do.
- Guest: a 10 MiB spool replays in chunks of at most 1 MiB that concatenate to the spool.
- ate-env-api (optional pull request): the fake router breaks the guest leg after N messages.
- Kind e2e: first a running process survives a suspend and resume. Then a command prints, sleeps 60
  s and prints again while a second client suspends the environment, and the test waits for
  `SUSPENDED` before the second print. Both SDKs return the output once and exit 0. A phase of
  `hack/ci/e2e.py` after the suites runs them. With `RS32_ROUTE_TIMEOUT=1` the phase then lowers the
  router's `--route-timeout` to 30 s, as the manual run below did, runs the route-timeout tests and
  restores the router. That part adds two router rollouts and about four minutes of commands, so it
  is opt-in for a local run, and the CI job sets the variable.
- Route-timeout status: recorded on 2026-12-12 on a Kind cluster (`hack/ci/e2e.py` with
  `KEEP_CLUSTER=1`, env-rl `7260f11`, Substrate `v1.0.0`), with the router's `--route-timeout`
  lowered to 30 s (`kubectl -n ate-system patch deploy atenet-router` adding the flag to its args).
  Two `Process.Output` follow streams of the Go client through `ate-env-api` ran `sleep 75`. The
  stream of `echo a; sleep 75; echo b`, which had delivered `a`, failed at 30.0 s with `Internal`
  `stream terminated by RST_STREAM with error code: INTERNAL_ERROR`. The silent stream failed at
  30.0 s with `Unavailable` `upstream request timeout`. The router's Envoy access log shows both as
  `200 UT` (upstream timeout) after 30 s, and `ate-env-api` logged nothing for the guest leg. Both
  codes are resumable under `RS-C`, and the parity vectors carry both messages. The Kind e2e of pull
  request 4 (2026-12-15, `RS32_ROUTE_TIMEOUT=1`) saw the same codes inside `Run`: a command that
  printed every second for 90 s was cut three times with `Internal` after 30 s and 29 or 30 messages
  each, and `sleep 75; echo done` twice with `Unavailable` `upstream request timeout` after 30 s and
  no message. Both returned the whole output.
- Suspend and resume: recorded by the Kind e2e of pull request 4 on 2026-12-15 (env-rl `3f52af7`
  plus the pull request, Substrate `v1.0.0`). A suspend cuts an open follow stream at once: the
  stream failed with `Internal` `stream terminated by RST_STREAM with error code: INTERNAL_ERROR` as
  the suspend began, and `Suspend` returned 0.4 s later. It does not drain the stream. The guest's
  process timeout does not count the time suspended: a `sleep 600` with a 60 s timeout, started
  before a suspend of about 31 s, was killed 91 s after its start. An earlier run with a 90 s
  timeout saw 121 s. A process keeps its pid across the suspend, and a counter that prints every
  second prints no line while the environment is suspended. `Run` of `echo a; sleep 60; echo b`
  across a suspend returned after 65 s. `TestE2EProcessSurvivesSuspend` asserts the timeout and the
  counter.

## Pull requests

One change per pull request:

1. Guest: bounded reads (`RS-1`, `RS-2`, `RS-46`). Independent, and should land first so task images
   carry it.
2. Go SDK: the resume helper in `Run`, the `Poll` output read and `Process.Wait`, the
   `ProcessLostError` type and its `Retryable` rule, the span attribute, the parity vector file and
   its Go test, and the `go_only` span vector (`RS-3` to `RS-17`, `RS-28`, `RS-39`, the Go halves of
   `RS-29` and `RS-38`, the Go half of `RS-42`). Independent of 1. The manual run of "Testing"
   recorded the gRPC status of a route-timeout cut before it.
3. Python SDK: the resume helper in `shell()`, `Process.wait()` and the argv path of `exec_async`,
   the `ProcessLostError` class and its `guest_infra_error` mapping, the `process_lost` row of
   `error_mapping.json` with the kind in both parity tests, the span attribute, the Python parity
   test and the shared span vector (`RS-18` to `RS-27`, `RS-40`, `RS-41`, `RS-45`, the Python halves
   of `RS-29` and `RS-38`, the shared half of `RS-42`). After 2, which adds the vector files and the
   Go type.
4. Kind e2e across a suspend, Go and Python, and the route-timeout resume test (`RS-30` to `RS-32`).
   After 2 and 3.
5. Optional: `ate-env-api` mid-stream resume, the `WF-11` row and the threat model row (`RS-33` to
   `RS-36`, `RS-43`, `RS-44`). Gated on the review of 4, with no code dependency on it.
6. `ate-env-api`: eager response headers on `StreamProcessOutput` (`RS-37`). Independent of the
   others. The SDK pull requests stay safe without it, and the window covers a silent start only
   once it is deployed.

Each code pull request updates the docs it touches: `clients/go/README.md`, the Python docs and
`docs/architecture.md`.

## Open questions

1. Decided: see `RS-J` under "Decisions".
2. Should the SDKs set `request_id` on `StartProcess` and retry it on `Unavailable`? It needs a way
   for the SDK to know the guest's `start-request-id` capability.
3. Decided: implemented as opt-in behind `-stream-output-resume` (`ATE_ENV_STREAM_OUTPUT_RESUME`,
   off by default), so raw `Process.Output` callers and older SDKs can enable server-side mid-stream
   resume without multiplying retry budgets for resuming SDKs or changing per-reopen caller
   authorization by default.
4. Is a fixed 4-minute window right, or should it follow a client option for operators that lower
   `--route-timeout`? The plan adds no option until someone needs it. Until `RS-37` is deployed, a
   silent attempt under a 30 s route timeout ends with `Unavailable` before its headers and counts
   against the budget, so a command silent for more than about 11 route timeouts fails (see "Older
   servers").
5. Answered by pull request 4 (see "Testing", suspend and resume): a suspend cuts an open stream at
   once with `Internal`, and the guest's process timeout (`time.AfterFunc`, `tracker.go:487-491`)
   does not count the time an environment spent suspended.
