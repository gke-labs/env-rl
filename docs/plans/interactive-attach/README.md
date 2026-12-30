# Plan: interactive attach over ate-env

Status: proposal, 2026-12-15, checked against `main` at `c15fd49b`, Substrate `v1.1.0` and Harbor
`0.25.0` (the version in `uv.lock`). The criteria are rows `AT-1` to `AT-42` of
[acceptance-criteria.md](./acceptance-criteria.md): `AT-1` to `AT-14`, `AT-35` and `AT-38` to
`AT-40` are met by #351, `AT-15` to `AT-28`, `AT-36`, `AT-37` and `AT-41` are met by #354, `AT-29`
to `AT-32` and `AT-42` are met by #357, `AT-33` and `AT-34` are met by #358, and the other rows are
open. Decisions `AT-A` to `AT-L` are proposals until the review. Issue: the "Interactive shell /
attach (PTY)" item of the production-readiness issue #44.

## Goal

An engineer opens a live terminal inside an environment, with a prompt, job control, a full-screen
editor and window resizes, from the `ate-env` CLI and from Harbor's
`harbor tasks start --interactive`. The guest already serves every RPC this needs. The work is in
the clients.

- CUJ 1: As an engineer debugging a failed trial, I should run `ate-env <id> attach` and get a shell
  in the environment, so that I can look around with `less`, `vim` and `top` instead of replaying
  one-shot `shell` commands.
- CUJ 2: As a Harbor user, I should run `harbor tasks start --interactive` with the ate-env provider
  and land in a shell in the task's working directory, as with the Docker provider, with the tool
  paths first on `PATH`, as the provider's `exec()` runs commands.
- CUJ 3: As an engineer whose session crosses a suspend, a route timeout or a dropped connection, I
  should keep my session and see each output byte once, or get a clear message when the shell is
  gone.

## Background

### Guest and API on `main`

- **PTY start.** `StartProcessRequest.tty` allocates a PTY as the controlling terminal, with
  optional initial `rows` and `cols` (`proto/ateenv/v1alpha/guest.proto:179-204`). The guest opens
  `/dev/ptmx`, starts the child with `Setsid` and `Setctty` (`guest/process/pty_linux.go:36-70`,
  `pty_linux.go:111-117`, `guest/process/tracker.go:482-498`), and copies the master into the stdout
  spool with no size cap (`tracker.go:562-569`). PTY output therefore arrives on `stdout` only.
- **Window size.** `ResizeProcess` sets `TIOCSWINSZ` (`tracker.go:950`, `pty_linux.go:72-85`), which
  delivers `SIGWINCH` to the foreground process group. The guest refuses `rows` or `cols` above
  65535 with `InvalidArgument`, on start and on resize (`guest/process/service.go:114`,
  `service.go:359-379`). A process started without a PTY answers `FailedPrecondition`
  (`service.go:405-406`).
- **Input.** `WriteProcessInput` is a client stream. The guest writes each message's `data` to the
  PTY master and closes input only on a message with `close` (`service.go:297-336`). A stream that
  ends without `close` leaves stdin open, so a client can open many input streams over a process's
  life (`guest.proto:64-67`). On a PTY, `close` writes EOT (Ctrl-D) and keeps the master open
  (`tracker.go:901-926`). The response carries `bytes_written` for the stream only
  (`guest.proto:265-268`).
- **Output.** `StreamProcessOutput` reads the spool from byte offsets and never sends a byte before
  them (`guest.proto:223-236`, `service.go:153-223`). The guest keeps an exited process's spool for
  one hour and retains at most 100 exited processes (`tracker.go:48-52`).
- **Limits.** The guest kills a process after one hour unless the start request sets `timeout`
  (`tracker.go:46-47`, `tracker.go:573-579`), and the timer does not count suspended time (open
  question 5 of [resumable-exec](../resumable-exec/README.md#open-questions)). At most 10 processes
  run at once, and an 11th `StartProcess` answers `ResourceExhausted` (`tracker.go:43`,
  `service.go:407-408`).
- **ate-env-api.** It proxies `StartProcess`, `SignalProcess`, `ResizeProcess`
  (`internal/apiservice/server.go:913`), `StreamProcessOutput` (`server.go:942`) and
  `WriteProcessInput` (`server.go:1009`). `WriteProcessInput` reads the first message before it
  wakes the guest, and wakes it on every stream (`server.go:1022-1027`). Each method has an
  `authzRules` entry with `guestRule` (`internal/apiservice/authz.go:550-555`), and `GetServerInfo`
  lists the `pty` feature (`internal/apiservice/serverinfo.go:35-36`). Under `-reactive-wake`,
  `ResizeProcess` is replayed on a fast-path `Unavailable` as an idempotent call, and
  `WriteProcessInput` is never replayed (`internal/apiservice/server.go:1032-1055`).
- **Router.** Substrate's router cuts any request after its route timeout, five minutes by default
  (resumable-exec, "Substrate `v1.0.0`"). That bound applies to the input stream as much as to the
  output stream. A suspend cuts open streams at once with `Internal`.
- **Response headers.** `ate-env-api` sends no response headers before the first message: the eager
  headers of `RS-37` are still open (resumable-exec, "Eager headers"). A follow stream that delivers
  nothing therefore has no window on `main`, and the route timeout cuts it.

### Clients on `main`

- **Go SDK.** `StartProcessRequest.Tty` passes through `Env.StartProcess`, and `Process.Resize`
  calls `ResizeProcess` (`clients/go/process.go:99-106`). `Process.Stdin` opens one
  `WriteProcessInput` stream as an `io.WriteCloser` (`process.go:167-174`). `Process.Output` is the
  raw stream and does not resume (`process.go:117-140`). The resume loop of #203 is private:
  `followOutput` and `outputAttempt` reopen from offsets, end each stream after a 4-minute window
  once its headers have arrived, and classify failures (`clients/go/follow.go:38-42`,
  `follow.go:69-126`, `follow.go:151-161`, `follow.go:186-213`). Only `Run`, `Poll` and
  `Process.Wait` call it, and it writes into two `bytes.Buffer`s (`follow.go:50-59`). A lost process
  is a `ProcessLostError` (`clients/go/errors.go:132`). `TestProcessTTYAndResize` drives a real
  guest PTY through the unit fixture (`clients/go/client_test.go:835`).
- **CLI.** `ate-env <id> shell <cmdline>` joins its arguments into one command line, runs it with
  `Run`, prints the buffered output and exits with the command's code
  (`cmd/ate-env/main.go:201-237`). It has no PTY, no live output and no input after start (`-i`
  reads all of stdin first). Commands on an environment are subcommands of a per-id command
  (`main.go:151-176`, `main.go:627-633`), which carries the `--api`, `--atespace`, token and TLS
  flags. Token resolution fails when both `SUBSTRATE_ENV_AUTH_TOKEN` and
  `SUBSTRATE_ENV_AUTH_TOKEN_FILE` are set and no flag is (`main.go:99-118`).
- **Python SDK.** `Env.start_process` has no `tty` argument and `Process` has no `resize()`
  (`clients/python/src/ate_env_rl/env.py:277-295`). The parity matrix records PTY as "ahead: Python
  follow-up" (`docs/plans/go-client-parity/parity-matrix.md:55`).
- **Harbor provider.** `attach()` raises `RuntimeError` naming the `shell` command
  (`integrations/harbor/src/ate_env_harbor/environment.py:938-943`, criterion `HB-5`). The token
  comes from `--ek api_token` or `SUBSTRATE_ENV_AUTH_TOKEN` (`environment.py:286`).

### Harbor `0.25.0`

`BaseEnvironment.attach()` documents "Attaches to the environment using os.execvp" and raises
`NotImplementedError` (`harbor/environments/base.py:1614-1616`). The only caller is
`harbor tasks start --interactive`, which catches `NotImplementedError` only, then always runs
`environment.stop(delete=True)` in a `finally` (`harbor/cli/tasks.py:478-510`). Providers exec a
CLI: Docker runs `docker compose exec -it main bash` and chains `compose down` in the same
`bash -c`, because `execvp` skips the `finally` (`harbor/environments/docker/docker.py:1476-1518`).
Modal runs `modal shell`, and raises `RuntimeError` before start (`modal.py:849-856`). Today the
ate-env `RuntimeError` escapes that `except` and prints a traceback.

## Design

### Overview

```
 local terminal (raw)          ate-env CLI                      ate-env-api      guest PTY
 keystrokes ─────────────▶ stdin pump ── WriteProcessInput ──────────▶ ────────▶ master
 screen ◀─────────────────  output pump ◀─ StreamProcessOutput (offsets) ◀─────── spool
 SIGWINCH ───────────────▶ resize ────── ResizeProcess ──────────────▶ ────────▶ TIOCSWINSZ
```

The Go SDK gets one helper, `Process.Attach`, that owns the three pumps and the reconnects. The CLI
owns the terminal: raw mode, signals and the exit code. Harbor's provider runs the CLI.

### Go SDK: `Process.Attach` (`AT-1` to `AT-14`, `AT-35`, `AT-38` to `AT-40`)

```go
// TerminalSize is a window size in character cells.
type TerminalSize struct{ Rows, Cols uint32 }

// AttachOptions are the streams of an interactive session.
type AttachOptions struct {
	Stdin  io.Reader           // copied to the process's input; nil sends nothing
	Stdout io.Writer           // receives the process's output as it arrives
	Stderr io.Writer           // receives stderr of a process without a TTY; nil discards it
	Resize <-chan TerminalSize // each value resizes the PTY; nil never resizes
}

// Attach copies opts.Stdin to the process, writes its output to opts.Stdout and
// forwards sizes from opts.Resize until the process exits, and returns the exit.
// If writing to opts.Stdout, or to a non-nil opts.Stderr, returns an error,
// Attach stops and returns that error.
// Two concurrent Attach calls on the same Process (or process ID) are undefined
// behavior; callers must serialize Attach per process.
func (p *Process) Attach(ctx context.Context, opts AttachOptions) (*ateenvv1alpha.Process, error)
```

- **Output.** Attach follows the output with the #203 loop from offset 0: the same window, failure
  classification (`RS-C`) and budget (`RS-D`). A refactor PR first turns `followedOutput`'s two
  buffers into writers, so `Run` keeps its buffers and Attach passes `opts.Stdout` and
  `opts.Stderr`, and adds a hook that the loop calls after a stream reopened following a failure
  delivers its response headers or its first message (`AT-5`, `AT-9`). If writing to `opts.Stdout`,
  or to a non-nil `opts.Stderr`, returns an error, Attach stops and returns it without resuming
  (`AT-39`). A lost process returns `ProcessLostError`, as in `Run` (`AT-10`), and a `NotFound`
  naming the environment returns the environment error at once (`AT-11`).
- **Without a TTY.** A PTY puts all output on `stdout`, so `Stderr` only matters for a process
  started without `tty`. Attach then writes `stdout` bytes to `opts.Stdout` and `stderr` bytes to
  `opts.Stderr`, and resumes each stream from its own offset. A nil `Stderr` discards `stderr` and
  still advances its offset (`AT-40`, decision `AT-K`). `ResizeProcess` answers `FailedPrecondition`
  for such a process, which `AT-4` already ignores. Since #235 the guest drops output that a
  descendant of a process without a PTY writes more than 250 ms after the process exits, so `AT-40`
  promises each delivered byte once and in order, without a promise of all output.
- **Silent sessions.** A shell at an idle prompt prints nothing. With `RS-37` deployed, its stream
  gets headers at once, ends at each window and reopens without counting a failure (`AT-6`). Without
  `RS-37`, the route timeout cuts each silent stream before any header, which counts against the
  budget, so a session silent for about 11 route timeouts (55 minutes by default) ends with the
  budget error. Attach therefore depends on `RS-37` (decision `AT-J`).
- **Input.** One goroutine reads `opts.Stdin`. Before it sends a read, if no input stream is open,
  or if the window has passed since the open stream opened, it closes that stream with
  `CloseAndRecv` (ignoring its error) and opens a new one. It opens streams lazily: `ate-env-api`
  wakes the guest only after the first message (`server.go:1022-1027`), so an idle session holds no
  input stream through the router. A send that fails drops that stream; its bytes are not sent again
  (`AT-7`, `AT-35`, `AT-8`, decision `AT-C`). When the output stream fails with a resumable failure,
  Attach drops any open input stream so the next read opens a new stream instead of sending on the
  broken pre-failure stream (`AT-38`). This matches `-reactive-wake`, which never replays
  `WriteProcessInput`. A blocked send on the input stream does not delay the output pump or the
  return of `Attach`. At `io.EOF` from `opts.Stdin` it sends `close` (`AT-14`). Each new stream runs
  `ensureAwake`, so a keystroke during a suspend wakes the environment.
- **Resize.** Each value from `opts.Resize` calls `ResizeProcess`, clamped to 65535 so a huge
  terminal cannot fail the call (`AT-2`, `AT-3`). Attach sets the hook so that after a stream
  reopened following a failure delivers its response headers or its first message, it cancels any
  in-flight `ResizeProcess` and sends the latest size again, since a resize can stall or be lost in
  the outage (`AT-9`). A replay of `ResizeProcess` is harmless, so the resend is too. A
  `FailedPrecondition` is ignored: the exit message ends the session (`AT-4`).
- **End.** Attach returns when the exit message arrives, with the exit `Process`, or when writing to
  `opts.Stdout` or a non-nil `opts.Stderr` returns an error. Input and resize errors alone never end
  it. Cancelling `ctx` stops all three pumps (`AT-12`). Writes to `opts.Stdout` and `opts.Stderr`
  are synchronous, so a blocked `Write` delays return until the caller unblocks the writer. If that
  `Write` returns an error, Attach returns the write error (`AT-39`). A `Read` on `opts.Stdin` that
  blocks can outlive Attach, as with `io.Copy` on a terminal. The doc comment says so. Attach opens
  one span like `Run`, with `ate_env.output_resumes`.

### CLI: `ate-env <id> attach [flags] [-- command...]` (`AT-15` to `AT-28`, `AT-36`, `AT-37`, `AT-41`)

- **Command.** Without `--`, it runs
  `/bin/sh -c 'if command -v bash >/dev/null 2>&1; then exec bash; else exec sh; fi'` (decision
  `AT-E`). After `--`, it runs that argv as is, with no shell joining (`AT-15`, `AT-16`). `TERM`
  comes from the local environment, `xterm-256color` when unset. The start size is read from stdin's
  descriptor, so it works even when stdout is not a terminal.
- **Flags.** `--timeout` sets `StartProcessRequest.timeout`. 0 (the default) leaves the guest's one
  hour (`AT-17`, decision `AT-H`). `--cwd` sets `StartProcessRequest.cwd`, the field the Harbor
  provider's `exec()` sets. Empty (the default) leaves the guest workspace (`AT-41`). The per-id
  command already supplies `--api`, `--atespace`, `--auth-token-file` and the TLS flags, so attach
  uses the same credentials and TLS rules as `shell`.
- **Checks before start.** stdin must be a terminal, or the command fails and names `shell -i` for
  scripts (`AT-18`). Stdin's descriptor also supplies the terminal size when stdout is not a
  terminal. `GetServerInfo` must list `pty`, or the command fails and names the server version, and
  against a server that predates `GetServerInfo` (`Unimplemented`, `clients/go/client.go:816`) it
  fails and names `GetServerInfo` and `pty` (`AT-19`). When `StartProcess` fails
  (`ResourceExhausted` with 10 busy slots, a missing environment), the command prints the error and
  exits 1 before raw mode (`AT-20`).
- **Terminal.** It puts stdin in raw mode with `golang.org/x/term` (already in `go.mod` as an
  indirect dependency) and restores the saved state on each way out (`AT-21`, `AT-22`, `AT-37`).
  Ctrl-C, Ctrl-Z and Ctrl-D reach the remote shell as bytes. On `SIGWINCH` it reads the new size
  from stdin's descriptor and sends it on `AttachOptions.Resize` (`AT-23`).
- **Signals.** `main` calls `signal.Notify` for `SIGWINCH`, `SIGINT`, `SIGTERM` and `SIGHUP` and
  passes the channel to `newRootCommand`, which hands it to the attach command. Tests pass their own
  channel. This follows the constructor rule of AGENTS.md and lets a test raise `SIGWINCH` or
  `SIGHUP` without signalling the test binary.
- **Exit.** The CLI exits with the process's exit code (`AT-24`). The command returns the code as an
  error value that `main` turns into `os.Exit`, so a test can read it. `shell` keeps its own
  `os.Exit` (`main.go:229-231`). When `Process.timed_out` is set, stderr says that the guest timeout
  ended the shell and names `--timeout` (`AT-25`). On `SIGINT`, `SIGTERM` or `SIGHUP` it sends
  `SIGHUP` to the remote process, waiting at most 5 seconds for the call, restores the terminal and
  exits with 128 plus the signal number, as closing an SSH session hangs up its shell (`AT-26`,
  `AT-36`, `AT-37`, decision `AT-I`). When Attach fails (a lost process, a lost environment, a spent
  budget), it restores the terminal, prints the process ID and the error on stderr, and exits 1. For
  a spent budget, the message says that the process can still run until its timeout (`AT-27`).
- **Help.** The root help lists `ate-env <id> attach` next to `shell` (`AT-28`).

### Harbor: `attach()` runs the CLI (`AT-29` to `AT-32`, `AT-42`)

`attach()` looks up `ate-env` on `PATH`. It runs `ate-env <id> attach --api <url> --atespace <ns>`
as a child process with the parent's stdin, stdout and stderr, waits for it and returns whatever its
exit code (`AT-29`, decision `AT-F`). It starts the shell where `exec()` runs a command with no
`cwd`: it passes `--cwd` with the task's `workdir`, else the Dockerfile's `WORKDIR`, else the
`workdir` kwarg (`environment.py:1161-1164`). With `tool_paths`, it passes `--`, `/bin/sh`, `-c` and
one script: `_tooled()` applied to the inner script of the CLI's default command
(`if command -v bash ...; fi` of `AT-15`, not the `/bin/sh -c` around it). `_tooled()` prepends
`PATH=<tool paths joined by :, quoted with shlex.quote>${PATH:+:$PATH}; export PATH;`, so the tool
paths come first on `PATH` as in `exec()` (`environment.py:375-381`, `_path_prefix()` at
`:1471-1473`). Without `tool_paths`, it passes no command and the CLI's default applies (`AT-42`,
decision `AT-L`). When the provider has a token, the child's environment sets
`SUBSTRATE_ENV_AUTH_TOKEN` to it and drops `SUBSTRATE_ENV_AUTH_TOKEN_FILE`, so the CLI's token rule
cannot refuse both. Without a token, the environment passes through unchanged. No argument carries
the token, and the TLS variables pass through (`AT-30`). While the child runs, Harbor ignores
`SIGINT` and `SIGHUP`, which a closed window sends to the whole session, and restores the previous
handlers after (`AT-31`). Harbor's `finally` then runs `stop(delete=True)` as for every provider.
Without `ate-env` on `PATH`, `attach()` raises `NotImplementedError` with the release download
location, which Harbor prints without a traceback. Before start, it raises `RuntimeError`, as Modal
does (`AT-32`). The PR rewrites the `attach` clause of `HB-5` and the "Host mounts, SSH stream mode"
row of the Harbor plan (`docs/plans/harbor/README.md:61`).

### Suspend, route timeout and reconnect

With `RS-37` deployed:

| Event during a session                      | Behavior                                                                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Output window end (4 minutes)               | The output stream reopens from its offset at once, silent or not. No byte is lost or repeated (`AT-5`, `AT-6`).                                                                                                                                                                                                                                                                                                      |
| Input window end (4 minutes)                | The next read closes the old input stream and opens a new one. No byte is lost or repeated when the close succeeds (`AT-7`, `AT-35`).                                                                                                                                                                                                                                                                                |
| Idle input stream cut by the route timeout  | Once the window has passed, the next read opens a new stream and reaches the process. If the cut happens inside the window without a resumable output failure (for example, a shorter `--route-timeout`), reads sent before the window passes can be lost until a failed send drops the stream, with no replay (`AT-8`).                                                                                             |
| Suspend (explicit, another replica, idle)   | Both streams break with `Internal`. The output failure drops any open input stream (`AT-38`), and the output reopen wakes the environment at once in `ensureAwake` (`RS-J`) and resumes from its offset, so a suspend by a different caller does not hold while a session is attached. The next read opens a new input stream, the shell survives a suspend with memory, and the session goes on (`AT-34`, `AT-38`). |
| Cold boot or pruned exited process          | The guest answers `NotFound` for the process. Attach returns `ProcessLostError`, and the CLI says that the shell is gone (`AT-10`, `AT-27`).                                                                                                                                                                                                                                                                         |
| Dropped connection or `ate-env-api` rollout | The output stream reopens within the `RS-D` budget. Input typed while the input stream was failing may be lost. Attach never sends it twice (`AT-8`).                                                                                                                                                                                                                                                                |
| 11 failed reopens in a row                  | Attach fails with the budget error. The CLI prints the process ID (`AT-13`, `AT-27`).                                                                                                                                                                                                                                                                                                                                |
| Guest timeout (one hour by default)         | The guest kills the shell. The CLI exits 137 and says why (`AT-24`, `AT-25`).                                                                                                                                                                                                                                                                                                                                        |

## Compatibility

No proto, server or guest change. Attach needs `RS-37` on the server for sessions that stay silent
longer than about 55 minutes. Against an older server it works, with that limit and the budget
message of `AT-27`. Every `ate-env-api` on `main` lists `pty`, and the CLI refuses a server that
does not (`AT-19`). Older CLIs have no `attach` subcommand. The Harbor provider then gets cobra's
unknown-command error from the child, and the provider README names the first release with `attach`.
`Process.Attach`, `AttachOptions` and `TerminalSize` are new exports of the Go SDK. The
`followOutput` refactor is internal, and the `Run` and resume tests guard it.

## Security

Interactive access is the same privilege as `shell`: the same guest RPCs (`StartProcess`,
`StreamProcessOutput`, `WriteProcessInput`, `ResizeProcess`, `SignalProcess`), the same `guestRule`
authorization and the same token or principal. No new listener, RPC, field or permission. The CLI PR
adds an "Interactive attach" section to `docs/security/threat-model.md` with:

- **Code in an environment writes terminal control sequences to the engineer's terminal.** Attach
  writes guest output to the local terminal unchanged, as `docker exec -it` and `kubectl exec -it`
  do, so a sequence the emulator honors (window title, clipboard OSC 52) reaches it. Mitigation:
  none in ate-env. Gap: depends on the emulator (decision `AT-G`).
- **PTY spool growth.** A session's output goes to the guest's uncapped PTY spool
  (`tracker.go:562-569`), so `yes` can fill the guest disk. The spool stays one hour after exit,
  readable through `StreamProcessOutput` by any caller allowed on the atespace, including what the
  terminal echoed.
- **A client that vanishes without a hang-up** (`kill -9`, a laptop that sleeps) leaves its shell
  holding one of the 10 process slots until the guest timeout.
- **A suspend by a different caller does not hold while a session is attached.** The output reopen
  wakes the environment at once (`RS-J`), until the attached client exits or cancels.
- **Clear text.** With a plaintext `--api`, keystrokes travel in clear text like the token (the
  "Token theft on the network" row, `threat-model.md:79`). The TLS default of #200 covers the
  manifest path.

The Harbor PR adds to the "Harbor integration" section that `attach()` passes the token to the CLI
in the child's environment.

## Out of scope

- Re-attaching to a running PTY process by ID, and a detach key (open question 1).
- A Python `Env.attach`, and `tty=` and `resize()` in the Python SDK (decision `AT-D`).
- Filtering terminal control sequences from guest output (decision `AT-G`).
- A cap on the PTY spool, and server-side mid-stream resume (resumable-exec, optional PR 5).
- Interactive attach through MCP or the port proxy.
- Running the Harbor shell as `default_user`. `exec()` switches to the task's agent user
  (`environment.py:1167-1169`), and `attach()` runs as the guest user. A user switch for PTY
  sessions is a follow-up.

## Decisions

Proposed, to be decided in the review:

- `AT-A`: the SDK owns the session loop and the CLI owns the terminal. Alternative: all in
  `cmd/ate-env`. Rejected because the resume loop of #203 is private to `clients/go`, and a copy in
  the CLI would drift from `RS-C` and `RS-D`.
- `AT-B`: the command is `ate-env <id> attach`, like `read`, `write` and `shell`. Alternative: a
  top-level `ate-env attach <id>`, the form #44 names. Rejected because it breaks the per-id routing
  (`main.go:627-633`) and turns `attach` into a reserved word that `create` would refuse as an id.
- `AT-C`: input is sent at most once. After a failed input stream, the bytes sent on it are not sent
  again. Alternative: resend the bytes not acknowledged by `bytes_written`. Rejected because the
  guest may have written them before the failure, and a repeated Enter or command is worse than a
  lost keystroke the engineer sees on screen. The output resume keeps its exactly-once rule.
- `AT-D`: no Python attach in this plan. Harbor runs the Go CLI, and the parity matrix keeps PTY as
  "ahead: Python follow-up".
- `AT-E`: the default command prefers `bash` and falls back to `sh`, without a login shell.
  Alternatives: `$SHELL` from the image's passwd entry (needs a lookup in the guest), or always
  `sh`.
- `AT-F`: Harbor runs the CLI as a child and waits. Alternative: `os.execvp`, as Harbor's docstring
  says and Docker does. Rejected because exec replaces the Harbor process, so `stop(delete=True)`
  never runs and the environment leaks until its time-to-live. Docker works around this with a
  chained `compose down`.
- `AT-G`: guest output reaches the terminal unchanged, as with `docker exec -it`. A filter would
  break full-screen programs.
- `AT-H`: a session keeps the guest's timeout unless `--timeout` sets one (open question 2).
- `AT-I`: the CLI hangs up the remote shell (`SIGHUP`) on `SIGINT`, `SIGTERM` or `SIGHUP`, so a
  closed window does not leave a shell holding a process slot until its timeout.
- `AT-J`: the SDK PR depends on the `RS-37` eager headers PR of resumable-exec. Alternative: count a
  silent route-timeout cut as progress. Rejected because the client cannot tell it from a wake that
  fails, which is the loop that `RS-H` prevents.
- `AT-K`: `AttachOptions.Stderr` carries `stderr` of a process without a TTY, and nil discards it.
  Alternative: refuse a process without a TTY. Rejected because the `Process` resource has no TTY
  state (`guest.proto:153-176`), so the check needs a new proto field or state kept in the handle,
  which `Env.Process(id)` cannot have. Alternative: leave it undefined. Rejected because a caller
  would lose `stderr` with no sign.
- `AT-L`: Harbor's shell starts in the task's working directory with its tool paths, through a new
  `--cwd` flag and the `--` form. Alternative: record the difference and drop the Docker comparison
  from CUJ 2. Rejected because an engineer would land in a directory and a `PATH` that the agent and
  the verifier never saw. The cost is one flag that maps to an existing request field, and a copy of
  the CLI's default command in the provider, which a test pins to the CLI's string.

## Testing

- **Go SDK unit tests** (`clients/go`): `AT-1` to `AT-4` and `AT-14` run against the unit fixture
  with a real guest PTY on Linux, as `TestProcessTTYAndResize` does. `AT-40` runs against the unit
  fixture with a process started without `tty`, and its reopen part against `fakeProcesses`. `AT-5`
  to `AT-13`, `AT-35`, `AT-38` and `AT-39` run against the `fakeProcesses` server of `run_test.go`,
  extended to send headers at once, to cut output and input streams after N bytes, and to record
  each input stream's bytes. They use the existing `outputWindow` override
  (`clients/go/export_test.go:45`).
- **CLI unit tests** (`cmd/ate-env`): `AT-18` and `AT-28` run without a terminal against a recording
  fake `ProcessService` and `EnvironmentService` on a local gRPC server, as `TestServerInfoCommand`
  does (`cmd/ate-env/main_test.go:406-436`). `AT-15` to `AT-17`, `AT-19` to `AT-27`, `AT-36`,
  `AT-37` and `AT-41` are Linux-only against the same local gRPC fakes: they give the command a PTY
  pair opened through `/dev/ptmx` with `golang.org/x/sys/unix` (already in `go.mod`) so stdin passes
  the terminal check, supplies the terminal size, and has termios state to compare before and after,
  and send `SIGWINCH`, `SIGINT`, `SIGTERM` and `SIGHUP` on the command's signal channel.
- **Harbor unit tests** (`integrations/harbor/tests`): `AT-29` to `AT-32` and `AT-42` patch the
  child-process call, `shutil.which` and `signal.signal`, and check argv, the child environment, the
  handlers and the exceptions.
- **Kind e2e** (`hack/ci/e2e.py`): `AT-33` and `AT-34` run `bin/ate-env <id> attach` under a Python
  `pty.fork()`, so the CLI owns the PTY as its controlling terminal and a size change raises a real
  `SIGWINCH`. `AT-33` checks `stty size`, a resize, `exit 7` and the restored terminal state.
  `AT-34` types a command before the suspend that sets an unexported shell variable, so an input
  stream is open, suspends the environment mid-session, and prints the variable after the resume, so
  a reconnect to a new shell fails.

## Pull requests

1. This plan and the criteria (`AT-1` to `AT-42`, all open). Docs only.
2. `clients/go`: `followOutput` writes into writers and calls a hook after a stream reopened
   following a failure delivers its response headers or its first message. A refactor with no
   behavior change, guarded by the `Run`, `Poll` and resume tests. Criteria: none. Depends on 1.
3. `clients/go`: `Process.Attach`, `AttachOptions` and `TerminalSize` (`AT-1` to `AT-14`, `AT-35`,
   `AT-38` to `AT-40`). Updates `clients/go/README.md` and the parity matrix (an "Attach" row,
   "ahead: Python follow-up"). Depends on 2 and on the `RS-37` eager headers PR.
4. `cmd/ate-env`: `ate-env <id> attach` (`AT-15` to `AT-28`, `AT-36`, `AT-37`, `AT-41`),
   `golang.org/x/term` and `golang.org/x/sys` as direct dependencies, and the "Interactive attach"
   section of the threat model. Depends on 3.
5. `hack/ci`: the Kind e2e of `AT-33` and `AT-34`. Depends on 4.
6. `integrations/harbor`: `attach()` runs the CLI (`AT-29` to `AT-32`, `AT-42`), the `HB-5` update,
   the provider README with the first release that has `attach`, the Harbor plan's row and the
   threat model's Harbor section. Depends on 4 for the CLI contract. Its unit tests need no binary,
   and a release with PR 4 must ship before users can run it.

## Open questions

1. Should the CLI have a detach or escape key (ssh's `~.`, Docker's Ctrl-P Ctrl-Q) and a
   `--process <id>` re-attach? Without one, a hung session ends only from another terminal or when
   the budget runs out. Re-attach also needs a rule for the screen (replay the spool, or only its
   tail).
2. Should `attach` default to a longer timeout than the guest's one hour, for example 8 hours? A
   longer default holds a process slot longer when a client vanishes without a hang-up.
3. Is the at-most-once input rule (`AT-C`) right, or should the SDK resend input when the stream
   failed before its first message reached `ate-env-api`?
4. Does an open attach stream keep Substrate from suspending an idle environment? If it does, the
   "idle" case of the suspend row never happens during a session, and a forgotten session keeps a
   worker busy until the guest timeout.
5. Should Harbor's `attach()` fall back to a Python session when the CLI is missing? That needs
   decision `AT-D` reversed.
6. Is a 4-minute input window right for an operator who lowered `--route-timeout`? It shares open
   question 4 of resumable-exec.
