# Plan: guest filesystem confinement and special files

Status: describes `main` at `2813c7a3`. The criteria are rows `GC-1` to `GC-6` of
[acceptance-criteria.md](./acceptance-criteria.md). #431 meets `GC-1` to `GC-3`, and `GC-4` to
`GC-6` are open. Issue: #415.

## Goal

`ReadFile` and `WriteFile` stay inside `RootDirectory` for any path and symlink layout, including
while an agent swaps symlinks, leave no temporary file behind, and no target can hang a handler.

- CUJ 1: As an operator who sets `-workspace`, I should be able to rely on the guest never reading
  or writing outside it, whatever paths and symlinks agent code creates.
- CUJ 2: As an eval harness that downloads a workspace file by file, I should get a fast error for a
  FIFO, socket, or device the agent left behind, instead of a call that never returns.

## Background

### Confinement is off in production

`cmd/ate-env-guest` defaults `-workspace` to `/` (`cmd/ate-env-guest/main.go:54`),
`guest/server.go:132` passes it as `RootDirectory`, and `NewService` turns `/` into no root
(`guest/filesystem/service.go:86-89`). So default deployments run without confinement. `GC-1` to
`GC-4` are defense in depth for operators who set `-workspace`. `GC-5` and `GC-6` apply either way.

### Confinement today

`resolveAndValidatePath` checks the cleaned path lexically (`service.go:101-131`), and every
confined operation then goes through `*os.Root`, which follows at most 8 symlinks (`rootMaxSymlinks`
in Go's `os/root.go`). #349 fixed symlink escapes, and `TestSandboxConfinementRejectsSymlinkEscape`
checks ten fixed links (`service_test.go:328`). #397 clarified directory read permission under
`os.Root`. There is no property test in `guest/filesystem` and no test with a concurrent symlink
swap, though the staged write runs `Lstat`, `MkdirAll`, temp file creation (`service.go:466-494`),
the umask probe (`service.go:386`, `umask.go:55`), and `Rename` (`service.go:403`) as separate path
walks. The threat model claims they reject parent symlinks that escape
(`docs/security/threat-model.md:111`). `isPathEscape` matches the text `"path escapes from parent"`
because `os.Root` exports no sentinel error (`service.go:158-168`). `GC-2` fails if a Go upgrade
changes that text.

### Temporary file left after a swap (bug, GC-4)

The staged write removes its temp file by path and ignores the error (`service.go:351`:
`_ = removeAt(stagedRoot, tempPath)`), and the umask probe does the same (`umask.go:73`). When `d`
is a symlink to `outside` at that moment, `os.Root` refuses the remove as an escape, and the file
stays in the real directory. The threat model says a temp file is left only after `SIGKILL`.

Evidence on `2813c7a3`: a scratch test sent the first message of a staged write to `d/x`, then at
message 1 renamed `d` to `d.real`, put a symlink `d` to `outside` in its place, and failed the
stream. After the handler returned and the swap was undone, `workspace/d` held
`.sha256-c3736457a687771c`.

### FIFO hang (bug, GC-5 and GC-6)

- `ReadFile` opens the target with `os.O_RDONLY` (`service.go:260`, `:274`), and a plain or offset
  `WriteFile` opens it with `os.O_CREATE|os.O_WRONLY[|os.O_TRUNC]` (`service.go:507`, `:539`).
  Neither sets `O_NONBLOCK` or checks the file type first.
- On Linux, opening a FIFO blocks until a peer opens the other end. With a peer that holds its end
  open, `f.Read` (`service.go:292`) then blocks. Nothing in `service.go` reads `stream.Context()`,
  so a client cancel or deadline does not end the handler. Each call leaks a goroutine, an OS
  thread, and a file descriptor.
- Evidence: on Go 1.27.4, a standalone program that calls
  `os.OpenRoot(dir).OpenFile(name, flags, 0644)` on a fresh FIFO prints `BLOCKED >2s on FIFO` for
  both `O_RDONLY` and `O_WRONLY|O_CREATE|O_TRUNC`.
- A device has a related problem: `ReadFile("/dev/zero")` without a root streams until the client
  cancels.
- The staged write is not affected: it `Lstat`s the target (`service.go:466`) and replaces a FIFO by
  rename (`SH-5`).

A realistic trigger: agent code runs `mkfifo` in the workspace, then a harness downloads the tree
file by file.

## Design

### GC-1 and GC-2: any path, any symlink layout

`TestGC1OutsideRootUnchangedProperty` and `TestGC2ResultMatchesResolverProperty` (rapid,
`guest/filesystem/confinement_prop_test.go`) share one generator. Each case builds
`t.TempDir()/{workspace,outside}`, fills `outside` with files of unique random content, and
generates a tree in `workspace` from the link kinds in the rows. The generator weights `..` and link
names high so that a large share of cases escape, and the tests report the counts of "escapes",
in-root, missing, and "loop" resolutions so that a review can check generator reach. The oracles are
the outside snapshot, the bytes returned, and the reference resolver, none of which call
`service.go`. `GC-2` has its own ID so that a change to the `os.Root` error text fails a row of its
own.

### GC-3 and GC-4: concurrent symlink swaps

The tests use rapid with real goroutines because `synctest` does not treat filesystem syscalls as
durably blocking. On Linux and macOS the swap exchanges `d` and a `d.real` symlink atomically
(`RENAME_EXCHANGE` / `RENAME_SWAP`), so `d` is never missing and the real directory stays at
`d.real` inside the root, where `GC-4` looks. A swap at a chosen message index goes through
`scriptedWriteStream.onRecv` (`sha256_test.go:365`) and places the swap between any two steps of a
staged write. The rows leave out final content because concurrent plain writes may interleave.
`SH-16`, if added, owns staged-write content.

The scripted swap covers every point between two messages. The atomic loop swap catches a
check-then-use open (checking through `os.Root` and then opening by plain path) at 100 cases with no
hook in `service.go`. A swap inside one message between `MkdirAll` and creating the staged temp file
still comes only from the loop, so a mutant that opens the staged temp file by plain path survives
100 and 1000 cases. Covering that step deterministically needs a follow-up hook in `service.go`.

The `GC-4` fix removes the temp file and the probe file through a handle on the directory that
created them, so a later swap of the path does not redirect or block the remove. The fix PR also
corrects the threat model row.

### GC-5: special files fail fast

Decision: `FailedPrecondition`. gRPC defines `InvalidArgument` for arguments that are wrong whatever
the system state, and `FailedPrecondition` for a system not in the state the operation needs, with
"an rmdir operation applied to a non-directory" as its example. The same path succeeds once it names
a regular file, so the problem is filesystem state. `FAILED_PRECONDITION` is non-retryable in both
clients (`proto/testdata/client-parity/error_mapping.json`), which suits a target that will not
change by itself.

Two places use `InvalidArgument` for a target of the wrong type: the staged write for a directory
target (`service.go:468`), and `GL-5` of open PR #393 for `ListFiles` on a FIFO, socket, or device.
The same reasoning favors `FailedPrecondition` for both. This plan asks #393 to adopt it for `GL-5`
before either plan lands, and leaves the staged-write code to a follow-up so that this plan does not
change existing behavior beyond `GC-5`.

The fix PR chooses between opening with `O_NONBLOCK`, checking with `f.Stat()`, and clearing
`O_NONBLOCK` on a regular file, or a `Lstat`/`Stat` check before the open plus an `f.Stat()` check
after it. `O_NONBLOCK` on a FIFO opened for writing with no reader fails with `ENXIO`, which also
maps to `FailedPrecondition`. The open must not create, truncate, or write the target before the
type check rejects it. The test must fail on `2813c7a3` before the fix lands.

Behavior change: without a root, `ReadFile` and `WriteFile` on a device path such as `/dev/null`
return `FailedPrecondition` after the fix. `/proc` and `/sys` files are regular files and keep
working.

### GC-6: cancel ends the handler

`TestGC6CanceledStreamEndsHandler` runs the service behind a real gRPC server, cancels the client
context at a drawn point, and waits for the handler to return. On a regular file the handler should
end today because `Send` and `Recv` fail after the cancel, and the test confirms it. On a FIFO it
does not, so `GC-6` lands with the `GC-5` fix.

## Deferred pending a decision

- **Input bounds (a later row).** A path with a NUL byte returns `Internal` instead of
  `InvalidArgument` (`os.Root` returns `invalid argument`, mapped at `service.go:285`). Nothing
  bounds a path segment to `NAME_MAX` or the path to `PATH_MAX`. `seek_offset` has only a `< 0`
  check (`service.go:440`), so one 1-byte write can create a 1 TiB sparse file, and an offset past
  the filesystem limit fails with `Internal` after `O_CREATE` already made an empty file. The limits
  and codes need a decision before a row.
- **Staged-write ownership.** A staged write renames a temp file the guest created
  (`service.go:494`, `:403`), so the target's owner becomes the guest's uid, while a plain write
  keeps the owner. Keeping the owner (`Fchown` before rename) or documenting the change needs a
  decision. The row would extend `file-sha256` (`SH-16` or later).

## Pull requests

1. This PR: the plan and `GC-1` to `GC-6`, all open.
2. `GC-1` to `GC-3` tests. They are expected to hold on `main`, so that PR adds tests only and shows
   the planted mutants they catch.
3. `GC-4` test, failing first, then the fix and the threat model update.
4. `GC-5` and `GC-6` tests, failing first, then the fix, with `CHANGELOG.md` and `docs/api.md`
   updated for the new `FailedPrecondition`.

Related: #349 (symlink escapes), #397 (directory read permission), and open PR #393
(`guest-filesystem-list`, `GL-` rows). #393 touches other files. Its `GL-2` also uses the `os.Root`
limit of 8 links, and its `GL-5` should use the same code as `GC-5` (see "GC-5: special files fail
fast").
