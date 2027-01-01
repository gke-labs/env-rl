# Guest filesystem confinement: acceptance criteria

Status: describes `main` at `2813c7a3`. `GC-1` to `GC-3`, `GC-5`, and `GC-6` are open, and a pull
request meets `GC-4`. `GC-5` and `GC-6` fail on `main` and need a fix. The pull request that meets a
row adds its tests and marks it met. The plan is in [README.md](./README.md); issue #415.

## Scope

`ReadFile` and `WriteFile` in [guest/filesystem](../../../guest/filesystem): path confinement when
`Config.RootDirectory` is set (the guest's `-workspace` flag), the handling of a target that is not
a regular file or directory, and the end of the handler when its stream is canceled. `GC-1` to
`GC-4` apply when `RootDirectory` names a directory other than `/`. `GC-5` and `GC-6` apply with and
without a root. Input bounds (NUL bytes, `NAME_MAX` and `PATH_MAX`, a `seek_offset` cap), the owner
of a file that a staged write replaces, `internal/apiservice` proxying, and the clients are out of
scope. The README lists the deferred items.

Status values: **open** (planned, no pull request), **PR** (an open pull request meets it), **met**
(on `main`, with the tests named).

Terms used in the rows:

- **Plain write:** `WriteFile` with `seek_offset == 0` and empty `expected_sha256`. **Offset
  write:** `seek_offset > 0`. **Staged write:** `seek_offset == 0` with a well-formed
  `expected_sha256` (`SH-5`), matching or not.
- **Generated path:** 1 to 6 segments, at least one of them non-empty, drawn from `..`, `.`, an
  empty segment, a plain name, a non-ASCII name, and the name of an entry in a generated tree (depth
  up to 3) of directories, regular files, and symlinks (absolute, relative within the root, relative
  escaping, relative re-entering, dangling, and chained), with an optional leading `/` or root path
  and an optional trailing `/`.
- **Outside snapshot:** for every entry under a directory `outside` that is a sibling of the root,
  its relative path, file type, permission bits, size, SHA-256 of the content, and symlink target.
  Each regular file under `outside` holds 32 random bytes that no file in the root holds.
- **Reference resolver:** a model in the test, independent of `service.go`, that cleans the request
  path lexically (`filepath.Clean`, joined to the root when relative), says "escapes" when the
  result is outside the root, and otherwise walks the in-root segments of the generated tree. It
  says "escapes" for an absolute symlink target, even one inside the root, and for any relative
  target whose walk goes above the root, even one that comes back in. It resolves a relative target
  from the link's directory. It says "loop" when the walk follows more than 8 links, the limit of
  `os.Root` (`rootMaxSymlinks`).
- **Swap:** a goroutine renames the directory `d` in the root to `d.real` (still in the root), puts
  a symlink `d` to `outside` in its place, and later removes the symlink and renames `d.real` back.
  It swaps in a loop, or at a chosen message index of a write stream.

## Criteria

| ID   | Criterion                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Status      | Tests                                                                                           |
| ---- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- | ----------------------------------------------------------------------------------------------- |
| GC-1 | With `RootDirectory` set, for any generated path, no `ReadFile` (with and without `mode`) and no plain, offset, or staged `WriteFile` reads, creates, modifies, or deletes anything outside the root: the outside snapshot is identical before and after the call, and no `ReadFile` returns the content of a file under `outside`.                                                                                                                                                                                                                                                                                                                                                                                                                                                       | open        | `guest/filesystem`: `TestGC1OutsideRootUnchangedProperty`                                       |
| GC-2 | With `RootDirectory` set, for any generated path, the result of the call matches the reference resolver: when it says "escapes", `ReadFile` (with and without `mode`) and plain, offset, and staged `WriteFile` return `PermissionDenied`, and when it says the path names an existing regular file in the root, `ReadFile` without `mode` returns that file's bytes. A "loop" result expects only `GC-1`.                                                                                                                                                                                                                                                                                                                                                                                | open        | `guest/filesystem`: `TestGC2ResultMatchesResolverProperty`                                      |
| GC-3 | With `RootDirectory` set and a directory `d` in the root, for 1 to 4 concurrent calls to `d/x`, each a plain, offset, or staged `WriteFile` or a `ReadFile` with `mode`, while a swap runs, every call returns within 10 seconds and the outside snapshot is identical before and after.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | open        | `guest/filesystem`: `TestGC3SymlinkSwapNeverEscapesProperty`                                    |
| GC-4 | With `RootDirectory` set, for the calls and swaps of `GC-3`, including a swap between any two messages of a staged write, no `.sha256-*` or `.sha256-mode-*` entry remains anywhere under the root or under `outside` after the last call returns and the swap is undone. A staged write that returns OK after a swap at a message index leaves its data at `x` in the directory that was `d` when the write began, and nothing at `outside/x`.                                                                                                                                                                                                                                                                                                                                           | met by #432 | `guest/filesystem`: `TestGC4SymlinkSwapLeavesNoTempFileProperty`, `TestGC4FIFOSwapDoesNotBlock` |
| GC-5 | For any existing target that is not a regular file or directory, reached directly or through a symlink in the root (a FIFO with no peer, a FIFO whose peer holds the other end open, a Unix socket, and a character device: `/dev/null` without a root, and one made with `mknod` in the root, which the test skips with a logged `t.Skip` when `mknod` is not permitted), with and without `RootDirectory`, `ReadFile` (with and without `mode`) and plain and offset `WriteFile` return `FailedPrecondition` within 2 seconds. The call sends no data, the peer reads no bytes, the target keeps its type, permission bits, and owner, and once `/proc/self/fd` settles (polled for up to 2 seconds, in a test without `t.Parallel`) no descriptor of the process refers to the target. | open        | `guest/filesystem`: `TestGC5NonRegularTargetFailsFastProperty`                                  |
| GC-6 | For any `ReadFile` or `WriteFile` on a regular file or on a target of `GC-5`, with and without `RootDirectory`, canceling the client's context ends the server handler within 2 seconds of the cancel.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | open        | `guest/filesystem`: `TestGC6CanceledStreamEndsHandler`                                          |
