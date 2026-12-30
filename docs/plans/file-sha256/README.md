# Plan: SHA-256 digests on ReadFile and WriteFile

Status: PR 2 (#396) implements `SH-1` to `SH-12` (proto, `guest/filesystem`, `internal/apiservice`,
integration error pins, and docs); PR 3 (`SH-13` to `SH-15`) open. The criteria are rows `SH-1` to
`SH-15` of [acceptance-criteria.md](./acceptance-criteria.md). Issue: #308.

## Goal

Eval harnesses and RL trainers verify file transfers in the same `ReadFile` or `WriteFile` RPC so
they do not re-read files or run a separate `StartProcess` call to hash them.

- CUJ 1: As an eval harness, I should be able to pass `expected_sha256` when writing a task bundle
  so the guest rejects a corrupted transfer with `DATA_LOSS` and leaves any previous file intact.
- CUJ 2: As a trainer author, I should be able to read the SHA-256 of a trajectory or artifact file
  directly from `ReadFile` so I can record the digest with the rollout and verify later replays.
- CUJ 3: As a client writing at a positive `seek_offset`, I should be able to verify the bytes sent
  in that RPC without forcing the guest to re-read the whole file from disk.

## Background

Today `proto/ateenv/v1alpha/guest.proto` defines `ReadFileResponse` with only `chunk`,
`WriteFileRequest` with `path`, `mode`, `seek_offset`, and `chunk`, and `WriteFileResponse` with
only `bytes_written`. `guest/filesystem` streams every byte through `ReadFile` and `WriteFile` in
O(1) memory, and `internal/apiservice` forwards both streams without buffering. Since `66c34639`
(`v0.1.0` and later), `guest.NewServer` and `ate-env-api` reject requests that carry unknown fields
with `InvalidArgument` (`internal/unknownfields`, `docs/api.md`, "Unknown fields").

## Design

### Proto fields and digest format

Add three fields in `proto/ateenv/v1alpha/guest.proto`:

- `ReadFileResponse.sha256` (field 2, `string`): lowercase 64-character hexadecimal SHA-256 digest
  (`[0-9a-f]{64}`) of all bytes streamed by that `ReadFile` call. Every data message carries
  `sha256 == ""`. After `f.Read` reaches `io.EOF`, the guest sends one final `ReadFileResponse` with
  an empty `chunk` and `sha256` set. An empty file (0 bytes, including one created by
  `ReadFileRequest.mode` with permission bits `mode & 0o777 != 0`) sends that single final message
  with `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`. Sending the digest on a
  trailing empty-chunk message preserves O(1) streaming without a lookahead buffer, handles empty
  files uniformly, and remains backwards-compatible with existing Go and Python clients that skip
  empty chunks. A mid-stream read error returns that gRPC error and sends no trailing `sha256`
  message. The comment on `ReadFileRequest.mode` (`proto/ateenv/v1alpha/guest.proto`) describes
  create-on-missing when `mode & 0o777 != 0` and the single trailing empty-chunk message carrying
  `sha256`.
- `WriteFileRequest.expected_sha256` (field 5, `string`): lowercase 64-character hexadecimal SHA-256
  digest read from the first message only and ignored on subsequent messages, matching `path`,
  `mode`, and `seek_offset`. It is an implicit-presence proto3 `string`, so proto3 omits field 5
  when it is empty and older servers see no unknown field. When empty, the guest skips verification
  and still computes `WriteFileResponse.sha256`. When non-empty and malformed (anything other than
  64 ASCII lowercase hex characters `[0-9a-f]{64}`, including uppercase `A-F`, other lengths, and a
  `sha256:` prefix), `WriteFile` fails with `InvalidArgument` before creating any parent directory,
  target file, or temporary file.
- `WriteFileResponse.sha256` (field 2, `string`): lowercase 64-character hexadecimal SHA-256 digest
  of all bytes written in that RPC.

### Validation order

On the first message, `WriteFile` validates in this order and stops at the first failure:

1. `path`: empty path is `InvalidArgument`, a path outside the confined root is `PermissionDenied`
   (`resolveAndValidatePath`).
2. `seek_offset < 0`: `InvalidArgument`.
3. Non-empty malformed `expected_sha256`: `InvalidArgument`.
4. With `expected_sha256 != ""` and `seek_offset == 0`: a resolved path equal to the confined root
   (`filePath == "."`, reached by `path` `.` or the root itself) is `InvalidArgument` before opening
   `os.Root`, and a target that is an existing directory is `InvalidArgument` via `root.Lstat` (or
   `os.Lstat` when unconfined). Using `Lstat`, not `Stat`, judges a symlink as the link itself: a
   symlink to a directory is not an existing directory and is replaced by the new regular file, as
   any other leaf symlink at the target path is.

Steps 2 to 4 run before `mkdirAllAt`, so rejected requests create no parent directories. Every
confined filesystem operation (`Lstat`, `MkdirAll`, `O_EXCL` `.sha256-*` temp file creation,
`probeModeWithUmask`, `Rename`, and `Remove`) runs through `*os.Root`, so parent symlinks escaping
`RootDirectory` fail with `PermissionDenied` (`isPathEscape` mapped to `deniedPath`).

### Seek offset and atomicity

- `seek_offset == 0` with `expected_sha256 != ""`: the guest creates a sibling temporary file in the
  target's parent directory via `root.OpenFile` (`O_RDWR|O_CREATE|O_EXCL`, mode `0600`) with a short
  fixed prefix (`.sha256-`), whose unique suffix avoids `ENAMETOOLONG` on 255-byte file names, `*`
  expansion, and collisions between concurrent writes to one path. It streams chunks into the
  temporary file while updating the SHA-256 hasher, compares the computed digest against
  `expected_sha256` while the file descriptor stays open at `0600`, applies the final permission
  bits with `f.Chmod` before `f.Close()` (eliminating the path-based `os.Chmod` symlink swap race,
  though `Rename` still moves a swapped directory entry in a shared writable directory), atomically
  renames the temporary file over the target path via `root.Rename`, and returns
  `WriteFileResponse`. On a mismatch, the guest closes `f` (returning `Internal` if `f.Close()`
  fails), removes the temporary file via `root.Remove`, and returns `DATA_LOSS`, leaving any
  previous target file intact (or leaving no target file when none existed). On client cancellation
  or a stream error, the guest removes any temporary file it created, leaves any previous target
  file intact, and returns the `stream.Recv()` error directly (for example `Canceled` or
  `DeadlineExceeded`), matching `WriteFile` in `guest/filesystem/service.go`. On a create, write,
  close, chmod, or rename failure (for example `ENOSPC` or a permission error), the guest removes
  any temporary file it created, leaves any previous target file intact, and returns
  `PermissionDenied` when the parent directory denies creating the temporary file, or `Internal`
  otherwise. Parent directories that `mkdirAllAt` created for the request stay in place after a
  mismatch or failure, as after any failed write today. A stream with one message and an empty
  `chunk` writes and hashes the empty byte string. A client stream with no message still returns
  `InvalidArgument` (`no file data received`).
- Mode on a verified write: when the target exists as a regular file, the replacement keeps that
  file's permission bits (`0777`, clearing special bits; a `0444` file in a writable directory is
  replaced), whatever `mode` the request carries, matching `os.OpenFile` with `O_TRUNC` today and
  the `guest.proto` comment that `mode` applies when the file is created. When the target does not
  exist, the new file gets `mode & 0o777` (or `0644` when `mode == 0`) with the process umask
  applied. When the target path is a symlink or FIFO, `Lstat` sees the entry itself and `Rename`
  replaces it with the new regular file rather than following it. Neither is an existing regular
  file, so the new file gets the new-file mode above. PR 2 documents this difference in
  `guest.proto` and `docs/api.md`.
- `seek_offset == 0` with `expected_sha256 == ""`: the guest writes as today while computing the
  SHA-256 incrementally and returns `WriteFileResponse.sha256`.
- `seek_offset > 0`: `sha256` and `expected_sha256` cover only the bytes streamed in that RPC,
  avoiding extra disk reads on large files. Zero bytes that the guest adds when `seek_offset` is
  past the end of the file are not hashed. Writes occur in place. On an `expected_sha256` mismatch,
  the guest returns `DATA_LOSS`. Partial in-place writes are not rolled back. PR 2 documents this
  explicitly in `proto/ateenv/v1alpha/guest.proto` and `docs/api.md`.
- Limits of the temporary file: a verified write needs up to twice the file size of free disk space
  while it runs, the guest does not call `fsync` before the rename, and a guest killed with
  `SIGKILL` mid-write can leave a `.sha256-*` temporary file behind. When the caller's `io.Reader`
  fails mid-stream, `clients/go` (`clients/go/env.go:537-584`) returns without cancelling the
  stream, so the guest keeps the temporary file until the caller's `ctx` ends or the router times
  out. PR 3 cancels the stream in that case.

### Proxy forwarding and feature advertisement

- `internal/apiservice` forwards `ReadFile` and `WriteFile` streams unchanged without buffering file
  payloads, preserving `sha256`, `expected_sha256`, and `DATA_LOSS` errors from the guest.
- `GetServerInfoResponse.features` lists `"file_sha256"` (`FeatureFileSHA256 = "file_sha256"` in
  `internal/apiservice/serverinfo.go`).

### Compatibility with older guests and servers

`GetServerInfo` describes `ate-env-api`. Each environment's guest binary comes from its golden
snapshot or image, so `"file_sha256"` in `features` does not prove that a given environment's guest
supports the fields.

- Older `ate-env-api`: the API version and the guest version are separate. The unknown-field
  interceptor checks requests only, and `internal/apiservice` forwards `ReadFile` and `WriteFile`
  response messages unchanged, so an older API relays a newer guest's response `sha256` when the
  request carries no new field. An older API built with `unknownfields` rejects a non-empty
  `expected_sha256` on the first message with `InvalidArgument` ("carries field numbers") before
  waking a suspended environment. Whether a response carries `sha256` depends on the guest.
- Guest built from `66c34639` before this change behind a newer `ate-env-api`: the API wakes the
  guest and forwards the request, and the guest rejects a non-empty `expected_sha256` with
  `InvalidArgument` ("carries field numbers") without creating the file. `ReadFile` and writes
  without `expected_sha256` succeed with `sha256 == ""`.
- Guest built before `66c34639`: ignores `expected_sha256`, writes without verifying, and returns
  `sha256 == ""`.
- Callers and SDKs on mixed-version fleets: treat `sha256 == ""` on a successful response as "no
  digest available", treat an `InvalidArgument` whose message contains "carries field numbers" as a
  version mismatch (`docs/api.md`), and do not retry either. A guest built before `66c34639` can
  accept the bytes, ignore `expected_sha256`, and return no digest, so a successful write with
  `expected_sha256` is verified only when the response carries a non-empty `sha256`. The methods
  that return a digest report that case as an error (see Clients).

### Clients

- `clients/go` keeps `Env.ReadFile(ctx, p) (io.ReadCloser, error)`, `Env.WriteFile`, and
  `Env.WriteFileAt` (both returning `error`) unchanged and adds:
  - `Env.ReadFileSHA256(ctx, p) (FileReader, error)`, where `FileReader` is an `io.ReadCloser` with
    `SHA256() (string, bool)`. `SHA256` returns `("", false)` before EOF, after an error or an early
    `Close`, and when the guest returned `sha256 == ""`. It returns the digest and `true` after the
    reader returned `io.EOF`.
  - `Env.WriteFileSHA256(ctx, p, r, mode, expectedSHA256) (WriteResult, error)` and
    `Env.WriteFileAtSHA256(ctx, p, offset, r, mode, expectedSHA256) (WriteResult, error)`, where
    `WriteResult` has `BytesWritten int64` and `SHA256 string` (`""` when the guest returned no
    digest). An empty `expectedSHA256` skips verification. When `expectedSHA256` is non-empty and
    the successful response carries `sha256 == ""` (a guest built before `66c34639`), both return a
    non-retryable error that wraps `ErrVerificationUnavailable` and says the bytes may already have
    been written.
  - `DATA_LOSS` keeps today's mapping: `fromGRPCError` returns an error with
    `status.Code(err) == codes.DataLoss`, no new sentinel, and `Retryable(err) == false`. The
    `read_file` and `write_file` spans and metrics (`AC-G10`) stay on the new methods.
- `clients/python` (`ate_env_rl`) keeps `Env.read_file` (yields `bytes`), `Env.read_file_bytes`
  (returns `bytes`), and `Env.write_file` (returns `int`) working and adds:
  - `Env.read_file_sha256(path) -> FileRead`, an async iterator of `bytes` with a `sha256` attribute
    that is `None` before the iterator is exhausted, after an error or early close, and when the
    guest returned `sha256 == ""`, and the digest string after exhaustion.
  - Verified writes use
    `Env.write_file_sha256(..., *, mode=0o644, seek_offset=0, expected_sha256: str | None = None) -> FileWrite`,
    which returns `FileWrite(bytes_written: int, sha256: str | None)`. `Env.write_file` keeps its
    signature and returns only `int`, so it cannot report a missing digest and does not accept
    `expected_sha256`.
  - When `write_file_sha256` is called with a non-empty `expected_sha256` and the successful
    response carries `sha256 == ""` (a guest built before `66c34639`), it raises
    `VerificationUnavailableError(SandboxProtocolError)` with `sandbox_id` set to the environment
    ID, saying the bytes may already have been written. `SandboxProtocolError`
    (`clients/python/src/ate_env_rl/errors.py`) inherits `InfrastructureError` and `EnvError` with
    `default_retryable = False`, so `VerificationUnavailableError` is non-retryable. Direct
    `Env.write_file_sha256` calls record fault telemetry through `_record_env_fault`
    (`clients/python/src/ate_env_rl/env.py`), which passes the raw exception to
    `set_fault_attributes` and `record_client_fault` (both calling `classify_fault`) without calling
    `guest_infra_error`. `guest_infra_error`
    (`clients/python/src/ate_env_rl/runtime/substrate_env_client.py`) already returns any
    `InfrastructureError` unchanged, so PR 3 leaves that file untouched. On both paths,
    `classify_fault` (`AC-26.2`) returns `tier1_before_episode` / `other` before the episode and
    `tier3_during_episode` / `other` during it.
  - `DATA_LOSS` keeps today's mapping: `map_rpc_error` returns
    `RpcError(details, grpc.StatusCode.DATA_LOSS)`, and no `DataLossError` subclass is added. This
    keeps `guest_infra_error` at `SandboxProtocolError(retryable=False, status="grpc DATA_LOSS")`,
    keeps `classify_fault` (`AC-26.2`) unchanged, and keeps Harbor's `HB-56` exact-type check
    passing.
  - `"file_sha256"` is read from `Client.server_info()`, which returns `ServerInfo.features`.
- Both SDKs add a `DATA_LOSS` row with `retryable: false` to
  `proto/testdata/client-parity/error_mapping.json` and update
  `docs/plans/go-client-parity/parity-matrix.md`.
- Out of scope: `SandboxHandle` and `RuntimeGuestHook` (`clients/python/src/ate_env_rl/handle.py`,
  `runtime/`), the `ate-env` CLI, and `internal/mcp/tools.go`. They keep their current file methods,
  which skip the trailing empty chunk.

## Pull requests

1. These acceptance criteria.
2. Proto fields and the `ReadFileRequest.mode` comment in `proto/ateenv/v1alpha/guest.proto`,
   regenerated Go and Python stubs, `guest/filesystem` implementation and tests named by criterion,
   `internal/apiservice` proxy tests (`SH-11`), `FeatureFileSHA256` in
   `internal/apiservice/serverinfo.go` with the exact `features` lists in
   `internal/apiservice/serverinfo_test.go` and `cmd/ate-env/main_test.go`, the `HB-49` and `UA-2`
   regex pins on `guest/filesystem/service.go` (`integrations/harbor/tests/test_environment.py`,
   `integrations/uni-agent/tests/test_provider.py`), `docs/api.md`, `docs/security/threat-model.md`
   (new protobuf fields), and `CHANGELOG.md`.
3. `clients/go` and `clients/python` (`ate_env_rl`) support with client tests named by criterion,
   `clients/python/tests/fakes.py`, `proto/testdata/client-parity/error_mapping.json`, and
   `docs/plans/go-client-parity/parity-matrix.md`.
