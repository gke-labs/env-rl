# Plan: Guest filesystem listing and stat

Status: proposal against `main` at `bf485b8`. The criteria are rows `GL-1` to `GL-12` of
[acceptance-criteria.md](./acceptance-criteria.md). Issue: #8.

## Goal

Clients that need to discover files in a guest can list one directory or inspect one path through
`FileSystemService` instead of running a shell command or maintaining a client-side ledger.

- CUJ 1: As an agent harness polling rotating segment files, I can call `ListFiles` on a directory
  with a `path.Match` pattern and page through the matching entries in deterministic name order.
- CUJ 2: As a trainer or harness, I can call `Stat` on a checkpoint or artifact path to learn its
  size, modification time, mode and type without reading the file or starting a process.
- CUJ 3: As a Python or Go SDK user, I can call the new methods on `Env` and receive typed entries
  and the existing error classes for path and filesystem failures.

## Background

`proto/ateenv/v1alpha/guest.proto` currently gives `FileSystemService` only `ReadFile` and
`WriteFile`, and their messages end at `WriteFileResponse`. A client cannot enumerate a directory or
learn a file's size without `StartProcess` or the MCP `shell` tool.

`guest/filesystem` resolves paths with `resolveAndValidatePath`. An empty path is `InvalidArgument`.
A lexical path outside the confined root is `PermissionDenied`. Since #349, confined calls open the
configured root with `os.OpenRoot` and operate through `os.Root`. Confined paths are root-relative
after `resolveAndValidatePath`. `os.Root` rejects escaping, absolute in-root, and re-entering
intermediate symlinks with `path escapes from parent`, which `ReadFile` maps through `isPathEscape`
to `deniedPath` (`PermissionDenied`). See [docs/architecture.md](../../architecture.md).

`internal/apiservice` proxies filesystem calls to the guest through `guestSession`, which owns guest
dialing and wake handling, and lists every `FileSystemService` method in `authzRules` as a
`guestRule`. Both clients expose `ReadFile` and `WriteFile` on `Env` and emit file operation spans.

## Design

### Proto surface

Add two unary RPCs to `FileSystemService` and their messages after `WriteFileResponse` in
`proto/ateenv/v1alpha/guest.proto`. Existing messages and field numbers stay unchanged.

```proto
service FileSystemService {
  // ... existing ReadFile and WriteFile ...
  // Stat returns metadata for one path without following a final symlink.
  rpc Stat(StatRequest) returns (StatResponse);
  // ListFiles lists direct children of one directory with optional glob
  // filtering and pagination.
  rpc ListFiles(ListFilesRequest) returns (ListFilesResponse);
}

message StatRequest {
  string path = 1;
}

message StatResponse {
  FileEntry entry = 1;
}

enum FileType {
  FILE_TYPE_UNSPECIFIED = 0;
  FILE_TYPE_FILE = 1;
  FILE_TYPE_DIRECTORY = 2;
  FILE_TYPE_SYMLINK = 3;
  FILE_TYPE_OTHER = 4;
}

message FileEntry {
  string name = 1;
  int64 size = 2;
  google.protobuf.Timestamp modified = 3;
  uint32 mode = 4;
  FileType type = 5;
}

message ListFilesRequest {
  string path = 1;
  string pattern = 2;
  int32 limit = 3;
  string page_token = 4;
}

message ListFilesResponse {
  repeated FileEntry entries = 1;
  string next_page_token = 2;
}
```

`ListFilesRequest` keeps the field name `limit` from issue #8, although `ListEnvironments` and
`ListSnapshots` use `page_size`.

`FileEntry.name` is the bare directory entry name for `ListFiles`. For `Stat` it is `filepath.Base`
of the full cleaned target path: the joined and cleaned path under the confined root, or the cleaned
request path when unconfined. Confined `Stat("/workspace")` on a `/workspace` root returns
`"workspace"`. Unconfined `Stat("/")` returns `"/"` and unconfined `Stat(".")` returns `"."`.
`filepath.Clean` strips trailing slashes before `lstat`, so `Stat("link-to-dir/")` inspects the
symlink itself.

`size` is the `lstat` size. `modified` is always set from the `lstat` modification time as a UTC
`google.protobuf.Timestamp`. `mode` is the low 12 POSIX bits: the permission bits plus setuid,
setgid and sticky. The mapping adds `0o4000` for `os.ModeSetuid`, `0o2000` for `os.ModeSetgid` and
`0o1000` for `os.ModeSticky` over `uint32(info.Mode().Perm())`. Tests set these with
`os.Chmod(path, os.ModeSetuid|os.ModeSetgid|os.ModeSticky|0o755)` and assert `0o7755`, because
`os.Chmod` with raw `0o4755` drops special bits. `type` maps the `lstat` mode to regular file,
directory, symlink, or `OTHER` for FIFOs, sockets and device nodes. Responses always set a concrete
`type`. `UNSPECIFIED` is only the proto default. The proto comments document these rules, the
`limit` default and cap below, the `path.Match` filter semantics and hidden-entry behavior.

### Path checks and metadata

Both RPCs validate in this order:

1. `resolveAndValidatePath`: empty path is `InvalidArgument` (`file path cannot be empty`) and a
   lexical path outside the confined root is `PermissionDenied` (`deniedPath`).
2. `limit` is negative: `InvalidArgument`.
3. `pattern` exceeds 4096 bytes or has `path.Match` syntax errors: `InvalidArgument`.
4. `page_token` exceeds 8192 bytes, fails to decode, or does not match the token's binding for the
   resolved `path` and `pattern`: `InvalidArgument`.
5. Root and filesystem checks through `os.Root` when confined, or direct syscalls when unconfined.

Lexical validation happens before the filesystem step. The `os.Root` intermediate-symlink checks run
later, when the target is inspected.

When `s.rootDir` is set, `Stat` and `ListFiles` call `s.openRoot(false)`. They never create a
missing root. A missing root returns `NotFound` (`file %q not found`). `root.Lstat` receives the
root-relative target. `isPathEscape` maps to `deniedPath` (`PermissionDenied`). `root.Lstat` rejects
escaping, absolute in-root, and re-entering intermediate symlinks. `root.Lstat` succeeds on a final
escaping, absolute, or dangling symlink, and the response reports the symlink itself. `os.OpenRoot`
follows a symlinked configured root directory, so `Lstat(".")` reports a directory. `root.Lstat`
fails with permission denied across a parent directory with mode `0111` (search and traversal only,
no read permission) in a confined process that lacks `CAP_DAC_OVERRIDE` and `CAP_DAC_READ_SEARCH`,
including root in default Substrate actors (see `docs/architecture.md`). Processes with either
capability can bypass the read-permission requirement. In confined calls, `root.Lstat` fails with
`ELOOP` after the `os.Root` limit of 8 intermediate symlink hops; unconfined symlink-hop behavior is
operating-system dependent. Unconfined calls use `os.Lstat` on the full cleaned target path. The
`0111` test subtest skips when `os.Geteuid() == 0`, matching `guest/filesystem/service_test.go:583`.

`Stat` reports the `lstat` metadata of the target. A missing target returns `NotFound` with the
existing `file %q not found` message. A denied target `lstat`, including `PermissionDenied` from a
`0111` parent in a confined process without `CAP_DAC_OVERRIDE` and `CAP_DAC_READ_SEARCH` (including
root in default Substrate actors), returns `PermissionDenied` (`permission denied stating %q`). Any
other `lstat` failure, including `ELOOP`, returns `Internal` (`failed to stat file %q: %v`).

`ListFiles` requires the target `lstat` to be a directory. A missing root or target returns
`NotFound` with the existing `file %q not found` message. A regular file, FIFO, socket, device, or
symlink returns `InvalidArgument` (`path %q is not a directory`). That includes a symlink to a
directory and an escaping leaf symlink to a directory. A denied target `lstat` or directory read
returns `PermissionDenied` (`permission denied listing %q`). Other target `lstat` failures return
`Internal` (`failed to stat directory %q: %v`).

After a directory `lstat`, `ListFiles` opens the directory without following a symlink. Confined
code uses `root.OpenFile` with read-only and directory flags, then compares `f.Stat()` with the
`lstat` result using `os.SameFile`. A mismatch returns `InvalidArgument`
(`path %q is not a directory`). The open alone is not trusted because Go's `O_NOFOLLOW` on a
root-opened path still follows an in-root symlink. Unconfined code opens with
`O_RDONLY|O_DIRECTORY|O_NOFOLLOW` and applies the same `os.SameFile` check. If that post-`lstat`
open fails, `isPathEscape` maps to `deniedPath` (`PermissionDenied`), `ENOTDIR` maps to
`InvalidArgument` (`path %q is not a directory`), `os.ErrNotExist` maps to `NotFound`
(`file %q not found`), permission errors map to `PermissionDenied` (`permission denied listing %q`),
and other failures map to `Internal`. `TestGL5ListFilesPathErrors` covers an unconfined FIFO and an
unconfined symlink to a directory.

### ListFiles filtering, ordering and pagination

- `ListFiles` returns direct children only. It omits `.` and `..` and does not recurse.
- The directory is read with chunked `f.Readdirnames(n)` calls. The code checks `ctx.Err()` before
  each chunk and before each selected metadata lookup. A cancelled or expired context returns
  `status.FromContextError(ctx.Err()).Err()`, yielding `Canceled` for `context.Canceled` and
  `DeadlineExceeded` for `context.DeadlineExceeded`. `TestGL5ListFilesPathErrors` checks both codes
  with `status.Code`.
- The scan keeps at most the lexicographically smallest `effectiveLimit+1` matching names after the
  cursor in a bounded max-heap. It never sorts or buffers the whole directory. Metadata lookup runs
  only for the first `effectiveLimit` of those selected names. The selected names are sorted by
  ascending bytewise `name` before building the response. `next_page_token` is empty unless
  `effectiveLimit+1` names matched; when it is non-empty, its cursor is the last of the first
  `effectiveLimit` selected names, matching the lookahead rule in `internal/apiservice/labels.go`.
- Each selected entry's metadata comes from a lookup against the opened target directory, not from
  the sandbox root or process working directory. The implementation either calls `fstatat` with
  `AT_SYMLINK_NOFOLLOW` on the opened directory descriptor `f`, or calls `lstatAt` on
  `filepath.Join(resolvedPath, name)` while `root` stays open; `openFileAt` closes `root`, so the
  handler must keep its own root open for the scan. Unconfined mode looks up the joined target path.
  Symlink entries, including dangling symlinks, are `FILE_TYPE_SYMLINK` with the link's own metadata
  and are never followed. Directories are `FILE_TYPE_DIRECTORY`, regular files are `FILE_TYPE_FILE`,
  and other entries are `FILE_TYPE_OTHER`. `TestGL4ListFilesEntriesSortedAndUnfollowed` covers a
  subdirectory entry whose name matches a root-level filename. `TestGL5ListFilesPathErrors` covers a
  mid-scan directory swap to an escaping symlink and expects `PermissionDenied`.
- `os.ErrNotExist` on entry metadata means the entry vanished during the scan. The code skips the
  entry in both modes. A page can hold fewer than `limit` entries. Skipped entries do not by
  themselves produce a non-empty token. An empty page can carry a non-empty token only when
  `effectiveLimit+1` matching names existed, because the cursor already moved to the last of the
  first `effectiveLimit` selected names. `TestGL5ListFilesPathErrors` covers all entries vanishing
  both with and without a lookahead entry. `isPathEscape` on entry metadata lookup maps to
  `deniedPath` (`PermissionDenied`), not `Internal`. Denied entry metadata (`os.ErrPermission`)
  returns `PermissionDenied` (`failed to read metadata for %q: %v`). Other entry metadata failures
  return `Internal` (`failed to read metadata for %q: %v`).
- Any directory entry name that is not valid UTF-8 returns `FailedPrecondition`
  (`directory %q contains a non-UTF-8 entry name`). The scan checks every encountered name before
  pattern filtering, so an invalid name fails the call even when the pattern excludes it. The rule
  applies in confined and unconfined mode.
- `pattern == ""` matches every entry. Otherwise the guest validates the pattern with `path.Match`
  syntax and matches `path.Match(pattern, entryName)` against the bare entry name. `path.Match`
  treats `a/b` as matching nothing because entry names contain no `/`. `**` behaves like `*` and
  does not recurse. A malformed pattern or one longer than 4096 bytes returns `InvalidArgument`
  after the path checks and before the directory `lstat`, even when the directory is empty or
  missing. There is no hidden-file exclusion. Names starting with `.` are returned and `*` matches
  them.
- Filtering happens before pagination. A response contains only matching entries. In an unchanged
  directory, a page is empty with `next_page_token == ""` when nothing matches, and
  `next_page_token` is non-empty only when at least one matching entry follows the page.
- `limit` is the page size. `0` means the server default `100`. Values above `1000` are capped at
  `1000` and not refused, matching `ListEnvironments` page sizing in this API. A negative `limit`
  returns `InvalidArgument` before the directory `lstat`.
- `page_token` is opaque to callers. The server token is stateless and stores the cursor name plus a
  SHA-256 digest of length-prefixed resolved `path` (as returned by `resolveAndValidatePath`) and
  `pattern` strings. The digest keeps the token well below the 8192-byte cap even with a 4096-byte
  pattern and a deep path (about 383 compact base64 bytes or 419 JSON base64 bytes). It survives
  environment suspend, resume and guest restart, and the server keeps no directory state. An empty
  token starts at the first matching entry. A non-empty token resumes at the first matching name
  strictly greater than the cursor name. A malformed token, a token longer than 8192 bytes, or a
  token reused with a different resolved `path` or `pattern` returns `InvalidArgument` before the
  directory `lstat`. Unconfined path aliases such as `"."` and an absolute path to the same
  directory have different resolved path strings, so a token from one is rejected with the other.
  `TestGL8ListFilesPageToken` round-trips a 4096-byte matching pattern and a deep path.
- In an unchanged directory, following tokens yields every matching entry once in sorted order with
  no gaps. Concurrent changes keep the name cursor. Entries deleted at or before the cursor do not
  affect later pages. Entries added at or before the cursor are not returned. Entries added after
  the cursor can be returned on a later page. Deleting all remaining entries produces an empty page
  with `next_page_token == ""` when fewer than `effectiveLimit+1` matching names remain. An empty
  page can carry a non-empty token only when the lookahead rule above sets one.
  `TestGL5ListFilesPathErrors` covers all entries vanishing both with and without a lookahead entry.
  A caller can change `limit` between pages.

Validation order is deterministic: lexical path checks, negative `limit`, pattern length and syntax,
token decoding and binding, then root open, `root.Lstat`, directory open and scan.

### Proxy and authorization

`internal/apiservice` adds unary `Stat` and `ListFiles` handlers that forward through
`s.guestSession`. `envFromContext` requires a non-empty `x-env-id` and returns `InvalidArgument`
when it is missing or empty. `x-env-atespace` is optional. `envFromContext` uses the default
`ate-env` when `x-env-atespace` is absent or empty and passes any other value through. DNS-label
validation of the atespace belongs to `Authorizer.check` when the authz policy is enabled.
`authzRules` adds `guestRule` entries for `FileSystemService_Stat_FullMethodName` and
`FileSystemService_ListFiles_FullMethodName`. The rules reuse the metadata-based atespace and
environment resolver used by the existing filesystem RPCs. `TestCA8EveryMethodHasAuthzEntry`
requires an entry for every served method. `TestGL9ProxyStatAndListFiles` covers the default
atespace case.

Both RPCs are read-only and idempotent, like `GetProcess` and `ResizeProcess`. Under
`-reactive-wake`, each handler calls `guestSession` with `forceWake=false`. Each handler calls the
returned `closeFn()` after every first RPC, including success and failure, matching
`callProcessUnary` and `ResizeProcess`; the retry call's `closeFn` (for example `closeFn2()`) is
also called after that RPC. Under `-router-pool-size > 0`, `closeFn` is a no-op, so handlers must
never call `conn.Close()` directly. On every live-context `Unavailable`, the handler calls
`evictOnGuestUnavailable` (`WF-12`). On a fast-path `Unavailable`, it calls
`fastPathUnavailableStateErr` before retrying (`WF-15`). That returns `FailedPrecondition` with the
`ate-env-start-failure: crashed` trailer for `CRASHED`, and `NotFound` for `DELETING` or a missing
actor. Otherwise it retries once with `guestSession(..., true)` (`forceWake=true`, `WF-11`). A retry
that returns `Unavailable` also evicts the cache entry. A cold call with `fastPath == false` returns
`Unavailable` without replaying. The implementation updates the `WF-11` and `WF-15` rows in
`docs/plans/ate-env-api/acceptance-criteria.md` and the replay list in
`docs/security/threat-model.md`.

Guest responses and status codes pass through unchanged, including `Unimplemented` from an older
guest. The proxy enforces no response size cap. Router dials use grpc-go's default 4 MiB receive
limit. The guest `limit` cap of 1000 does not protect the proxy from an untrusted guest that sends
more, and an oversized response fails with `ResourceExhausted`.

### Clients

- `clients/python` (`ate_env_rl`) adds public `FileType(enum.IntEnum)` with `UNSPECIFIED = 0`,
  `FILE = 1`, `DIRECTORY = 2`, `SYMLINK = 3`, `OTHER = 4`. Unknown enum values from a guest map to
  `FileType.UNSPECIFIED`, matching existing enum converters. It adds frozen dataclass
  `FileEntry(name, size, modified, mode, type)` with timezone-aware UTC `datetime` `modified`, and
  frozen dataclass `FilePage(entries: tuple[FileEntry, ...], next_page_token: str = "")`. All are
  exported from `ate_env_rl`. `async Env.stat(path) -> FileEntry` and
  `async Env.list_files(path, *, pattern="", limit=0, page_token="") -> FilePage` call the new RPCs
  with `self._metadata()` and no `timeout` parameter, matching `read_file` and `write_file`. `limit`
  is clamped to int32 like `list_environments`, so negative values reach the server and raise
  `InvalidArgumentError`. Unset `modified` maps to the Unix epoch UTC. Valid timestamps map to UTC
  `datetime` with nanoseconds truncated to microseconds (`nanos // 1000`). Any invalid or
  out-of-range `Timestamp` raises `SandboxProtocolError`: the client catches every `ValueError` from
  `Timestamp.ToDatetime`, including `nanos` outside `0..999_999_999` and seconds outside the Python
  `datetime` range. The test includes `nanos=-1` and `nanos=1_000_000_000`. An absent
  `StatResponse.entry` raises `SandboxProtocolError`. gRPC `NotFound`, `InvalidArgument`,
  `PermissionDenied` and `FailedPrecondition` map through `map_rpc_error` to the existing error
  classes, and `Unimplemented` maps to `RpcError` with `StatusCode.UNIMPLEMENTED`. Existing
  `read_file`, `read_file_bytes` and `write_file` keep their signatures and behavior.
- `clients/go` adds `Env.Stat(ctx, path string) (*ateenvv1alpha.FileEntry, error)` and
  `Env.ListFiles(ctx, req *ateenvv1alpha.ListFilesRequest) (*ateenvv1alpha.ListFilesResponse, error)`.
  Both send environment metadata through `withEnv`. `Env.ListFiles` replaces a nil `req` with
  `&ateenvv1alpha.ListFilesRequest{}`. Both return proto results unchanged and map errors through
  `fromGRPCError` to the existing `ErrNotFound`, `ErrInvalidArgument`, `ErrPermissionDenied` and
  `ErrFailedPrecondition` sentinels with the gRPC status kept in the chain. `Unimplemented` stays
  wrapped with `"env: %w"` and `status.Code(err)` reports `codes.Unimplemented`. An absent
  `StatResponse.entry` returns nil and a non-nil error stating the response has no entry. Existing
  file methods are unchanged.
- Both clients emit INTERNAL spans for the new operations with the existing file-operation
  attributes: Python `ate_env_client.stat` and `ate_env_client.list_files`; Go
  `<TraceServiceName>.stat` and `<TraceServiceName>.list_files`. Go uses `tracer.start` rather than
  `startRPC`, because these are `FileSystemService` calls and `startRPC` adds `EnvironmentService`
  `rpc.*` attributes. Each span carries `ate.actor.name` (the environment ID), `ate.atespace` and
  `ate_env.file.path`. Both clients omit `ate_env.file.path` when the path argument is empty. Python
  `stat` and `list_files` call `_record_env_fault` on failure like `read_file` and `write_file`.
  `CLIENT_FAULT_OPERATIONS` grows from 14 to 16 values with `stat` and `list_files`. The
  implementation updates `AC-25.2`, `AC-25.4`, and the `AC-17.1` operation list in
  `docs/plans/telemetry/acceptance-criteria.md`, plus `docs/plans/telemetry/interfaces.md`,
  `docs/plans/telemetry/properties.md`, `docs/observability.md`, `clients/python/README.md` and
  `CHANGELOG.md`. The three fault-operation pin tests are
  `test_fault_tier_accounting_properties_ac27` in `test_observability.py`,
  `test_fleet_and_client_fault_metrics_closed_labels_ac25` in `test_telemetry_metrics.py`, and
  `test_direct_caller_acquire_and_handle_fault_spans_and_metrics_ac25` in
  `test_telemetry_tracing.py`; update their expected operation sets, oracle outcomes, comments, and
  exercised calls from 14 to 16. Extend `_build_p25_outcome`, `_OUTCOME_KINDS` and
  `_P25_EXPECTED_PAIRS` in `test_observability.py` so its closed-label equality check covers both
  new operations. Shared span vectors are added to `proto/testdata/client-parity/spans.json`. Go
  adds `stat` and `list_files` to `SpanOperationsForTest`; Python adds them to
  `SHARED_SPAN_OPERATIONS`; both parity test dispatches handle the new operations. `TestSpansParity`
  and `test_spans_parity` cite `GL-12` in their doc comments, and `test_spans_coverage` covers the
  additions. No new metric families are added.
- Out of scope: `SandboxHandle` and `RuntimeGuestHook`, the `ate-env` CLI, `internal/mcp`, recursive
  traversal, watch/streaming semantics, a follow-symlink option, and alternative sort orders. `Stat`
  and `ListFiles` always inspect the final component with `lstat`.

### Compatibility

The new RPCs and messages are additive. Existing `ReadFile` and `WriteFile` requests and responses
are unchanged. An older `ate-env-api` does not register the new methods and returns `Unimplemented`.
A newer API in front of an older guest returns the guest's `Unimplemented`. Clients surface that
error as described above with no shell fallback. There is no feature advertisement for these RPCs in
this plan. Callers can use `GetServerInfoResponse.features` only when a later plan adds one.

## Pull requests

1. These acceptance criteria.
2. Implementation in one PR (issue #8 asks for the Python client in the same PR as the RPCs): proto
   additions with regenerated Go and Python stubs (`buf generate`, `make python-protos`),
   `guest/filesystem` `Stat` and `ListFiles` with tests named by `GL-1` to `GL-8`,
   `internal/apiservice` proxy handlers and `authzRules` with `GL-9`, Go and Python clients with
   `GL-10` to `GL-12`, Python fakes and tests, `proto/testdata/client-parity/spans.json`, and the
   updated `HB-49` and `UA-2` regexes and tests in
   `integrations/harbor/src/ate_env_harbor/environment.py`,
   `integrations/harbor/tests/test_environment.py`,
   `integrations/uni-agent/src/uni_agent_substrate/provider.py` and
   `integrations/uni-agent/tests/test_provider.py`. The integrations add regexes and file-operation
   passthrough for the new internal, permission, invalid-argument, and `FailedPrecondition` guest
   filesystem formats. Both regex pin tests (`test_hb49_guest_filesystem_regexes_match_service_go`
   and `test_ua2_guest_filesystem_regexes_match_service_go`) replace `%q` and `%v` for
   `InvalidArgument` formats before matching, guard the trailing-newline check for `InvalidArgument`
   formats when `%v` appears (as `test_environment.py:2510` already does for `PermissionDenied`),
   and scan `codes.FailedPrecondition` formats. The PR also updates `docs/api.md`,
   `docs/observability.md`, `clients/python/README.md`,
   `docs/plans/go-client-parity/parity-matrix.md`, `docs/plans/telemetry/interfaces.md`,
   `docs/plans/telemetry/acceptance-criteria.md` (`AC-17.1`, `AC-25.2`, `AC-25.4`),
   `docs/plans/telemetry/properties.md`, `docs/plans/ate-env-api/acceptance-criteria.md` (`WF-11`,
   `WF-15`), `docs/plans/harbor/acceptance-criteria.md` (`HB-49`),
   `docs/plans/uni-agent/acceptance-criteria.md` (`UA-2`), `integrations/harbor/README.md`, root
   `README.md`, `docs/security/threat-model.md` and `CHANGELOG.md`. The threat-model update is
   required and adds the new RPCs and their reactive-wake replay list entries. Prettier ignores
   `docs/api.md`, `docs/observability.md`, `clients/python/README.md`, `CHANGELOG.md`, root
   `README.md` and `docs/security/threat-model.md` (6 of the 10 docs listed in the review); the two
   integration READMEs are also ignored, so `make verify-docs` does not check their content or
   formatting. The PR includes manual review of the ignored docs and runs `make verify-docs` for the
   rest. PR #396 merged onto `main` at `bf485b8` and changed `guest.proto`,
   `guest/filesystem/service.go`, `HB-49`, `UA-2` and the threat model. This PR builds on that
   merged state. The PR marks the rows it meets with its number.
