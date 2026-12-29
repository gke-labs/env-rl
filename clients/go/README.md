# Go client: package `env` (`github.com/agent-substrate/env/clients/go`)

The Go client library for the Agent Substrate Environment API provides a programmatic interface to
lifecycle and guest operations.

## Install

The module path is a separate decision (README D8 of the Go client parity plan). Until it is made,
`github.com/agent-substrate/env` on the public proxy resolves to the previous repository, so point
the module at this repository with a `replace` directive.

`github.com/gke-labs/env-rl` is a public repository, so `go` resolves it through `proxy.golang.org`
like any other module (Go 1.27 or later):

```bash
go mod edit -replace github.com/agent-substrate/env=github.com/gke-labs/env-rl@main
go mod tidy
```

Check the pseudo-version that `go mod tidy` writes in the `replace` line against the current `main`.
A `GOPRIVATE=github.com/ai-on-gke/*` setting from the previous private repository
(`ai-on-gke/sandboxenv-rl`) is no longer needed.

`go mod tidy` pins `@main` to a pseudo-version. To build against a local clone instead, use
`go mod edit -replace github.com/agent-substrate/env=/path/to/env-rl`.

## Connect

The snippets below use these two imports:

```go
import (
	envclient "github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
)
```

A single `Client` multiplexes concurrent operations. Programs create one client, share it, and close
it on shutdown. You provide `Endpoint` in `ClientOptions`: an `https://` endpoint dials TLS with the
system roots, and an `http://` endpoint or a bare `host:port` dials plaintext. `TLSConfig` sets the
roots, the expected server name and a client certificate of an `https://` endpoint, and is an error
with a plaintext one. `AuthToken` sends a static bearer token, and `AuthTokenFile` reads the trimmed
token from a file at construction and reloads it when the file's stat changes (for example a
kubelet-projected ServiceAccount token). Writers must replace the file atomically (as kubelet does)
rather than truncating and rewriting in place: truncating in place can make concurrent RPCs fail
with an empty-file error, and an in-place rewrite that keeps both the size and the modification time
is missed. If a reload fails, the cached token is cleared and the RPC fails locally without reaching
the server (gRPC `Unauthenticated` wrapping the file error on a dialed connection, or the file error
directly on `GRPCConn`). Setting both `AuthToken` and `AuthTokenFile` is an error at construction.
Other fields include `GRPCConn`, `Connections`, `DialOptions`, `TracerProvider`, `TraceServiceName`,
and `MetricsRegisterer`. `Connections` dials that many connections to `Endpoint` and hands them out
round robin; a Kubernetes Service balances per connection, so use at least as many as `ate-env-api`
has replicas when many environments are in flight. `DialOptions` are added to every connection the
client dials.

```go
client, err := envclient.NewClient(envclient.ClientOptions{
	Endpoint: "localhost:7777",
})
if err != nil {
	panic(err)
}
defer client.Close()
```

## Create an environment

The `Client` lifecycle methods operate on environments. You can `Create` an environment and get an
`Env` handle. The `Env` struct exposes `ID`, `Info`, `Probe`, `IsAlive`, and `Atespace` methods.
Other lifecycle operations include `Get`, `List`, `SetTimeToLive`, `Fork`, `ForkWithSnapshot`,
`CreateSnapshot`, `GetSnapshot`, `ListSnapshots`, `DeleteSnapshot`, `SetSnapshotTimeToLive`,
`SetEgressPolicy`, `GetEgressPolicy`, `CheckEgress`, `Probe`, `ServerInfo`, `EnsureImageTemplate`,
`ListPlacementDomains`, `WarmImage`, `CheckImagePull`, and `MintPortCapability`. `Env.Probe` and
`Env.IsAlive` check liveness without waking a suspended environment and track the first non-empty
actor `uid` and `guest_boot_id` seen on the handle. `Environment.GetCrashReason()` returns the
control-plane crash message when `Status` is `ENVIRONMENT_STATUS_CRASHED`, and an empty string
otherwise. `NewClient` sets a 32 MiB per-message gRPC max receive size for every RPC on dialed
connections (including streams) so a full 1,000-item `List` page of crashed environments succeeds; a
caller-supplied `GRPCConn` keeps its own receive limit (4 MiB by default in gRPC).

```go
env, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "dev1"})
if err != nil {
	panic(err)
}
fmt.Println(env.ID())
```

## Ask about an image before creating from it

`ImageStatus` reports the status of an image.

```go
status, err := client.ImageStatus(ctx, &ateenvv1alpha.GetImageStatusRequest{RootfsImage: "ubuntu:22.04"})
if err != nil {
	panic(err)
}
fmt.Println(status.GetGolden())
```

## Run shell commands

The `Shell` method executes a shell command. The `Run` method accepts a `ShellRequest` with options
like `Poll` and `WaitForOutputEOF`. The response includes `Duration` and `TimedOut`. Set
`WaitForOutputEOF: true` (or `StartProcessRequest.WaitForOutputEof` on `StartProcess`) to wait until
stdout and stderr reach EOF before reporting exit on a non-PTY process instead of stopping after the
guest's output exit grace (250 ms by default). The EOF wait is bounded by `Timeout` (or the guest's
default process timeout when zero), floored at the output exit grace after the leader exits, and
unbounded when both timeouts are zero. While waiting, the process keeps its concurrency slot and a
background child holding stdout or stderr open delays return until it closes them or the timeout
expires; on timeout detach, `TimedOut` stays `false`, `ExitCode` keeps the leader's exit code, and
surviving children stay alive. Older `ate-env-api` servers and older guest snapshots reject
`WaitForOutputEOF: true` with non-retryable `ErrInvalidArgument` (`Retryable` returns `false`).

When the output stream breaks while the command runs (the router's five-minute route timeout, a
suspend and resume, an `ate-env-api` restart), `Run` reopens it from the bytes it has received, so
the output has no gap and no repeated byte. It retries `Unavailable`, `DeadlineExceeded`,
`Internal`, `Aborted`, `Canceled` and `Unknown` up to 11 attempts in a row that deliver no message,
waiting 50 ms doubling to 2 s with ±20% jitter, and ends each stream itself 4 minutes after the
open, once its response headers have arrived. `ate-env-api` sends them once the guest stream opens.
An `ate-env-api` from v0.3.0 or earlier sends them with the first message, so there a silent stream
has no 4-minute window, and a silent command (or `Process.Wait` or `Process.Attach`) fails after 11
route timeouts (55 minutes by default). `ShellRequest.Poll` has no such limit. It never resumes a
`StartError`, a closed `Client` or your own cancel or deadline, and never resends `StartProcess`. A
reopen wakes a suspended environment, so cancel the `Run` before you suspend on purpose, and bound
the call with a context deadline. If the guest no longer has the process (a cold boot on resume, or
the retention of exited processes ran out), `Run` returns a `*ProcessLostError` that matches
`ErrNotFound` and is `Retryable`. The exec span records the reopens after a failure as
`ate_env.output_resumes`.

```go
resp, err := env.Shell(ctx, "ls -l")
if err != nil {
	panic(err)
}
fmt.Println(resp.Stdout)
```

## Run background processes and stream output

You can start a background process with `StartProcess`. `Env.Process` and `Env.FindProcess` retrieve
an existing process. The `Process` handle exposes `Wait`, `Attach`, `Info`, `Kill`, `Signal`,
`Resize`, `Output`, and `Stdin`. `Wait`, `Kill` through it, and `Attach` resume a broken stream as
`Run` does. `Output` returns every failure to you: pass the bytes you received as the offsets of a
new call to resume it. For a PTY, set `Tty` in the `StartProcessRequest` (an
`&ateenvv1alpha.TTY{Rows: 24, Cols: 80}` gives the initial size), then call `Resize` when the
terminal changes size, or drive the session with `Attach`.

```go
proc, err := env.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
	Command: []string{"sleep", "60"},
})
if err != nil {
	panic(err)
}

p, err := proc.Wait(ctx)
if err != nil {
	panic(err)
}
fmt.Println(p.GetExitCode())
```

`Process.Attach` runs an interactive session with `AttachOptions` (`Stdin`, `Stdout`, `Stderr`, and
`Resize` of `TerminalSize`) until the process exits, and returns the exit `Process`. It follows
output from offset 0 with the same resume loop, 4-minute window, and 11-attempt budget as `Run`. For
a process without a TTY, `Stderr` receives stderr and resumes from its own offset. A nil `Stdout` or
`Stderr` discards that stream while still advancing its offset. A write error on `Stdout` or a
non-nil `Stderr` stops `Attach` without reopening and returns that error. `Attach` opens
`WriteProcessInput` lazily on the first read, rotates it with `CloseAndRecv` before the next read
once the 4-minute window has passed, and drops any open input stream on a resumable output failure.
Input is sent at most once: a failed send drops that stream without resending its bytes, and the
next read opens a new stream. When an idle input stream is cut and the window has passed before the
next read, rotation opens a new stream and delivers that read. When a stream is cut inside the
window without a resumable output failure, reads sent before the window passes can be lost until a
failed send drops the stream. At `io.EOF` from `Stdin`, `Attach` sends `close` (retrying a
close-only message on resumable failures and disconnect drops within the 11-attempt budget, without
resending data bytes) and keeps following output. A non-EOF read error stops reading `Stdin` and
closes any open input stream without sending `close`. Each `TerminalSize` from `Resize` is clamped
to 65535. A resumable output failure cancels any in-flight `ResizeProcess`. After a stream reopened
following a resumable failure delivers its response headers or first message, `Attach` cancels any
`ResizeProcess` still in flight and resends the latest size. Input and resize errors alone never end
`Attach`. Cancelling `ctx` stops all three pumps and returns the context error. Writes to `Stdout`
and `Stderr` are synchronous, so a blocked `Write` delays return until the caller unblocks the
writer. If that `Write` returns an error, `Attach` returns the write error. A blocked `Read` on
`Stdin` can outlive `Attach`, and bytes returned after `Attach` ends are discarded. Serialize
`Attach` per process: two concurrent calls on the same process are undefined behavior. `Attach`
opens a Go-only `attach` span that records `ate.actor.name`, `ate.atespace`, `ate_env.exit_code` on
exit, `ate_env.timed_out` when the guest reports it, and `ate_env.output_resumes` when above zero.

```go
resize := make(chan envclient.TerminalSize, 1)
exit, err := proc.Attach(ctx, envclient.AttachOptions{
	Stdin:  os.Stdin,
	Stdout: os.Stdout,
	Resize: resize,
})
if err != nil {
	panic(err)
}
fmt.Println(exit.GetExitCode())
```

## Feed stdin and send signals

The `Stdin` method provides an `io.WriteCloser` to stream input. `Signal` sends a signal to the
process.

```go
w, err := proc.Stdin(ctx)
if err != nil {
	panic(err)
}
if _, err := w.Write([]byte("hello")); err != nil {
	panic(err)
}
if err := w.Close(); err != nil {
	panic(err)
}
```

## Read and write files

The client streams file contents directly. Methods include `ReadFile`, `WriteFile`, and
`WriteFileAt`.

```go
rc, err := env.ReadFile(ctx, "/etc/os-release")
if err != nil {
	panic(err)
}
defer rc.Close()
data, _ := io.ReadAll(rc)
fmt.Println(string(data))
```

## Suspend and delete

You suspend an environment with `Suspend` or `SuspendLocal`, and delete it with `Delete`. Both
`Client` and `Env` expose these methods.

```go
err := client.Suspend(ctx, envclient.DefaultAtespace, "dev1")
if err != nil {
	panic(err)
}
```

## Limit what an environment can reach

Set `EgressPolicy` in the request of `Create`: each rule allows `Http`, `Https` (intercepted, the
image must trust the egress gateway CA) or `TlsPassthrough` to hostnames and ports, and a policy
with no rules denies all egress. Without it, the server writes its default policy when it has one
(feature `default_egress_policy`), and else Substrate denies all egress. `SetEgressPolicy`, on
`Client` and on `Env`, replaces the policy without waking the environment, and `GetEgressPolicy`
(`Env.EgressPolicy`) reads it, with the port defaults applied. Check the feature `egress_policy` in
`ServerInfo` first: an older server refuses the field and the calls.

`SetEgressPolicy` returns once the policy is written. With the option `WaitForEnforcement()`, it
returns once the access the change removes is enforced for DNS and has had time to expire from the
egress gateway's cache, and the response's `Enforcement` lists the hostnames the server probed and
the time it waited. The server checks DNS: each removed hostname without a wildcard answers NXDOMAIN
inside the environment. It does not check connections. For them it waits `max(TTL + 5s, 7s)` after a
write that removes access, or after the old policy's last update when it was updated after its
create, with the operator's `--egress-policy-cache-ttl` as TTL (15 seconds with the default). That
covers new connections when the flag matches the gateway. The probes do not wake a suspended
environment: on an environment that is not running, the wait rests on the time condition alone and
confirms no DNS answer. `Enforcement.ProbedHostnames` lists the hostnames the server sent to the
guest: none when the environment was not running, and each answered NXDOMAIN unless the environment
stopped running during the wait. The client adds no deadline: the server ends the wait at 60
seconds, or 1 second before the caller's deadline, with `codes.DeadlineExceeded`. When the server
probes, the error for a guest that predates `NetworkService` wraps `ErrFailedPrecondition`. The
policy stays written in both cases. A second call with the same policy probes nothing and still
waits out the time condition of the first, so check DNS with `CheckEgress`. Connections opened
before the change stay open: run a phase that must have none in a new environment created with the
narrower policy. Check the feature `egress_policy_wait` first: an older server refuses the option
with `ErrInvalidArgument`.

`CheckEgress` (on `Client` and on `Env`) resolves hostnames from inside the environment and returns
one `EgressHostCheck` per hostname. `Nxdomain` means that the policy blocks the name, or that the
name does not exist. It checks DNS only, and it wakes a suspended environment. A server that
predates it answers `codes.Unimplemented`, and a guest that predates it `ErrFailedPrecondition`.

```go
allow := &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{{
	Protocol: &ateenvv1alpha.EgressRule_TlsPassthrough{TlsPassthrough: &ateenvv1alpha.TlsPassthroughRule{
		Hostnames: []string{"pypi.org", "files.pythonhosted.org"},
		Ports:     &ateenvv1alpha.Ports{Numbers: []int32{443}},
	}},
}}}
env, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "dev3", EgressPolicy: allow})
if err != nil {
	panic(err)
}
// Close the network for a verifier phase, and wait until it is closed.
resp, err := env.SetEgressPolicy(ctx, &ateenvv1alpha.EgressPolicy{}, envclient.WaitForEnforcement())
if err != nil {
	panic(err)
}
fmt.Println(resp.GetEnforcement().GetProbedHostnames(), resp.GetEnforcement().GetWaited().AsDuration())
```

## Give an environment a deadline

Set `TimeToLive` in the request of `Create`: the server deletes the environment after its create
time plus that value, in any status, also while it is suspended. `SetTimeToLive`, on `Client` and on
`Env`, moves the deadline, counted from the call, and removes it with zero. `Get` reports the
deadline as `ExpireTime`. The server must run with the environment store
(`--environment-store=configmaps`, feature `time_to_live` in `ServerInfo`). Without it, a time to
live fails with `ErrFailedPrecondition` and nothing is created or changed.

```go
env, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
	Id:         "dev2",
	TimeToLive: durationpb.New(5 * time.Minute),
})
if err != nil {
	panic(err)
}
info, err := env.SetTimeToLive(ctx, time.Hour) // one hour from now
if err != nil {
	panic(err)
}
fmt.Println(info.GetExpireTime().AsTime())
```

## Label and filter environments

Set `Labels` in `CreateEnvironmentRequest` to attach up to 32 immutable key/value labels (keys 1–63
bytes of printable ASCII `0x20..0x7e`, values at most 256 bytes of valid UTF-8), and pass
`LabelSelector` to `List` to filter by exact equality in ascending environment ID order.
`Environment.GetLabels()` returns the labels from `Create`, `Get`, `List`, and `SetTimeToLive`. The
server must run with the environment store (`--environment-store=configmaps`, feature `labels` in
`ServerInfo`); without it, setting `Labels` or `LabelSelector` fails with `ErrFailedPrecondition`.

```go
serverInfo, err := client.ServerInfo(ctx)
if err != nil {
	panic(err)
}
if !slices.Contains(serverInfo.GetFeatures(), "labels") {
	panic("server does not support labels")
}

env, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
	Id:     "dev-labeled",
	Labels: map[string]string{"run": "r1", "stage": "train"},
})
if err != nil {
	panic(err)
}
got, err := env.Info(ctx)
if err != nil {
	panic(err)
}
fmt.Println(got.GetLabels())

page, err := client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
	LabelSelector: map[string]string{"run": "r1"},
})
if err != nil {
	panic(err)
}
fmt.Println(len(page.GetEnvironments()), page.GetNextPageToken())
```

## Fork an environment

`Fork` copies one environment 1 to 64 times. The server suspends the source locally, tags its
snapshot and creates each copy from the tag, so every copy resumes from the source's memory and
files. Copies are born suspended and wake on their first call, and the source wakes on its next
call. A failed copy deletes the others and the tag (a delete that fails is logged by the server and
leaves that copy). Copies get no labels and no deadline from the source. Each copy gets the rules of
the source's egress policy; a source with no policy gives copies with none, and Substrate denies all
their egress. With `Connections` above one, each copy gets its own connection, round robin, as from
`Client.Env`. Check `ServerInfo` for the feature `fork_environment` first.

When `ServerInfo` lists `snapshots`, `CreateSnapshot`, `GetSnapshot`, `ListSnapshots`, and
`DeleteSnapshot` manage named snapshots in an atespace. `Create` accepts `SourceSnapshot` (mutually
exclusive with `Template` and `RootfsImage`). `Fork` and `ForkWithSnapshot` accept `SourceSnapshot`
to fork directly from a saved snapshot without suspending or tagging a source (copies get the
server's default egress policy when configured, or deny-all otherwise), or `SnapshotId` with `Id` to
keep the created tag under a chosen name. `ForkWithSnapshot` returns a `*ForkResult` with both
`Environments` and `SourceTag`. Without `Force`, `DeleteSnapshot` refuses a borrowed snapshot when
the server's environment store is off, and marks the snapshot `SNAPSHOT_STATUS_DELETING` for
deferred cleanup after a 60 s grace window once borrowers drain when
`--environment-store=configmaps` is on. With `Force` true, it deletes the tag directly. When
`ServerInfo` also lists `snapshot_policy`, `CreateSnapshot` accepts `Labels` and `TimeToLive`,
`ListSnapshots` accepts `LabelSelector` (paging in ascending snapshot ID order), `Fork` and
`ForkWithSnapshot` accept `SnapshotTimeToLive` alongside `SnapshotId`, and `SetSnapshotTimeToLive`
sets or clears a snapshot's deadline.

```go
copies, err := env.Fork(ctx, 4) // ids "<id>-<6 hex>-0" to "-3"
if err != nil {
	panic(err)
}
_, err = client.Fork(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
	Id:       "dev1",
	IdPrefix: "dev1-branch",
	Count:    2,
})
```

## Warm the nodes of a worker pool before a run

The `WarmImage` method prepares worker nodes. It invokes a callback for each probe.

```go
_, err := client.WarmImage(ctx, &ateenvv1alpha.WarmImageRequest{
	RootfsImage: "ubuntu:22.04",
}, func(probe *ateenvv1alpha.WarmProbe) {
	fmt.Println(probe.GetNode())
})
if err != nil {
	panic(err)
}
```

## Handle errors

The environment wakes on the first guest call. A failed wake produces a `*StartError`, which
`errors.As` unpacks. The `Retryable` function checks if a fresh environment can succeed.

Other errors wrap one of five sentinels, which `errors.Is` matches: `ErrNotFound`,
`ErrProcessExited`, `ErrInvalidArgument`, `ErrPermissionDenied`, and `ErrFailedPrecondition`. The
gRPC status stays in the chain, so `status.Code(err)` (`google.golang.org/grpc/status`) still
reports the code.

```go
_, err := env.Shell(ctx, "ls")
var startErr *envclient.StartError
if errors.As(err, &startErr) {
	fmt.Println("Start failed:", startErr.Reason)
} else if envclient.Retryable(err) {
	fmt.Println("Retryable error")
}

_, err = client.Get(ctx, envclient.DefaultAtespace, "missing")
if errors.Is(err, envclient.ErrNotFound) {
	fmt.Println("no such environment:", status.Code(err)) // codes.NotFound
}
```

## Observability

The `ClientOptions` struct accepts `TracerProvider`, `TraceServiceName`, and `MetricsRegisterer`.
With them the client emits spans and records the Prometheus histograms
`ate_env_client_exec_seconds`, `ate_env_client_suspend_seconds`,
`ate_env_client_ready_to_first_command_seconds`, `ate_env_client_ttfi_seconds`,
`ate_env_client_grade_seconds`, `ate_env_client_read_file_seconds`, and
`ate_env_client_write_file_seconds`, each with `ate_env_client_<op>_{max,min}_seconds` gauges, the
families of the Python client. `ttfi` runs from the `Create` or `Fork` call to the first command of
the `Env` it returned. `Run` records `grade` when `ShellRequest.Phase` is `"grade"`.
`NewTracerProvider` is the OTLP default; the caller owns it and calls `Shutdown` to flush.

```go
tp, err := envclient.NewTracerProvider(ctx, "my-trainer")
if err != nil {
	panic(err)
}
defer tp.Shutdown(ctx)

client, err := envclient.NewClient(envclient.ClientOptions{
	Endpoint:          "localhost:7777",
	TracerProvider:    tp,
	MetricsRegisterer: prometheus.DefaultRegisterer,
})
```

See [docs/observability.md](../../docs/observability.md) for the collector setup and the other
components.

## Develop against a local guest daemon (no cluster)

The repository provides a local guest daemon at `examples/guest-daemon`. It serves the process and
filesystem services without a cluster:

```bash
go run ./examples/guest-daemon --listen 127.0.0.1:8090 --workspace "$(mktemp -d)"
```

```go
client, err := envclient.NewClient(envclient.ClientOptions{Endpoint: "127.0.0.1:8090"})
if err != nil {
	panic(err)
}
defer client.Close()
env := client.Env(envclient.DefaultAtespace, "anything") // the daemon ignores the routing metadata
resp, err := env.Shell(ctx, "uname -a")
```

Lifecycle calls (`Create`, `Get`, `Suspend`, `Delete`, ...) fail in this mode; only `ate-env-api`
implements them.
