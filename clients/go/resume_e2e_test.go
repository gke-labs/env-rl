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

// Kind e2e tests of the resumable exec streams (RS-30 to RS-32 of
// docs/plans/resumable-exec), which hack/ci/e2e.py runs in a phase of their
// own. They take the variables of TestE2EFullStack and skip without
// ATE_ENV_API_TARGET. TestE2ERunResumesAcrossRouteTimeout also skips without
// ATE_ENV_ROUTE_TIMEOUT, the --route-timeout that the phase set on the
// router.
package env_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// e2eSuspendTimeout bounds the wait for SUSPENDED after a Suspend.
	e2eSuspendTimeout = 180 * time.Second
	// e2eHoldSuspended is how long RS-30 keeps the environment suspended,
	// so that the timed process shows whether its timeout counts it.
	e2eHoldSuspended = 30 * time.Second
	// e2eTimedTimeout is the guest timeout of the timed process of RS-30.
	e2eTimedTimeout = 60 * time.Second
	// e2eRunTimeout bounds one Run that spans a suspend or route timeouts.
	e2eRunTimeout = 10 * time.Minute
)

// e2eAttempts records the StreamProcessOutput attempts of one client
// through a stream interceptor, and counts its StartProcess calls through a
// unary interceptor.
type e2eAttempts struct {
	mu     sync.Mutex
	ends   []e2eAttemptEnd
	starts int
	// stdout is closed when an attempt delivers its first stdout message.
	stdout chan struct{}
	once   sync.Once
}

// e2eAttemptEnd is how one attempt ended: its status (OK for an EOF), the
// messages it delivered and how long it was open. An attempt that the
// client ended itself after the exit message records nothing.
type e2eAttemptEnd struct {
	code codes.Code
	msg  string
	msgs int
	open time.Duration
}

func (e e2eAttemptEnd) String() string {
	return fmt.Sprintf("%v %q after %v and %d messages", e.code, e.msg, e.open.Round(100*time.Millisecond), e.msgs)
}

func newE2EAttempts() *e2eAttempts {
	return &e2eAttempts{stdout: make(chan struct{})}
}

func (a *e2eAttempts) dialOptions() []grpc.DialOption {
	unary := grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if method == ateenvv1alpha.ProcessService_StartProcess_FullMethodName {
			a.mu.Lock()
			a.starts++
			a.mu.Unlock()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	stream := grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		cs, err := streamer(ctx, desc, cc, method, opts...)
		if method != ateenvv1alpha.ProcessService_StreamProcessOutput_FullMethodName {
			return cs, err
		}
		if err != nil {
			a.record(err, 0, 0)
			return nil, err
		}
		return &e2eRecordedStream{ClientStream: cs, attempts: a, opened: time.Now()}, nil
	})
	return []grpc.DialOption{unary, stream}
}

// startCount returns how many StartProcess calls the client sent.
func (a *e2eAttempts) startCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.starts
}

// all returns every recorded attempt end. Run counts a resume for each of
// them: a cut, and an EOF before the exit message.
func (a *e2eAttempts) all() []e2eAttemptEnd {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.ends)
}

func (a *e2eAttempts) record(err error, msgs int, open time.Duration) {
	end := e2eAttemptEnd{code: codes.OK, msgs: msgs, open: open}
	if !errors.Is(err, io.EOF) {
		s := status.Convert(err)
		end.code, end.msg = s.Code(), s.Message()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ends = append(a.ends, end)
}

// cuts returns the attempts that ended with a status other than OK.
func (a *e2eAttempts) cuts() []e2eAttemptEnd {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(a.ends), func(e e2eAttemptEnd) bool { return e.code == codes.OK })
}

type e2eRecordedStream struct {
	grpc.ClientStream
	attempts *e2eAttempts
	opened   time.Time
	msgs     int
	ended    bool
}

func (s *e2eRecordedStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err == nil {
		s.msgs++
		if out, ok := m.(*ateenvv1alpha.ProcessOutput); ok && len(out.GetStdout()) > 0 {
			s.attempts.once.Do(func() { close(s.attempts.stdout) })
		}
		return nil
	}
	if !s.ended {
		s.ended = true
		s.attempts.record(err, s.msgs, time.Since(s.opened))
	}
	return err
}

// e2eResumeTarget returns ATE_ENV_API_TARGET, and skips without it.
func e2eResumeTarget(t *testing.T) string {
	t.Helper()
	target := strings.TrimSpace(os.Getenv("ATE_ENV_API_TARGET"))
	if target == "" {
		t.Skip("set ATE_ENV_API_TARGET=host:port of a reachable ate-env-api")
	}
	return target
}

// e2eTracedClient returns a client of target whose StreamProcessOutput
// attempts go to the returned e2eAttempts and whose spans go to the
// returned recorder.
func e2eTracedClient(t *testing.T, target string) (*env.Client, *e2eAttempts, *tracetest.SpanRecorder) {
	t.Helper()
	attempts, rec := newE2EAttempts(), tracetest.NewSpanRecorder()
	opts := e2eClientOptions(t, target)
	opts.DialOptions = attempts.dialOptions()
	opts.TracerProvider = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	c, err := env.NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient(%q): %v", target, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, attempts, rec
}

// e2eResumeEnv creates an environment of ATE_ENV_TEMPLATE in NAMESPACE with
// a client of target, waits until it serves, and deletes it when the test
// ends.
func e2eResumeEnv(t *testing.T, target string) *env.Env {
	t.Helper()
	c, err := e2eAPIClient(t, target)
	if err != nil {
		t.Fatalf("NewClient(%q): %v", target, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	atespace := ""
	if ns := strings.TrimSpace(os.Getenv("NAMESPACE")); ns != env.DefaultAtespace {
		atespace = ns
	}
	sb, err := c.Create(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id:       "goe2e-rs-" + e2eRandomHex(t, 4),
		Atespace: atespace,
		Template: e2eOptionalTemplate(os.Getenv("ATE_ENV_TEMPLATE")),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := e2eDeleteEnv(ctx, sb); err != nil && !errors.Is(err, env.ErrNotFound) {
			t.Errorf("cleanup delete of %s: %v", sb.ID(), err)
		}
	})
	e2eWaitUntilServing(t, t.Context(), sb, e2eParseReadyTimeout(t))
	return sb
}

// e2eWaitSuspended polls sb every 250 ms until it reports SUSPENDED and
// returns when it saw it. A reopen wakes the environment again (RS-J), so a
// slower poll can miss the state.
func e2eWaitSuspended(t *testing.T, ctx context.Context, sb *env.Env) time.Time {
	t.Helper()
	deadline := time.Now().Add(e2eSuspendTimeout)
	var seen []ateenvv1alpha.EnvironmentStatus
	for time.Now().Before(deadline) {
		info, err := sb.Info(ctx)
		if err != nil {
			t.Fatalf("Info(%s) while waiting for SUSPENDED: %v", sb.ID(), err)
		}
		st := info.GetStatus()
		if st == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED {
			return time.Now()
		}
		if len(seen) == 0 || seen[len(seen)-1] != st {
			seen = append(seen, st)
		}
		if err := e2eSleep(ctx, 250*time.Millisecond); err != nil {
			t.Fatalf("waiting for %s to be SUSPENDED: %v (statuses %v)", sb.ID(), err, seen)
		}
	}
	t.Fatalf("environment %s not SUSPENDED within %v (statuses %v)", sb.ID(), e2eSuspendTimeout, seen)
	return time.Time{}
}

// e2eCounterLines parses the "<n> <pid>" lines of the counter of RS-30 and
// fails unless n runs 0, 1, 2, ... with one pid. It returns the last n.
func e2eCounterLines(t *testing.T, out []byte, pid int32) int {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
	for i, line := range lines {
		f := strings.Fields(line)
		if len(f) != 2 || f[0] != strconv.Itoa(i) || f[1] != strconv.Itoa(int(pid)) {
			t.Fatalf("counter line %d = %q, want %q (output %q)", i, line, fmt.Sprintf("%d %d", i, pid), out)
		}
	}
	return len(lines) - 1
}

// e2eHeldStream is how a follow stream held open across a suspend ended.
type e2eHeldStream struct {
	err   error
	at    time.Time
	bytes int
}

// TestE2EProcessSurvivesSuspend checks RS-30: a process started before a
// suspend runs on after the resume with the same pid, and its output read
// from offset 0 holds every line it printed before and after the suspend.
// It also checks the answers to open question 5 that the plan records: a
// follow stream open during the suspend ends (logged with its status), the
// process prints nothing while suspended, and the guest's process timeout
// does not count the time the environment spent suspended.
func TestE2EProcessSurvivesSuspend(t *testing.T) {
	sb := e2eResumeEnv(t, e2eResumeTarget(t))
	ctx := t.Context()

	counter, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", `i=0; while :; do echo "$i $$"; i=$((i+1)); sleep 1; done`},
	})
	if err != nil {
		t.Fatalf("StartProcess(counter): %v", err)
	}
	counterExited := e2eCleanupKill(t, counter)
	before, err := counter.Info(ctx)
	if err != nil {
		t.Fatalf("counter Info: %v", err)
	}
	timedStart := time.Now()
	timed, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sleep", "600"},
		Timeout: durationpb.New(e2eTimedTimeout),
	})
	if err != nil {
		t.Fatalf("StartProcess(timed): %v", err)
	}
	timedExited := e2eCleanupKill(t, timed)

	heldCtx, stopHeld := context.WithCancel(ctx)
	defer stopHeld()
	held := make(chan e2eHeldStream, 1)
	stream, err := counter.Output(heldCtx, &ateenvv1alpha.StreamProcessOutputRequest{Follow: true})
	if err != nil {
		t.Fatalf("counter Output: %v", err)
	}
	go func() {
		n := 0
		for {
			msg, err := stream.Recv()
			if err != nil {
				held <- e2eHeldStream{err: err, at: time.Now(), bytes: n}
				return
			}
			n += len(msg.GetStdout())
		}
	}()
	e2eWaitForStdout(t, ctx, counter, "\n3 ", 60*time.Second)

	suspendStart := time.Now()
	if err := sb.Suspend(ctx); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	suspendReturned := time.Since(suspendStart)
	e2eWaitForStatus(t, ctx, sb, ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, e2eSuspendTimeout)
	if err := e2eSleep(ctx, e2eHoldSuspended); err != nil {
		t.Fatal(err)
	}
	select {
	case h := <-held:
		t.Logf("open question 5: the follow stream open during the suspend ended %v after Suspend began (Suspend returned after %v) with %v (code %v), after %d bytes",
			h.at.Sub(suspendStart).Round(100*time.Millisecond), suspendReturned.Round(100*time.Millisecond), h.err, status.Code(h.err), h.bytes)
	default:
		t.Logf("open question 5: the follow stream open during the suspend is still open %v after Suspend began", time.Since(suspendStart).Round(time.Second))
	}

	// GetProcess wakes the environment, as every guest call does.
	after, err := counter.Info(ctx)
	if err != nil {
		t.Fatalf("counter Info after the suspend: %v", err)
	}
	suspended := time.Since(suspendStart)
	if after.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING || after.GetPid() != before.GetPid() {
		t.Fatalf("counter after the resume = %v pid %d, want RUNNING pid %d", after.GetState(), after.GetPid(), before.GetPid())
	}
	out, _, _, _ := e2eCollectOutput(t, ctx, counter, &ateenvv1alpha.StreamProcessOutputRequest{})
	last := e2eCounterLines(t, out, before.GetPid())
	// The counter stops while the environment is suspended: about four lines
	// before the suspend and a few after the wake, against a hold of 30 s.
	if last >= int(e2eHoldSuspended/time.Second)/2 {
		t.Fatalf("counter printed lines 0 to %d by the read after the wake, want fewer than %d: it ran while suspended", last, int(e2eHoldSuspended/time.Second)/2)
	}
	e2eWaitForStdout(t, ctx, counter, fmt.Sprintf("\n%d %d\n", last+3, before.GetPid()), 60*time.Second)
	if _, err := counter.Kill(ctx); err != nil {
		t.Fatalf("counter Kill: %v", err)
	}
	counterExited()
	out, _, _, _ = e2eCollectOutput(t, ctx, counter, &ateenvv1alpha.StreamProcessOutputRequest{})
	got := e2eCounterLines(t, out, before.GetPid())
	t.Logf("counter pid %d printed lines 0 to %d, %d of them by the first read after the wake", before.GetPid(), got, last+1)

	waitCtx, cancel := context.WithTimeout(ctx, e2eTimedTimeout+2*e2eSuspendTimeout)
	defer cancel()
	info, err := timed.Wait(waitCtx)
	if err != nil {
		t.Fatalf("timed Wait: %v", err)
	}
	timedExited()
	if !info.GetTimedOut() {
		t.Fatalf("timed process = %v, want timed out", info)
	}
	elapsed := time.Since(timedStart)
	t.Logf("open question 5: the process with a %v timeout exited %v after its start, and the environment was suspended for about %v of it",
		e2eTimedTimeout, elapsed.Round(time.Second), suspended.Round(time.Second))
	// The guest's timer does not count the suspended time, as the plan
	// records: the timeout fires after its own length plus the hold.
	if elapsed < e2eTimedTimeout+e2eHoldSuspended-5*time.Second {
		t.Fatalf("timed process exited %v after its start, want at least %v (%v timeout plus the %v hold)",
			elapsed.Round(time.Second), e2eTimedTimeout+e2eHoldSuspended-5*time.Second, e2eTimedTimeout, e2eHoldSuspended)
	}
}

// TestE2ERunResumesAcrossSuspend checks RS-31 for Go: Run of
// `echo a; sleep 60; echo b`, whose environment a second client suspends
// once a arrived, returns the whole output and exit code 0 after the reopen
// woke the environment (RS-J), and its exec span records the resume.
func TestE2ERunResumesAcrossSuspend(t *testing.T) {
	target := e2eResumeTarget(t)
	sb := e2eResumeEnv(t, target)
	c, attempts, rec := e2eTracedClient(t, target)
	ctx, cancel := context.WithTimeout(t.Context(), e2eRunTimeout)
	defer cancel()

	type result struct {
		res *env.ShellResponse
		err error
	}
	done := make(chan result, 1)
	go func() {
		res, err := c.Env(sb.Atespace(), sb.ID()).Run(ctx, env.ShellRequest{Command: "echo a; sleep 60; echo b"})
		done <- result{res, err}
	}()
	select {
	case <-attempts.stdout:
	case r := <-done:
		t.Fatalf("Run returned before the suspend: %+v, %v", r.res, r.err)
	case <-time.After(2 * time.Minute):
		t.Fatal("no stdout from Run within 2m")
	}
	if err := sb.Suspend(ctx); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	suspendReturned := time.Now()
	seen := e2eWaitSuspended(t, ctx, sb)
	// The first reopen comes 50 ms after the cut and wakes the environment
	// (RS-J), so a small margin here shows that the poll nearly missed it.
	t.Logf("SUSPENDED seen %v after Suspend returned", seen.Sub(suspendReturned).Round(10*time.Millisecond))
	select {
	case r := <-done:
		t.Fatalf("Run returned before SUSPENDED was seen: %+v, %v", r.res, r.err)
	default:
	}

	var r result
	select {
	case r = <-done:
	case <-ctx.Done():
		t.Fatalf("Run did not return within %v (attempts %v)", e2eRunTimeout, attempts.cuts())
	}
	for i, cut := range attempts.cuts() {
		t.Logf("cut %d: %v", i+1, cut)
	}
	if r.err != nil {
		t.Fatalf("Run: %v", r.err)
	}
	if r.res.Stdout != "a\nb\n" || r.res.Stderr != "" || r.res.ExitCode != 0 {
		t.Fatalf("Run = stdout %q stderr %q exit %d, want %q, empty and 0", r.res.Stdout, r.res.Stderr, r.res.ExitCode, "a\nb\n")
	}
	// A second start would print the same output, so count the starts.
	if n := attempts.startCount(); n != 1 {
		t.Fatalf("%d StartProcess calls, want 1", n)
	}
	if got, ok := execSpanAttr(t, rec, env.AttrOutputResumes); !ok || got.AsInt64() < 1 {
		t.Fatalf("ate_env.output_resumes = %v (present %v), want at least 1", got.Emit(), ok)
	}
}

// TestE2ERunResumesAcrossRouteTimeout checks RS-32 with the router's
// --route-timeout lowered to ATE_ENV_ROUTE_TIMEOUT: Run of a command that
// prints every second for 90 s, and of one silent for 75 s, returns the
// whole output and exit code 0. Each cut ends an attempt that was open for
// at least the route timeout, with Internal or Unavailable, and the test
// logs them; the exec span counts one resume per cut.
func TestE2ERunResumesAcrossRouteTimeout(t *testing.T) {
	target := e2eResumeTarget(t)
	raw := strings.TrimSpace(os.Getenv("ATE_ENV_ROUTE_TIMEOUT"))
	if raw == "" {
		t.Skip("set ATE_ENV_ROUTE_TIMEOUT to the --route-timeout of the router (hack/ci/e2e.py lowers it to 30s)")
	}
	routeTimeout, err := time.ParseDuration(raw)
	if err != nil || routeTimeout <= 0 {
		t.Fatalf("ATE_ENV_ROUTE_TIMEOUT=%q: want a positive Go duration", raw)
	}
	sb := e2eResumeEnv(t, target)
	var lines strings.Builder
	for i := 1; i <= 90; i++ {
		fmt.Fprintf(&lines, "%d\n", i)
	}
	for _, tc := range []struct {
		name, command, stdout string
	}{
		{"printing", `i=1; while [ $i -le 90 ]; do echo $i; i=$((i+1)); sleep 1; done`, lines.String()},
		{"silent", "sleep 75; echo done", "done\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, attempts, rec := e2eTracedClient(t, target)
			ctx, cancel := context.WithTimeout(t.Context(), e2eRunTimeout)
			defer cancel()
			res, err := c.Env(sb.Atespace(), sb.ID()).Run(ctx, env.ShellRequest{Command: tc.command})
			cuts := attempts.cuts()
			for i, cut := range cuts {
				t.Logf("cut %d: %v", i+1, cut)
			}
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if res.Stdout != tc.stdout || res.Stderr != "" || res.ExitCode != 0 {
				t.Fatalf("Run = stdout %q stderr %q exit %d, want %q, empty and 0", res.Stdout, res.Stderr, res.ExitCode, tc.stdout)
			}
			if len(cuts) < 2 {
				t.Fatalf("%d cuts, want at least 2 within the command's 75 s or more", len(cuts))
			}
			for i, cut := range cuts {
				// Strict on purpose: the phase waits for the router's rollout,
				// so a fast failure is a fault this test should report.
				if (cut.code != codes.Internal && cut.code != codes.Unavailable) || cut.open < routeTimeout-2*time.Second {
					t.Errorf("cut %d: %v, want Internal or Unavailable after the %v route timeout", i+1, cut, routeTimeout)
				}
			}
			if n := attempts.startCount(); n != 1 {
				t.Errorf("%d StartProcess calls, want 1", n)
			}
			// Run counts a resume for every attempt that ended before the
			// exit message, an EOF included, which cuts leaves out.
			if got, ok := execSpanAttr(t, rec, env.AttrOutputResumes); !ok || got.AsInt64() != int64(len(attempts.all())) {
				t.Errorf("ate_env.output_resumes = %v (present %v), want %d (attempt ends %v)", got.Emit(), ok, len(attempts.all()), attempts.all())
			}
		})
	}
}
