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

package env_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// offsets returns the stdout and stderr offsets of each output request.
func offsets(reqs []*ateenvv1alpha.StreamProcessOutputRequest) [][2]int64 {
	var out [][2]int64
	for _, r := range reqs {
		out = append(out, [2]int64{r.GetStdoutOffset(), r.GetStderrOffset()})
	}
	return out
}

func wantOffsets(t *testing.T, reqs []*ateenvv1alpha.StreamProcessOutputRequest, want ...[2]int64) {
	t.Helper()
	if got := offsets(reqs); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("output request offsets %v, want %v", got, want)
	}
}

// RS-3: a stream that breaks after output reopens with follow and the
// offsets of the bytes received on each stream; the result joins the two
// streams with no gap and no repeated byte, and the exit code and TimedOut
// come from the exit message.
func TestRunStreamResumesFromOffsets(t *testing.T) {
	yes := true
	f := &fakeProcesses{script: []outputAttempt{
		{Messages: []outputMessage{{Stdout: str("ab")}, {Stderr: str("e")}, {Stdout: str("c")}}, End: unavailable},
		{Messages: []outputMessage{{Stderr: str("rr")}, {Stdout: str("d")}, {ExitCode: code(137), TimedOut: &yes}}, End: outputEnd{EOF: true}},
	}}
	e := newFakeProcessEnv(t, f)
	res, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != "abcd" || res.Stderr != "err" || res.ExitCode != 137 || !res.TimedOut {
		t.Fatalf("result %+v, want stdout abcd, stderr err, exit 137, TimedOut", res)
	}
	_, reqs := f.snapshot()
	wantOffsets(t, reqs, [2]int64{0, 0}, [2]int64{3, 1})
	for _, r := range reqs {
		if !r.GetFollow() || r.GetProcessId() != "p1" {
			t.Fatalf("request %v, want follow for p1", r)
		}
	}
}

// RS-3: Duration runs from the start request to the exit message, across
// the backoff before the reopen.
func TestRunStreamDurationAcrossResume(t *testing.T) {
	const backoff = 200 * time.Millisecond
	f := &fakeProcesses{script: []outputAttempt{stdoutThen("a", unavailable), exitWith("b", 0)}}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetPollBoundsForTest(c, backoff, backoff)
	res, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if floor := backoff * 8 / 10; res.Duration < floor {
		t.Fatalf("Duration = %v, want at least the %v backoff", res.Duration, floor)
	}
}

// RS-4: a first open that fails reopens at offsets 0 and 0.
func TestRunStreamFirstOpenResumes(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{{End: unavailable}, exitWith("out", 0)}}
	e := newFakeProcessEnv(t, f)
	res, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != "out" || res.ExitCode != 0 {
		t.Fatalf("result %+v", res)
	}
	_, reqs := f.snapshot()
	wantOffsets(t, reqs, [2]int64{0, 0}, [2]int64{0, 0})
}

// RS-5: every resumable code, and an EOF before the exit message, reopens.
func TestRunStreamResumableCodes(t *testing.T) {
	ends := map[string]outputEnd{"EOF": {EOF: true}}
	for _, c := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Aborted, codes.Canceled, codes.Unknown} {
		ends[c.String()] = outputEnd{Code: c, Message: "reset"}
	}
	for name, end := range ends {
		t.Run(name, func(t *testing.T) {
			f := &fakeProcesses{script: []outputAttempt{stdoutThen("a", end), exitWith("b", 0)}}
			e := newFakeProcessEnv(t, f)
			res, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
			if err != nil {
				t.Fatal(err)
			}
			if res.Stdout != "ab" {
				t.Fatalf("stdout %q, want ab", res.Stdout)
			}
			_, reqs := f.snapshot()
			wantOffsets(t, reqs, [2]int64{0, 0}, [2]int64{1, 0})
		})
	}
}

// RS-6: every other code returns its mapped error with no reopen.
func TestRunStreamNonResumableCodes(t *testing.T) {
	for _, c := range []codes.Code{codes.InvalidArgument, codes.PermissionDenied, codes.Unauthenticated, codes.FailedPrecondition,
		codes.ResourceExhausted, codes.Unimplemented, codes.OutOfRange, codes.DataLoss, codes.AlreadyExists} {
		t.Run(c.String(), func(t *testing.T) {
			f := &fakeProcesses{script: []outputAttempt{stdoutThen("a", outputEnd{Code: c, Message: "no"}), exitWith("b", 0)}}
			e := newFakeProcessEnv(t, f)
			res, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
			if status.Code(err) != c || res != nil {
				t.Fatalf("Run = %v, %v; want nil and a %v error", res, err, c)
			}
			if _, reqs := f.snapshot(); len(reqs) != 1 {
				t.Fatalf("%d output requests, want 1", len(reqs))
			}
		})
	}
}

// RS-7: a StartError is never resumed, whatever its code.
func TestRunStreamStartErrorNotResumed(t *testing.T) {
	for _, c := range []codes.Code{codes.Unavailable, codes.FailedPrecondition, codes.ResourceExhausted} {
		t.Run(c.String(), func(t *testing.T) {
			f := &fakeProcesses{script: []outputAttempt{
				stdoutThen("a", outputEnd{Code: c, Message: "env cannot start", Trailer: env.StartFailureCrashed}), exitWith("b", 0)}}
			e := newFakeProcessEnv(t, f)
			_, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
			var se *env.StartError
			if !errors.As(err, &se) || se.Code != c {
				t.Fatalf("Run = %v, want a StartError with code %v", err, c)
			}
			if _, reqs := f.snapshot(); len(reqs) != 1 {
				t.Fatalf("%d output requests, want 1", len(reqs))
			}
		})
	}
}

// RS-8: a cancel during a stream returns context.Canceled with no reopen.
func TestRunStreamCancelDuringResume(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := &fakeProcesses{
		script: []outputAttempt{stdoutThen("a", unavailable), stdoutThen("b", outputEnd{Cancel: true}), exitWith("c", 0)},
		onHold: func(outputEnd) { cancel() },
	}
	e := newFakeProcessEnv(t, f)
	if _, err := e.Run(ctx, env.ShellRequest{Command: "x"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, reqs := f.snapshot(); len(reqs) != 2 {
		t.Fatalf("%d output requests, want 2 (none after the cancel)", len(reqs))
	}
}

// RS-8: a deadline that passes during the backoff returns
// context.DeadlineExceeded with no reopen.
func TestRunStreamDeadlineDuringResumeBackoff(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{{End: unavailable}, exitWith("b", 0)}}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetPollBoundsForTest(c, time.Second, time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	began := time.Now()
	if _, err := c.Env("ate-env", "e1").Run(ctx, env.ShellRequest{Command: "x"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run = %v, want context.DeadlineExceeded", err)
	}
	if took := time.Since(began); took > 500*time.Millisecond {
		t.Fatalf("Run took %v, want it to end at the 100ms deadline, inside the 1 s backoff", took)
	}
	time.Sleep(20 * time.Millisecond)
	if _, reqs := f.snapshot(); len(reqs) != 1 {
		t.Fatalf("%d output requests, want 1 (none after the deadline)", len(reqs))
	}
}

// RS-9: a Client closed during the stream ends the Run with the close
// error, a Canceled status, and no reopen.
func TestRunStreamClientCloseNotResumed(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{stdoutThen("a", outputEnd{Close: true}), exitWith("b", 0)}}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	f.mu.Lock()
	f.onHold = func(outputEnd) { _ = c.Close() }
	f.mu.Unlock()
	_, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x"})
	if status.Code(err) != codes.Canceled || errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "attempts") {
		t.Fatalf("Run = %v, want the Canceled close error with no reopen", err)
	}
	if _, reqs := f.snapshot(); len(reqs) != 1 {
		t.Fatalf("%d output requests, want 1", len(reqs))
	}
}

// RS-10: 11 attempts that fail with no message end the Run with an error
// that names the process and the attempts and wraps the last failure.
func TestRunStreamResumeBudget(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{{End: unavailable, Repeat: env.OutputAttempts}, exitWith("never", 0)}}
	e := newFakeProcessEnv(t, f)
	res, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
	if err == nil || res != nil {
		t.Fatalf("Run = %v, %v; want the budget error", res, err)
	}
	if _, reqs := f.snapshot(); len(reqs) != 11 {
		t.Fatalf("%d output requests, want 11", len(reqs))
	}
	msg := err.Error()
	if !strings.Contains(msg, "p1") || !strings.Contains(msg, "11 ") || strings.Count(msg, "env:") != 1 {
		t.Fatalf("error %q should name p1 and 11 attempts with one env: prefix", msg)
	}
	if status.Code(err) != codes.Unavailable || !env.Retryable(err) {
		t.Fatalf("status.Code = %v, Retryable = %v; want Unavailable and true", status.Code(err), env.Retryable(err))
	}
}

// RS-11: an attempt that delivers a message resets the budget and the
// wait, so 20 breaks, each after a message, do not fail the Run and every
// gap stays at the initial wait rather than doubling.
func TestRunStreamResumeBudgetResetsOnProgress(t *testing.T) {
	const minWait, maxWait = 20 * time.Millisecond, time.Second
	var script []outputAttempt
	var want strings.Builder
	for i := range 20 {
		s := fmt.Sprintf("%d,", i)
		script = append(script, stdoutThen(s, unavailable))
		want.WriteString(s)
	}
	f := &fakeProcesses{script: append(script, exitWith("end", 0))}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetPollBoundsForTest(c, minWait, maxWait)
	res, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != want.String()+"end" {
		t.Fatalf("stdout %q", res.Stdout)
	}
	if _, reqs := f.snapshot(); len(reqs) != 21 {
		t.Fatalf("%d output requests, want 21", len(reqs))
	}
	f.mu.Lock()
	times := append([]time.Time(nil), f.outputTimes...)
	f.mu.Unlock()
	if len(times) != 21 {
		t.Fatalf("%d output times, want 21", len(times))
	}
	for i := range times[1:] {
		if gap := times[i+1].Sub(times[i]); gap > minWait*12/10+150*time.Millisecond {
			t.Fatalf("wait before reopen %d = %v, want reset to ~%v", i+1, gap, minWait)
		}
	}
}

// RS-11: each wait before a reopen lies within ±20% of the doubling
// sequence: the jitter's bounds and spread, and the gaps between reopens
// against the sequence 50, 100, 200, 200 ms.
func TestRunStreamResumeBackoffJitter(t *testing.T) {
	const base = 100 * time.Millisecond
	lo, hi := base, base
	for range 1000 {
		d := env.JitteredForTest(base)
		if d < base*8/10 || d > base*12/10 {
			t.Fatalf("jittered(%v) = %v, outside ±20%%", base, d)
		}
		lo, hi = min(lo, d), max(hi, d)
	}
	if lo > base*85/100 || hi < base*115/100 {
		t.Fatalf("jitter over 1000 draws spans [%v, %v], want close to [80ms, 120ms]", lo, hi)
	}

	const minWait, maxWait = 50 * time.Millisecond, 200 * time.Millisecond
	f := &fakeProcesses{script: []outputAttempt{{End: unavailable, Repeat: 4}, exitWith("", 0)}}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetPollBoundsForTest(c, minWait, maxWait)
	if _, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x"}); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	times := append([]time.Time(nil), f.outputTimes...)
	f.mu.Unlock()
	want := []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 200 * time.Millisecond}
	if len(times) != len(want)+1 {
		t.Fatalf("%d output requests, want %d", len(times), len(want)+1)
	}
	for i, w := range want {
		// The gap holds the wait plus one failed call; allow 50 ms for
		// that call on a loaded machine.
		if gap := times[i+1].Sub(times[i]); gap < w*8/10 || gap > w*12/10+50*time.Millisecond {
			t.Errorf("wait before reopen %d = %v, want within ±20%% of %v", i+1, gap, w)
		}
	}
}

// RS-12: a NotFound for the process returns a retryable ProcessLostError
// that wraps ErrNotFound and counts the bytes received, with no result.
func TestRunStreamProcessLost(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{
		{Messages: []outputMessage{{Stdout: str("abc")}, {Stderr: str("de")}}, End: unavailable},
		{End: outputEnd{Code: codes.NotFound, Message: `process "p1" not found`}},
	}}
	e := newFakeProcessEnv(t, f)
	res, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
	var lost *env.ProcessLostError
	if !errors.As(err, &lost) || res != nil {
		t.Fatalf("Run = %v, %v; want nil and a *ProcessLostError", res, err)
	}
	if lost.ProcessID != "p1" || lost.Received != 5 {
		t.Fatalf("ProcessLostError{%q, %d}, want {p1, 5}", lost.ProcessID, lost.Received)
	}
	if !errors.Is(err, env.ErrNotFound) || status.Code(err) != codes.NotFound || !env.Retryable(err) {
		t.Fatalf("err %v: want ErrNotFound, NotFound and retryable", err)
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "5 output bytes") || strings.Contains(msg, "environment") || strings.Contains(msg, "actor") || strings.Count(msg, "env:") != 1 {
		t.Fatalf("message %q should count 5 bytes, name neither environment nor actor and carry one env: prefix", err)
	}
}

// RS-39: a NotFound that names the environment or the actor returns the
// environment error with no reopen.
func TestRunStreamEnvironmentNotFound(t *testing.T) {
	for _, msg := range []string{"environment ate-env/e1 not found", "actor ate-env/e1 not found"} {
		t.Run(msg, func(t *testing.T) {
			f := &fakeProcesses{script: []outputAttempt{stdoutThen("a", outputEnd{Code: codes.NotFound, Message: msg}), exitWith("b", 0)}}
			e := newFakeProcessEnv(t, f)
			_, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
			var lost *env.ProcessLostError
			if errors.As(err, &lost) || !errors.Is(err, env.ErrNotFound) || !env.Retryable(err) {
				t.Fatalf("Run = %v, want the retryable environment NotFound error", err)
			}
			if _, reqs := f.snapshot(); len(reqs) != 1 {
				t.Fatalf("%d output requests, want 1", len(reqs))
			}
		})
	}
}

// RS-13: a failure after the exit message is ignored, with no reopen.
func TestRunStreamExitThenFailure(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{
		{Messages: []outputMessage{{Stdout: str("a")}, {ExitCode: code(2)}}, End: unavailable},
		exitWith("b", 0),
	}}
	e := newFakeProcessEnv(t, f)
	res, err := e.Run(t.Context(), env.ShellRequest{Command: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != "a" || res.ExitCode != 2 {
		t.Fatalf("result %+v, want stdout a, exit 2", res)
	}
	if _, reqs := f.snapshot(); len(reqs) != 1 {
		t.Fatalf("%d output requests, want 1", len(reqs))
	}
}

// RS-14: a follow stream still open when the window has passed is ended
// by the client and reopened at once from the received offsets, outside
// the budget and ate_env.output_resumes.
func TestRunStreamWindowReopens(t *testing.T) {
	const window = 30 * time.Millisecond
	f := &fakeProcesses{script: []outputAttempt{
		stdoutThen("a", outputEnd{Hold: true, Header: true}),
		{End: outputEnd{Hold: true, Header: true}, Repeat: env.OutputAttempts + 1},
		exitWith("b", 0),
	}}
	rec := tracetest.NewSpanRecorder()
	c := newFakeProcessClient(t, f, env.ClientOptions{TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))})
	env.SetOutputWindowForTest(c, window)
	res, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != "ab" {
		t.Fatalf("stdout %q, want ab", res.Stdout)
	}
	_, reqs := f.snapshot()
	if len(reqs) != env.OutputAttempts+3 {
		t.Fatalf("%d output requests, want %d", len(reqs), env.OutputAttempts+3)
	}
	for i, r := range reqs[1:] {
		if r.GetStdoutOffset() != 1 || r.GetStderrOffset() != 0 {
			t.Fatalf("reopen %d at offsets %d/%d, want 1/0", i+1, r.GetStdoutOffset(), r.GetStderrOffset())
		}
	}
	f.mu.Lock()
	holds := append([]attemptHold(nil), f.holds...)
	f.mu.Unlock()
	for i, h := range holds {
		if open := h.ended.Sub(h.headerSent); open < window/2 {
			t.Errorf("attempt %d ended %v after its headers, want about the %v window", i, open, window)
		}
	}
	if _, ok := execSpanAttr(t, rec, env.AttrOutputResumes); ok {
		t.Fatal("a window reopen must not set ate_env.output_resumes")
	}
}

// RS-14: the client never ends a stream before its response headers; when
// they arrive after the window, it ends the stream once they arrive.
func TestRunStreamWindowWaitsForHeaders(t *testing.T) {
	const window, headerDelay = 20 * time.Millisecond, 200 * time.Millisecond
	f := &fakeProcesses{script: []outputAttempt{{End: outputEnd{Hold: true, Header: true, HeaderDelay: headerDelay}}, exitWith("a", 0)}}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetOutputWindowForTest(c, window)
	if _, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x"}); err != nil {
		t.Fatal(err)
	}
	// The fake records the hold once it sees the cancel, which can come
	// after Run returns.
	var holds []attemptHold
	for deadline := time.Now().Add(5 * time.Second); len(holds) == 0 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		f.mu.Lock()
		holds = append([]attemptHold(nil), f.holds...)
		f.mu.Unlock()
	}
	if len(holds) != 1 || holds[0].endedBeforeHeader {
		t.Fatalf("holds %+v: the client ended the stream before its headers", holds)
	}
	if lag := holds[0].ended.Sub(holds[0].headerSent); lag > 100*time.Millisecond {
		t.Fatalf("the client ended the stream %v after its late headers, want at once", lag)
	}
}

// RS-14: a server failure that reaches the client as the window passes is
// the attempt's failure, not a window end. Run returns a PermissionDenied
// with no reopen, and reopens after an Unavailable as a failure that adds to
// ate_env.output_resumes. The interceptor holds the failed Recv until the
// window has ended the attempt, so the order is the same in every run.
func TestRunStreamFailureAtWindowEndIsNotWindowEnd(t *testing.T) {
	holdFailure := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		cs, err := streamer(ctx, desc, cc, method, opts...)
		return failureAfterCancel{cs, ctx}, err
	}
	for _, tc := range []struct {
		code    codes.Code
		reqs    int
		resumes int64
	}{
		{code: codes.PermissionDenied, reqs: 1},
		{code: codes.Unavailable, reqs: 2, resumes: 1},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			f := &fakeProcesses{script: []outputAttempt{
				stdoutThen("a", outputEnd{Code: tc.code, Message: "at the window end"}),
				exitWith("b", 0),
			}}
			rec := tracetest.NewSpanRecorder()
			c := newFakeProcessClient(t, f, env.ClientOptions{
				TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)),
				DialOptions:    []grpc.DialOption{grpc.WithStreamInterceptor(holdFailure)},
			})
			env.SetOutputWindowForTest(c, 10*time.Millisecond)
			_, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x"})
			if tc.reqs == 1 && status.Code(err) != tc.code {
				t.Fatalf("Run = %v, want %v", err, tc.code)
			}
			if tc.reqs > 1 && err != nil {
				t.Fatalf("Run = %v, want the reopen to succeed", err)
			}
			if _, reqs := f.snapshot(); len(reqs) != tc.reqs {
				t.Fatalf("%d output requests, want %d", len(reqs), tc.reqs)
			}
			if got, ok := execSpanAttr(t, rec, env.AttrOutputResumes); got.AsInt64() != tc.resumes || ok != (tc.resumes > 0) {
				t.Fatalf("ate_env.output_resumes = %v (present %v), want %d", got.Emit(), ok, tc.resumes)
			}
		})
	}
}

// RS-14: Process.Wait follows with the same attempt as Run. A server failure
// that arrives as the output window ends is that failure, not a window end:
// PermissionDenied returns with one open, and Unavailable reopens once.
func TestWaitStreamFailureAtWindowEndIsNotWindowEnd(t *testing.T) {
	holdFailure := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		cs, err := streamer(ctx, desc, cc, method, opts...)
		return failureAfterCancel{cs, ctx}, err
	}
	for _, tc := range []struct {
		code codes.Code
		reqs int
	}{
		{code: codes.PermissionDenied, reqs: 1},
		{code: codes.Unavailable, reqs: 2},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			f := &fakeProcesses{script: []outputAttempt{
				stdoutThen("a", outputEnd{Code: tc.code, Message: "at the window end"}),
				exitWith("", 0),
			}}
			c := newFakeProcessClient(t, f, env.ClientOptions{
				DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(holdFailure)},
			})
			env.SetOutputWindowForTest(c, 10*time.Millisecond)
			_, err := c.Env("ate-env", "e1").Process("p1").Wait(t.Context())
			if tc.reqs == 1 && status.Code(err) != tc.code {
				t.Fatalf("Wait = %v, want %v", err, tc.code)
			}
			if tc.reqs > 1 && err != nil {
				t.Fatalf("Wait = %v, want the reopen to succeed", err)
			}
			if _, reqs := f.snapshot(); len(reqs) != tc.reqs {
				t.Fatalf("%d output requests, want %d", len(reqs), tc.reqs)
			}
		})
	}
}

// failureAfterCancel returns a failed RecvMsg only once ctx, the context
// the stream was opened with, has ended.
type failureAfterCancel struct {
	grpc.ClientStream
	ctx context.Context
}

func (s failureAfterCancel) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err != nil && !errors.Is(err, io.EOF) {
		<-s.ctx.Done()
	}
	return err
}

// RS-15: the output read of a polled Run resumes without follow; an EOF
// without an exit message ends it, and the exit code comes from the poll.
func TestRunPollOutputReadResumes(t *testing.T) {
	f := &fakeProcesses{pollsUntilExit: 1, exitCode: 3, script: []outputAttempt{
		{Messages: []outputMessage{{Stdout: str("ab")}, {Stderr: str("e")}}, End: unavailable},
		{Messages: []outputMessage{{Stdout: str("c")}}, End: outputEnd{EOF: true}},
	}}
	e := newFakeProcessEnv(t, f)
	res, err := e.Run(t.Context(), env.ShellRequest{Command: "x", Poll: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != "abc" || res.Stderr != "e" || res.ExitCode != 3 {
		t.Fatalf("result %+v, want abc, e, exit 3", res)
	}
	_, reqs := f.snapshot()
	wantOffsets(t, reqs, [2]int64{0, 0}, [2]int64{2, 1})
	for _, r := range reqs {
		if r.GetFollow() {
			t.Fatalf("request %v, want no follow", r)
		}
	}
}

// RS-15: a process NotFound during the output read of a polled Run fails
// with a ProcessLostError.
func TestRunPollOutputReadProcessLost(t *testing.T) {
	f := &fakeProcesses{pollsUntilExit: 1, script: []outputAttempt{
		stdoutThen("ab", unavailable),
		{End: outputEnd{Code: codes.NotFound, Message: `process "p1" not found`}},
	}}
	e := newFakeProcessEnv(t, f)
	_, err := e.Run(t.Context(), env.ShellRequest{Command: "x", Poll: true})
	var lost *env.ProcessLostError
	if !errors.As(err, &lost) || lost.Received != 2 || !errors.Is(err, env.ErrNotFound) {
		t.Fatalf("Run = %v, want a ProcessLostError after 2 bytes", err)
	}
}

// RS-15, RS-14: the window applies only to follow streams; a slow output
// read without follow outlives the window without being canceled or reopened.
func TestRunPollOutputReadIgnoresWindow(t *testing.T) {
	f := &fakeProcesses{pollsUntilExit: 1, exitCode: 0, script: []outputAttempt{
		stdoutThen("a", outputEnd{EOF: true, Delay: 60 * time.Millisecond}),
	}}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetOutputWindowForTest(c, 10*time.Millisecond)
	res, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x", Poll: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != "a" {
		t.Fatalf("stdout %q, want a", res.Stdout)
	}
	if _, reqs := f.snapshot(); len(reqs) != 1 {
		t.Fatalf("%d output requests, want 1", len(reqs))
	}
}

// RS-16: Wait reopens with both offsets at MaxInt64 and returns the exit
// message's Process; a process NotFound returns a ProcessLostError.
func TestWaitResumes(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{{End: unavailable}, {End: outputEnd{EOF: true}}, exitWith("", 4)}}
	e := newFakeProcessEnv(t, f)
	p, err := e.Process("p9").Wait(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if p.GetExitCode() != 4 || p.GetProcessId() != "p9" {
		t.Fatalf("Wait = %v, want p9 exit 4", p)
	}
	_, reqs := f.snapshot()
	wantOffsets(t, reqs, [2]int64{math.MaxInt64, math.MaxInt64}, [2]int64{math.MaxInt64, math.MaxInt64}, [2]int64{math.MaxInt64, math.MaxInt64})

	f = &fakeProcesses{script: []outputAttempt{{End: unavailable}, {End: outputEnd{Code: codes.NotFound, Message: `process "p9" not found`}}}}
	e = newFakeProcessEnv(t, f)
	_, err = e.Process("p9").Wait(t.Context())
	var lost *env.ProcessLostError
	if !errors.As(err, &lost) || lost.ProcessID != "p9" || lost.Received != 0 || !errors.Is(err, env.ErrNotFound) {
		t.Fatalf("Wait = %v, want a ProcessLostError for p9 after 0 bytes", err)
	}
}

// RS-16: Kill waits through the same resume.
func TestKillWaitResumes(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{{End: unavailable}, exitWith("", 137)}}
	e := newFakeProcessEnv(t, f)
	p, err := e.Process("p9").Kill(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if p.GetExitCode() != 137 {
		t.Fatalf("Kill = %v, want exit 137", p)
	}
	if killed, reqs := f.snapshot(); len(killed) != 1 || len(reqs) != 2 {
		t.Fatalf("killed %v, %d output requests; want one kill and 2 requests", killed, len(reqs))
	}
}

// RS-38: a silent Wait survives 15 breaks when each comes after a
// reopened attempt that reached its window end, which resets the budget.
func TestWaitSilentStreamSurvivesSpacedBreaks(t *testing.T) {
	var script []outputAttempt
	for range 15 {
		script = append(script, outputAttempt{End: outputEnd{Hold: true, Header: true}}, outputAttempt{End: unavailable})
	}
	f := &fakeProcesses{script: append(script, exitWith("", 0))}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetOutputWindowForTest(c, 10*time.Millisecond)
	p, err := c.Env("ate-env", "e1").Process("p1").Wait(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if p.GetExitCode() != 0 {
		t.Fatalf("Wait = %v", p)
	}
	if _, reqs := f.snapshot(); len(reqs) != 31 {
		t.Fatalf("%d output requests, want 31", len(reqs))
	}
}

// RS-17: Run sends one StartProcess while the output reopens.
func TestRunDoesNotRetryStartProcess(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{{End: unavailable}, stdoutThen("a", unavailable), exitWith("b", 0)}}
	e := newFakeProcessEnv(t, f)
	if _, err := e.Run(t.Context(), env.ShellRequest{Command: "x"}); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	starts := f.nextID
	f.mu.Unlock()
	if starts != 1 {
		t.Fatalf("%d StartProcess calls, want 1", starts)
	}
}

// RS-17: the raw Output stream returns a failure to its caller with no
// reopen.
func TestProcessOutputDoesNotResume(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{stdoutThen("a", unavailable), exitWith("b", 0)}}
	e := newFakeProcessEnv(t, f)
	stream, err := e.Process("p1").Output(t.Context(), &ateenvv1alpha.StreamProcessOutputRequest{Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	if msg, err := stream.Recv(); err != nil || string(msg.GetStdout()) != "a" {
		t.Fatalf("first Recv = %v, %v; want stdout a", msg, err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable || errors.Is(err, io.EOF) {
		t.Fatalf("second Recv = %v, want Unavailable", err)
	}
	if _, reqs := f.snapshot(); len(reqs) != 1 {
		t.Fatalf("%d output requests, want 1", len(reqs))
	}
}

// RS-28: the exec span of Run carries ate_env.output_resumes when the
// output reopened after a failure, also when the Run then fails, and omits
// it otherwise.
func TestRunSpanOutputResumes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		poll   bool
		script []outputAttempt
		want   int64 // 0: absent
		fails  bool
	}{
		{"no break", false, []outputAttempt{exitWith("a", 0)}, 0, false},
		{"two breaks", false, []outputAttempt{{End: unavailable}, stdoutThen("a", unavailable), exitWith("b", 0)}, 2, false},
		{"poll break", true, []outputAttempt{stdoutThen("a", unavailable), exitWith("b", 0)}, 1, false},
		{"budget", false, []outputAttempt{{End: unavailable, Repeat: env.OutputAttempts}}, env.OutputAttempts - 1, true},
		{"lost", false, []outputAttempt{{End: unavailable}, {End: outputEnd{Code: codes.NotFound, Message: `process "p1" not found`}}}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeProcesses{script: tc.script}
			if tc.poll {
				f.pollsUntilExit = 1
			}
			rec := tracetest.NewSpanRecorder()
			c := newFakeProcessClient(t, f, env.ClientOptions{TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))})
			_, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x", Poll: tc.poll})
			if (err != nil) != tc.fails {
				t.Fatalf("Run error = %v, want failure %v", err, tc.fails)
			}
			got, ok := execSpanAttr(t, rec, env.AttrOutputResumes)
			if tc.want == 0 {
				if ok {
					t.Fatalf("ate_env.output_resumes = %v, want absent", got.Emit())
				}
				return
			}
			if !ok || got.AsInt64() != tc.want {
				t.Fatalf("ate_env.output_resumes = %v (present %v), want %d", got.Emit(), ok, tc.want)
			}
		})
	}
}

// execSpanAttr returns the attribute key of the one ended exec span.
func execSpanAttr(t *testing.T, rec *tracetest.SpanRecorder, key attribute.Key) (attribute.Value, bool) {
	t.Helper()
	var execs []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == env.DefaultTraceServiceName+".exec" {
			execs = append(execs, s)
		}
	}
	if len(execs) != 1 {
		t.Fatalf("%d exec spans, want 1", len(execs))
	}
	for _, kv := range execs[0].Attributes() {
		if kv.Key == key {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

// RS-14, RS-10: an attempt that outlives the window and then fails before
// its headers arrive (a wake wait of an older ate-env-api, the router's
// timeout of a silent stream) is a failure, so it counts against the
// budget instead of resetting it.
func TestRunStreamHeaderlessFailureAfterWindowCounts(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{
		{End: outputEnd{Code: codes.Unavailable, Message: "upstream request timeout", Delay: 40 * time.Millisecond}, Repeat: env.OutputAttempts},
		exitWith("never", 0),
	}}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetOutputWindowForTest(c, 10*time.Millisecond)
	_, err := c.Env("ate-env", "e1").Run(t.Context(), env.ShellRequest{Command: "x"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Run = %v, want the Unavailable budget error", err)
	}
	if _, reqs := f.snapshot(); len(reqs) != env.OutputAttempts {
		t.Fatalf("%d output requests, want %d", len(reqs), env.OutputAttempts)
	}
}

// reconnectCalls follows process p1 of f with a window of window and
// returns the number of output requests f had seen at each reconnected
// call, the stdout written before each call, and the follow's error.
func reconnectCalls(t *testing.T, f *fakeProcesses, window time.Duration) (reqsAt []int, stdoutAt []string, err error) {
	t.Helper()
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	if window > 0 {
		env.SetOutputWindowForTest(c, window)
	}
	var stdout, stderr strings.Builder
	_, _, err = env.FollowOutputForTest(t.Context(), c.Env("ate-env", "e1").Process("p1"), &stdout, &stderr, func() {
		_, reqs := f.snapshot()
		reqsAt = append(reqsAt, len(reqs))
		stdoutAt = append(stdoutAt, stdout.String())
	})
	return reqsAt, stdoutAt, err
}

// The follow calls its reconnected hook once for each stream reopened
// after a failure, when that stream's response headers arrive, before any
// message. A first open, a failed reopen without headers and a reopen
// after a window end do not call it.
func TestFollowOutputReconnectedOnHeaders(t *testing.T) {
	held := outputAttempt{End: outputEnd{Hold: true, Header: true}}
	headerThenFail := outputAttempt{End: outputEnd{Header: true, Code: codes.Unavailable, Message: "cut after headers"}}
	for _, tc := range []struct {
		name   string
		window time.Duration
		script []outputAttempt
		want   []int
	}{
		{"first open", 0, []outputAttempt{exitWith("a", 0)}, nil},
		{"window ends", 50 * time.Millisecond, []outputAttempt{held, held, exitWith("a", 0)}, nil},
		{"headers after a failure", 50 * time.Millisecond, []outputAttempt{{End: unavailable}, held, exitWith("a", 0)}, []int{2}},
		{"headers then failure", 0, []outputAttempt{{End: unavailable}, headerThenFail, exitWith("a", 0)}, []int{2, 3}},
		{"failed reopen", 0, []outputAttempt{{End: unavailable}, {End: unavailable}, exitWith("a", 0)}, []int{3}},
		{"eof reopen", 0, []outputAttempt{{End: outputEnd{EOF: true}}, exitWith("a", 0)}, []int{2}},
		{"each failure", 0, []outputAttempt{stdoutThen("a", unavailable), stdoutThen("b", unavailable), exitWith("c", 0)}, []int{2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _, err := reconnectCalls(t, &fakeProcesses{script: tc.script}, tc.window)
			if err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("reconnected at output requests %v, want %v", got, tc.want)
			}
		})
	}
}

// A reopened stream that delivers messages calls the hook once, before the
// first of them is written.
func TestFollowOutputReconnectedOncePerStream(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{
		stdoutThen("a", unavailable),
		{Messages: []outputMessage{{Stdout: str("b")}, {Stdout: str("c")}, {ExitCode: code(0)}}, End: outputEnd{EOF: true}},
	}}
	_, stdoutAt, err := reconnectCalls(t, f, 0)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(stdoutAt) != "[a]" {
		t.Fatalf("stdout at each reconnected call %q, want one call after \"a\"", stdoutAt)
	}
}

// errWriter fails every write with err.
type errWriter struct{ err error }

func (w errWriter) Write([]byte) (int, error) { return 0, w.err }

// failAfterWriter succeeds for the first ok writes and fails each write after.
type failAfterWriter struct {
	ok  int
	err error
}

func (w *failAfterWriter) Write(p []byte) (int, error) {
	if w.ok > 0 {
		w.ok--
		return len(p), nil
	}
	return 0, w.err
}

// An error from writing stdout or stderr ends the follow with that error,
// without a reopen.
func TestFollowOutputWriteErrorStops(t *testing.T) {
	errWrite := errors.New("write failed")
	for _, tc := range []struct {
		name           string
		script         []outputAttempt
		stdout, stderr io.Writer
		wantReqs       int
		wantResumes    int
	}{
		{
			name:     "stdout",
			script:   []outputAttempt{{Messages: []outputMessage{{Stdout: str("a")}}, End: unavailable}, exitWith("b", 0)},
			stdout:   errWriter{errWrite},
			stderr:   io.Discard,
			wantReqs: 1,
		},
		{
			name:     "stderr",
			script:   []outputAttempt{{Messages: []outputMessage{{Stderr: str("e")}}, End: unavailable}, exitWith("b", 0)},
			stdout:   io.Discard,
			stderr:   errWriter{errWrite},
			wantReqs: 1,
		},
		{
			name:        "after reopen",
			script:      []outputAttempt{stdoutThen("a", unavailable), stdoutThen("b", unavailable), exitWith("c", 0)},
			stdout:      &failAfterWriter{ok: 1, err: errWrite},
			stderr:      io.Discard,
			wantReqs:    2,
			wantResumes: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeProcesses{script: tc.script}
			c := newFakeProcessClient(t, f, env.ClientOptions{})
			_, resumes, err := env.FollowOutputForTest(t.Context(), c.Env("ate-env", "e1").Process("p1"), tc.stdout, tc.stderr, nil)
			if !errors.Is(err, errWrite) {
				t.Fatalf("follow = %v, want %v", err, errWrite)
			}
			if _, reqs := f.snapshot(); len(reqs) != tc.wantReqs || resumes != tc.wantResumes {
				t.Fatalf("%d output requests and %d resumes, want %d and %d", len(reqs), resumes, tc.wantReqs, tc.wantResumes)
			}
		})
	}
}

// A nil stdout or stderr writer discards that stream's bytes while still
// advancing its offset across a reopen.
func TestFollowOutputNilWriters(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{
		{Messages: []outputMessage{{Stdout: str("ab")}, {Stderr: str("xyz")}}, End: unavailable},
		{Messages: []outputMessage{{Stdout: str("c")}, {Stderr: str("w")}, {ExitCode: code(0)}}, End: outputEnd{EOF: true}},
	}}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	var stdout strings.Builder
	exit, resumes, err := env.FollowOutputForTest(t.Context(), c.Env("ate-env", "e1").Process("p1"), &stdout, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if exit == nil || exit.GetExitCode() != 0 || resumes != 1 || stdout.String() != "abc" {
		t.Fatalf("exit=%v resumes=%d stdout=%q, want code 0, 1 resume, \"abc\"", exit, resumes, stdout.String())
	}
	_, reqs := f.snapshot()
	if len(reqs) != 2 || reqs[1].GetStdoutOffset() != 2 || reqs[1].GetStderrOffset() != 3 {
		t.Fatalf("reopen offsets = (%d, %d) across %d requests, want (2, 3) across 2", reqs[1].GetStdoutOffset(), reqs[1].GetStderrOffset(), len(reqs))
	}

	f2 := &fakeProcesses{script: []outputAttempt{
		{Messages: []outputMessage{{Stdout: str("ab")}, {Stderr: str("xy")}}, End: unavailable},
		{Messages: []outputMessage{{Stderr: str("z")}, {ExitCode: code(0)}}, End: outputEnd{EOF: true}},
	}}
	c2 := newFakeProcessClient(t, f2, env.ClientOptions{})
	var stderr strings.Builder
	if _, _, err := env.FollowOutputForTest(t.Context(), c2.Env("ate-env", "e1").Process("p1"), nil, &stderr, nil); err != nil {
		t.Fatal(err)
	}
	if stderr.String() != "xyz" {
		t.Fatalf("stderr = %q, want \"xyz\"", stderr.String())
	}
	if _, reqs := f2.snapshot(); len(reqs) != 2 || reqs[1].GetStdoutOffset() != 2 || reqs[1].GetStderrOffset() != 2 {
		t.Fatalf("reopen offsets = (%d, %d), want (2, 2)", reqs[1].GetStdoutOffset(), reqs[1].GetStderrOffset())
	}
}
