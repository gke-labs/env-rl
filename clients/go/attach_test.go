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
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/prometheus/client_golang/prometheus"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type attachResult struct {
	exit *ateenvv1alpha.Process
	err  error
}

func startAttach(ctx context.Context, p *env.Process, opts env.AttachOptions) <-chan attachResult {
	ch := make(chan attachResult, 1)
	go func() {
		exit, err := p.Attach(ctx, opts)
		ch <- attachResult{exit: exit, err: err}
	}()
	return ch
}

func awaitAttach(t *testing.T, ch <-chan attachResult) attachResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Attach to return")
		return attachResult{}
	}
}

func awaitCh(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func writePipe(t *testing.T, pw *io.PipeWriter, s string) {
	t.Helper()
	errc := make(chan error, 1)
	go func() {
		_, err := io.WriteString(pw, s)
		errc <- err
	}()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("writing %q to stdin pipe: %v", s, err)
		}
	case <-time.After(10 * time.Second):
		_ = pw.Close()
		t.Fatalf("timed out writing %q to stdin pipe", s)
	}
}

// syncBuffer collects bytes written concurrently and lets a test wait for a
// substring while Attach is still running.
type syncBuffer struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	notify chan struct{}
}

func newSyncBuffer() *syncBuffer {
	return &syncBuffer{notify: make(chan struct{}, 1)}
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	n, err := b.buf.Write(p)
	b.mu.Unlock()
	notify(b.notify)
	return n, err
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) waitFor(t *testing.T, sub string) {
	t.Helper()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		if strings.Contains(b.String(), sub) {
			return
		}
		select {
		case <-b.notify:
		case <-timer.C:
			t.Fatalf("timed out waiting for %q in output; got %q", sub, b.String())
		}
	}
}

// resizeRecord is one ResizeProcess RPC observed by resizeRecorder.
type resizeRecord struct {
	processID string
	size      env.TerminalSize
	err       error
}

type resizeRecorder struct {
	mu     sync.Mutex
	calls  []resizeRecord
	notify chan struct{}
}

func newResizeRecorder() *resizeRecorder {
	return &resizeRecorder{notify: make(chan struct{}, 1)}
}

func (r *resizeRecorder) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	err := invoker(ctx, method, req, reply, cc, opts...)
	if method == ateenvv1alpha.ProcessService_ResizeProcess_FullMethodName {
		rr := req.(*ateenvv1alpha.ResizeProcessRequest)
		r.mu.Lock()
		r.calls = append(r.calls, resizeRecord{
			processID: rr.GetProcessId(),
			size:      env.TerminalSize{Rows: rr.GetRows(), Cols: rr.GetCols()},
			err:       err,
		})
		r.mu.Unlock()
		notify(r.notify)
	}
	return err
}

func (r *resizeRecorder) wait(t *testing.T, n int) []resizeRecord {
	t.Helper()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		r.mu.Lock()
		if len(r.calls) >= n {
			out := append([]resizeRecord(nil), r.calls...)
			r.mu.Unlock()
			return out
		}
		r.mu.Unlock()
		select {
		case <-r.notify:
		case <-timer.C:
			r.mu.Lock()
			got := append([]resizeRecord(nil), r.calls...)
			r.mu.Unlock()
			t.Fatalf("timed out waiting for %d ResizeProcess calls; got %+v", n, got)
		}
	}
}

// signalReader signals entered before each Read and delegates to r. When
// zeroFirst is true, the first Read returns (0, nil) without signaling entered
// or reading r.
type signalReader struct {
	r         io.Reader
	entered   chan struct{}
	zeroFirst atomic.Bool
}

func (s *signalReader) Read(p []byte) (int, error) {
	if s.zeroFirst.CompareAndSwap(true, false) {
		return 0, nil
	}
	if s.entered != nil {
		s.entered <- struct{}{}
	}
	return s.r.Read(p)
}

// signalWriter signals entered before each Write and delegates to w.
type signalWriter struct {
	w       io.Writer
	entered chan struct{}
}

func (s *signalWriter) Write(p []byte) (int, error) {
	if s.entered != nil {
		s.entered <- struct{}{}
	}
	return s.w.Write(p)
}

// scriptedReader returns one (data, err) pair per Read, then (0, io.EOF).
type scriptedReader struct {
	steps []readStep
}

type readStep struct {
	data string
	err  error
}

func (s *scriptedReader) Read(p []byte) (int, error) {
	if len(s.steps) == 0 {
		return 0, io.EOF
	}
	st := s.steps[0]
	s.steps = s.steps[1:]
	n := copy(p, st.data)
	return n, st.err
}

// hookClientStream wraps a grpc.ClientStream with optional SendMsg and RecvMsg
// overrides for deterministic stream synchronization in tests.
type hookClientStream struct {
	grpc.ClientStream
	send func(m any) error
	recv func(m any) error
}

func (s *hookClientStream) SendMsg(m any) error {
	if s.send != nil {
		return s.send(m)
	}
	return s.ClientStream.SendMsg(m)
}

func (s *hookClientStream) RecvMsg(m any) error {
	if s.recv != nil {
		return s.recv(m)
	}
	return s.ClientStream.RecvMsg(m)
}

func attachSpan(t *testing.T, rec *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	var found []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == env.DefaultTraceServiceName+".attach" {
			found = append(found, s)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d attach spans, want 1", len(found))
	}
	return found[0]
}

// AT-1: Attach on a TTY process writes output bytes to Stdout once, in order,
// while the process runs, copies Stdin to the process, and returns the exit
// Process with its exit code even while Stdin.Read stays blocked.
func TestAT1AttachCopiesInputAndOutput(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pty allocation is only supported on linux")
	}
	f := newFixture(t)
	sb := f.create(t, "sb-at1")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", `stty -echo; printf "ready\n"; IFS= read -r line; printf "got:%s\n" "$line"; exit 7`},
		Tty:     &ateenvv1alpha.TTY{Rows: 24, Cols: 80},
	})
	if err != nil {
		t.Fatal(err)
	}

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	stdout := newSyncBuffer()
	done := startAttach(ctx, proc, env.AttachOptions{Stdin: pr, Stdout: stdout})

	stdout.waitFor(t, "ready\r\n")
	select {
	case r := <-done:
		t.Fatalf("Attach returned before the process received input: %+v", r)
	default:
	}

	writePipe(t, pw, "hello\n")

	res := awaitAttach(t, done)
	if res.err != nil {
		t.Fatalf("Attach: %v", res.err)
	}
	if res.exit.GetProcessId() != proc.ID() || res.exit.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED || res.exit.GetExitCode() != 7 {
		t.Fatalf("exit = %v, want exited %s with code 7", res.exit, proc.ID())
	}
	if got, want := stdout.String(), "ready\r\ngot:hello\r\n"; got != want {
		t.Fatalf("stdout = %q, want %q", got, want)
	}
}

// AT-2: each TerminalSize received on AttachOptions.Resize calls ResizeProcess
// with those rows and columns, and stty size prints the last size.
func TestAT2AttachForwardsResize(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pty allocation is only supported on linux")
	}
	f := newFixture(t)
	rec := newResizeRecorder()
	c, err := env.NewClient(env.ClientOptions{
		Endpoint:    f.apiURL,
		DialOptions: []grpc.DialOption{grpc.WithUnaryInterceptor(rec.unary)},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	sb := f.createWith(t, c, "sb-at2")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", `stty -echo; printf "ready\n"; IFS= read -r _; printf "size:%s\n" "$(stty size)"; exit 0`},
		Tty:     &ateenvv1alpha.TTY{Rows: 24, Cols: 80},
	})
	if err != nil {
		t.Fatal(err)
	}

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	stdout := newSyncBuffer()
	resize := make(chan env.TerminalSize, 3)
	done := startAttach(ctx, proc, env.AttachOptions{Stdin: pr, Stdout: stdout, Resize: resize})

	stdout.waitFor(t, "ready\r\n")
	want := []env.TerminalSize{{Rows: 30, Cols: 100}, {Rows: 40, Cols: 120}, {Rows: 50, Cols: 132}}
	for _, sz := range want {
		resize <- sz
	}
	calls := rec.wait(t, len(want))
	if len(calls) != len(want) {
		t.Fatalf("got %d ResizeProcess calls, want %d: %+v", len(calls), len(want), calls)
	}
	for i, call := range calls {
		if call.processID != proc.ID() || call.size != want[i] || call.err != nil {
			t.Fatalf("resize[%d] = %+v, want process %s size %+v err nil", i, call, proc.ID(), want[i])
		}
	}

	writePipe(t, pw, "go\n")
	res := awaitAttach(t, done)
	if res.err != nil || res.exit.GetExitCode() != 0 {
		t.Fatalf("Attach = %+v, want exit 0", res)
	}
	if !strings.Contains(stdout.String(), "size:50 132\r\n") {
		t.Fatalf("stdout = %q, want size:50 132", stdout.String())
	}
}

// AT-3: Attach clamps rows and columns above 65535 to 65535 before calling
// ResizeProcess.
func TestAT3AttachClampsSize(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pty allocation is only supported on linux")
	}
	f := newFixture(t)
	rec := newResizeRecorder()
	c, err := env.NewClient(env.ClientOptions{
		Endpoint:    f.apiURL,
		DialOptions: []grpc.DialOption{grpc.WithUnaryInterceptor(rec.unary)},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	sb := f.createWith(t, c, "sb-at3")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", `stty -echo; printf "ready\n"; IFS= read -r _; printf "size:%s\n" "$(stty size)"; exit 0`},
		Tty:     &ateenvv1alpha.TTY{Rows: 24, Cols: 80},
	})
	if err != nil {
		t.Fatal(err)
	}

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	stdout := newSyncBuffer()
	resize := make(chan env.TerminalSize, 4)
	done := startAttach(ctx, proc, env.AttachOptions{Stdin: pr, Stdout: stdout, Resize: resize})

	stdout.waitFor(t, "ready\r\n")
	inputs := []env.TerminalSize{
		{Rows: 65535, Cols: 80},
		{Rows: 65536, Cols: 40},
		{Rows: 30, Cols: 65536},
		{Rows: math.MaxUint32, Cols: math.MaxUint32},
	}
	want := []env.TerminalSize{
		{Rows: 65535, Cols: 80},
		{Rows: 65535, Cols: 40},
		{Rows: 30, Cols: 65535},
		{Rows: 65535, Cols: 65535},
	}
	for _, sz := range inputs {
		resize <- sz
	}
	calls := rec.wait(t, len(want))
	if len(calls) != len(want) {
		t.Fatalf("got %d ResizeProcess calls, want %d: %+v", len(calls), len(want), calls)
	}
	for i, call := range calls {
		if call.processID != proc.ID() || call.size != want[i] || call.err != nil {
			t.Fatalf("resize[%d] = %+v, want process %s size %+v err nil", i, call, proc.ID(), want[i])
		}
	}

	writePipe(t, pw, "go\n")
	res := awaitAttach(t, done)
	if res.err != nil || res.exit.GetExitCode() != 0 {
		t.Fatalf("Attach = %+v, want exit 0", res)
	}
	if !strings.Contains(stdout.String(), "size:65535 65535\r\n") {
		t.Fatalf("stdout = %q, want size:65535 65535", stdout.String())
	}
}

// AT-4: a FailedPrecondition from ResizeProcess on an exited TTY process does
// not end Attach. Attach returns the exit once the exit message arrives.
func TestAT4AttachIgnoresResizeOfExitedProcess(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pty allocation is only supported on linux")
	}
	f := newFixture(t)
	sb := f.create(t, "sb-at4")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", `printf "bye\n"; exit 3`},
		Tty:     &ateenvv1alpha.TTY{Rows: 24, Cols: 80},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proc.Wait(ctx); err != nil {
		t.Fatal(err)
	}

	// Hold the exit message until two ResizeProcess calls have returned from
	// the real guest. The second call proves the resize pump processed the
	// first FailedPrecondition without stopping Attach.
	rec := newResizeRecorder()
	releaseExit := make(chan struct{})
	var count atomic.Int32
	var releaseOnce sync.Once
	unary := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := rec.unary(ctx, method, req, reply, cc, invoker, opts...)
		if method == ateenvv1alpha.ProcessService_ResizeProcess_FullMethodName && count.Add(1) >= 2 {
			releaseOnce.Do(func() { close(releaseExit) })
		}
		return err
	}
	streamInt := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		cs, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil || method != ateenvv1alpha.ProcessService_StreamProcessOutput_FullMethodName {
			return cs, err
		}
		return &hookClientStream{
			ClientStream: cs,
			recv: func(m any) error {
				if err := cs.RecvMsg(m); err != nil {
					return err
				}
				if out, ok := m.(*ateenvv1alpha.ProcessOutput); ok && out.GetExit() != nil {
					select {
					case <-releaseExit:
					case <-ctx.Done():
						// Drain until cs.RecvMsg fails so trailerStream may
						// safely read cs.Trailer().
						for cs.RecvMsg(new(ateenvv1alpha.ProcessOutput)) == nil {
						}
						return status.FromContextError(ctx.Err()).Err()
					}
				}
				return nil
			},
		}, nil
	}
	c, err := env.NewClient(env.ClientOptions{
		Endpoint: f.apiURL,
		DialOptions: []grpc.DialOption{
			grpc.WithUnaryInterceptor(unary),
			grpc.WithStreamInterceptor(streamInt),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	resize := make(chan env.TerminalSize, 2)
	resize <- env.TerminalSize{Rows: 30, Cols: 100}
	resize <- env.TerminalSize{Rows: 40, Cols: 120}
	var stdout bytes.Buffer
	res := awaitAttach(t, startAttach(ctx, c.Env(sb.Atespace(), sb.ID()).Process(proc.ID()), env.AttachOptions{
		Stdout: &stdout,
		Resize: resize,
	}))
	if res.err != nil {
		t.Fatalf("Attach: %v", res.err)
	}
	if res.exit.GetExitCode() != 3 || stdout.String() != "bye\r\n" {
		t.Fatalf("exit = %v, stdout = %q; want code 3 and bye\\r\\n", res.exit, stdout.String())
	}
	calls := rec.wait(t, 2)
	for i, call := range calls {
		if status.Code(call.err) != codes.FailedPrecondition {
			t.Fatalf("resize[%d] err = %v, want FailedPrecondition", i, call.err)
		}
	}
}

// AT-5: when the output stream fails with a resumable failure, Attach reopens
// StreamProcessOutput with follow and stdout_offset equal to the bytes received
// so far, delivering stdout with no gap and no repeated byte.
func TestAT5AttachResumesOutput(t *testing.T) {
	ends := map[string]outputEnd{"EOF": {EOF: true}}
	for _, c := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Aborted, codes.Canceled, codes.Unknown} {
		ends[c.String()] = outputEnd{Code: c, Message: "reset"}
	}
	for name, end := range ends {
		t.Run(name, func(t *testing.T) {
			f := &fakeProcesses{script: []outputAttempt{
				{Messages: []outputMessage{{Stdout: str("ab")}, {Stdout: str("c")}}, End: end},
				stdoutThen("de", end),
				exitWith("f", 5),
			}}
			e := newFakeProcessEnv(t, f)
			var stdout bytes.Buffer
			exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: &stdout})
			if err != nil {
				t.Fatalf("Attach: %v", err)
			}
			if stdout.String() != "abcdef" || exit.GetExitCode() != 5 {
				t.Fatalf("stdout = %q, exit = %v; want abcdef and code 5", stdout.String(), exit)
			}
			_, reqs := f.snapshot()
			wantOffsets(t, reqs, [2]int64{0, 0}, [2]int64{3, 0}, [2]int64{5, 0})
			for _, r := range reqs {
				if !r.GetFollow() || r.GetProcessId() != "p1" {
					t.Fatalf("request %v, want follow for p1", r)
				}
			}
		})
	}
}

// AT-6: against a server that sends response headers at once, a silent process
// stays attached across 20 windows in a row, and none counts against the
// budget.
func TestAT6AttachSilentSessionSurvivesWindows(t *testing.T) {
	const window = 20 * time.Millisecond
	t.Run("twenty_windows", func(t *testing.T) {
		f := &fakeProcesses{script: []outputAttempt{
			{End: outputEnd{Hold: true, Header: true}, Repeat: 20},
			exitWith("", 0),
		}}
		rec := tracetest.NewSpanRecorder()
		c := newFakeProcessClient(t, f, env.ClientOptions{
			TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)),
		})
		env.SetOutputWindowForTest(c, window)

		var stdout bytes.Buffer
		start := time.Now()
		exit, err := c.Env("ate-env", "e1").Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: &stdout})
		elapsed := time.Since(start)
		if err != nil || exit.GetExitCode() != 0 || stdout.Len() != 0 {
			t.Fatalf("Attach = (%v, %v), stdout = %q; want exit 0 and empty stdout", exit, err, stdout.String())
		}
		if elapsed < 20*window {
			t.Fatalf("Attach returned in %v, want at least 20 windows (%v)", elapsed, 20*window)
		}
		_, reqs := f.snapshot()
		if len(reqs) != 21 {
			t.Fatalf("%d output requests, want 21", len(reqs))
		}
		for _, r := range reqs {
			if !r.GetFollow() || r.GetStdoutOffset() != 0 || r.GetStderrOffset() != 0 {
				t.Fatalf("request %v, want follow at (0, 0)", r)
			}
		}
		// The fake records each hold once it sees the cancel, which can land
		// after Attach returns.
		var holds []attemptHold
		for deadline := time.Now().Add(5 * time.Second); len(holds) < 20 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			f.mu.Lock()
			holds = append([]attemptHold(nil), f.holds...)
			f.mu.Unlock()
		}
		if len(holds) != 20 {
			t.Fatalf("%d held attempts, want 20", len(holds))
		}
		for i, h := range holds {
			if h.endedBeforeHeader {
				t.Fatalf("hold %d ended before headers", i)
			}
		}
		if got, ok := attrs(attachSpan(t, rec))[env.AttrOutputResumes]; ok {
			t.Fatalf("ate_env.output_resumes = %v, want absent after window ends", got.Emit())
		}
	})

	t.Run("full_budget_remains", func(t *testing.T) {
		f := &fakeProcesses{script: []outputAttempt{
			{End: outputEnd{Hold: true, Header: true}, Repeat: 20},
			{End: unavailable, Repeat: env.OutputAttempts - 1},
			exitWith("", 0),
		}}
		rec := tracetest.NewSpanRecorder()
		c := newFakeProcessClient(t, f, env.ClientOptions{
			TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)),
		})
		env.SetOutputWindowForTest(c, window)

		exit, err := c.Env("ate-env", "e1").Process("p1").Attach(t.Context(), env.AttachOptions{})
		if err != nil || exit.GetExitCode() != 0 {
			t.Fatalf("Attach = (%v, %v), want exit 0", exit, err)
		}
		if got, ok := attrs(attachSpan(t, rec))[env.AttrOutputResumes]; !ok || got.AsInt64() != env.OutputAttempts-1 {
			t.Fatalf("ate_env.output_resumes = %v (present %v), want %d", got.Emit(), ok, env.OutputAttempts-1)
		}
	})
}

// AT-7: Attach opens no WriteProcessInput stream before Stdin delivers its
// first read, and opens one to send those bytes on the first read.
func TestAT7AttachOpensInputLazily(t *testing.T) {
	t.Run("waits_for_first_read", func(t *testing.T) {
		exitCh := make(chan struct{})
		outOpened := make(chan struct{}, 1)
		f := &fakeProcesses{
			acceptInput: true,
			exitCh:      exitCh,
			onOutput: func(n int, _ *ateenvv1alpha.StreamProcessOutputRequest) {
				if n == 1 {
					notify(outOpened)
				}
			},
		}
		var inputOpens atomic.Int32
		streamInt := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if method == ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName {
				inputOpens.Add(1)
			}
			return streamer(ctx, desc, cc, method, opts...)
		}
		e := newFakeProcessClient(t, f, env.ClientOptions{
			DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(streamInt)},
		}).Env("ate-env", "e1")
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		sr := &signalReader{r: pr, entered: make(chan struct{}, 4)}
		sr.zeroFirst.Store(true)

		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: sr, Stdout: io.Discard})
		awaitCh(t, outOpened, "first output stream")
		awaitCh(t, sr.entered, "stdin Read")
		if opens := inputOpens.Load(); opens != 0 {
			t.Fatalf("opened %d input streams before first read", opens)
		}

		writePipe(t, pw, "hi")
		snap := f.waitInput(t, "first read", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].data == "hi"
		})
		if snap[0].processID != "p1" {
			t.Fatalf("process_id = %q, want p1", snap[0].processID)
		}

		// A second read inside the window stays on the same stream.
		writePipe(t, pw, "!")
		snap = f.waitInput(t, "second read", func(s []recordedInput) bool {
			return len(s) >= 1 && s[0].data == "hi!"
		})
		if len(snap) != 1 {
			t.Fatalf("got %d input streams within window, want 1: %+v", len(snap), snap)
		}

		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("nil_stdin", func(t *testing.T) {
		f := &fakeProcesses{acceptInput: true, script: []outputAttempt{exitWith("ok", 0)}}
		e := newFakeProcessEnv(t, f)
		if _, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: io.Discard}); err != nil {
			t.Fatal(err)
		}
		if got := f.inputSnapshot(); len(got) != 0 {
			t.Fatalf("opened %d input streams with nil Stdin: %+v", len(got), got)
		}
	})
}

// AT-35: once the window has passed since the open WriteProcessInput stream
// opened, Attach closes it with CloseAndRecv and opens a new stream before
// sending the next read. Input across streams arrives once, in order.
func TestAT35AttachRotatesInputStream(t *testing.T) {
	const window = 60 * time.Millisecond
	exitCh := make(chan struct{})
	releaseClose := make(chan struct{})
	f := &fakeProcesses{
		acceptInput: true,
		exitCh:      exitCh,
		inputPlan:   []inputScript{{blockClose: releaseClose}},
	}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetOutputWindowForTest(c, window)

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

	writePipe(t, pw, "one")
	f.waitInput(t, "stream 0 data", func(s []recordedInput) bool {
		return len(s) == 1 && s[0].data == "one"
	})

	time.Sleep(window + 20*time.Millisecond)
	writePipe(t, pw, "two")
	// Stream 0 must see client EOF (without close=true), and stream 1 must wait
	// until CloseAndRecv receives stream 0's response.
	f.waitInput(t, "stream 0 EOF", func(s []recordedInput) bool {
		return len(s) >= 1 && s[0].clientEOF
	})
	time.Sleep(20 * time.Millisecond)
	if snap := f.inputSnapshot(); len(snap) != 1 || snap[0].sawClose {
		t.Fatalf("before CloseAndRecv returned: got %+v, want 1 stream with sawClose=false", snap)
	}
	close(releaseClose)

	f.waitInput(t, "stream 1 data", func(s []recordedInput) bool {
		return len(s) == 2 && s[1].data == "two"
	})

	time.Sleep(window + 20*time.Millisecond)
	writePipe(t, pw, "three")
	snap := f.waitInput(t, "stream 2 data", func(s []recordedInput) bool {
		return len(s) == 3 && s[2].data == "three"
	})

	want := []string{"one", "two", "three"}
	for i, w := range want {
		if snap[i].processID != "p1" || snap[i].data != w || snap[i].sawClose {
			t.Fatalf("stream[%d] = %+v, want process p1 data %q sawClose=false", i, snap[i], w)
		}
	}
	if !snap[0].clientEOF || !snap[1].clientEOF {
		t.Fatalf("rotated streams missing clientEOF: %+v", snap)
	}

	close(exitCh)
	if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
		t.Fatalf("Attach = %+v, want exit 0", res)
	}
}

// AT-8: when a send on the input stream fails (including a cut inside the
// window without an output failure), Attach does not resend those bytes, and
// the next read goes on a new stream. Each sent request keeps its own payload
// slice across later stdin reads.
func TestAT8AttachDoesNotResendInput(t *testing.T) {
	t.Run("failed_send_dropped", func(t *testing.T) {
		exitCh := make(chan struct{})
		f := &fakeProcesses{
			acceptInput: true,
			exitCh:      exitCh,
			inputPlan:   []inputScript{{cutAfter: len("first"), cutCode: codes.Unavailable}},
		}
		var streamNum atomic.Int32
		var firstReq, secondReq atomic.Pointer[ateenvv1alpha.WriteProcessInputRequest]
		secondFailed := make(chan error, 1)
		streamInt := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			cs, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName {
				return cs, err
			}
			if streamNum.Add(1) != 1 {
				return cs, nil
			}
			var sends int
			return &hookClientStream{
				ClientStream: cs,
				send: func(m any) error {
					sends++
					req := m.(*ateenvv1alpha.WriteProcessInputRequest)
					switch sends {
					case 1:
						firstReq.Store(req)
					case 2:
						secondReq.Store(req)
						// Wait for the server's cut status to arrive at the
						// client transport so SendMsg observes the failure.
						_, _ = cs.Header()
					}
					err := cs.SendMsg(m)
					if sends == 2 {
						secondFailed <- err
					}
					return err
				},
			}, nil
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{
			DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(streamInt)},
		})

		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

		writePipe(t, pw, "first")
		f.waitInput(t, "stream 0 cut", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].data == "first" && s[0].ended
		})

		writePipe(t, pw, "lost")
		select {
		case err := <-secondFailed:
			if err == nil {
				t.Fatal("expected second SendMsg on cut stream to fail")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for second SendMsg")
		}
		if got := string(firstReq.Load().GetData()); got != "first" {
			t.Fatalf("retained first request data after second read = %q, want %q", got, "first")
		}

		writePipe(t, pw, "after")
		snap := f.waitInput(t, "stream 1 data", func(s []recordedInput) bool {
			return len(s) == 2 && strings.Contains(s[1].data, "after")
		})
		if snap[0].data != "first" || snap[1].data != "after" || snap[1].processID != "p1" {
			t.Fatalf("input streams = %+v, want [first, after] with lost omitted", snap)
		}
		if got := string(firstReq.Load().GetData()); got != "first" {
			t.Fatalf("retained first request data after third read = %q, want %q", got, "first")
		}
		if got := string(secondReq.Load().GetData()); got != "lost" {
			t.Fatalf("retained second request data after third read = %q, want %q", got, "lost")
		}

		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("blocked_send_does_not_delay_return", func(t *testing.T) {
		exitCh := make(chan struct{})
		f := &fakeProcesses{acceptInput: true, exitCh: exitCh}
		sendEntered := make(chan struct{}, 1)
		releaseSend := make(chan struct{})
		t.Cleanup(func() { close(releaseSend) })
		streamInt := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			cs, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName {
				return cs, err
			}
			return &hookClientStream{
				ClientStream: cs,
				send: func(m any) error {
					notify(sendEntered)
					<-releaseSend
					return cs.SendMsg(m)
				},
			}, nil
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{
			DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(streamInt)},
		})
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

		writePipe(t, pw, "stuck")
		awaitCh(t, sendEntered, "blocked SendMsg")
		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("open_error_drops_read", func(t *testing.T) {
		exitCh := make(chan struct{})
		f := &fakeProcesses{acceptInput: true, exitCh: exitCh}
		var opens atomic.Int32
		openFailed := make(chan struct{}, 1)
		streamInt := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if method == ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName && opens.Add(1) == 1 {
				notify(openFailed)
				return nil, status.Error(codes.Unavailable, "open failed")
			}
			return streamer(ctx, desc, cc, method, opts...)
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{
			DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(streamInt)},
		})
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

		writePipe(t, pw, "lost")
		awaitCh(t, openFailed, "first WriteProcessInput open failure")
		writePipe(t, pw, "after")
		snap := f.waitInput(t, "stream 0 data", func(s []recordedInput) bool {
			return len(s) == 1 && strings.Contains(s[0].data, "after")
		})
		if snap[0].data != "after" || snap[0].processID != "p1" || opens.Load() != 2 {
			t.Fatalf("streams = %+v, opens = %d; want [after] across 2 opens", snap, opens.Load())
		}

		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})
}

// AT-8: bytes read after an idle input stream passed the window and was cut by
// the route timeout open a new stream and reach the process.
func TestAT8AttachReopensCutIdleInput(t *testing.T) {
	const window = 60 * time.Millisecond
	exitCh := make(chan struct{})
	cut0 := make(chan struct{})
	f := &fakeProcesses{
		acceptInput: true,
		exitCh:      exitCh,
		inputPlan:   []inputScript{{cutCh: cut0, cutCode: codes.DeadlineExceeded}},
	}
	c := newFakeProcessClient(t, f, env.ClientOptions{})
	env.SetOutputWindowForTest(c, window)

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

	writePipe(t, pw, "first")
	f.waitInput(t, "stream 0 data", func(s []recordedInput) bool {
		return len(s) == 1 && s[0].data == "first"
	})

	time.Sleep(window + 20*time.Millisecond)
	close(cut0)
	f.waitInput(t, "stream 0 cut", func(s []recordedInput) bool {
		return len(s) == 1 && s[0].ended
	})

	writePipe(t, pw, "second")
	snap := f.waitInput(t, "stream 1 data", func(s []recordedInput) bool {
		return len(s) == 2 && s[1].data == "second"
	})
	if snap[0].data != "first" || status.Code(snap[0].endErr) != codes.DeadlineExceeded || snap[1].processID != "p1" {
		t.Fatalf("input streams = %+v, want [first (DeadlineExceeded), second] for p1", snap)
	}

	close(exitCh)
	if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
		t.Fatalf("Attach = %+v, want exit 0", res)
	}
}

// AT-38: a resumable output failure drops any open WriteProcessInput stream so
// the next read opens a new stream and reaches the process without losing that
// read, including during backoff and before the reopened stream sends headers.
func TestAT38AttachDropsInputStreamOnOutputFailure(t *testing.T) {
	t.Run("cut_stream_during_wake", func(t *testing.T) {
		fail1 := make(chan struct{})
		wake := make(chan struct{})
		finish := make(chan struct{})
		cut0 := make(chan struct{})
		attempt2 := make(chan struct{}, 1)
		f := &fakeProcesses{
			acceptInput: true,
			inputPlan:   []inputScript{{cutCh: cut0, cutCode: codes.Internal}},
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Internal, Message: "suspended"}},
				{Before: wake, Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}},
			},
			onOutput: func(n int, _ *ateenvv1alpha.StreamProcessOutputRequest) {
				if n == 2 {
					notify(attempt2)
				}
			},
		}
		e := newFakeProcessEnv(t, f)
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

		writePipe(t, pw, "first")
		f.waitInput(t, "stream 0 data", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].data == "first"
		})

		close(cut0)
		f.waitInput(t, "stream 0 cut", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].ended
		})
		close(fail1)
		// Attempt 2 has arrived while wake is still blocked, so disconnected
		// has run and reconnected has not.
		awaitCh(t, attempt2, "output attempt 2")

		writePipe(t, pw, "second")
		snap := f.waitInput(t, "stream 1 data", func(s []recordedInput) bool {
			return len(s) == 2 && s[1].data == "second"
		})
		if snap[0].data != "first" || snap[1].processID != "p1" {
			t.Fatalf("input streams = %+v, want [first, second] for p1", snap)
		}

		close(wake)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("hung_stream_dropped_during_backoff", func(t *testing.T) {
		fail1 := make(chan struct{})
		neverClose := make(chan struct{})
		f := &fakeProcesses{
			acceptInput: true,
			inputPlan:   []inputScript{{blockClose: neverClose}},
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Internal, Message: "suspended"}},
				exitWith("", 0),
			},
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{})
		env.SetPollBoundsForTest(c, time.Hour, time.Hour)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		done := startAttach(ctx, c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

		writePipe(t, pw, "first")
		f.waitInput(t, "stream 0 data", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].data == "first"
		})

		close(fail1)
		f.waitInput(t, "stream 0 dropped", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].ended
		})
		if _, reqs := f.snapshot(); len(reqs) != 1 {
			t.Fatalf("%d output requests, want 1 (still in backoff)", len(reqs))
		}

		writePipe(t, pw, "second")
		snap := f.waitInput(t, "stream 1 data during backoff", func(s []recordedInput) bool {
			return len(s) == 2 && s[1].data == "second"
		})
		if snap[0].data != "first" || snap[0].sawClose || snap[1].processID != "p1" {
			t.Fatalf("input streams = %+v, want [first, second] without close", snap)
		}
		if _, reqs := f.snapshot(); len(reqs) != 1 {
			t.Fatalf("%d output requests, want 1 (still in backoff)", len(reqs))
		}

		cancel()
		if res := awaitAttach(t, done); !errors.Is(res.err, context.Canceled) {
			t.Fatalf("Attach = %+v, want context.Canceled", res)
		}
	})

	t.Run("drop_during_open_stdin", func(t *testing.T) {
		fail1 := make(chan struct{})
		finish := make(chan struct{})
		f := &fakeProcesses{
			acceptInput: true,
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Internal, Message: "suspended"}},
				{Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}},
			},
		}
		var opens atomic.Int32
		openEntered := make(chan struct{}, 1)
		streamInt := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if method == ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName && opens.Add(1) == 1 {
				notify(openEntered)
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return streamer(ctx, desc, cc, method, opts...)
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{
			DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(streamInt)},
		})
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

		writePipe(t, pw, "first")
		awaitCh(t, openEntered, "first WriteProcessInput open")
		close(fail1)
		snap := f.waitInput(t, "first on retried stream", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].data == "first"
		})
		if opens.Load() != 2 || snap[0].processID != "p1" {
			t.Fatalf("opens = %d, streams = %+v; want 2 opens and [first]", opens.Load(), snap)
		}

		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("drop_during_rotation_close", func(t *testing.T) {
		const window = 60 * time.Millisecond
		fail1 := make(chan struct{})
		finish := make(chan struct{})
		neverClose := make(chan struct{})
		f := &fakeProcesses{
			acceptInput: true,
			inputPlan:   []inputScript{{blockClose: neverClose}},
			script: []outputAttempt{
				// Hold headers until fail1 so attempt 1 does not rotate before
				// the input rotation starts.
				{Before: fail1, End: outputEnd{Code: codes.Internal, Message: "suspended"}},
				{Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}, Repeat: 200},
			},
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{})
		env.SetOutputWindowForTest(c, window)

		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

		writePipe(t, pw, "first")
		f.waitInput(t, "stream 0 data", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].data == "first"
		})
		time.Sleep(window + 20*time.Millisecond)
		writePipe(t, pw, "second")
		f.waitInput(t, "stream 0 EOF blocked in CloseAndRecv", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].clientEOF
		})

		close(fail1)
		snap := f.waitInput(t, "stream 1 data after unblocked rotation", func(s []recordedInput) bool {
			return len(s) == 2 && s[1].data == "second"
		})
		if snap[0].data != "first" || snap[1].processID != "p1" {
			t.Fatalf("input streams = %+v, want [first, second] for p1", snap)
		}

		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("window_end_keeps_input_stream", func(t *testing.T) {
		const window = time.Second
		releaseHeaders1 := make(chan struct{})
		exitCh := make(chan struct{})
		attempt1 := make(chan struct{}, 1)
		attempt2 := make(chan struct{}, 1)
		f := &fakeProcesses{
			acceptInput: true,
			script: []outputAttempt{
				{Before: releaseHeaders1, End: outputEnd{Hold: true, Header: true}},
				{Header: true, Messages: []outputMessage{{Wait: exitCh, ExitCode: code(0)}}, Repeat: 10},
			},
			onOutput: func(n int, _ *ateenvv1alpha.StreamProcessOutputRequest) {
				switch n {
				case 1:
					notify(attempt1)
				case 2:
					notify(attempt2)
				}
			},
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{})
		env.SetOutputWindowForTest(c, window)

		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdin: pr, Stdout: io.Discard})

		awaitCh(t, attempt1, "output attempt 1")
		// Let attempt 1's window timer expire while headers stay held, so
		// stream 0 opens cleanly before the window end and gets a full window
		// of margin after it.
		time.Sleep(window + 20*time.Millisecond)
		writePipe(t, pw, "first")
		f.waitInput(t, "stream 0 data", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].data == "first"
		})
		if _, reqs := f.snapshot(); len(reqs) != 1 {
			t.Fatalf("%d output requests before window end, want 1", len(reqs))
		}
		close(releaseHeaders1)
		awaitCh(t, attempt2, "output attempt 2 after window end")

		writePipe(t, pw, "second")
		snap := f.waitInput(t, "second on stream 0", func(s []recordedInput) bool {
			var all string
			for _, r := range s {
				all += r.data
			}
			return all == "firstsecond"
		})
		if len(snap) != 1 || snap[0].data != "firstsecond" {
			t.Fatalf("input streams = %+v, want 1 stream kept across output window end", snap)
		}

		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})
}

// AT-9: after a reopened output stream following a resumable failure delivers
// its response headers or its first message, Attach calls ResizeProcess once
// with the latest size it received, when it received one.
func TestAT9AttachResendsSizeAfterReconnect(t *testing.T) {
	t.Run("headers_after_failure", func(t *testing.T) {
		fail1 := make(chan struct{})
		sendHeaders3 := make(chan struct{})
		finish := make(chan struct{})
		attempt3 := make(chan struct{}, 1)
		f := &fakeProcesses{
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Unavailable, Message: "cut"}},
				{End: unavailable},
				{Before: sendHeaders3, Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}},
			},
			onOutput: func(n int, _ *ateenvv1alpha.StreamProcessOutputRequest) {
				if n == 3 {
					notify(attempt3)
				}
			},
		}
		e := newFakeProcessEnv(t, f)
		resize := make(chan env.TerminalSize, 2)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdout: io.Discard, Resize: resize})

		resize <- env.TerminalSize{Rows: 30, Cols: 100}
		resize <- env.TerminalSize{Rows: 70000, Cols: 120}
		f.waitResizes(t, 2)

		close(fail1)
		awaitCh(t, attempt3, "output attempt 3")
		time.Sleep(20 * time.Millisecond)
		if got := f.resizeSnapshot(); len(got) != 2 {
			t.Fatalf("resizes before headers = %+v, want 2", got)
		}

		close(sendHeaders3)
		f.waitResizes(t, 3)
		time.Sleep(20 * time.Millisecond)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		want := []env.TerminalSize{{Rows: 30, Cols: 100}, {Rows: 65535, Cols: 120}, {Rows: 65535, Cols: 120}}
		if got := f.resizeSnapshot(); !slices.Equal(got, want) {
			t.Fatalf("resizes = %+v, want %+v", got, want)
		}
	})

	t.Run("first_message_after_failure", func(t *testing.T) {
		fail1 := make(chan struct{})
		finish := make(chan struct{})
		f := &fakeProcesses{
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Internal, Message: "cut"}},
				{Messages: []outputMessage{{Stdout: str("hi")}, {Stdout: str("!")}, {Wait: finish, ExitCode: code(0)}}},
			},
		}
		e := newFakeProcessEnv(t, f)
		stdout := newSyncBuffer()
		resize := make(chan env.TerminalSize, 1)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdout: stdout, Resize: resize})

		resize <- env.TerminalSize{Rows: 40, Cols: 120}
		f.waitResizes(t, 1)
		close(fail1)
		stdout.waitFor(t, "hi!")
		f.waitResizes(t, 2)
		time.Sleep(20 * time.Millisecond)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		want := []env.TerminalSize{{Rows: 40, Cols: 120}, {Rows: 40, Cols: 120}}
		if got := f.resizeSnapshot(); !slices.Equal(got, want) {
			t.Fatalf("resizes = %+v, want %+v", got, want)
		}
	})

	t.Run("no_size_received", func(t *testing.T) {
		finish := make(chan struct{})
		f := &fakeProcesses{
			script: []outputAttempt{
				{End: unavailable},
				{Header: true, Messages: []outputMessage{{Stdout: str("ok")}, {Wait: finish, ExitCode: code(0)}}},
			},
		}
		e := newFakeProcessEnv(t, f)
		stdout := newSyncBuffer()
		resize := make(chan env.TerminalSize)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdout: stdout, Resize: resize})

		stdout.waitFor(t, "ok")
		time.Sleep(20 * time.Millisecond)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		if got := f.resizeSnapshot(); len(got) != 0 {
			t.Fatalf("resizes = %+v, want none", got)
		}
	})

	t.Run("window_end_does_not_resend", func(t *testing.T) {
		exitCh := make(chan struct{})
		var seen atomic.Int32
		outNotify := make(chan struct{}, 1)
		f := &fakeProcesses{
			exitCh: exitCh,
			onOutput: func(n int, _ *ateenvv1alpha.StreamProcessOutputRequest) {
				seen.Store(int32(n))
				notify(outNotify)
			},
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{})
		env.SetOutputWindowForTest(c, 40*time.Millisecond)
		resize := make(chan env.TerminalSize, 1)
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdout: io.Discard, Resize: resize})

		resize <- env.TerminalSize{Rows: 40, Cols: 120}
		f.waitResizes(t, 1)
		target := max(seen.Load(), 1) + 2
		for seen.Load() < target {
			awaitCh(t, outNotify, "output window reopen")
		}
		time.Sleep(20 * time.Millisecond)
		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		want := []env.TerminalSize{{Rows: 40, Cols: 120}}
		if got := f.resizeSnapshot(); !slices.Equal(got, want) {
			t.Fatalf("resizes = %+v, want %+v", got, want)
		}
	})

	t.Run("closed_resize_channel_still_resends", func(t *testing.T) {
		fail1 := make(chan struct{})
		finish := make(chan struct{})
		f := &fakeProcesses{
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Unavailable, Message: "cut"}},
				{Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}},
			},
		}
		e := newFakeProcessEnv(t, f)
		resize := make(chan env.TerminalSize, 1)
		resize <- env.TerminalSize{Rows: 40, Cols: 120}
		close(resize)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdout: io.Discard, Resize: resize})

		f.waitResizes(t, 1)
		close(fail1)
		f.waitResizes(t, 2)
		time.Sleep(20 * time.Millisecond)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		want := []env.TerminalSize{{Rows: 40, Cols: 120}, {Rows: 40, Cols: 120}}
		if got := f.resizeSnapshot(); !slices.Equal(got, want) {
			t.Fatalf("resizes = %+v, want %+v", got, want)
		}
	})

	t.Run("slow_resend_does_not_block_output", func(t *testing.T) {
		fail1 := make(chan struct{})
		resendStarted := make(chan struct{})
		sawLive := make(chan struct{})
		var calls atomic.Int32
		var startOnce sync.Once
		f := &fakeProcesses{
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Unavailable, Message: "cut"}},
				{Header: true, Messages: []outputMessage{
					{Wait: resendStarted, Stdout: str("live")},
					{Wait: sawLive, ExitCode: code(0)},
				}},
			},
			resizeFn: func(ctx context.Context, _ *ateenvv1alpha.ResizeProcessRequest) error {
				if calls.Add(1) == 2 {
					startOnce.Do(func() { close(resendStarted) })
					<-ctx.Done()
					return status.FromContextError(ctx.Err()).Err()
				}
				return nil
			},
		}
		e := newFakeProcessEnv(t, f)
		stdout := newSyncBuffer()
		resize := make(chan env.TerminalSize, 1)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdout: stdout, Resize: resize})

		resize <- env.TerminalSize{Rows: 40, Cols: 120}
		f.waitResizes(t, 1)
		close(fail1)
		// "live" arrives only after the second ResizeProcess is blocked in
		// resizeFn, proving reconnected never stalls Recv.
		stdout.waitFor(t, "live")
		close(sawLive)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("hung_resize_canceled_on_disconnect", func(t *testing.T) {
		fail1 := make(chan struct{})
		releaseHeaders2 := make(chan struct{})
		finish := make(chan struct{})
		firstStarted := make(chan struct{}, 1)
		firstCanceled := make(chan struct{}, 1)
		var calls atomic.Int32
		f := &fakeProcesses{
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Unavailable, Message: "cut"}},
				{Before: releaseHeaders2, Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}},
			},
			resizeFn: func(ctx context.Context, _ *ateenvv1alpha.ResizeProcessRequest) error {
				if calls.Add(1) == 1 {
					notify(firstStarted)
					<-ctx.Done()
					notify(firstCanceled)
					return status.FromContextError(ctx.Err()).Err()
				}
				return nil
			},
		}
		e := newFakeProcessEnv(t, f)
		resize := make(chan env.TerminalSize, 1)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdout: io.Discard, Resize: resize})

		resize <- env.TerminalSize{Rows: 40, Cols: 120}
		awaitCh(t, firstStarted, "first ResizeProcess")
		close(fail1)
		awaitCh(t, firstCanceled, "first ResizeProcess canceled on disconnect")
		close(releaseHeaders2)
		f.waitResizes(t, 2)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		want := []env.TerminalSize{{Rows: 40, Cols: 120}, {Rows: 40, Cols: 120}}
		if got := f.resizeSnapshot(); !slices.Equal(got, want) {
			t.Fatalf("resizes = %+v, want %+v", got, want)
		}
	})

	t.Run("hung_resize_started_during_reconnect_canceled", func(t *testing.T) {
		fail1 := make(chan struct{})
		attempt2 := make(chan struct{}, 1)
		releaseHeaders2 := make(chan struct{})
		finish := make(chan struct{})
		firstStarted := make(chan struct{}, 1)
		firstCanceled := make(chan struct{}, 1)
		var calls atomic.Int32
		f := &fakeProcesses{
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Unavailable, Message: "cut"}},
				{Before: releaseHeaders2, Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}},
			},
			onOutput: func(n int, _ *ateenvv1alpha.StreamProcessOutputRequest) {
				if n == 2 {
					notify(attempt2)
				}
			},
			resizeFn: func(ctx context.Context, _ *ateenvv1alpha.ResizeProcessRequest) error {
				if calls.Add(1) == 1 {
					notify(firstStarted)
					<-ctx.Done()
					notify(firstCanceled)
					return status.FromContextError(ctx.Err()).Err()
				}
				return nil
			},
		}
		rec := newResizeRecorder()
		c := newFakeProcessClient(t, f, env.ClientOptions{
			DialOptions: []grpc.DialOption{grpc.WithUnaryInterceptor(rec.unary)},
		})
		resize := make(chan env.TerminalSize, 1)
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{Stdout: io.Discard, Resize: resize})

		close(fail1)
		awaitCh(t, attempt2, "output attempt 2")
		// Start the resize after disconnected ran, before attempt 2 sends headers.
		resize <- env.TerminalSize{Rows: 40, Cols: 120}
		awaitCh(t, firstStarted, "first ResizeProcess")
		close(releaseHeaders2)
		awaitCh(t, firstCanceled, "first ResizeProcess canceled on reconnect")
		recs := rec.wait(t, 2)
		if status.Code(recs[0].err) != codes.Canceled || recs[1].err != nil {
			t.Fatalf("resize results = %+v, want [Canceled, nil]", recs)
		}
		time.Sleep(20 * time.Millisecond)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		want := []env.TerminalSize{{Rows: 40, Cols: 120}, {Rows: 40, Cols: 120}}
		if got := f.resizeSnapshot(); !slices.Equal(got, want) {
			t.Fatalf("resizes = %+v, want %+v", got, want)
		}
	})

	t.Run("failed_resize_resent_after_reconnect", func(t *testing.T) {
		fail1 := make(chan struct{})
		finish := make(chan struct{})
		var calls atomic.Int32
		f := &fakeProcesses{
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Unavailable, Message: "cut"}},
				{Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}},
			},
			resizeFn: func(context.Context, *ateenvv1alpha.ResizeProcessRequest) error {
				if calls.Add(1) == 1 {
					return status.Error(codes.Unavailable, "outage")
				}
				return nil
			},
		}
		e := newFakeProcessEnv(t, f)
		resize := make(chan env.TerminalSize, 1)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdout: io.Discard, Resize: resize})

		resize <- env.TerminalSize{Rows: 40, Cols: 120}
		f.waitResizes(t, 1)
		close(fail1)
		f.waitResizes(t, 2)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		want := []env.TerminalSize{{Rows: 40, Cols: 120}, {Rows: 40, Cols: 120}}
		if got := f.resizeSnapshot(); !slices.Equal(got, want) {
			t.Fatalf("resizes = %+v, want %+v", got, want)
		}
	})

	t.Run("closed_empty_resize_channel", func(t *testing.T) {
		finish := make(chan struct{})
		f := &fakeProcesses{
			script: []outputAttempt{
				{End: unavailable},
				{Header: true, Messages: []outputMessage{{Stdout: str("ok")}, {Wait: finish, ExitCode: code(0)}}},
			},
		}
		e := newFakeProcessEnv(t, f)
		stdout := newSyncBuffer()
		resize := make(chan env.TerminalSize)
		close(resize)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdout: stdout, Resize: resize})

		stdout.waitFor(t, "ok")
		time.Sleep(20 * time.Millisecond)
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		if got := f.resizeSnapshot(); len(got) != 0 {
			t.Fatalf("resizes = %+v, want none", got)
		}
	})
}

// AT-10: a NotFound for the process returns a ProcessLostError naming the
// process, without another reopen.
func TestAT10AttachEndsOnLostProcess(t *testing.T) {
	notFound := outputEnd{Code: codes.NotFound, Message: `process "p1" not found`}
	for _, tc := range []struct {
		name         string
		script       []outputAttempt
		wantReceived int64
		wantReqs     int
	}{
		{"first_attempt", []outputAttempt{{End: notFound}, exitWith("never", 0)}, 0, 1},
		{"reopen", []outputAttempt{
			{Messages: []outputMessage{{Stdout: str("abc")}, {Stderr: str("de")}}, End: unavailable},
			{End: notFound},
			exitWith("never", 0),
		}, 5, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeProcesses{script: tc.script}
			e := newFakeProcessEnv(t, f)
			exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: io.Discard})
			var lost *env.ProcessLostError
			if exit != nil || !errors.As(err, &lost) {
				t.Fatalf("Attach = (%v, %v), want nil and *ProcessLostError", exit, err)
			}
			if lost.ProcessID != "p1" || lost.Received != tc.wantReceived || !strings.Contains(err.Error(), "p1") {
				t.Fatalf("ProcessLostError = %+v (%q), want p1 and %d bytes", lost, err, tc.wantReceived)
			}
			if !errors.Is(err, env.ErrNotFound) || status.Code(err) != codes.NotFound || !env.Retryable(err) {
				t.Fatalf("err = %v, want retryable ErrNotFound", err)
			}
			if _, reqs := f.snapshot(); len(reqs) != tc.wantReqs {
				t.Fatalf("%d output requests, want %d", len(reqs), tc.wantReqs)
			}
		})
	}
}

// AT-11: a reopen that answers NotFound naming the environment returns the
// environment error without another reopen.
func TestAT11AttachEndsOnLostEnvironment(t *testing.T) {
	for _, msg := range []string{"environment ate-env/e1 not found", "actor ate-env/e1 not found"} {
		t.Run(msg, func(t *testing.T) {
			f := &fakeProcesses{script: []outputAttempt{
				stdoutThen("a", unavailable),
				{End: outputEnd{Code: codes.NotFound, Message: msg}},
				exitWith("never", 0),
			}}
			e := newFakeProcessEnv(t, f)
			exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: io.Discard})
			var lost *env.ProcessLostError
			if exit != nil || errors.As(err, &lost) || !errors.Is(err, env.ErrNotFound) || status.Code(err) != codes.NotFound || !env.Retryable(err) {
				t.Fatalf("Attach = (%v, %v), want retryable environment NotFound", exit, err)
			}
			if !strings.Contains(err.Error(), msg) {
				t.Fatalf("err = %q, want message containing %q", err, msg)
			}
			if _, reqs := f.snapshot(); len(reqs) != 2 {
				t.Fatalf("%d output requests, want 2", len(reqs))
			}
		})
	}
}

// AT-12: when the caller's context ends, Attach stops sending input and sizes
// and returns the context error without another reopen. A blocked synchronous
// write to Stdout or Stderr delays return until the caller unblocks it, and a
// write error from that write is returned (AT-39).
func TestAT12AttachStopsOnCancel(t *testing.T) {
	t.Run("cancel", func(t *testing.T) {
		outOpened := make(chan struct{}, 1)
		f := &fakeProcesses{
			acceptInput: true,
			script: []outputAttempt{
				{End: outputEnd{Hold: true, Header: true}},
				exitWith("never", 0),
			},
			onOutput: func(n int, _ *ateenvv1alpha.StreamProcessOutputRequest) {
				if n == 1 {
					notify(outOpened)
				}
			},
		}
		e := newFakeProcessEnv(t, f)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		sr := &signalReader{r: pr, entered: make(chan struct{}, 4)}
		resize := make(chan env.TerminalSize, 4)
		done := startAttach(ctx, e.Process("p1"), env.AttachOptions{Stdin: sr, Stdout: io.Discard, Resize: resize})

		awaitCh(t, outOpened, "first output stream")
		awaitCh(t, sr.entered, "first stdin Read")
		writePipe(t, pw, "before")
		f.waitInput(t, "before", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].data == "before"
		})
		awaitCh(t, sr.entered, "second stdin Read")

		resize <- env.TerminalSize{Rows: 30, Cols: 100}
		f.waitResizes(t, 1)

		cancel()
		res := awaitAttach(t, done)
		if res.exit != nil || !errors.Is(res.err, context.Canceled) {
			t.Fatalf("Attach = %+v, want nil and context.Canceled", res)
		}

		// Unblock the in-flight Read and send a new size. Neither may go out.
		writePipe(t, pw, "after")
		_ = pw.Close()
		resize <- env.TerminalSize{Rows: 50, Cols: 132}
		time.Sleep(30 * time.Millisecond)

		select {
		case <-sr.entered:
			t.Fatal("stdin pump started another Read after cancel")
		default:
		}
		if _, reqs := f.snapshot(); len(reqs) != 1 {
			t.Fatalf("%d output requests, want 1", len(reqs))
		}
		if snap := f.inputSnapshot(); len(snap) != 1 || snap[0].data != "before" || snap[0].sawClose {
			t.Fatalf("input streams after cancel = %+v, want only before without close", snap)
		}
		if got := f.resizeSnapshot(); !slices.Equal(got, []env.TerminalSize{{Rows: 30, Cols: 100}}) {
			t.Fatalf("resizes after cancel = %+v, want [{30 100}]", got)
		}
	})

	t.Run("deadline", func(t *testing.T) {
		f := &fakeProcesses{script: []outputAttempt{
			{End: outputEnd{Hold: true, Header: true}},
			exitWith("never", 0),
		}}
		e := newFakeProcessEnv(t, f)
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		exit, err := e.Process("p1").Attach(ctx, env.AttachOptions{Stdout: io.Discard})
		if exit != nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Attach = (%v, %v), want nil and context.DeadlineExceeded", exit, err)
		}
		time.Sleep(20 * time.Millisecond)
		if _, reqs := f.snapshot(); len(reqs) > 1 {
			t.Fatalf("%d output requests, want at most 1", len(reqs))
		}
	})

	t.Run("already_canceled", func(t *testing.T) {
		f := &fakeProcesses{acceptInput: true, script: []outputAttempt{exitWith("never", 0)}}
		e := newFakeProcessEnv(t, f)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		sr := &signalReader{r: strings.NewReader("hi"), entered: make(chan struct{}, 1)}
		resize := make(chan env.TerminalSize, 1)
		resize <- env.TerminalSize{Rows: 30, Cols: 100}
		exit, err := e.Process("p1").Attach(ctx, env.AttachOptions{Stdin: sr, Stdout: io.Discard, Resize: resize})
		if exit != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("Attach = (%v, %v), want nil and context.Canceled", exit, err)
		}
		time.Sleep(20 * time.Millisecond)
		if len(sr.entered) != 0 {
			t.Fatal("stdin Read ran on an already-canceled context")
		}
		if _, reqs := f.snapshot(); len(reqs) != 0 || len(f.inputSnapshot()) != 0 || len(f.resizeSnapshot()) != 0 {
			t.Fatalf("expected no RPCs on already-canceled context: out=%d in=%d resize=%d", len(reqs), len(f.inputSnapshot()), len(f.resizeSnapshot()))
		}
	})

	for _, tc := range []struct {
		name        string
		stderr      bool
		closeReader bool
		wantErr     error
	}{
		{"blocked_stdout_pipe_drained", false, false, context.Canceled},
		{"blocked_stderr_pipe_drained", true, false, context.Canceled},
		{"blocked_stdout_pipe_closed", false, true, io.ErrClosedPipe},
		{"blocked_stderr_pipe_closed", true, true, io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const payload = "blocked"
			msg := outputMessage{Stdout: str(payload)}
			if tc.stderr {
				msg = outputMessage{Stderr: str(payload)}
			}
			f := &fakeProcesses{
				acceptInput: true,
				script: []outputAttempt{
					{Header: true, Messages: []outputMessage{msg}, End: outputEnd{Hold: true}},
					exitWith("never", 0),
				},
			}
			e := newFakeProcessEnv(t, f)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			inR, inW := io.Pipe()
			t.Cleanup(func() { _ = inW.Close() })
			sr := &signalReader{r: inR, entered: make(chan struct{}, 2)}

			outR, outW := io.Pipe()
			t.Cleanup(func() { _ = outR.Close(); _ = outW.Close() })
			sw := &signalWriter{w: outW, entered: make(chan struct{}, 1)}

			resize := make(chan env.TerminalSize, 1)
			opts := env.AttachOptions{Stdin: sr, Stdout: sw, Stderr: io.Discard, Resize: resize}
			if tc.stderr {
				opts.Stdout, opts.Stderr = io.Discard, sw
			}
			done := startAttach(ctx, e.Process("p1"), opts)

			awaitCh(t, sr.entered, "stdin Read")
			awaitCh(t, sw.entered, "output Write")
			cancel()

			// Input and resize stop on cancel even while the synchronous
			// output Write keeps Attach from returning.
			writePipe(t, inW, "after")
			_ = inW.Close()
			resize <- env.TerminalSize{Rows: 50, Cols: 132}
			select {
			case res := <-done:
				t.Fatalf("Attach returned %+v while output Write was blocked", res)
			case <-time.After(30 * time.Millisecond):
			}
			if snap := f.inputSnapshot(); len(snap) != 0 {
				t.Fatalf("input streams after cancel = %+v, want none", snap)
			}
			if got := f.resizeSnapshot(); len(got) != 0 {
				t.Fatalf("resizes after cancel = %+v, want none", got)
			}

			if tc.closeReader {
				_ = outR.Close()
			} else {
				buf := make([]byte, len(payload))
				readErr := make(chan error, 1)
				go func() {
					_, err := io.ReadFull(outR, buf)
					readErr <- err
				}()
				select {
				case err := <-readErr:
					if err != nil || string(buf) != payload {
						t.Fatalf("read blocked output = (%q, %v), want (%q, nil)", buf, err, payload)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("timed out draining blocked output pipe")
				}
			}

			res := awaitAttach(t, done)
			if res.exit != nil || !errors.Is(res.err, tc.wantErr) {
				t.Fatalf("Attach = %+v, want nil and %v", res, tc.wantErr)
			}
			if _, reqs := f.snapshot(); len(reqs) != 1 {
				t.Fatalf("%d output requests, want 1", len(reqs))
			}
			if snap := f.inputSnapshot(); len(snap) != 0 {
				t.Fatalf("input streams after unblock = %+v, want none", snap)
			}
			if got := f.resizeSnapshot(); len(got) != 0 {
				t.Fatalf("resizes after unblock = %+v, want none", got)
			}
		})
	}
}

// AT-13: after the budget of 11 empty attempts in a row, Attach returns an
// error that wraps the last failure and names the process.
func TestAT13AttachBudget(t *testing.T) {
	f := &fakeProcesses{script: []outputAttempt{
		{End: unavailable, Repeat: env.OutputAttempts - 1},
		{End: outputEnd{Code: codes.Internal, Message: "last failure"}},
		exitWith("never", 0),
	}}
	e := newFakeProcessEnv(t, f)
	exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: io.Discard})
	if exit != nil || err == nil {
		t.Fatalf("Attach = (%v, %v), want budget error", exit, err)
	}
	if _, reqs := f.snapshot(); len(reqs) != env.OutputAttempts {
		t.Fatalf("%d output requests, want %d", len(reqs), env.OutputAttempts)
	}
	if status.Code(err) != codes.Internal || !env.Retryable(err) {
		t.Fatalf("status.Code = %v, Retryable = %v; want Internal and true", status.Code(err), env.Retryable(err))
	}
	msg := err.Error()
	if !strings.Contains(msg, "last failure") || !strings.Contains(msg, "p1") || !strings.Contains(msg, "11 ") || strings.Count(msg, "env:") != 1 {
		t.Fatalf("error %q should wrap last failure, name p1 and 11 attempts, and have one env: prefix", msg)
	}
}

// AT-39: when writing to AttachOptions.Stdout returns an error, Attach stops
// without reopening StreamProcessOutput and returns that error.
func TestAT39AttachStopsOnStdoutWriteError(t *testing.T) {
	boom := errors.New("stdout disk full")
	for _, tc := range []struct {
		name     string
		script   []outputAttempt
		stdout   io.Writer
		wantReqs int
	}{
		{"first_write", []outputAttempt{stdoutThen("a", unavailable), exitWith("b", 0)}, errWriter{boom}, 1},
		{"after_reopen", []outputAttempt{stdoutThen("a", unavailable), stdoutThen("b", unavailable), exitWith("c", 0)}, &failAfterWriter{ok: 1, err: boom}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeProcesses{acceptInput: true, script: tc.script}
			e := newFakeProcessEnv(t, f)
			pr, pw := io.Pipe()
			t.Cleanup(func() { _ = pw.Close() })
			resize := make(chan env.TerminalSize, 1)
			exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdin: pr, Stdout: tc.stdout, Resize: resize})
			if exit != nil || !errors.Is(err, boom) {
				t.Fatalf("Attach = (%v, %v), want nil and %v", exit, err, boom)
			}
			resize <- env.TerminalSize{Rows: 40, Cols: 120}
			_ = pw.Close()
			time.Sleep(20 * time.Millisecond)
			if _, reqs := f.snapshot(); len(reqs) != tc.wantReqs {
				t.Fatalf("%d output requests, want %d", len(reqs), tc.wantReqs)
			}
			if got := f.resizeSnapshot(); len(got) != 0 {
				t.Fatalf("resizes after write error = %+v, want none", got)
			}
			if got := f.inputSnapshot(); len(got) != 0 {
				t.Fatalf("input streams after write error = %+v, want none", got)
			}
		})
	}
}

// AT-39: when writing to a non-nil AttachOptions.Stderr returns an error,
// Attach stops without reopening StreamProcessOutput and returns that error.
func TestAT39AttachStopsOnStderrWriteError(t *testing.T) {
	boom := errors.New("stderr broken pipe")
	stderrThen := func(s string, end outputEnd) outputAttempt {
		return outputAttempt{Messages: []outputMessage{{Stderr: str(s)}}, End: end}
	}
	for _, tc := range []struct {
		name     string
		script   []outputAttempt
		stderr   io.Writer
		wantReqs int
	}{
		{"first_write", []outputAttempt{stderrThen("e", unavailable), exitWith("b", 0)}, errWriter{boom}, 1},
		{"after_reopen", []outputAttempt{stderrThen("e", unavailable), stderrThen("f", unavailable), exitWith("c", 0)}, &failAfterWriter{ok: 1, err: boom}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeProcesses{script: tc.script}
			e := newFakeProcessEnv(t, f)
			exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: io.Discard, Stderr: tc.stderr})
			if exit != nil || !errors.Is(err, boom) {
				t.Fatalf("Attach = (%v, %v), want nil and %v", exit, err, boom)
			}
			if _, reqs := f.snapshot(); len(reqs) != tc.wantReqs {
				t.Fatalf("%d output requests, want %d", len(reqs), tc.wantReqs)
			}
		})
	}
}

// AT-40: Attach on a process without a TTY splits stdout and stderr in order,
// each byte at most once, and reopens with each stream's received offset.
func TestAT40AttachWithoutTTYSplitsStderr(t *testing.T) {
	t.Run("fixture", func(t *testing.T) {
		f := newFixture(t)
		sb := f.create(t, "sb-at40")
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sh", "-c", `printf "out1"; printf "err1" >&2; printf "out2"; printf "err2" >&2; exit 4`},
		})
		if err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		exit, err := proc.Attach(ctx, env.AttachOptions{Stdout: &stdout, Stderr: &stderr})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		if stdout.String() != "out1out2" || stderr.String() != "err1err2" || exit.GetExitCode() != 4 {
			t.Fatalf("stdout=%q stderr=%q exit=%v, want out1out2, err1err2, code 4", stdout.String(), stderr.String(), exit)
		}
	})

	t.Run("reopen", func(t *testing.T) {
		f := &fakeProcesses{script: []outputAttempt{
			{Messages: []outputMessage{{Stdout: str("ab")}, {Stderr: str("e")}, {Stdout: str("c")}}, End: unavailable},
			{Messages: []outputMessage{{Stderr: str("rr")}, {Stdout: str("d")}}, End: outputEnd{Code: codes.Internal, Message: "cut"}},
			{Messages: []outputMessage{{Stderr: str("!")}, {ExitCode: code(0)}}, End: outputEnd{EOF: true}},
		}}
		e := newFakeProcessEnv(t, f)
		var stdout, stderr bytes.Buffer
		exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: &stdout, Stderr: &stderr})
		if err != nil || exit.GetExitCode() != 0 {
			t.Fatalf("Attach = (%v, %v), want exit 0", exit, err)
		}
		if stdout.String() != "abcd" || stderr.String() != "err!" {
			t.Fatalf("stdout=%q stderr=%q, want abcd and err!", stdout.String(), stderr.String())
		}
		_, reqs := f.snapshot()
		wantOffsets(t, reqs, [2]int64{0, 0}, [2]int64{3, 1}, [2]int64{4, 3})
		for _, r := range reqs {
			if !r.GetFollow() {
				t.Fatalf("request %v, want follow", r)
			}
		}
	})
}

// AT-40: with a nil Stderr, Attach discards stderr bytes and still advances
// stderr_offset across a reopen.
func TestAT40AttachNilStderrDiscards(t *testing.T) {
	t.Run("fixture", func(t *testing.T) {
		f := newFixture(t)
		sb := f.create(t, "sb-at40-nil")
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sh", "-c", `printf "out"; printf "err" >&2; exit 0`},
		})
		if err != nil {
			t.Fatal(err)
		}
		var stdout bytes.Buffer
		exit, err := proc.Attach(ctx, env.AttachOptions{Stdout: &stdout})
		if err != nil || exit.GetExitCode() != 0 || stdout.String() != "out" {
			t.Fatalf("Attach = (%v, %v), stdout = %q; want exit 0 and out", exit, err, stdout.String())
		}
	})

	t.Run("reopen", func(t *testing.T) {
		f := &fakeProcesses{script: []outputAttempt{
			{Messages: []outputMessage{{Stdout: str("ab")}, {Stderr: str("xyz")}}, End: unavailable},
			{Messages: []outputMessage{{Stdout: str("c")}, {Stderr: str("w")}, {ExitCode: code(0)}}, End: outputEnd{EOF: true}},
		}}
		e := newFakeProcessEnv(t, f)
		var stdout bytes.Buffer
		exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: &stdout})
		if err != nil || exit.GetExitCode() != 0 || stdout.String() != "abc" {
			t.Fatalf("Attach = (%v, %v), stdout = %q; want exit 0 and abc", exit, err, stdout.String())
		}
		_, reqs := f.snapshot()
		wantOffsets(t, reqs, [2]int64{0, 0}, [2]int64{2, 3})
	})

	t.Run("nil_stdout_reopen", func(t *testing.T) {
		f := &fakeProcesses{script: []outputAttempt{
			{Messages: []outputMessage{{Stdout: str("abc")}, {Stderr: str("xy")}}, End: unavailable},
			{Messages: []outputMessage{{Stdout: str("d")}, {Stderr: str("z")}, {ExitCode: code(0)}}, End: outputEnd{EOF: true}},
		}}
		e := newFakeProcessEnv(t, f)
		var stderr bytes.Buffer
		exit, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stderr: &stderr})
		if err != nil || exit.GetExitCode() != 0 || stderr.String() != "xyz" {
			t.Fatalf("Attach = (%v, %v), stderr = %q; want exit 0 and xyz", exit, err, stderr.String())
		}
		_, reqs := f.snapshot()
		wantOffsets(t, reqs, [2]int64{0, 0}, [2]int64{3, 2})
	})
}

// AT-14: when Stdin returns io.EOF, Attach sends a WriteProcessInput message
// with close set and keeps following output. A TTY process running cat whose
// input ends with a newline exits, and Attach returns its exit.
func TestAT14AttachStdinEOFSendsClose(t *testing.T) {
	t.Run("tty_cat", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("pty allocation is only supported on linux")
		}
		f := newFixture(t)
		var sawClose atomic.Bool
		streamInt := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			cs, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName {
				return cs, err
			}
			return &hookClientStream{
				ClientStream: cs,
				send: func(m any) error {
					if req, ok := m.(*ateenvv1alpha.WriteProcessInputRequest); ok && req.GetClose() {
						sawClose.Store(true)
					}
					return cs.SendMsg(m)
				},
			}, nil
		}
		c, err := env.NewClient(env.ClientOptions{
			Endpoint:    f.apiURL,
			DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(streamInt)},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		sb := f.createWith(t, c, "sb-at14")
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"cat"},
			Tty:     &ateenvv1alpha.TTY{Rows: 24, Cols: 80},
		})
		if err != nil {
			t.Fatal(err)
		}
		var stdout bytes.Buffer
		res := awaitAttach(t, startAttach(ctx, proc, env.AttachOptions{
			Stdin:  strings.NewReader("hello\n"),
			Stdout: &stdout,
		}))
		if res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
		if !sawClose.Load() {
			t.Fatal("expected a WriteProcessInput message with close set")
		}
		if !strings.Contains(stdout.String(), "hello\r\n") {
			t.Fatalf("stdout = %q, want hello\\r\\n", stdout.String())
		}
	})

	t.Run("empty_stdin_keeps_following", func(t *testing.T) {
		release := make(chan struct{})
		f := &fakeProcesses{
			acceptInput: true,
			script: []outputAttempt{{
				Header: true,
				Messages: []outputMessage{
					{Wait: release, Stdout: str("after-eof")},
					{ExitCode: code(0)},
				},
			}},
		}
		e := newFakeProcessEnv(t, f)
		stdout := newSyncBuffer()
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{
			Stdin:  strings.NewReader(""),
			Stdout: stdout,
		})
		snap := f.waitInput(t, "close on empty stdin", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].sawClose && s[0].clientEOF
		})
		if snap[0].processID != "p1" || snap[0].data != "" {
			t.Fatalf("stream 0 = %+v, want process p1 and empty data", snap[0])
		}
		close(release)
		res := awaitAttach(t, done)
		if res.err != nil || res.exit.GetExitCode() != 0 || stdout.String() != "after-eof" {
			t.Fatalf("Attach = %+v, stdout = %q; want exit 0 and after-eof", res, stdout.String())
		}
	})

	t.Run("data_and_eof_same_read", func(t *testing.T) {
		exitCh := make(chan struct{})
		f := &fakeProcesses{acceptInput: true, exitCh: exitCh}
		e := newFakeProcessEnv(t, f)
		r := &scriptedReader{steps: []readStep{{data: "hi\n", err: io.EOF}}}
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: r, Stdout: io.Discard})
		snap := f.waitInput(t, "data and close", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].sawClose && s[0].clientEOF
		})
		if snap[0].data != "hi\n" {
			t.Fatalf("stream 0 data = %q, want hi\\n", snap[0].data)
		}
		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("read_error_does_not_close_or_end", func(t *testing.T) {
		exitCh := make(chan struct{})
		f := &fakeProcesses{acceptInput: true, exitCh: exitCh}
		e := newFakeProcessEnv(t, f)
		r := &scriptedReader{steps: []readStep{{data: "hi"}, {err: errors.New("stdin boom")}}}
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: r, Stdout: io.Discard})
		snap := f.waitInput(t, "stream 0 flushed", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].clientEOF
		})
		if snap[0].data != "hi" || snap[0].sawClose {
			t.Fatalf("stream 0 = %+v, want hi without close", snap[0])
		}
		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("close_retried_after_disconnect", func(t *testing.T) {
		fail1 := make(chan struct{})
		finish := make(chan struct{})
		neverClose := make(chan struct{})
		f := &fakeProcesses{
			acceptInput: true,
			inputPlan:   []inputScript{{blockClose: neverClose}},
			script: []outputAttempt{
				{Header: true, End: outputEnd{Wait: fail1, Code: codes.Internal, Message: "suspended"}},
				{Header: true, Messages: []outputMessage{{Wait: finish, ExitCode: code(0)}}},
			},
		}
		e := newFakeProcessEnv(t, f)
		r := &scriptedReader{steps: []readStep{{data: "hi\n", err: io.EOF}}}
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: r, Stdout: io.Discard})

		f.waitInput(t, "stream 0 close blocked", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].sawClose && s[0].clientEOF
		})
		close(fail1)
		snap := f.waitInput(t, "stream 1 close-only retry", func(s []recordedInput) bool {
			return len(s) == 2 && s[1].sawClose && s[1].clientEOF && s[1].ended
		})
		if snap[0].data != "hi\n" || snap[1].data != "" || snap[1].processID != "p1" || snap[1].endErr != nil {
			t.Fatalf("input streams = %+v, want close-only retry on stream 1", snap)
		}
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("close_retried_after_transient_error", func(t *testing.T) {
		exitCh := make(chan struct{})
		f := &fakeProcesses{
			acceptInput: true,
			exitCh:      exitCh,
			inputPlan:   []inputScript{{closeCode: codes.Unavailable}},
		}
		e := newFakeProcessEnv(t, f)
		r := &scriptedReader{steps: []readStep{{data: "hi\n", err: io.EOF}}}
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: r, Stdout: io.Discard})

		snap := f.waitInput(t, "stream 1 close-only retry", func(s []recordedInput) bool {
			return len(s) == 2 && s[1].sawClose && s[1].clientEOF && s[1].ended
		})
		if snap[0].data != "hi\n" || snap[1].data != "" || snap[1].processID != "p1" || snap[1].endErr != nil {
			t.Fatalf("input streams = %+v, want close-only retry on stream 1", snap)
		}
		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("close_stops_on_failed_precondition", func(t *testing.T) {
		exitCh := make(chan struct{})
		f := &fakeProcesses{
			acceptInput: true,
			exitCh:      exitCh,
			inputPlan:   []inputScript{{closeCode: codes.FailedPrecondition}},
		}
		e := newFakeProcessEnv(t, f)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: strings.NewReader(""), Stdout: io.Discard})

		f.waitInput(t, "stream 0 failed close", func(s []recordedInput) bool {
			return len(s) == 1 && s[0].ended
		})
		time.Sleep(20 * time.Millisecond)
		if snap := f.inputSnapshot(); len(snap) != 1 {
			t.Fatalf("input streams = %+v, want 1 (no retry on FailedPrecondition)", snap)
		}
		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("close_retry_stops_at_budget", func(t *testing.T) {
		exitCh := make(chan struct{})
		plan := make([]inputScript, env.OutputAttempts+2)
		for i := range plan {
			plan[i] = inputScript{closeCode: codes.Unavailable}
		}
		f := &fakeProcesses{
			acceptInput: true,
			exitCh:      exitCh,
			inputPlan:   plan,
		}
		e := newFakeProcessEnv(t, f)
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: strings.NewReader(""), Stdout: io.Discard})

		f.waitInput(t, "budget of close attempts", func(s []recordedInput) bool {
			return len(s) >= env.OutputAttempts && s[env.OutputAttempts-1].ended
		})
		time.Sleep(30 * time.Millisecond)
		if snap := f.inputSnapshot(); len(snap) != env.OutputAttempts {
			t.Fatalf("input streams = %d, want %d", len(snap), env.OutputAttempts)
		}
		close(exitCh)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("close_retry_stops_at_budget_on_disconnect", func(t *testing.T) {
		neverClose := make(chan struct{})
		finish := make(chan struct{})
		fails := make([]chan struct{}, env.OutputAttempts)
		script := make([]outputAttempt, 0, env.OutputAttempts+1)
		for i := range fails {
			fails[i] = make(chan struct{})
			// Each output attempt delivers a message so output progress resets
			// followOutput's failure count.
			script = append(script, outputAttempt{
				Header:   true,
				Messages: []outputMessage{{Stdout: str("x")}},
				End:      outputEnd{Wait: fails[i], Code: codes.Internal, Message: "suspended"},
			})
		}
		script = append(script, outputAttempt{
			Header:   true,
			Messages: []outputMessage{{Stdout: str("done")}, {Wait: finish, ExitCode: code(0)}},
		})
		plan := make([]inputScript, env.OutputAttempts+2)
		for i := range plan {
			plan[i] = inputScript{blockClose: neverClose}
		}
		f := &fakeProcesses{
			acceptInput: true,
			inputPlan:   plan,
			script:      script,
		}
		e := newFakeProcessEnv(t, f)
		stdout := newSyncBuffer()
		r := &scriptedReader{steps: []readStep{{data: "hi\n", err: io.EOF}}}
		done := startAttach(t.Context(), e.Process("p1"), env.AttachOptions{Stdin: r, Stdout: stdout})

		for i := range env.OutputAttempts {
			stdout.waitFor(t, strings.Repeat("x", i+1))
			f.waitInput(t, "stream "+strconv.Itoa(i)+" close blocked", func(s []recordedInput) bool {
				return len(s) == i+1 && s[i].sawClose && s[i].clientEOF
			})
			close(fails[i])
			f.waitInput(t, "stream "+strconv.Itoa(i)+" ended", func(s []recordedInput) bool {
				return len(s) >= i+1 && s[i].ended
			})
		}
		stdout.waitFor(t, "done")
		time.Sleep(30 * time.Millisecond)
		snap := f.inputSnapshot()
		if len(snap) != env.OutputAttempts {
			t.Fatalf("input streams = %d, want %d", len(snap), env.OutputAttempts)
		}
		if snap[0].data != "hi\n" {
			t.Fatalf("stream 0 data = %q, want %q", snap[0].data, "hi\n")
		}
		for i := 1; i < len(snap); i++ {
			if snap[i].data != "" || !snap[i].sawClose || !snap[i].clientEOF {
				t.Fatalf("stream %d = %+v, want close-only retry with no data", i, snap[i])
			}
		}
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})

	t.Run("close_open_drops_stop_at_budget", func(t *testing.T) {
		finish := make(chan struct{})
		fails := make([]chan struct{}, env.OutputAttempts)
		script := make([]outputAttempt, 0, env.OutputAttempts+1)
		for i := range fails {
			fails[i] = make(chan struct{})
			script = append(script, outputAttempt{
				Header:   true,
				Messages: []outputMessage{{Stdout: str("x")}},
				End:      outputEnd{Wait: fails[i], Code: codes.Internal, Message: "suspended"},
			})
		}
		script = append(script, outputAttempt{
			Header:   true,
			Messages: []outputMessage{{Stdout: str("done")}, {Wait: finish, ExitCode: code(0)}},
		})
		f := &fakeProcesses{acceptInput: true, script: script}
		var opens atomic.Int32
		openEntered := make(chan struct{}, 1)
		streamInt := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if method == ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName {
				opens.Add(1)
				notify(openEntered)
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return streamer(ctx, desc, cc, method, opts...)
		}
		c := newFakeProcessClient(t, f, env.ClientOptions{
			DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(streamInt)},
		})
		stdout := newSyncBuffer()
		done := startAttach(t.Context(), c.Env("ate-env", "e1").Process("p1"), env.AttachOptions{
			Stdin:  strings.NewReader(""),
			Stdout: stdout,
		})

		for i := range env.OutputAttempts {
			stdout.waitFor(t, strings.Repeat("x", i+1))
			awaitCh(t, openEntered, "WriteProcessInput open "+strconv.Itoa(i))
			close(fails[i])
		}
		stdout.waitFor(t, "done")
		time.Sleep(30 * time.Millisecond)
		if got := opens.Load(); got != env.OutputAttempts {
			t.Fatalf("WriteProcessInput opens = %d, want %d", got, env.OutputAttempts)
		}
		close(finish)
		if res := awaitAttach(t, done); res.err != nil || res.exit.GetExitCode() != 0 {
			t.Fatalf("Attach = %+v, want exit 0", res)
		}
	})
}

// AC-G6 (and docs/plans/interactive-attach/README.md): Attach opens one
// INTERNAL attach span with environment identity, exit attributes, and
// ate_env.output_resumes when above zero (also on failure). It leaves
// ate_env.first_command, ate_env_client_exec_seconds and
// ate_env_client_ready_to_first_command_seconds untouched.
func TestAttachSpan(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		name         string
		script       []outputAttempt
		wantResumes  int64 // 0: absent
		wantExit     int64
		wantTimedOut *bool
		fails        bool
	}{
		{"no_break", []outputAttempt{exitWith("a", 0)}, 0, 0, nil, false},
		{"timed_out_true", []outputAttempt{{Messages: []outputMessage{{ExitCode: code(137), TimedOut: &yes}}}}, 0, 137, &yes, false},
		{"timed_out_false", []outputAttempt{{Messages: []outputMessage{{ExitCode: code(2), TimedOut: &no}}}}, 0, 2, &no, false},
		{"two_breaks", []outputAttempt{{End: unavailable}, stdoutThen("a", unavailable), exitWith("b", 0)}, 2, 0, nil, false},
		{"budget", []outputAttempt{{End: unavailable, Repeat: env.OutputAttempts}}, env.OutputAttempts - 1, 0, nil, true},
		{"lost", []outputAttempt{{End: unavailable}, {End: outputEnd{Code: codes.NotFound, Message: `process "p1" not found`}}}, 1, 0, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeProcesses{script: tc.script}
			rec := tracetest.NewSpanRecorder()
			c := newFakeProcessClient(t, f, env.ClientOptions{
				TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)),
			})
			_, err := c.Env("t-space", "e1").Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: io.Discard})
			if (err != nil) != tc.fails {
				t.Fatalf("Attach err = %v, want failure %v", err, tc.fails)
			}
			s := attachSpan(t, rec)
			if s.SpanKind() != trace.SpanKindInternal {
				t.Fatalf("span kind = %s, want internal", s.SpanKind())
			}
			a := attrs(s)
			if a[env.AttrActorName].AsString() != "e1" || a[env.AttrAtespace].AsString() != "t-space" {
				t.Fatalf("identity attrs = %v, want e1 in t-space", a)
			}
			if _, ok := a[env.AttrFirstCommand]; ok {
				t.Fatalf("attach span set ate_env.first_command: %v", a)
			}
			if got, ok := a[env.AttrOutputResumes]; ok != (tc.wantResumes > 0) || (ok && got.AsInt64() != tc.wantResumes) {
				t.Fatalf("ate_env.output_resumes = %v (present %v), want %d", got.Emit(), ok, tc.wantResumes)
			}
			if tc.fails {
				if s.Status().Code != otelcodes.Error {
					t.Fatalf("span status = %v, want Error", s.Status())
				}
				if _, ok := a[env.AttrExitCode]; ok {
					t.Fatalf("failed attach span set ate_env.exit_code: %v", a)
				}
				return
			}
			if got, ok := a[env.AttrExitCode]; !ok || got.AsInt64() != tc.wantExit {
				t.Fatalf("ate_env.exit_code = %v (present %v), want %d", got.Emit(), ok, tc.wantExit)
			}
			if got, ok := a[env.AttrTimedOut]; ok != (tc.wantTimedOut != nil) || (ok && got.AsBool() != *tc.wantTimedOut) {
				want := "absent"
				if tc.wantTimedOut != nil {
					want = strconv.FormatBool(*tc.wantTimedOut)
				}
				t.Fatalf("ate_env.timed_out = %v (present %v), want %s", got.Emit(), ok, want)
			}
		})
	}

	t.Run("preserves_first_command_and_caller_conn_internal", func(t *testing.T) {
		f := &fakeProcesses{
			polls:  map[string]int{},
			exited: map[string]bool{},
			script: []outputAttempt{exitWith("a", 0)},
		}
		lis := bufconn.Listen(1 << 20)
		srv := grpc.NewServer()
		ateenvv1alpha.RegisterProcessServiceServer(srv, f)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		cc, err := grpc.NewClient("passthrough:///bufconn",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cc.Close() })

		rec := tracetest.NewSpanRecorder()
		reg := prometheus.NewRegistry()
		c, err := env.NewClient(env.ClientOptions{
			GRPCConn:          cc,
			TracerProvider:    sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)),
			MetricsRegisterer: reg,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })

		e := c.Env("t-space", "e1")
		if _, err := e.Process("p1").Attach(t.Context(), env.AttachOptions{Stdout: io.Discard}); err != nil {
			t.Fatal(err)
		}
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, fam := range families {
			switch fam.GetName() {
			case "ate_env_client_exec_seconds", "ate_env_client_ready_to_first_command_seconds":
				for _, m := range fam.GetMetric() {
					if m.GetHistogram().GetSampleCount() != 0 {
						t.Fatalf("Attach recorded %s: %v", fam.GetName(), m)
					}
				}
			}
		}
		if _, err := e.StartProcess(t.Context(), &ateenvv1alpha.StartProcessRequest{Command: []string{"echo"}}); err != nil {
			t.Fatal(err)
		}
		s := attachSpan(t, rec)
		if s.SpanKind() != trace.SpanKindInternal {
			t.Fatalf("attach kind on GRPCConn = %s, want internal", s.SpanKind())
		}
		if _, ok := attrs(s)["rpc.method"]; ok {
			t.Fatalf("attach span has rpc.method: %v", attrs(s))
		}
		sp := spansByName(rec, env.DefaultTraceServiceName)[env.DefaultTraceServiceName+".start_process"]
		if sp == nil || !attrs(sp)[env.AttrFirstCommand].AsBool() {
			t.Fatalf("start_process after Attach missing ate_env.first_command=true: %v", sp)
		}
	})
}
