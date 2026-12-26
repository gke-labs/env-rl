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

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type recordedStart struct {
	req      *ateenvv1alpha.StartProcessRequest
	envID    string
	atespace string
}

type recordedSignal struct {
	req         *ateenvv1alpha.SignalProcessRequest
	hasDeadline bool
	remaining   time.Duration
}

// attachStub is a recording fake EnvironmentService and ProcessService for
// `ate-env <id> attach` tests.
type attachStub struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	ateenvv1alpha.UnimplementedProcessServiceServer

	// Hooks are configured before starting the command.
	onServerInfo func(context.Context) (*ateenvv1alpha.GetServerInfoResponse, error)
	onStart      func(context.Context, *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error)
	onStream     func(attempt int, req *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error
	onResize     func(context.Context, *ateenvv1alpha.ResizeProcessRequest) error
	onSignal     func(context.Context, *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error)
	onInput      func(data []byte, closed bool)

	processID string
	exitProc  *ateenvv1alpha.Process

	mu              sync.Mutex
	serverInfoCalls int
	starts          []recordedStart
	streamCalls     int
	resizes         []*ateenvv1alpha.ResizeProcessRequest
	signals         []recordedSignal
	input           []byte
	inputClosed     bool
}

func newAttachStub() *attachStub {
	return &attachStub{
		processID: "proc-1",
		exitProc: &ateenvv1alpha.Process{
			ProcessId: "proc-1",
			State:     ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED,
			ExitCode:  0,
		},
	}
}

func serveAttachStub(t *testing.T, stub *attachStub) string {
	t.Helper()
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(srv, stub)
	ateenvv1alpha.RegisterProcessServiceServer(srv, stub)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func lastMD(ctx context.Context, key string) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[len(vals)-1]
}

func (s *attachStub) GetServerInfo(ctx context.Context, _ *ateenvv1alpha.GetServerInfoRequest) (*ateenvv1alpha.GetServerInfoResponse, error) {
	s.mu.Lock()
	s.serverInfoCalls++
	s.mu.Unlock()
	if s.onServerInfo != nil {
		return s.onServerInfo(ctx)
	}
	return &ateenvv1alpha.GetServerInfoResponse{
		Server:   apiservice.ServerName,
		Version:  "v1.2.3",
		Features: []string{apiservice.FeatureRootfsImage, apiservice.FeaturePTY},
	}, nil
}

func (s *attachStub) StartProcess(ctx context.Context, req *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
	s.mu.Lock()
	s.starts = append(s.starts, recordedStart{
		req:      proto.Clone(req).(*ateenvv1alpha.StartProcessRequest),
		envID:    lastMD(ctx, "x-env-id"),
		atespace: lastMD(ctx, "x-env-atespace"),
	})
	s.mu.Unlock()
	if s.onStart != nil {
		return s.onStart(ctx, req)
	}
	return &ateenvv1alpha.Process{
		ProcessId: s.processID,
		State:     ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING,
	}, nil
}

func (s *attachStub) StreamProcessOutput(req *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	s.mu.Lock()
	s.streamCalls++
	attempt := s.streamCalls
	s.mu.Unlock()
	if s.onStream != nil {
		return s.onStream(attempt, req, stream)
	}
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	return stream.Send(&ateenvv1alpha.ProcessOutput{
		Output: &ateenvv1alpha.ProcessOutput_Exit{Exit: s.exitProc},
	})
}

func (s *attachStub) WriteProcessInput(stream grpc.ClientStreamingServer[ateenvv1alpha.WriteProcessInputRequest, ateenvv1alpha.WriteProcessInputResponse]) error {
	var written int64
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&ateenvv1alpha.WriteProcessInputResponse{BytesWritten: written})
		}
		if err != nil {
			return err
		}
		data := msg.GetData()
		written += int64(len(data))
		s.mu.Lock()
		s.input = append(s.input, data...)
		if msg.GetClose() {
			s.inputClosed = true
		}
		s.mu.Unlock()
		if s.onInput != nil {
			s.onInput(data, msg.GetClose())
		}
	}
}

func (s *attachStub) ResizeProcess(ctx context.Context, req *ateenvv1alpha.ResizeProcessRequest) (*ateenvv1alpha.ResizeProcessResponse, error) {
	s.mu.Lock()
	s.resizes = append(s.resizes, proto.Clone(req).(*ateenvv1alpha.ResizeProcessRequest))
	s.mu.Unlock()
	if s.onResize != nil {
		if err := s.onResize(ctx, req); err != nil {
			return nil, err
		}
	}
	return &ateenvv1alpha.ResizeProcessResponse{}, nil
}

func (s *attachStub) SignalProcess(ctx context.Context, req *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
	dl, ok := ctx.Deadline()
	var rem time.Duration
	if ok {
		rem = time.Until(dl)
	}
	s.mu.Lock()
	s.signals = append(s.signals, recordedSignal{
		req:         proto.Clone(req).(*ateenvv1alpha.SignalProcessRequest),
		hasDeadline: ok,
		remaining:   rem,
	})
	s.mu.Unlock()
	if s.onSignal != nil {
		return s.onSignal(ctx, req)
	}
	return &ateenvv1alpha.Process{ProcessId: req.GetProcessId()}, nil
}

func (s *attachStub) startSnapshot() []recordedStart {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedStart(nil), s.starts...)
}

func (s *attachStub) resizeSnapshot() []*ateenvv1alpha.ResizeProcessRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*ateenvv1alpha.ResizeProcessRequest(nil), s.resizes...)
}

func (s *attachStub) signalSnapshot() []recordedSignal {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedSignal(nil), s.signals...)
}

func (s *attachStub) counts() (serverInfo, streams int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serverInfoCalls, s.streamCalls
}

func (s *attachStub) inputSnapshot() ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.input...), s.inputClosed
}

type attachResult struct {
	code int
	err  error
}

// attachArgs builds `dev1 attach` arguments targeting addr with empty auth and
// TLS flags so tests stay isolated from host SUBSTRATE_ENV_* variables (safe
// under t.Parallel, where t.Setenv is disallowed).
func attachArgs(addr string, extra ...string) []string {
	args := []string{
		"dev1", "attach", "--api", addr,
		"--auth-token=", "--tls-ca-file=", "--tls-server-name=", "--tls-client-cert=",
	}
	return append(args, extra...)
}

func runAttachCLI(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, sigs <-chan os.Signal) attachResult {
	root := newRootCommand(args, sigs)
	root.SetArgs(args)
	root.SetIn(stdin)
	root.SetOut(stdout)
	root.SetErr(stderr)
	err := root.ExecuteContext(ctx)
	return attachResult{code: exitCode(err, stderr), err: err}
}

// TestAT18AttachRefusesNonTerminal checks AT-18: attach rejects a stdin that is
// not a terminal with a nonzero exit code and an error naming shell -i, and
// sends no StartProcess.
func TestAT18AttachRefusesNonTerminal(t *testing.T) {
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pr.Close()
		_ = pw.Close()
	})

	regPath := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(regPath, []byte("hi\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	reg, err := os.Open(regPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	closed, err := os.Open(regPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name  string
		stdin io.Reader
	}{
		{name: "pipe", stdin: pr},
		{name: "regular file", stdin: reg},
		{name: "strings reader", stdin: strings.NewReader("echo hi\n")},
		{name: "nil os.File", stdin: (*os.File)(nil)},
		{name: "closed file", stdin: closed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := newAttachStub()
			addr := serveAttachStub(t, stub)
			var stdout, stderr bytes.Buffer
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			res := runAttachCLI(ctx, attachArgs(addr), tc.stdin, &stdout, &stderr, nil)
			if res.code != 1 || res.err == nil {
				t.Fatalf("got code=%d err=%v, want code=1 and error", res.code, res.err)
			}
			if !strings.Contains(stderr.String(), "shell -i") {
				t.Errorf("stderr = %q, want mention of shell -i", stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if got := stub.startSnapshot(); len(got) != 0 {
				t.Errorf("StartProcess calls = %d, want 0", len(got))
			}
			if infoCalls, _ := stub.counts(); infoCalls != 0 {
				t.Errorf("GetServerInfo calls = %d, want 0", infoCalls)
			}
		})
	}
}

func TestIsAttachCommand(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{args: nil, want: false},
		{args: []string{"--help"}, want: false},
		{args: []string{"create", "dev1"}, want: false},
		{args: []string{"dev1", "shell", "sleep 10"}, want: false},
		{args: []string{"dev1", "shell", "attach"}, want: false},
		{args: []string{"dev1", "read", "/etc/hosts"}, want: false},
		{args: []string{"dev1", "--", "attach"}, want: false},
		{args: []string{"dev1", "--atespace", "attach", "shell", "sleep 10"}, want: false},
		{args: []string{"dev1", "--timeout", "2h", "attach"}, want: true},
		{args: []string{"attach"}, want: false},
		{args: []string{"attach", "read", "/etc/hosts"}, want: false},
		{args: []string{"attach", "attach"}, want: true},
		{args: []string{"dev1", "attach"}, want: true},
		{args: []string{"dev1", "attach", "--api", "127.0.0.1:7777", "--", "bash", "-l"}, want: true},
		{args: []string{"dev1", "--api", "127.0.0.1:7777", "attach"}, want: true},
		{args: []string{"dev1", "--api=127.0.0.1:7777", "--atespace", "ns", "attach", "--", "shell"}, want: true},
	} {
		root := newRootCommand(tc.args, nil)
		if got := isAttachCommand(root, tc.args); got != tc.want {
			t.Errorf("isAttachCommand(%q) = %v, want %v", tc.args, got, tc.want)
		}
	}

	// An unrelated nested subcommand named "attach" must keep default signals.
	root := newRootCommand([]string{"manifest", "attach"}, nil)
	manifestCmd, _, err := root.Find([]string{"manifest"})
	if err != nil {
		t.Fatal(err)
	}
	manifestCmd.AddCommand(&cobra.Command{Use: "attach"})
	if isAttachCommand(root, []string{"manifest", "attach"}) {
		t.Error("isAttachCommand(manifest attach) = true, want false")
	}
}

type testSignal string

func (s testSignal) String() string { return string(s) }
func (s testSignal) Signal()        {}

func TestForwardAttachSignals(t *testing.T) {
	const winch = testSignal("winch")

	t.Run("stop signal survives winch burst", func(t *testing.T) {
		done := make(chan struct{})
		exited := make(chan struct{})
		stopCh := make(chan os.Signal, 4)
		winchCh := make(chan os.Signal, 1)
		sigs := make(chan os.Signal, 1)
		go func() {
			defer close(exited)
			forwardAttachSignals(done, stopCh, winchCh, sigs)
		}()
		defer func() {
			close(done)
			<-exited
		}()

		// Fill sigs with a winch, then flood winchCh and enqueue SIGTERM.
		for range 32 {
			select {
			case winchCh <- winch:
			case <-time.After(2 * time.Second):
				t.Fatal("forwardAttachSignals stalled on winchCh")
			}
		}
		stopCh <- syscall.SIGTERM

		var got []os.Signal
		for range 4 {
			select {
			case s := <-sigs:
				got = append(got, s)
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for signal, got %v", got)
			}
			if got[len(got)-1] == syscall.SIGTERM {
				break
			}
		}
		if len(got) == 0 || got[len(got)-1] != syscall.SIGTERM {
			t.Fatalf("got signals %v, want SIGTERM delivered", got)
		}
	})

	t.Run("prefers stop signal when both are ready", func(t *testing.T) {
		for range 20 {
			done := make(chan struct{})
			exited := make(chan struct{})
			stopCh := make(chan os.Signal, 1)
			winchCh := make(chan os.Signal, 1)
			sigs := make(chan os.Signal, 1)
			stopCh <- syscall.SIGINT
			winchCh <- winch
			go func() {
				defer close(exited)
				forwardAttachSignals(done, stopCh, winchCh, sigs)
			}()
			var got os.Signal
			select {
			case got = <-sigs:
			case <-time.After(2 * time.Second):
				close(done)
				<-exited
				t.Fatal("timed out waiting for first signal")
			}
			close(done)
			<-exited
			if got != syscall.SIGINT {
				t.Fatalf("first signal = %v, want SIGINT", got)
			}
		}
	})

	t.Run("done unblocks pending stop send", func(t *testing.T) {
		done := make(chan struct{})
		exited := make(chan struct{})
		closeDone := sync.OnceFunc(func() { close(done) })
		stopCh := make(chan os.Signal)
		sigs := make(chan os.Signal, 1)
		sigs <- winch
		go func() {
			defer close(exited)
			forwardAttachSignals(done, stopCh, nil, sigs)
		}()
		defer func() {
			closeDone()
			<-exited
		}()
		select {
		case stopCh <- syscall.SIGHUP:
		case <-time.After(2 * time.Second):
			t.Fatal("forwardAttachSignals did not receive SIGHUP")
		}
		closeDone()
		select {
		case <-exited:
		case <-time.After(2 * time.Second):
			t.Fatal("forwardAttachSignals did not exit on done")
		}
	})
}

func TestRunEntryPoint(t *testing.T) {
	var stderr bytes.Buffer
	if code := run([]string{"dev1", "attach", "stray"}, &stderr); code != 1 {
		t.Fatalf("run(attach stray) = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "after --") {
		t.Errorf("stderr = %q, want mention of after --", stderr.String())
	}

	stderr.Reset()
	if code := run([]string{"suspend", "dev1", "--mode", "invalid"}, &stderr); code != 1 {
		t.Fatalf("run(suspend invalid) = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "--mode must be durable or local") {
		t.Errorf("stderr = %q, want --mode error", stderr.String())
	}

	// run(nil, ...) must not fall back to os.Args[1:].
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = devNull.Close() }()
	origStdout, origArgs := os.Stdout, os.Args
	defer func() {
		os.Stdout, os.Args = origStdout, origArgs
	}()
	os.Stdout = devNull
	os.Args = []string{"ate-env", "suspend", "dev1", "--mode", "invalid"}
	stderr.Reset()
	code := run(nil, &stderr)
	os.Stdout, os.Args = origStdout, origArgs
	if code != 0 || stderr.Len() != 0 {
		t.Errorf("run(nil) = (%d, %q), want (0, empty)", code, stderr.String())
	}

	// notifyAttachSignals's stop function is idempotent.
	stop := notifyAttachSignals(make(chan os.Signal, 1))
	stop()
	stop()
}

func TestAttachHelpers(t *testing.T) {
	for _, tc := range []struct {
		in   int
		want uint32
	}{
		{-5, 0},
		{0, 0},
		{24, 24},
		{math.MaxUint16, math.MaxUint16},
		{math.MaxUint16 + 1, math.MaxUint16},
	} {
		if got := clampTermDim(tc.in); got != tc.want {
			t.Errorf("clampTermDim(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}

	if got := (exitError{code: 42}).Error(); got != "exit status 42" {
		t.Errorf("exitError.Error() = %q, want %q", got, "exit status 42")
	}

	inner := errors.New("env: output stream ended before the process exited")
	budget := fmt.Errorf("%w (process p1: 11 output stream attempts in a row delivered nothing)", inner)
	if !isOutputBudgetError(budget, "p1") {
		t.Errorf("isOutputBudgetError(%q, p1) = false, want true", budget)
	}
	if isOutputBudgetError(budget, "p2") {
		t.Errorf("isOutputBudgetError(%q, p2) = true, want false", budget)
	}
	if isOutputBudgetError(nil, "p1") {
		t.Error("isOutputBudgetError(nil, p1) = true, want false")
	}
	if isOutputBudgetError(errors.New(budget.Error()), "p1") {
		t.Error("isOutputBudgetError on unwrapped string = true, want false")
	}
	prefixed := fmt.Errorf("env: %w", errors.New("boom (process p1: 11 output stream attempts in a row delivered nothing)"))
	if isOutputBudgetError(prefixed, "p1") {
		t.Error("isOutputBudgetError on prefixed server message = true, want false")
	}
	for _, badCount := range []string{"0", "-1", "abc", ""} {
		bad := fmt.Errorf("%w (process p1: %s output stream attempts in a row delivered nothing)", inner, badCount)
		if isOutputBudgetError(bad, "p1") {
			t.Errorf("isOutputBudgetError with count %q = true, want false", badCount)
		}
	}
	if isOutputBudgetError(fmt.Errorf("%w (process p1: 11 other)", inner), "p1") {
		t.Error("isOutputBudgetError with wrong suffix = true, want false")
	}

	raw := "échec \"p1\": \x1b[2J\x07\u009b\r\n\t" + string([]byte{0xff})
	want := `échec "p1": \x1b[2J\a\u009b\r\n\t\xff`
	if got := escapeControl(raw); got != want {
		t.Errorf("escapeControl = %q, want %q", got, want)
	}
	wrapped := sanitizeErr(inner)
	if !errors.Is(wrapped, inner) {
		t.Error("sanitizeErr dropped wrapped error chain")
	}
}

type blockingAttachWriter struct {
	entered chan struct{}
	release <-chan struct{}
}

func (w blockingAttachWriter) Write(p []byte) (int, error) {
	close(w.entered)
	<-w.release
	return len(p), nil
}

func TestWriteBestEffort(t *testing.T) {
	writeBestEffort(nil, "ignored\n")

	synctest.Test(t, func(bt *testing.T) {
		var buf bytes.Buffer
		start := time.Now()
		writeBestEffort(&buf, "ate-env: warn\n")
		if got := buf.String(); got != "ate-env: warn\n" {
			bt.Errorf("buf = %q, want %q", got, "ate-env: warn\n")
		}
		if elapsed := time.Since(start); elapsed != 0 {
			bt.Errorf("ready write elapsed = %s, want 0", elapsed)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		start = time.Now()
		writeBestEffort(blockingAttachWriter{entered: entered, release: release}, "ate-env: blocked\n")
		if elapsed := time.Since(start); elapsed != attachUnwindGrace {
			bt.Errorf("blocked write elapsed = %s, want %s", elapsed, attachUnwindGrace)
		}
		select {
		case <-entered:
		default:
			bt.Error("writeBestEffort did not start Write before timing out")
		}
	})
}
