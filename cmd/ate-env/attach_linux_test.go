//go:build linux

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
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/apiservice"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func openTestPTY(t *testing.T, rows, cols uint16) (master, slave *os.File) {
	t.Helper()
	ptmx, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open /dev/ptmx: %v", err)
	}
	var ptyNum uint32
	if err := withFD(ptmx, func(fd int) error {
		if err := unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0); err != nil {
			return fmt.Errorf("TIOCSPTLCK: %w", err)
		}
		n, err := unix.IoctlGetUint32(fd, unix.TIOCGPTN)
		if err != nil {
			return fmt.Errorf("TIOCGPTN: %w", err)
		}
		ptyNum = n
		return nil
	}); err != nil {
		_ = ptmx.Close()
		t.Fatal(err)
	}
	pts, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", ptyNum), os.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		_ = ptmx.Close()
		t.Fatalf("open /dev/pts/%d: %v", ptyNum, err)
	}
	t.Cleanup(func() {
		_ = pts.Close()
		_ = ptmx.Close()
	})
	setTestWinsize(t, ptmx, rows, cols)
	return ptmx, pts
}

func setTestWinsize(t *testing.T, f *os.File, rows, cols uint16) {
	t.Helper()
	ws := &unix.Winsize{Row: rows, Col: cols}
	if err := withFD(f, func(fd int) error {
		return unix.IoctlSetWinsize(fd, unix.TIOCSWINSZ, ws)
	}); err != nil {
		t.Fatalf("TIOCSWINSZ(%dx%d): %v", rows, cols, err)
	}
}

func getTestTermios(t *testing.T, f *os.File) unix.Termios {
	t.Helper()
	got, err := readTermios(f)
	if err != nil {
		t.Fatalf("TCGETS: %v", err)
	}
	return got
}

func readTermios(f *os.File) (unix.Termios, error) {
	var got *unix.Termios
	err := withFD(f, func(fd int) error {
		var err error
		got, err = unix.IoctlGetTermios(fd, unix.TCGETS)
		return err
	})
	if err != nil {
		return unix.Termios{}, err
	}
	return *got, nil
}

// termiosCapture safely passes a termios snapshot from a gRPC handler goroutine
// back to the test goroutine (TCP I/O creates no race-detector edge).
type termiosCapture struct {
	mu    sync.Mutex
	set   bool
	state unix.Termios
	err   error
}

func (c *termiosCapture) record(f *os.File) {
	st, err := readTermios(f)
	c.mu.Lock()
	c.set = true
	c.state = st
	c.err = err
	c.mu.Unlock()
}

func (c *termiosCapture) get(t *testing.T, what string) unix.Termios {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.set {
		t.Fatalf("termios was not recorded during %s", what)
	}
	if c.err != nil {
		t.Fatalf("TCGETS during %s: %v", what, c.err)
	}
	return c.state
}

func assertRawTermios(t *testing.T, got unix.Termios) {
	t.Helper()
	const (
		clearedIflag = unix.IGNBRK | unix.BRKINT | unix.PARMRK | unix.ISTRIP | unix.INLCR | unix.IGNCR | unix.ICRNL | unix.IXON
		clearedOflag = unix.OPOST
		clearedLflag = unix.ECHO | unix.ECHONL | unix.ICANON | unix.ISIG | unix.IEXTEN
	)
	if got.Iflag&clearedIflag != 0 {
		t.Errorf("termios Iflag = %#x, still has raw-cleared bits %#x", got.Iflag, got.Iflag&clearedIflag)
	}
	if got.Oflag&clearedOflag != 0 {
		t.Errorf("termios Oflag = %#x, still has OPOST", got.Oflag)
	}
	if got.Lflag&clearedLflag != 0 {
		t.Errorf("termios Lflag = %#x, still has raw-cleared bits %#x", got.Lflag, got.Lflag&clearedLflag)
	}
	if got.Cflag&unix.CSIZE != unix.CS8 || got.Cflag&unix.PARENB != 0 {
		t.Errorf("termios Cflag = %#x, want CS8 without PARENB", got.Cflag)
	}
	if got.Cc[unix.VMIN] != 1 || got.Cc[unix.VTIME] != 0 {
		t.Errorf("termios VMIN=%d VTIME=%d, want 1 and 0", got.Cc[unix.VMIN], got.Cc[unix.VTIME])
	}
}

func assertCookedTermios(t *testing.T, got unix.Termios) {
	t.Helper()
	if got.Lflag&(unix.ICANON|unix.ECHO|unix.ISIG) != (unix.ICANON | unix.ECHO | unix.ISIG) {
		t.Fatalf("initial termios Lflag = %#x, want ICANON|ECHO|ISIG set", got.Lflag)
	}
}

// termiosSnapshotWriter records the terminal state of tty on its first Write.
type termiosSnapshotWriter struct {
	tty      *os.File
	buf      bytes.Buffer
	once     sync.Once
	recorded bool
	state    unix.Termios
	stateErr error
}

func (w *termiosSnapshotWriter) Write(p []byte) (int, error) {
	w.once.Do(func() {
		w.recorded = true
		w.state, w.stateErr = readTermios(w.tty)
	})
	return w.buf.Write(p)
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

func waitCh[T any](t *testing.T, ch <-chan T, d time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		t.Fatalf("timed out after %s waiting for %s", d, what)
		var zero T
		return zero
	}
}

func sendSig(t *testing.T, ch chan<- os.Signal, sig os.Signal) {
	t.Helper()
	select {
	case ch <- sig:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out sending %v", sig)
	}
}

func sendCtx[T any](ctx context.Context, ch chan<- T, v T) {
	select {
	case ch <- v:
	case <-ctx.Done():
	}
}

// holdStream returns an onStream hook that sends eager headers and optional
// initial stdout, closes opened once, and waits until release closes (sending
// exit) or the stream context ends. A nil release waits until cancellation.
func holdStream(opened chan struct{}, release <-chan struct{}, exit *ateenvv1alpha.Process, initial []byte) func(int, *ateenvv1alpha.StreamProcessOutputRequest, grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	var once sync.Once
	return func(_ int, _ *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
		if err := stream.SendHeader(metadata.MD{}); err != nil {
			return err
		}
		if len(initial) > 0 {
			if err := stream.Send(&ateenvv1alpha.ProcessOutput{
				Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: initial},
			}); err != nil {
				return err
			}
		}
		if opened != nil {
			once.Do(func() { close(opened) })
		}
		select {
		case <-release:
			return stream.Send(&ateenvv1alpha.ProcessOutput{
				Output: &ateenvv1alpha.ProcessOutput_Exit{Exit: exit},
			})
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func runAttachOnce(t *testing.T, stub *attachStub, slave *os.File, timeout time.Duration, extra ...string) (attachResult, string) {
	t.Helper()
	addr := serveAttachStub(t, stub)
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	res := runAttachCLI(ctx, attachArgs(addr, extra...), slave, &stdout, &stderr, nil)
	return res, stderr.String()
}

type asyncAttach struct {
	done   <-chan attachResult
	stdout *bytes.Buffer
	stderr *bytes.Buffer
}

func startAttachAsync(t *testing.T, stub *attachStub, slave *os.File, sigs <-chan os.Signal, timeout time.Duration, extra ...string) asyncAttach {
	t.Helper()
	addr := serveAttachStub(t, stub)
	stdout, stderr := &bytes.Buffer{}, &bytes.Buffer{}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)
	done := make(chan attachResult, 1)
	go func() {
		done <- runAttachCLI(ctx, attachArgs(addr, extra...), slave, stdout, stderr, sigs)
	}()
	return asyncAttach{done: done, stdout: stdout, stderr: stderr}
}

// TestAttachSubprocessHelper runs the CLI entry point in a child process when
// invoked by TestAT22AttachRestoresTerminalOnError to exercise real fd 1
// SIGPIPE handling.
func TestAttachSubprocessHelper(t *testing.T) {
	if os.Getenv("ATE_ENV_TEST_ATTACH_SUBPROCESS") != "1" {
		return
	}
	idx := slices.Index(os.Args, "--")
	if idx < 0 {
		os.Exit(2)
	}
	os.Exit(run(os.Args[idx+1:], os.Stderr))
}

// TestAT15AttachStartRequest checks AT-15: attach sends one StartProcess with
// tty sized from stdin (including when stdout is not a terminal), env holding
// TERM (xterm-256color when unset or empty), and the default shell command.
func TestAT15AttachStartRequest(t *testing.T) {
	wantCmd := []string{
		"/bin/sh",
		"-c",
		"if command -v bash >/dev/null 2>&1; then exec bash; else exec sh; fi",
	}

	for _, tc := range []struct {
		name      string
		setTerm   bool
		term      string
		wantTerm  string
		stdoutPTY bool
	}{
		{name: "TERM set and non-terminal stdout", setTerm: true, term: "tmux-256color", wantTerm: "tmux-256color"},
		{name: "TERM unset", setTerm: false, wantTerm: "xterm-256color"},
		{name: "TERM empty", setTerm: true, term: "", wantTerm: "xterm-256color"},
		{name: "stdout is a different-sized PTY", setTerm: true, term: "vt100", wantTerm: "vt100", stdoutPTY: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TERM", tc.term)
			if !tc.setTerm {
				if err := os.Unsetenv("TERM"); err != nil {
					t.Fatal(err)
				}
			}
			// Ensure local secrets never leak into StartProcessRequest.env, and
			// clear host TLS/token-file variables while exercising default auth.
			t.Setenv(authTokenEnv, "secret-token")
			t.Setenv(authTokenFileEnv, "")
			t.Setenv(tlsCAFileEnv, "")
			t.Setenv(tlsServerNameEnv, "")
			t.Setenv(tlsClientCertEnv, "")

			_, slave := openTestPTY(t, 31, 107)
			var stdoutBuf, stderr bytes.Buffer
			var stdout io.Writer = &stdoutBuf
			if tc.stdoutPTY {
				_, stdout = openTestPTY(t, 50, 130)
			}

			stub := newAttachStub()
			addr := serveAttachStub(t, stub)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			res := runAttachCLI(ctx, []string{"dev1", "attach", "--api", addr, "--atespace", "team-a"}, slave, stdout, &stderr, nil)
			if res.code != 0 || res.err != nil {
				t.Fatalf("got code=%d err=%v stderr=%q, want 0", res.code, res.err, stderr.String())
			}

			starts := stub.startSnapshot()
			if len(starts) != 1 {
				t.Fatalf("StartProcess calls = %d, want 1", len(starts))
			}
			s := starts[0]
			if s.envID != "dev1" || s.atespace != "team-a" {
				t.Errorf("metadata = (%q, %q), want (dev1, team-a)", s.envID, s.atespace)
			}
			if !slices.Equal(s.req.GetCommand(), wantCmd) {
				t.Errorf("command = %q, want %q", s.req.GetCommand(), wantCmd)
			}
			tty := s.req.GetTty()
			if tty == nil || tty.GetRows() != 31 || tty.GetCols() != 107 {
				t.Errorf("tty = %v, want rows=31 cols=107", tty)
			}
			wantEnv := map[string]string{"TERM": tc.wantTerm}
			if !maps.Equal(s.req.GetEnv(), wantEnv) {
				t.Errorf("env = %v, want %v", s.req.GetEnv(), wantEnv)
			}
			if got := stub.resizeSnapshot(); len(got) != 0 {
				t.Errorf("ResizeProcess calls = %d, want 0 without SIGWINCH", len(got))
			}
		})
	}
}

// TestAT16AttachCommandArgs checks AT-16: arguments after -- are sent as
// StartProcessRequest.command without shell joining, and stray or empty --
// forms are rejected before StartProcess.
func TestAT16AttachCommandArgs(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra []string
		want  []string
	}{
		{
			name:  "plain argv",
			extra: []string{"--", "prog", "arg1", "arg2"},
			want:  []string{"prog", "arg1", "arg2"},
		},
		{
			name:  "flags and spaces after dash",
			extra: []string{"--", "/bin/sh", "-c", "echo hello world", "--timeout", "5s", "--help"},
			want:  []string{"/bin/sh", "-c", "echo hello world", "--timeout", "5s", "--help"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			stub := newAttachStub()
			res, stderr := runAttachOnce(t, stub, slave, 5*time.Second, tc.extra...)
			if res.code != 0 || res.err != nil {
				t.Fatalf("got code=%d err=%v stderr=%q, want 0", res.code, res.err, stderr)
			}
			starts := stub.startSnapshot()
			if len(starts) != 1 {
				t.Fatalf("StartProcess calls = %d, want 1", len(starts))
			}
			if !slices.Equal(starts[0].req.GetCommand(), tc.want) {
				t.Errorf("command = %q, want %q", starts[0].req.GetCommand(), tc.want)
			}
			if starts[0].req.GetTimeout() != nil {
				t.Errorf("timeout = %v, want nil (flag after -- belongs to command)", starts[0].req.GetTimeout())
			}
		})
	}

	for _, tc := range []struct {
		name    string
		extra   []string
		wantErr string
	}{
		{name: "arg without dash", extra: []string{"prog"}, wantErr: "after --"},
		{name: "arg before dash", extra: []string{"extra", "--", "prog"}, wantErr: "before --"},
		{name: "empty after dash", extra: []string{"--"}, wantErr: "missing command after --"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			stub := newAttachStub()
			res, stderr := runAttachOnce(t, stub, slave, 5*time.Second, tc.extra...)
			if res.code != 1 || !strings.Contains(stderr, tc.wantErr) {
				t.Fatalf("got code=%d stderr=%q, want code=1 containing %q", res.code, stderr, tc.wantErr)
			}
			if got := stub.startSnapshot(); len(got) != 0 {
				t.Errorf("StartProcess calls = %d, want 0", len(got))
			}
		})
	}
}

// TestAT17AttachTimeoutFlag checks AT-17: --timeout sets
// StartProcessRequest.timeout, omitting it or passing 0 leaves timeout unset,
// and a negative value fails before StartProcess.
func TestAT17AttachTimeoutFlag(t *testing.T) {
	for _, tc := range []struct {
		name    string
		extra   []string
		wantSet bool
		want    time.Duration
	}{
		{name: "two hours", extra: []string{"--timeout", "2h"}, wantSet: true, want: 2 * time.Hour},
		{name: "omitted"},
		{name: "zero", extra: []string{"--timeout", "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			stub := newAttachStub()
			res, stderr := runAttachOnce(t, stub, slave, 5*time.Second, tc.extra...)
			if res.code != 0 || res.err != nil {
				t.Fatalf("got code=%d err=%v stderr=%q, want 0", res.code, res.err, stderr)
			}
			starts := stub.startSnapshot()
			if len(starts) != 1 {
				t.Fatalf("StartProcess calls = %d, want 1", len(starts))
			}
			got := starts[0].req.GetTimeout()
			if !tc.wantSet {
				if got != nil {
					t.Errorf("timeout = %v, want unset (nil)", got)
				}
				return
			}
			if got == nil || got.AsDuration() != tc.want {
				t.Errorf("timeout = %v, want %s", got, tc.want)
			}
		})
	}

	t.Run("negative refused", func(t *testing.T) {
		_, slave := openTestPTY(t, 24, 80)
		stub := newAttachStub()
		res, stderr := runAttachOnce(t, stub, slave, 5*time.Second, "--timeout", "-1s")
		if res.code != 1 || !strings.Contains(stderr, "--timeout") {
			t.Fatalf("got code=%d stderr=%q, want code=1 naming --timeout", res.code, stderr)
		}
		if got := stub.startSnapshot(); len(got) != 0 {
			t.Errorf("StartProcess calls = %d, want 0", len(got))
		}
		if infoCalls, _ := stub.counts(); infoCalls != 0 {
			t.Errorf("GetServerInfo calls = %d, want 0", infoCalls)
		}
	})
}

// TestAT41AttachCwdFlag checks AT-41: --cwd sets StartProcessRequest.cwd, and
// omitting it leaves cwd empty.
func TestAT41AttachCwdFlag(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra []string
		want  string
	}{
		{name: "set", extra: []string{"--cwd", "/work"}, want: "/work"},
		{name: "omitted", want: ""},
		{name: "empty", extra: []string{"--cwd", ""}, want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			stub := newAttachStub()
			res, stderr := runAttachOnce(t, stub, slave, 5*time.Second, tc.extra...)
			if res.code != 0 || res.err != nil {
				t.Fatalf("got code=%d err=%v stderr=%q, want 0", res.code, res.err, stderr)
			}
			starts := stub.startSnapshot()
			if len(starts) != 1 {
				t.Fatalf("StartProcess calls = %d, want 1", len(starts))
			}
			if got := starts[0].req.GetCwd(); got != tc.want {
				t.Errorf("cwd = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestAT19AttachRefusesServerWithoutPTY checks AT-19: attach refuses a server
// whose GetServerInfo lacks pty (naming the server version) and a server that
// returns Unimplemented for GetServerInfo (naming GetServerInfo and pty),
// without sending StartProcess.
func TestAT19AttachRefusesServerWithoutPTY(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fn     func(context.Context) (*ateenvv1alpha.GetServerInfoResponse, error)
		want   []string
		forbid string
	}{
		{
			name: "missing pty feature",
			fn: func(context.Context) (*ateenvv1alpha.GetServerInfoResponse, error) {
				return &ateenvv1alpha.GetServerInfoResponse{
					Server:   apiservice.ServerName,
					Version:  "v0.4.2",
					Features: []string{apiservice.FeatureRootfsImage},
				}, nil
			},
			want: []string{"v0.4.2", "pty"},
		},
		{
			name: "missing pty with empty version",
			fn: func(context.Context) (*ateenvv1alpha.GetServerInfoResponse, error) {
				return &ateenvv1alpha.GetServerInfoResponse{Server: apiservice.ServerName}, nil
			},
			want: []string{"unknown", "pty"},
		},
		{
			name: "missing pty escapes control chars in version",
			fn: func(context.Context) (*ateenvv1alpha.GetServerInfoResponse, error) {
				return &ateenvv1alpha.GetServerInfoResponse{Version: "v0.1\x1b[2J\n"}, nil
			},
			want:   []string{`v0.1\x1b[2J\n`, "pty"},
			forbid: "\x1b",
		},
		{
			name: "unimplemented GetServerInfo",
			fn: func(context.Context) (*ateenvv1alpha.GetServerInfoResponse, error) {
				return nil, status.Error(codes.Unimplemented, "unknown method")
			},
			want: []string{"GetServerInfo", "pty"},
		},
		{
			name: "other GetServerInfo error",
			fn: func(context.Context) (*ateenvv1alpha.GetServerInfoResponse, error) {
				return nil, status.Error(codes.Unavailable, "api offline")
			},
			want:   []string{"api offline"},
			forbid: "GetServerInfo",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			before := getTestTermios(t, slave)
			stub := newAttachStub()
			stub.onServerInfo = tc.fn
			res, stderr := runAttachOnce(t, stub, slave, 5*time.Second)
			if res.code != 1 || res.err == nil {
				t.Fatalf("got code=%d err=%v, want code=1 and error", res.code, res.err)
			}
			for _, w := range tc.want {
				if !strings.Contains(stderr, w) {
					t.Errorf("stderr = %q, want %q", stderr, w)
				}
			}
			if tc.forbid != "" && strings.Contains(stderr, tc.forbid) {
				t.Errorf("stderr = %q, contains forbidden %q", stderr, tc.forbid)
			}
			if got := stub.startSnapshot(); len(got) != 0 {
				t.Errorf("StartProcess calls = %d, want 0", len(got))
			}
			if after := getTestTermios(t, slave); after != before {
				t.Errorf("termios changed: before=%+v after=%+v", before, after)
			}
		})
	}
}

// TestAT20AttachStartFailure checks AT-20: when StartProcess fails, attach
// prints the error on stderr, exits with 1, and never changes terminal state.
func TestAT20AttachStartFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{
			name: "resource exhausted",
			err:  status.Error(codes.ResourceExhausted, "maximum concurrent processes limit reached"),
			want: "maximum concurrent processes limit reached",
		},
		{
			name: "missing environment",
			err:  status.Error(codes.NotFound, `environment "dev1" not found`),
			want: `environment "dev1" not found`,
		},
		{
			name: "escapes control chars in error",
			err:  status.Error(codes.FailedPrecondition, "crash: \x1b]0;evil\x07\r\nnext"),
			want: `crash: \x1b]0;evil\a\r\nnext`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			before := getTestTermios(t, slave)
			assertCookedTermios(t, before)

			var during termiosCapture
			stub := newAttachStub()
			stub.onStart = func(context.Context, *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
				during.record(slave)
				return nil, tc.err
			}
			res, stderr := runAttachOnce(t, stub, slave, 5*time.Second)
			if res.code != 1 {
				t.Fatalf("code = %d, want 1 (err=%v)", res.code, res.err)
			}
			if !strings.Contains(stderr, tc.want) {
				t.Errorf("stderr = %q, want %q", stderr, tc.want)
			}
			if strings.ContainsAny(stderr, "\x1b\x07\r") || strings.Count(stderr, "\n") != 1 {
				t.Errorf("stderr = %q, contains raw control chars or extra newline", stderr)
			}
			if got := during.get(t, "StartProcess"); got != before {
				t.Errorf("termios changed before StartProcess returned: before=%+v during=%+v", before, got)
			}
			if after := getTestTermios(t, slave); after != before {
				t.Errorf("termios changed after StartProcess failed: before=%+v after=%+v", before, after)
			}
		})
	}
}

// TestAT21AttachRestoresTerminalOnExit checks AT-21: stdin is in raw mode
// during the session (forwarding Ctrl-C, Ctrl-Z and Ctrl-D as bytes) and equals
// its prior termios state after the process exits.
func TestAT21AttachRestoresTerminalOnExit(t *testing.T) {
	t.Run("raw during session and restored on exit", func(t *testing.T) {
		master, slave := openTestPTY(t, 24, 80)
		before := getTestTermios(t, slave)
		assertCookedTermios(t, before)

		opened := make(chan struct{})
		release := make(chan struct{})
		gotInput := make(chan struct{}, 8)
		stub := newAttachStub()
		stub.onStream = holdStream(opened, release, stub.exitProc, []byte("prompt$ "))
		stub.onInput = func([]byte, bool) {
			select {
			case gotInput <- struct{}{}:
			default:
			}
		}

		sess := startAttachAsync(t, stub, slave, nil, 5*time.Second)
		waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
		assertRawTermios(t, getTestTermios(t, slave))

		wantBytes := []byte{0x03, 0x1a, 0x04} // Ctrl-C, Ctrl-Z, Ctrl-D
		if _, err := master.Write(wantBytes); err != nil {
			t.Fatalf("write master: %v", err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			in, closed := stub.inputSnapshot()
			if bytes.Equal(in, wantBytes) {
				if closed {
					t.Error("Ctrl-D closed stdin instead of arriving as a raw byte")
				}
				break
			}
			rem := time.Until(deadline)
			if rem <= 0 {
				t.Fatalf("input = %x, want %x", in, wantBytes)
			}
			waitCh(t, gotInput, rem, "raw input bytes")
		}

		close(release)
		res := waitCh(t, sess.done, 5*time.Second, "attach exit")
		if res.code != 0 || res.err != nil {
			t.Fatalf("got code=%d err=%v stderr=%q, want 0", res.code, res.err, sess.stderr.String())
		}
		if sess.stdout.String() != "prompt$ " {
			t.Errorf("stdout = %q, want %q", sess.stdout.String(), "prompt$ ")
		}
		if sess.stderr.Len() != 0 {
			t.Errorf("stderr = %q, want empty", sess.stderr.String())
		}
		if after := getTestTermios(t, slave); after != before {
			t.Errorf("termios after exit differs: before=%+v after=%+v", before, after)
		}
	})

	t.Run("raw mode failure hangs up started process", func(t *testing.T) {
		_, slave := openTestPTY(t, 24, 80)
		stub := newAttachStub()
		stub.onStart = func(context.Context, *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
			_ = slave.Close()
			return &ateenvv1alpha.Process{ProcessId: "proc-raw"}, nil
		}
		res, stderr := runAttachOnce(t, stub, slave, 5*time.Second)
		if res.code != 1 || !strings.Contains(stderr, "proc-raw") || !strings.Contains(stderr, "raw mode") {
			t.Fatalf("got code=%d stderr=%q, want code=1 naming proc-raw and raw mode", res.code, stderr)
		}
		sigs := stub.signalSnapshot()
		if len(sigs) != 1 || sigs[0].req.GetProcessId() != "proc-raw" || sigs[0].req.GetSignal() != ateenvv1alpha.Signal_SIGNAL_HUP {
			t.Errorf("signals = %+v, want one SIGNAL_HUP for proc-raw", sigs)
		}
	})

	t.Run("raw mode failure preserves stop signal during hang-up", func(t *testing.T) {
		_, slave := openTestPTY(t, 24, 80)
		inSig := make(chan struct{})
		releaseSig := make(chan struct{})
		var sigOnce sync.Once
		stub := newAttachStub()
		stub.onStart = func(context.Context, *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
			_ = slave.Close()
			return &ateenvv1alpha.Process{ProcessId: "proc-raw"}, nil
		}
		stub.onSignal = func(ctx context.Context, req *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
			sigOnce.Do(func() { close(inSig) })
			select {
			case <-releaseSig:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &ateenvv1alpha.Process{ProcessId: req.GetProcessId()}, nil
		}
		sigs := make(chan os.Signal)
		sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
		waitCh(t, inSig, 5*time.Second, "SignalProcess")
		sendSig(t, sigs, syscall.SIGINT)
		close(releaseSig)
		res := waitCh(t, sess.done, 5*time.Second, "attach exit")
		if res.code != 128+int(syscall.SIGINT) {
			t.Fatalf("code = %d, want %d (err=%v)", res.code, 128+int(syscall.SIGINT), res.err)
		}
	})
}

// TestAT22AttachRestoresTerminalOnError checks AT-22: after Attach fails, the
// terminal state equals the state before the command (including on a broken
// stdout pipe on fd 1).
func TestAT22AttachRestoresTerminalOnError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		streamFn func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error
		failOut  bool
	}{
		{
			name: "lost process",
			streamFn: func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return status.Error(codes.NotFound, `process "proc-1" not found`)
			},
		},
		{
			name: "permission denied",
			streamFn: func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return status.Error(codes.PermissionDenied, "forbidden")
			},
		},
		{
			name: "stdout write error",
			streamFn: func(stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				if err := stream.SendHeader(metadata.MD{}); err != nil {
					return err
				}
				return stream.Send(&ateenvv1alpha.ProcessOutput{
					Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte("hi")},
				})
			},
			failOut: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			before := getTestTermios(t, slave)
			assertCookedTermios(t, before)

			var during termiosCapture
			stub := newAttachStub()
			stub.onStream = func(_ int, _ *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				during.record(slave)
				return tc.streamFn(stream)
			}
			addr := serveAttachStub(t, stub)
			stderr := &termiosSnapshotWriter{tty: slave}
			var stdout io.Writer = &bytes.Buffer{}
			if tc.failOut {
				stdout = failingWriter{errors.New("broken pipe")}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			res := runAttachCLI(ctx, attachArgs(addr), slave, stdout, stderr, nil)
			if res.code != 1 {
				t.Fatalf("code = %d, want 1 (err=%v)", res.code, res.err)
			}
			assertRawTermios(t, during.get(t, "session"))
			if !stderr.recorded || stderr.stateErr != nil || stderr.state != before {
				t.Errorf("termios on stderr write: recorded=%v err=%v state=%+v, want %+v", stderr.recorded, stderr.stateErr, stderr.state, before)
			}
			if after := getTestTermios(t, slave); after != before {
				t.Errorf("termios after error differs: before=%+v after=%+v", before, after)
			}
		})
	}

	t.Run("broken stdout pipe on fd 1", func(t *testing.T) {
		_, slave := openTestPTY(t, 24, 80)
		before := getTestTermios(t, slave)
		assertCookedTermios(t, before)

		opened := make(chan struct{})
		release := make(chan struct{})
		var openOnce sync.Once
		stub := newAttachStub()
		stub.onStream = func(_ int, _ *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
			if err := stream.SendHeader(metadata.MD{}); err != nil {
				return err
			}
			openOnce.Do(func() { close(opened) })
			select {
			case <-release:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
			if err := stream.Send(&ateenvv1alpha.ProcessOutput{
				Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte("hello\n")},
			}); err != nil {
				return err
			}
			<-stream.Context().Done()
			return stream.Context().Err()
		}
		addr := serveAttachStub(t, stub)

		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = pr.Close()
			_ = pw.Close()
		})

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmdArgs := append([]string{"-test.run=^TestAttachSubprocessHelper$", "--"}, attachArgs(addr)...)
		cmd := exec.CommandContext(ctx, os.Args[0], cmdArgs...)
		cmd.Env = append(os.Environ(), "ATE_ENV_TEST_ATTACH_SUBPROCESS=1")
		cmd.Stdin = slave
		cmd.Stdout = pw
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("start helper: %v", err)
		}
		waited := false
		defer func() {
			if !waited {
				cancel()
				_ = cmd.Wait()
			}
		}()
		_ = pw.Close()

		waitCh(t, opened, 10*time.Second, "subprocess StreamProcessOutput open")
		assertRawTermios(t, getTestTermios(t, slave))
		// Close the read end so writing to fd 1 triggers EPIPE / SIGPIPE.
		if err := pr.Close(); err != nil {
			t.Fatalf("close pipe reader: %v", err)
		}
		close(release)

		waited = true
		waitErr := cmd.Wait()
		var exitErr *exec.ExitError
		if !errors.As(waitErr, &exitErr) || exitErr.ExitCode() != 1 {
			t.Fatalf("subprocess exit = %v (stderr=%q), want exit code 1 (no SIGPIPE death)", waitErr, stderr.String())
		}
		if !strings.Contains(stderr.String(), "proc-1") || !strings.Contains(stderr.String(), "broken pipe") {
			t.Errorf("stderr = %q, want proc-1 and broken pipe", stderr.String())
		}
		if after := getTestTermios(t, slave); after != before {
			t.Errorf("termios after broken stdout pipe differs: before=%+v after=%+v", before, after)
		}
	})
}

// TestAT23AttachForwardsSIGWINCH checks AT-23: on SIGWINCH, attach reads the
// new size from stdin and calls ResizeProcess with it.
func TestAT23AttachForwardsSIGWINCH(t *testing.T) {
	t.Run("forwards sequential resizes from stdin", func(t *testing.T) {
		master, slave := openTestPTY(t, 24, 80)
		opened := make(chan struct{})
		release := make(chan struct{})
		resized := make(chan *ateenvv1alpha.ResizeProcessRequest, 4)

		stub := newAttachStub()
		stub.onStream = holdStream(opened, release, stub.exitProc, nil)
		stub.onResize = func(ctx context.Context, req *ateenvv1alpha.ResizeProcessRequest) error {
			sendCtx(ctx, resized, proto.Clone(req).(*ateenvv1alpha.ResizeProcessRequest))
			return nil
		}

		sigs := make(chan os.Signal)
		sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
		waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")

		// An unrelated signal is ignored and does not end the session.
		sendSig(t, sigs, syscall.SIGUSR1)

		for _, want := range []struct{ rows, cols uint16 }{{40, 120}, {55, 140}} {
			setTestWinsize(t, master, want.rows, want.cols)
			sendSig(t, sigs, syscall.SIGWINCH)
			got := waitCh(t, resized, 5*time.Second, fmt.Sprintf("resize %dx%d", want.rows, want.cols))
			if got.GetProcessId() != "proc-1" || got.GetRows() != uint32(want.rows) || got.GetCols() != uint32(want.cols) {
				t.Errorf("ResizeProcess = %v, want proc-1 %dx%d", got, want.rows, want.cols)
			}
		}

		// Closing the signal channel leaves attach running cleanly until exit.
		close(sigs)
		close(release)
		res := waitCh(t, sess.done, 5*time.Second, "attach exit")
		if res.code != 0 || res.err != nil {
			t.Fatalf("got code=%d err=%v stderr=%q, want 0", res.code, res.err, sess.stderr.String())
		}
		if got := stub.signalSnapshot(); len(got) != 0 {
			t.Errorf("SignalProcess calls = %d, want 0", len(got))
		}
	})

	t.Run("forwards resize arriving during StartProcess", func(t *testing.T) {
		master, slave := openTestPTY(t, 24, 80)
		inStart := make(chan struct{})
		releaseStart := make(chan struct{})
		releaseExit := make(chan struct{})
		resized := make(chan *ateenvv1alpha.ResizeProcessRequest, 2)
		var startOnce sync.Once

		stub := newAttachStub()
		stub.onStart = func(ctx context.Context, _ *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
			startOnce.Do(func() { close(inStart) })
			select {
			case <-releaseStart:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &ateenvv1alpha.Process{ProcessId: "proc-1"}, nil
		}
		stub.onStream = holdStream(nil, releaseExit, stub.exitProc, nil)
		stub.onResize = func(ctx context.Context, req *ateenvv1alpha.ResizeProcessRequest) error {
			sendCtx(ctx, resized, proto.Clone(req).(*ateenvv1alpha.ResizeProcessRequest))
			return nil
		}

		sigs := make(chan os.Signal)
		sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
		waitCh(t, inStart, 5*time.Second, "StartProcess")
		setTestWinsize(t, master, 42, 110)
		sendSig(t, sigs, syscall.SIGWINCH)
		// Synchronize so 42x110 is queued before StartProcess returns.
		sendSig(t, sigs, syscall.SIGUSR1)
		close(releaseStart)

		got := waitCh(t, resized, 5*time.Second, "resize 42x110")
		if got.GetRows() != 42 || got.GetCols() != 110 {
			t.Errorf("ResizeProcess = %v, want 42x110", got)
		}
		if starts := stub.startSnapshot(); len(starts) != 1 || starts[0].req.GetTty().GetRows() != 24 || starts[0].req.GetTty().GetCols() != 80 {
			t.Errorf("StartProcess tty = %+v, want initial 24x80", starts)
		}
		close(releaseExit)
		if res := waitCh(t, sess.done, 5*time.Second, "attach exit"); res.code != 0 {
			t.Fatalf("got code=%d err=%v, want 0", res.code, res.err)
		}
	})

	t.Run("coalesces burst behind slow ResizeProcess and keeps latest", func(t *testing.T) {
		master, slave := openTestPTY(t, 24, 80)
		opened := make(chan struct{})
		releaseExit := make(chan struct{})
		firstIn := make(chan struct{})
		releaseFirst := make(chan struct{})
		resized := make(chan *ateenvv1alpha.ResizeProcessRequest, 8)
		var firstOnce sync.Once

		stub := newAttachStub()
		stub.onStream = holdStream(opened, releaseExit, stub.exitProc, nil)
		stub.onResize = func(ctx context.Context, req *ateenvv1alpha.ResizeProcessRequest) error {
			sendCtx(ctx, resized, proto.Clone(req).(*ateenvv1alpha.ResizeProcessRequest))
			first := false
			firstOnce.Do(func() {
				first = true
				close(firstIn)
			})
			if first {
				select {
				case <-releaseFirst:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}

		sigs := make(chan os.Signal)
		sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
		waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
		setTestWinsize(t, master, 30, 90)
		sendSig(t, sigs, syscall.SIGWINCH)
		waitCh(t, firstIn, 5*time.Second, "first ResizeProcess")
		_ = waitCh(t, resized, 5*time.Second, "first resize record")

		for _, sz := range []struct{ rows, cols uint16 }{{31, 91}, {32, 92}, {33, 93}} {
			setTestWinsize(t, master, sz.rows, sz.cols)
			sendSig(t, sigs, syscall.SIGWINCH)
		}
		// One ignored signal synchronizes with watchAttachSignals finishing 33x93.
		sendSig(t, sigs, syscall.SIGUSR1)
		close(releaseFirst)

		got := waitCh(t, resized, 5*time.Second, "coalesced resize")
		if got.GetRows() != 33 || got.GetCols() != 93 {
			t.Errorf("coalesced ResizeProcess = %v, want 33x93", got)
		}
		close(releaseExit)
		if res := waitCh(t, sess.done, 5*time.Second, "attach exit"); res.code != 0 {
			t.Fatalf("got code=%d err=%v, want 0", res.code, res.err)
		}
		if all := stub.resizeSnapshot(); len(all) != 2 {
			t.Errorf("ResizeProcess calls = %v, want exactly 2 (30x90 and 33x93)", all)
		}
	})

	t.Run("stalled ResizeProcess does not block SIGTERM", func(t *testing.T) {
		master, slave := openTestPTY(t, 24, 80)
		opened := make(chan struct{})
		firstIn := make(chan struct{})
		var firstOnce sync.Once

		stub := newAttachStub()
		stub.onStream = holdStream(opened, nil, nil, nil)
		stub.onResize = func(ctx context.Context, _ *ateenvv1alpha.ResizeProcessRequest) error {
			firstOnce.Do(func() { close(firstIn) })
			<-ctx.Done()
			return ctx.Err()
		}

		sigs := make(chan os.Signal)
		sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
		waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
		setTestWinsize(t, master, 30, 90)
		sendSig(t, sigs, syscall.SIGWINCH)
		waitCh(t, firstIn, 5*time.Second, "stalled ResizeProcess")

		setTestWinsize(t, master, 31, 91)
		sendSig(t, sigs, syscall.SIGWINCH)
		setTestWinsize(t, master, 32, 92)
		sendSig(t, sigs, syscall.SIGWINCH)
		sendSig(t, sigs, syscall.SIGTERM)

		res := waitCh(t, sess.done, 5*time.Second, "attach exit on SIGTERM")
		if res.code != 128+int(syscall.SIGTERM) {
			t.Fatalf("code = %d, want %d (err=%v)", res.code, 128+int(syscall.SIGTERM), res.err)
		}
		if got := stub.signalSnapshot(); len(got) != 1 || got[0].req.GetSignal() != ateenvv1alpha.Signal_SIGNAL_HUP {
			t.Errorf("signals = %+v, want one SIGNAL_HUP", got)
		}
	})

	t.Run("ignores SIGWINCH when stdin cannot report size", func(t *testing.T) {
		_, slave := openTestPTY(t, 24, 80)
		opened := make(chan struct{})
		release := make(chan struct{})

		stub := newAttachStub()
		stub.onStream = holdStream(opened, release, stub.exitProc, nil)

		sigs := make(chan os.Signal)
		sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
		waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
		if err := slave.Close(); err != nil {
			t.Fatalf("close slave: %v", err)
		}
		sendSig(t, sigs, syscall.SIGWINCH)
		sendSig(t, sigs, syscall.SIGUSR1)
		close(release)

		res := waitCh(t, sess.done, 5*time.Second, "attach exit")
		if res.code != 0 || res.err != nil {
			t.Fatalf("got code=%d err=%v, want 0", res.code, res.err)
		}
		if got := stub.resizeSnapshot(); len(got) != 0 {
			t.Errorf("ResizeProcess calls = %d, want 0", len(got))
		}
		if !strings.Contains(sess.stderr.String(), "restoring terminal") {
			t.Errorf("stderr = %q, want restoring terminal warning", sess.stderr.String())
		}
	})
}

// TestAT24AttachExitCode checks AT-24: attach exits with the process's exit
// code (0, 7, and 137) without printing an error line.
func TestAT24AttachExitCode(t *testing.T) {
	for _, code := range []int32{0, 7, 137} {
		t.Run(fmt.Sprintf("exit_%d", code), func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			stub := newAttachStub()
			stub.exitProc = &ateenvv1alpha.Process{
				ProcessId: "proc-1",
				State:     ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED,
				ExitCode:  code,
			}
			res, stderr := runAttachOnce(t, stub, slave, 5*time.Second)
			if res.code != int(code) {
				t.Fatalf("code = %d, want %d (err=%v)", res.code, code, res.err)
			}
			if code == 0 {
				if res.err != nil {
					t.Errorf("err = %v, want nil", res.err)
				}
			} else {
				var ee exitError
				if !errors.As(res.err, &ee) || ee.code != int(code) {
					t.Errorf("err = %#v, want exitError{%d}", res.err, code)
				}
			}
			if stderr != "" {
				t.Errorf("stderr = %q, want empty", stderr)
			}
		})
	}
}

// TestAT25AttachReportsGuestTimeout checks AT-25: when the exit Process has
// timed_out true, attach writes on stderr (after restoring the terminal) that
// the guest timeout ended the process, naming --timeout.
func TestAT25AttachReportsGuestTimeout(t *testing.T) {
	for _, tc := range []struct {
		name     string
		timedOut *bool
		wantMsg  bool
	}{
		{name: "timed_out true", timedOut: proto.Bool(true), wantMsg: true},
		{name: "timed_out false", timedOut: proto.Bool(false), wantMsg: false},
		{name: "timed_out unset", timedOut: nil, wantMsg: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			before := getTestTermios(t, slave)
			stub := newAttachStub()
			stub.exitProc = &ateenvv1alpha.Process{
				ProcessId: "proc-1",
				State:     ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED,
				ExitCode:  137,
				TimedOut:  tc.timedOut,
			}
			addr := serveAttachStub(t, stub)
			var stdout bytes.Buffer
			stderr := &termiosSnapshotWriter{tty: slave}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			res := runAttachCLI(ctx, attachArgs(addr), slave, &stdout, stderr, nil)
			if res.code != 137 {
				t.Fatalf("code = %d, want 137 (err=%v)", res.code, res.err)
			}
			msg := stderr.buf.String()
			if !tc.wantMsg {
				if msg != "" {
					t.Errorf("stderr = %q, want empty", msg)
				}
				return
			}
			for _, want := range []string{"guest timeout", "ended", "proc-1", "--timeout"} {
				if !strings.Contains(msg, want) {
					t.Errorf("stderr = %q, want %q", msg, want)
				}
			}
			if !stderr.recorded || stderr.stateErr != nil || stderr.state != before {
				t.Errorf("termios on timeout stderr write: recorded=%v err=%v state=%+v, want %+v", stderr.recorded, stderr.stateErr, stderr.state, before)
			}
		})
	}
}

// TestAT26AttachHangsUpOnSignal checks AT-26: on SIGINT, SIGTERM or SIGHUP,
// attach calls SignalProcess with SIGNAL_HUP and waits at most 5 seconds.
func TestAT26AttachHangsUpOnSignal(t *testing.T) {
	t.Parallel()

	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			t.Parallel()
			_, slave := openTestPTY(t, 24, 80)
			opened := make(chan struct{})
			stub := newAttachStub()
			stub.onStream = holdStream(opened, nil, nil, nil)

			sigs := make(chan os.Signal, 1)
			sess := startAttachAsync(t, stub, slave, sigs, 10*time.Second)
			waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
			sigs <- sig
			res := waitCh(t, sess.done, 5*time.Second, "attach exit")
			if res.code != 128+int(sig) {
				t.Fatalf("code = %d, want %d", res.code, 128+int(sig))
			}

			got := stub.signalSnapshot()
			if len(got) != 1 {
				t.Fatalf("SignalProcess calls = %d, want 1", len(got))
			}
			if got[0].req.GetProcessId() != "proc-1" || got[0].req.GetSignal() != ateenvv1alpha.Signal_SIGNAL_HUP {
				t.Errorf("SignalProcess = %v, want proc-1 SIGNAL_HUP", got[0].req)
			}
			if !got[0].hasDeadline {
				t.Fatal("SignalProcess had no deadline, want <= 5s")
			}
			// Allow margin for gRPC timeout header rounding and scheduling.
			if got[0].remaining <= 2*time.Second || got[0].remaining > 5*time.Second+100*time.Millisecond {
				t.Errorf("SignalProcess remaining deadline = %s, want ~5s", got[0].remaining)
			}
		})
	}

	t.Run("hung SignalProcess stops after 5s", func(t *testing.T) {
		t.Parallel()
		_, slave := openTestPTY(t, 24, 80)
		before := getTestTermios(t, slave)
		opened := make(chan struct{})
		sigStarted := make(chan time.Time, 1)

		stub := newAttachStub()
		stub.onStream = holdStream(opened, nil, nil, nil)
		stub.onSignal = func(ctx context.Context, _ *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
			sendCtx(ctx, sigStarted, time.Now())
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		}

		sigs := make(chan os.Signal, 1)
		sess := startAttachAsync(t, stub, slave, sigs, 15*time.Second)
		waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
		sentAt := time.Now()
		sigs <- syscall.SIGTERM
		startedAt := waitCh(t, sigStarted, 5*time.Second, "SignalProcess start")
		res := waitCh(t, sess.done, 8*time.Second, "attach exit after hung SignalProcess")
		// Measure the lower bound from before sending SIGTERM (strictly before
		// context.WithTimeout) and the upper bound from SignalProcess entry.
		if total := time.Since(sentAt); total < 4500*time.Millisecond {
			t.Errorf("returned %s after SIGTERM, want at least ~5s", total)
		}
		if elapsed := time.Since(startedAt); elapsed > 8*time.Second {
			t.Errorf("waited %s after SignalProcess started, want <= 8s", elapsed)
		}
		if res.code != 128+int(syscall.SIGTERM) {
			t.Errorf("code = %d, want %d", res.code, 128+int(syscall.SIGTERM))
		}
		if !strings.Contains(sess.stderr.String(), "SIGHUP") || !strings.Contains(sess.stderr.String(), "proc-1") {
			t.Errorf("stderr = %q, want warning naming SIGHUP and proc-1", sess.stderr.String())
		}
		if after := getTestTermios(t, slave); after != before {
			t.Errorf("termios after hung SignalProcess differs: before=%+v after=%+v", before, after)
		}
	})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "already exited", err: status.Error(codes.FailedPrecondition, "process has exited")},
		{name: "not found", err: status.Error(codes.NotFound, "process not found")},
	} {
		t.Run("quiet when "+tc.name, func(t *testing.T) {
			t.Parallel()
			_, slave := openTestPTY(t, 24, 80)
			opened := make(chan struct{})
			stub := newAttachStub()
			stub.onStream = holdStream(opened, nil, nil, nil)
			stub.onSignal = func(context.Context, *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
				return nil, tc.err
			}

			sigs := make(chan os.Signal, 1)
			sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
			waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
			sigs <- syscall.SIGHUP
			res := waitCh(t, sess.done, 5*time.Second, "attach exit")
			if res.code != 128+int(syscall.SIGHUP) {
				t.Errorf("code = %d, want %d", res.code, 128+int(syscall.SIGHUP))
			}
			if sess.stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", sess.stderr.String())
			}
		})
	}

	for _, phase := range []string{"GetServerInfo", "StartProcess"} {
		t.Run("signal during "+phase, func(t *testing.T) {
			t.Parallel()
			_, slave := openTestPTY(t, 24, 80)
			before := getTestTermios(t, slave)
			entered := make(chan struct{})
			var enterOnce sync.Once
			stub := newAttachStub()
			if phase == "GetServerInfo" {
				stub.onServerInfo = func(ctx context.Context) (*ateenvv1alpha.GetServerInfoResponse, error) {
					enterOnce.Do(func() { close(entered) })
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				}
			} else {
				stub.onStart = func(ctx context.Context, _ *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
					enterOnce.Do(func() { close(entered) })
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				}
			}

			sigs := make(chan os.Signal, 1)
			sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
			waitCh(t, entered, 5*time.Second, phase)
			sigs <- syscall.SIGINT
			res := waitCh(t, sess.done, 5*time.Second, "attach exit")
			if res.code != 128+int(syscall.SIGINT) {
				t.Errorf("code = %d, want %d (err=%v)", res.code, 128+int(syscall.SIGINT), res.err)
			}
			if sess.stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", sess.stderr.String())
			}
			if got := stub.signalSnapshot(); len(got) != 0 {
				t.Errorf("SignalProcess calls = %d, want 0", len(got))
			}
			if after := getTestTermios(t, slave); after != before {
				t.Errorf("termios changed: before=%+v after=%+v", before, after)
			}
		})
	}
}

// TestAT36AttachSignalExitCode checks AT-36: on SIGINT, SIGTERM or SIGHUP,
// attach exits with 128 plus the received signal number.
func TestAT36AttachSignalExitCode(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			want := 128 + int(sig)
			_, slave := openTestPTY(t, 24, 80)
			opened := make(chan struct{})
			stub := newAttachStub()
			stub.onStream = holdStream(opened, nil, nil, nil)

			sigs := make(chan os.Signal, 1)
			sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
			waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
			sigs <- sig
			res := waitCh(t, sess.done, 5*time.Second, "attach exit")
			if res.code != want {
				t.Fatalf("code = %d, want %d (err=%v)", res.code, want, res.err)
			}
			var ee exitError
			if !errors.As(res.err, &ee) || ee.code != want {
				t.Errorf("err = %#v, want exitError{%d}", res.err, want)
			}
			if sess.stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", sess.stderr.String())
			}
		})
	}
}

// TestAT37AttachRestoresTerminalOnSignal checks AT-37: after attach exits on
// SIGINT, SIGTERM or SIGHUP, the terminal state equals the state before the
// command.
func TestAT37AttachRestoresTerminalOnSignal(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			_, slave := openTestPTY(t, 24, 80)
			before := getTestTermios(t, slave)
			assertCookedTermios(t, before)

			opened := make(chan struct{})
			var duringSig termiosCapture
			stub := newAttachStub()
			stub.onStream = holdStream(opened, nil, nil, nil)
			stub.onSignal = func(_ context.Context, req *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
				duringSig.record(slave)
				return &ateenvv1alpha.Process{ProcessId: req.GetProcessId()}, nil
			}

			sigs := make(chan os.Signal, 1)
			sess := startAttachAsync(t, stub, slave, sigs, 5*time.Second)
			waitCh(t, opened, 5*time.Second, "StreamProcessOutput open")
			assertRawTermios(t, getTestTermios(t, slave))
			sigs <- sig
			res := waitCh(t, sess.done, 5*time.Second, "attach exit")
			if res.code != 128+int(sig) {
				t.Fatalf("code = %d, want %d", res.code, 128+int(sig))
			}
			if got := duringSig.get(t, "SignalProcess"); got != before {
				t.Errorf("termios during SignalProcess = %+v, want %+v", got, before)
			}
			if after := getTestTermios(t, slave); after != before {
				t.Errorf("termios after %v differs: before=%+v after=%+v", sig, before, after)
			}
		})
	}
}

// TestAT37AttachSignalWhileStdoutBlocked checks AT-26, AT-36 and AT-37 when
// stdout stops draining (and when stderr shares that full pipe, as with 2>&1):
// a stop signal still restores the terminal before the SIGHUP, sends one
// SIGNAL_HUP and exits with 128 plus the signal number, even when a failed
// hang-up or terminal restore emits a warning. The pipe stays open and unread,
// so writes that context cancellation cannot interrupt hold Attach (and any
// shared-stderr warning) for the whole test.
func TestAT37AttachSignalWhileStdoutBlocked(t *testing.T) {
	cases := []struct {
		name        string
		shareStderr bool
		signalErr   error
		closeMaster bool
	}{
		{
			name: "hang-up succeeds",
		},
		{
			name:        "hang-up fails with shared stderr",
			shareStderr: true,
			signalErr:   status.Error(codes.Unavailable, "unavailable"),
		},
		{
			name:        "restore and hang-up fail with shared stderr",
			shareStderr: true,
			signalErr:   status.Error(codes.Unavailable, "unavailable"),
			closeMaster: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			master, slave := openTestPTY(t, 24, 80)
			before := getTestTermios(t, slave)
			assertCookedTermios(t, before)

			const chunk = 64 << 10
			filled := make(chan struct{})
			var filledOnce sync.Once
			var duringSig termiosCapture
			stub := newAttachStub()
			stub.onStream = func(_ int, _ *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				if err := stream.SendHeader(metadata.MD{}); err != nil {
					return err
				}
				// 2 MiB is far more than a pipe buffer holds, so the CLI's write to
				// fd 1 blocks once the test stops reading. gRPC flow control then
				// holds the later sends, so filled closes after the third chunk,
				// which already exceeds the pipe buffer.
				for i := 0; i < 32; i++ {
					if err := stream.Send(&ateenvv1alpha.ProcessOutput{
						Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: bytes.Repeat([]byte("x"), chunk)},
					}); err != nil {
						return err
					}
					if i == 2 {
						filledOnce.Do(func() { close(filled) })
					}
				}
				<-stream.Context().Done()
				return stream.Context().Err()
			}
			stub.onSignal = func(_ context.Context, req *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
				if !tc.closeMaster {
					duringSig.record(slave)
				}
				if tc.signalErr != nil {
					return nil, tc.signalErr
				}
				return &ateenvv1alpha.Process{ProcessId: req.GetProcessId()}, nil
			}
			addr := serveAttachStub(t, stub)

			pr, pw, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			// The reader stays open until the test ends: closing it would turn the
			// blocked write into EPIPE and hide the bug.
			t.Cleanup(func() {
				_ = pr.Close()
				_ = pw.Close()
			})

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmdArgs := append([]string{"-test.run=^TestAttachSubprocessHelper$", "--"}, attachArgs(addr)...)
			cmd := exec.CommandContext(ctx, os.Args[0], cmdArgs...)
			cmd.Env = append(os.Environ(), "ATE_ENV_TEST_ATTACH_SUBPROCESS=1")
			cmd.Stdin = slave
			cmd.Stdout = pw
			var stderr bytes.Buffer
			if tc.shareStderr {
				cmd.Stderr = pw
			} else {
				cmd.Stderr = &stderr
			}
			if err := cmd.Start(); err != nil {
				t.Fatalf("start helper: %v", err)
			}
			waitDone := make(chan error, 1)
			go func() { waitDone <- cmd.Wait() }()
			waited := false
			defer func() {
				if !waited {
					cancel()
					<-waitDone
				}
			}()
			_ = pw.Close()

			waitCh(t, filled, 10*time.Second, "192 KiB of stdout sent")
			// Read one byte so the CLI has written to fd 1, then wait until the
			// pipe buffer is full without draining further and give the CLI a
			// moment to block in the next write.
			if _, err := io.ReadFull(pr, make([]byte, 1)); err != nil {
				t.Fatalf("read one stdout byte: %v", err)
			}
			waitPipeFull(t, pr, 5*time.Second)
			time.Sleep(300 * time.Millisecond)
			assertRawTermios(t, getTestTermios(t, slave))
			if tc.closeMaster {
				// Closing the PTY master hangs up the slave (opened with O_NOCTTY,
				// so no SIGHUP is sent) and makes term.Restore fail with EIO.
				if err := master.Close(); err != nil {
					t.Fatalf("close PTY master: %v", err)
				}
				if _, err := readTermios(slave); err == nil {
					t.Fatal("TCGETS succeeded after closing PTY master, want hang-up error")
				}
			}
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatalf("send SIGTERM: %v", err)
			}

			waitErr := waitCh(t, waitDone, 8*time.Second, "attach exit with stdout blocked")
			waited = true
			var exitErr *exec.ExitError
			if !errors.As(waitErr, &exitErr) || exitErr.ExitCode() != 128+int(syscall.SIGTERM) {
				t.Fatalf("subprocess exit = %v (stderr=%q), want exit code %d", waitErr, stderr.String(), 128+int(syscall.SIGTERM))
			}
			got := stub.signalSnapshot()
			if len(got) != 1 || got[0].req.GetSignal() != ateenvv1alpha.Signal_SIGNAL_HUP {
				t.Fatalf("SignalProcess calls = %+v, want one SIGNAL_HUP", got)
			}
			if !tc.closeMaster {
				if st := duringSig.get(t, "SignalProcess"); st != before {
					t.Errorf("termios during SignalProcess = %+v, want %+v (restored before the hang-up)", st, before)
				}
				if after := getTestTermios(t, slave); after != before {
					t.Errorf("termios after SIGTERM differs: before=%+v after=%+v", before, after)
				}
			}
		})
	}
}

// waitPipeFull waits without reading until pr holds at least its capacity minus
// one byte (for the single byte already read from the first page).
func waitPipeFull(t *testing.T, pr *os.File, timeout time.Duration) {
	t.Helper()
	var pipeSz int
	if err := withFD(pr, func(fd int) error {
		var err error
		pipeSz, err = unix.FcntlInt(uintptr(fd), unix.F_GETPIPE_SZ, 0)
		return err
	}); err != nil {
		t.Fatalf("F_GETPIPE_SZ: %v", err)
	}
	deadline := time.Now().Add(timeout)
	var unread int
	for {
		if err := withFD(pr, func(fd int) error {
			var err error
			unread, err = unix.IoctlGetInt(fd, unix.TIOCINQ)
			return err
		}); err != nil {
			t.Fatalf("TIOCINQ: %v", err)
		}
		if unread >= pipeSz-1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for pipe to fill: %d/%d bytes", timeout, unread, pipeSz)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestAT27AttachReportsLostSession checks AT-27: when Attach fails, attach
// writes the process ID and error to stderr and exits 1. For a spent budget, it
// also says that the process can keep running until its timeout.
func TestAT27AttachReportsLostSession(t *testing.T) {
	t.Parallel()

	const (
		keepRunning = "keep running until its timeout"
		spoofText   = "boom (process proc-spoof: 11 output stream attempts in a row delivered nothing)"
	)

	for _, tc := range []struct {
		name     string
		procID   string
		streamFn func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error
		failOut  bool
		wantLost bool
		want     []string
	}{
		{
			name:   "lost process",
			procID: "proc-lost",
			streamFn: func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return status.Error(codes.NotFound, `process "proc-lost" not found`)
			},
			wantLost: true,
			want:     []string{"proc-lost", "is gone", `process "proc-lost" not found`},
		},
		{
			name:   "lost process escapes control chars",
			procID: "p1\x1b[2J\n",
			streamFn: func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return status.Error(codes.NotFound, "gone\x1b]0;evil\x07\r\n")
			},
			wantLost: true,
			want:     []string{`p1\x1b[2J\n`, "is gone", `gone\x1b]0;evil\a\r\n`},
		},
		{
			name:   "lost environment",
			procID: "proc-env",
			streamFn: func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return status.Error(codes.NotFound, `environment "dev1" not found`)
			},
			want: []string{"proc-env", `environment "dev1" not found`},
		},
		{
			name:   "permission denied",
			procID: "proc-perm",
			streamFn: func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return status.Error(codes.PermissionDenied, "binding removed")
			},
			want: []string{"proc-perm", "binding removed"},
		},
		{
			name:   "spoofed unauthenticated",
			procID: "proc-spoof",
			streamFn: func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return status.Error(codes.Unauthenticated, spoofText)
			},
			want: []string{"proc-spoof", "boom"},
		},
		{
			name:   "spoofed permission denied",
			procID: "proc-spoof",
			streamFn: func(grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return status.Error(codes.PermissionDenied, spoofText)
			},
			want: []string{"proc-spoof", "boom"},
		},
		{
			name:   "spoofed start error",
			procID: "proc-spoof",
			streamFn: func(stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				stream.SetTrailer(metadata.Pairs(env.StartFailureKey, env.StartFailureCrashed))
				return status.Error(codes.Unavailable, spoofText)
			},
			want: []string{"proc-spoof", "crashed", "boom"},
		},
		{
			name:   "stdout write error",
			procID: "proc-write",
			streamFn: func(stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				if err := stream.SendHeader(metadata.MD{}); err != nil {
					return err
				}
				return stream.Send(&ateenvv1alpha.ProcessOutput{
					Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte("out")},
				})
			},
			failOut: true,
			want:    []string{"proc-write", "disk full"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, slave := openTestPTY(t, 24, 80)
			before := getTestTermios(t, slave)
			stub := newAttachStub()
			stub.processID = tc.procID
			stub.onStream = func(_ int, _ *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
				return tc.streamFn(stream)
			}
			addr := serveAttachStub(t, stub)
			var stdout io.Writer = &bytes.Buffer{}
			if tc.failOut {
				stdout = failingWriter{errors.New("disk full")}
			}
			var stderr bytes.Buffer
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			res := runAttachCLI(ctx, attachArgs(addr), slave, stdout, &stderr, nil)
			if res.code != 1 {
				t.Fatalf("code = %d, want 1 (err=%v)", res.code, res.err)
			}
			if tc.wantLost {
				var lost *env.ProcessLostError
				if !errors.As(res.err, &lost) {
					t.Errorf("err = %T (%v), want *env.ProcessLostError in chain", res.err, res.err)
				}
			}
			msg := stderr.String()
			for _, w := range tc.want {
				if !strings.Contains(msg, w) {
					t.Errorf("stderr = %q, want %q", msg, w)
				}
			}
			if strings.ContainsAny(msg, "\x1b\x07\r") || strings.Count(msg, "\n") != 1 {
				t.Errorf("stderr = %q, contains raw control chars or extra newline", msg)
			}
			if strings.Contains(msg, keepRunning) {
				t.Errorf("stderr = %q, should omit %q for a non-budget error", msg, keepRunning)
			}
			if _, streams := stub.counts(); streams != 1 {
				t.Errorf("StreamProcessOutput calls = %d, want 1", streams)
			}
			if after := getTestTermios(t, slave); after != before {
				t.Errorf("termios changed: before=%+v after=%+v", before, after)
			}
		})
	}

	t.Run("spent budget", func(t *testing.T) {
		t.Parallel()
		_, slave := openTestPTY(t, 24, 80)
		before := getTestTermios(t, slave)
		var during termiosCapture
		stub := newAttachStub()
		stub.processID = "proc-budget"
		stub.onStream = func(attempt int, _ *ateenvv1alpha.StreamProcessOutputRequest, _ grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
			if attempt == 1 {
				during.record(slave)
			}
			return status.Error(codes.Unavailable, "router down")
		}
		// 11 attempts with default backoff (50ms doubling to 2s, +-20% jitter)
		// take roughly 9s to 13.5s.
		res, msg := runAttachOnce(t, stub, slave, 30*time.Second)
		if res.code != 1 {
			t.Fatalf("code = %d, want 1 (err=%v)", res.code, res.err)
		}
		if _, streams := stub.counts(); streams != 11 {
			t.Errorf("StreamProcessOutput calls = %d, want 11", streams)
		}
		for _, w := range []string{"proc-budget", "router down", "11 ", keepRunning} {
			if !strings.Contains(msg, w) {
				t.Errorf("stderr = %q, want %q", msg, w)
			}
		}
		assertRawTermios(t, during.get(t, "budget session"))
		if after := getTestTermios(t, slave); after != before {
			t.Errorf("termios after budget error differs: before=%+v after=%+v", before, after)
		}
	})
}
