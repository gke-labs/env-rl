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

// End-to-end tests for the Go client, mirroring
// clients/python/tests/e2e/test_guest_daemon.py and the client cases of
// clients/python/tests/e2e/test_full_stack.py.
//
// Both tests skip when their target environment variable is unset, so
// `go test ./clients/go` stays fast without external services.
//
// Against a standalone guest daemon (no cluster):
//
//	go run ./examples/guest-daemon --listen 127.0.0.1:8090 --workspace "$(mktemp -d)"
//	ATE_ENV_GUEST_TARGET=127.0.0.1:8090 go test ./clients/go -run TestE2E
//
// Against a reachable ate-env-api (port-forwarded from a cluster):
//
//	kubectl -n ate-env port-forward svc/ate-env-api 17777:7777
//	ATE_ENV_API_TARGET=127.0.0.1:17777 go test ./clients/go -run TestE2E
//
// For an ate-env-api that serves TLS, as the manifest deploys it by default,
// set ATE_ENV_API_TARGET=https://127.0.0.1:17777 with
// SUBSTRATE_ENV_TLS_CA_FILE (the servicedns trust bundle) and
// SUBSTRATE_ENV_TLS_SERVER_NAME (ate-env-api.<namespace>.svc).
//
// Optional variables for TestE2EFullStack match test_full_stack.py:
// SUBSTRATE_ENV_AUTH_TOKEN, ATE_ENV_TEMPLATE, ATE_ENV_ROOTFS_IMAGE,
// ATE_ENV_READY_TIMEOUT, ATE_ENV_EXPECTED_MARKER, and NAMESPACE.
package env_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestE2EGuestDaemon(t *testing.T) {
	target := strings.TrimSpace(os.Getenv("ATE_ENV_GUEST_TARGET"))
	if target == "" {
		t.Skip("set ATE_ENV_GUEST_TARGET=host:port of a running examples/guest-daemon")
	}

	newGuestEnv := func(t *testing.T) (*env.Env, context.Context) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		t.Cleanup(cancel)
		c, err := env.NewClient(env.ClientOptions{Endpoint: target})
		if err != nil {
			t.Fatalf("NewClient(%q): %v", target, err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c.Env("", "e2e"), ctx
	}

	t.Run("shell_roundtrip", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		res, err := guestEnv.Shell(ctx, "echo hello from e2e")
		if err != nil {
			t.Fatalf("Shell: %v", err)
		}
		if res.ExitCode != 0 {
			t.Errorf("ExitCode = %d, want 0", res.ExitCode)
		}
		if res.Stdout != "hello from e2e\n" {
			t.Errorf("Stdout = %q, want %q", res.Stdout, "hello from e2e\n")
		}
	})

	t.Run("shell_nonzero_exit_and_stderr", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		res, err := guestEnv.Shell(ctx, "echo oops >&2; exit 3")
		if err != nil {
			t.Fatalf("Shell: %v", err)
		}
		if res.ExitCode != 3 {
			t.Errorf("ExitCode = %d, want 3", res.ExitCode)
		}
		if !strings.Contains(res.Stderr, "oops") {
			t.Errorf("Stderr = %q, want substring %q", res.Stderr, "oops")
		}
	})

	t.Run("file_roundtrip", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		path := "ate-env-e2e-" + e2eRandomHex(t, 16) + ".txt"
		content := bytes.Repeat([]byte("line1\nline2\n"), 10_000)
		if err := guestEnv.WriteFile(ctx, path, bytes.NewReader(content), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if got := e2eReadFileBytes(t, ctx, guestEnv, path); !bytes.Equal(got, content) {
			t.Errorf("ReadFile len = %d, want %d matching bytes", len(got), len(content))
		}
	})

	t.Run("write_file_seek_offset", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		path := "ate-env-e2e-" + e2eRandomHex(t, 16) + ".txt"
		if err := guestEnv.WriteFile(ctx, path, strings.NewReader("hello world"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if err := guestEnv.WriteFileAt(ctx, path, 6, strings.NewReader("W"), 0o644); err != nil {
			t.Fatalf("WriteFileAt(6): %v", err)
		}
		if got := string(e2eReadFileBytes(t, ctx, guestEnv, path)); got != "hello World" {
			t.Errorf("after seek 6: got %q, want %q", got, "hello World")
		}
		if err := guestEnv.WriteFileAt(ctx, path, 13, strings.NewReader("!"), 0o644); err != nil {
			t.Fatalf("WriteFileAt(13): %v", err)
		}
		const wantExtended = "hello World\x00\x00!"
		if got := string(e2eReadFileBytes(t, ctx, guestEnv, path)); got != wantExtended {
			t.Errorf("after seek 13: got %q, want %q", got, wantExtended)
		}
	})

	t.Run("output_follow_ends_with_exit", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sh", "-c", "echo one; echo two; echo err >&2; exit 4"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		stdout, stderr, exit, _ := e2eCollectOutput(t, ctx, proc, &ateenvv1alpha.StreamProcessOutputRequest{Follow: true})
		if string(stdout) != "one\ntwo\n" {
			t.Errorf("stdout = %q, want %q", stdout, "one\ntwo\n")
		}
		if string(stderr) != "err\n" {
			t.Errorf("stderr = %q, want %q", stderr, "err\n")
		}
		if exit == nil {
			t.Fatal("missing exit message")
		}
		if exit.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED {
			t.Errorf("state = %v, want EXITED", exit.GetState())
		}
		if exit.GetExitCode() != 4 {
			t.Errorf("exit_code = %d, want 4", exit.GetExitCode())
		}
	})

	t.Run("kill_process", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sleep", "30"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		markExited := e2eCleanupKill(t, proc)
		info, err := proc.Kill(ctx)
		if err != nil {
			t.Fatalf("Kill: %v", err)
		}
		markExited()
		if info.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED {
			t.Errorf("state = %v, want EXITED", info.GetState())
		}
		if info.GetExitCode() != 137 {
			t.Errorf("exit_code = %d, want 137", info.GetExitCode())
		}
		// Idempotent, and other signals are refused once exited.
		again, err := proc.Kill(ctx)
		if err != nil {
			t.Fatalf("second Kill: %v", err)
		}
		if again.GetExitCode() != 137 {
			t.Errorf("second Kill exit_code = %d, want 137", again.GetExitCode())
		}
		if err := proc.Signal(ctx, ateenvv1alpha.Signal_SIGNAL_TERM); !errors.Is(err, env.ErrProcessExited) {
			t.Errorf("Signal(TERM) after exit: err = %v, want ErrProcessExited", err)
		}
	})

	t.Run("signal_term", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sleep", "30"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		markExited := e2eCleanupKill(t, proc)
		if err := proc.Signal(ctx, ateenvv1alpha.Signal_SIGNAL_TERM); err != nil {
			t.Fatalf("Signal(TERM): %v", err)
		}
		info, err := proc.Wait(ctx)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		markExited()
		if info.GetExitCode() != 143 {
			t.Errorf("exit_code = %d, want 143", info.GetExitCode())
		}
	})

	t.Run("signal_trapped", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sh", "-c", "trap 'echo got-usr1; exit 7' USR1; echo trap-ready; while :; do sleep 0.05; done"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		markExited := e2eCleanupKill(t, proc)
		e2eWaitForStdout(t, ctx, proc, "trap-ready", 5*time.Second)
		if err := proc.Signal(ctx, ateenvv1alpha.Signal_SIGNAL_USR1); err != nil {
			t.Fatalf("Signal(USR1): %v", err)
		}
		info, err := proc.Wait(ctx)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		markExited()
		if info.GetExitCode() != 7 {
			t.Errorf("exit_code = %d, want 7", info.GetExitCode())
		}
		stdout, _, _, _ := e2eCollectOutput(t, ctx, proc, nil)
		if !strings.Contains(string(stdout), "got-usr1") {
			t.Errorf("stdout = %q, want substring %q", stdout, "got-usr1")
		}
	})

	t.Run("stdin_streaming", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"cat"},
			Stdin:   true,
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		w, err := proc.Stdin(ctx)
		if err != nil {
			t.Fatalf("Stdin: %v", err)
		}
		if _, err := w.Write([]byte("hello ")); err != nil {
			t.Fatalf("Write 1: %v", err)
		}
		if _, err := w.Write([]byte("world\n")); err != nil {
			t.Fatalf("Write 2: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		info, err := proc.Wait(ctx)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if info.GetExitCode() != 0 {
			t.Errorf("exit_code = %d, want 0", info.GetExitCode())
		}
		stdout, _, _, _ := e2eCollectOutput(t, ctx, proc, nil)
		if string(stdout) != "hello world\n" {
			t.Errorf("stdout = %q, want %q", stdout, "hello world\n")
		}
	})

	t.Run("stdin_not_requested", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"cat"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		info, err := proc.Wait(ctx)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if info.GetExitCode() != 0 {
			t.Errorf("exit_code = %d, want 0", info.GetExitCode())
		}
		w, err := proc.Stdin(ctx)
		if err != nil {
			t.Fatalf("Stdin: %v", err)
		}
		_, werr := w.Write([]byte("x"))
		cerr := w.Close()
		err = errors.Join(werr, cerr)
		if !errors.Is(err, env.ErrFailedPrecondition) || !strings.Contains(err.Error(), "without stdin") {
			t.Errorf("stdin without request: err = %v, want ErrFailedPrecondition mentioning \"without stdin\"", err)
		}
	})

	t.Run("shell_with_stdin", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		res, err := guestEnv.Run(ctx, env.ShellRequest{
			Command: "tr a-z A-Z",
			Stdin:   []byte("shout\n"),
		})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if res.Stdout != "SHOUT\n" {
			t.Errorf("Stdout = %q, want %q", res.Stdout, "SHOUT\n")
		}
		if res.ExitCode != 0 {
			t.Errorf("ExitCode = %d, want 0", res.ExitCode)
		}
	})

	t.Run("shell_timeout", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		res, err := guestEnv.Run(ctx, env.ShellRequest{
			Command: "sleep 30",
			Timeout: 200 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if res.ExitCode != 137 {
			t.Errorf("ExitCode = %d, want 137", res.ExitCode)
		}
		if !res.TimedOut {
			t.Errorf("TimedOut = false, want true (Duration = %v)", res.Duration)
		}
	})

	t.Run("cwd_passthrough", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"pwd"},
			Cwd:     "/",
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		info, err := proc.Wait(ctx)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if info.GetExitCode() != 0 {
			t.Errorf("exit_code = %d, want 0", info.GetExitCode())
		}
		stdout, _, _, _ := e2eCollectOutput(t, ctx, proc, nil)
		if string(stdout) != "/\n" {
			t.Errorf("stdout = %q, want %q", stdout, "/\n")
		}
	})

	t.Run("env_passthrough", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sh", "-c", "echo $ATE_E2E_MARKER"},
			Env:     map[string]string{"ATE_E2E_MARKER": "marker-42"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		if _, err := proc.Wait(ctx); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		stdout, _, _, _ := e2eCollectOutput(t, ctx, proc, nil)
		if string(stdout) != "marker-42\n" {
			t.Errorf("stdout = %q, want %q", stdout, "marker-42\n")
		}
	})

	t.Run("process_info", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"true"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		info, err := proc.Wait(ctx)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if !slices.Equal(info.GetCommand(), []string{"true"}) {
			t.Errorf("command = %v, want [\"true\"]", info.GetCommand())
		}
		if info.GetPid() <= 0 {
			t.Errorf("pid = %d, want > 0", info.GetPid())
		}
		if info.GetStartedAt() == nil || info.GetFinishedAt() == nil {
			t.Fatalf("timestamps missing: started=%v finished=%v", info.GetStartedAt(), info.GetFinishedAt())
		}
		if info.GetFinishedAt().AsTime().Before(info.GetStartedAt().AsTime()) {
			t.Errorf("finished_at (%v) before started_at (%v)", info.GetFinishedAt().AsTime(), info.GetStartedAt().AsTime())
		}
		got, err := guestEnv.Process(proc.ID()).Info(ctx)
		if err != nil {
			t.Fatalf("Process.Info: %v", err)
		}
		if !proto.Equal(got, info) {
			t.Errorf("Process.Info = %v, want %v", got, info)
		}
	})

	t.Run("binary_file_roundtrip", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		path := "ate-env-e2e-" + e2eRandomHex(t, 16) + ".bin"
		content := e2eRandomBytes(t, 256*1024+7)
		if err := guestEnv.WriteFile(ctx, path, bytes.NewReader(content), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if got := e2eReadFileBytes(t, ctx, guestEnv, path); !bytes.Equal(got, content) {
			t.Errorf("ReadFile len = %d, want %d matching bytes", len(got), len(content))
		}
	})

	t.Run("empty_file_roundtrip", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		path := "ate-env-e2e-" + e2eRandomHex(t, 16) + ".empty"
		if err := guestEnv.WriteFile(ctx, path, bytes.NewReader(nil), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if got := e2eReadFileBytes(t, ctx, guestEnv, path); len(got) != 0 {
			t.Errorf("ReadFile = %q, want empty", got)
		}
	})

	t.Run("write_file_from_async_generator", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		path := "ate-env-e2e-" + e2eRandomHex(t, 16) + ".gen"
		chunks := make([][]byte, 5)
		for i := range chunks {
			chunks[i] = fmt.Appendf(nil, "part-%d;", i)
		}
		if err := guestEnv.WriteFile(ctx, path, &e2eChunkReader{chunks: chunks}, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		const want = "part-0;part-1;part-2;part-3;part-4;"
		if got := string(e2eReadFileBytes(t, ctx, guestEnv, path)); got != want {
			t.Errorf("ReadFile = %q, want %q", got, want)
		}
	})

	t.Run("output_offset_replay", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sh", "-c", "printf abcdef; printf 123456 >&2"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		if _, err := proc.Wait(ctx); err != nil {
			t.Fatalf("Wait: %v", err)
		}

		stdout, stderr, _, full := e2eCollectOutput(t, ctx, proc, nil)
		if string(stdout) != "abcdef" {
			t.Errorf("full stdout = %q, want %q", stdout, "abcdef")
		}
		if string(stderr) != "123456" {
			t.Errorf("full stderr = %q, want %q", stderr, "123456")
		}
		if len(full) == 0 || full[len(full)-1].GetExit() == nil {
			t.Errorf("last message = %v, want non-nil exit", full)
		}

		repOut, repErr, _, _ := e2eCollectOutput(t, ctx, proc, &ateenvv1alpha.StreamProcessOutputRequest{
			StdoutOffset: 4,
			StderrOffset: 2,
		})
		if string(repOut) != "ef" {
			t.Errorf("replay stdout = %q, want %q", repOut, "ef")
		}
		if string(repErr) != "3456" {
			t.Errorf("replay stderr = %q, want %q", repErr, "3456")
		}
	})

	t.Run("concurrent_shells", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		const n = 4
		results := make([]*env.ShellResponse, n)
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				results[i], errs[i] = guestEnv.Shell(ctx, fmt.Sprintf("echo job-%d; exit %d", i, i))
			}(i)
		}
		wg.Wait()
		for i := range n {
			if errs[i] != nil {
				t.Fatalf("Shell(%d): %v", i, errs[i])
			}
			want := fmt.Sprintf("job-%d\n", i)
			if results[i].Stdout != want {
				t.Errorf("Shell(%d) Stdout = %q, want %q", i, results[i].Stdout, want)
			}
			if results[i].ExitCode != i {
				t.Errorf("Shell(%d) ExitCode = %d, want %d", i, results[i].ExitCode, i)
			}
		}
	})

	t.Run("missing_file_maps_to_not_found", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		rc, err := guestEnv.ReadFile(ctx, "nope-"+e2eRandomHex(t, 16)+".txt")
		if err == nil {
			_ = rc.Close()
		}
		if !errors.Is(err, env.ErrNotFound) || status.Code(err) != codes.NotFound {
			t.Errorf("ReadFile missing: err = %v (code %v), want ErrNotFound / NotFound", err, status.Code(err))
		}
	})

	t.Run("missing_process_maps_to_not_found", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		_, err := guestEnv.Process("bogus-process-id").Info(ctx)
		if !errors.Is(err, env.ErrNotFound) || status.Code(err) != codes.NotFound {
			t.Errorf("Process.Info missing: err = %v (code %v), want ErrNotFound / NotFound", err, status.Code(err))
		}
	})

	t.Run("sandbox_escape_maps_to_permission_denied", func(t *testing.T) {
		guestEnv, ctx := newGuestEnv(t)
		rc, err := guestEnv.ReadFile(ctx, "../escape-attempt.txt")
		if err == nil {
			_ = rc.Close()
		}
		if !errors.Is(err, env.ErrPermissionDenied) || status.Code(err) != codes.PermissionDenied {
			t.Fatalf("ReadFile escape: err = %v (code %v), want ErrPermissionDenied / PermissionDenied", err, status.Code(err))
		}
		if !strings.Contains(err.Error(), "outside sandbox root") {
			t.Errorf("ReadFile escape error = %q, want substring %q", err.Error(), "outside sandbox root")
		}
	})

	t.Run("kill_ends_follow_stream", func(t *testing.T) {
		guestEnv, baseCtx := newGuestEnv(t)
		ctx, cancel := context.WithTimeout(baseCtx, 15*time.Second)
		defer cancel()
		proc, err := guestEnv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sh", "-c", "echo started; sleep 30"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		markExited := e2eCleanupKill(t, proc)
		stream, err := proc.Output(ctx, &ateenvv1alpha.StreamProcessOutputRequest{Follow: true})
		if err != nil {
			t.Fatalf("Output: %v", err)
		}

		type result struct {
			stdout bytes.Buffer
			msgs   []*ateenvv1alpha.ProcessOutput
			err    error
		}
		started := make(chan struct{})
		done := make(chan result, 1)
		go func() {
			var res result
			var once sync.Once
			for {
				msg, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					res.err = err
					break
				}
				res.msgs = append(res.msgs, msg)
				if out := msg.GetStdout(); len(out) > 0 {
					res.stdout.Write(out)
					if strings.Contains(res.stdout.String(), "started") {
						once.Do(func() { close(started) })
					}
				}
			}
			done <- res
		}()

		select {
		case <-started:
		case res := <-done:
			t.Fatalf("stream ended before emitting \"started\" (err=%v, stdout=%q)", res.err, res.stdout.String())
		case <-ctx.Done():
			t.Fatalf("timed out waiting for \"started\": %v", ctx.Err())
		}

		if _, err := proc.Kill(ctx); err != nil {
			t.Fatalf("Kill: %v", err)
		}
		markExited()

		select {
		case res := <-done:
			if res.err != nil {
				t.Fatalf("stream Recv: %v", res.err)
			}
			if !strings.Contains(res.stdout.String(), "started") {
				t.Errorf("stdout = %q, want substring %q", res.stdout.String(), "started")
			}
			if len(res.msgs) == 0 || res.msgs[len(res.msgs)-1].GetExit() == nil {
				t.Fatalf("last message = %v, want non-nil exit", res.msgs)
			}
			if got := res.msgs[len(res.msgs)-1].GetExit().GetExitCode(); got != 137 {
				t.Errorf("exit_code = %d, want 137", got)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for follow stream to end after Kill")
		}
	})
}

const e2ePortServerPy = `
import socket, threading, base64, hashlib

def handle(conn):
    try:
        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            chunk = conn.recv(1024)
            if not chunk:
                return
            buf.extend(chunk)
        headers_raw, _, leftover = bytes(buf).partition(b"\r\n\r\n")
        lines = headers_raw.decode("latin1").split("\r\n")
        req_line = lines[0]
        headers = {}
        for line in lines[1:]:
            if not line:
                break
            k, _, v = line.partition(":")
            headers[k.strip().lower()] = v.strip()

        if "authorization" in headers or "x-env-authorization" in headers:
            conn.sendall(b"HTTP/1.1 500 Credential Leaked\r\nConnection: close\r\n\r\n")
            return

        if headers.get("upgrade", "").lower() == "websocket":
            key = headers.get("sec-websocket-key", "")
            magic = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
            accept = base64.b64encode(hashlib.sha1((key + magic).encode()).digest()).decode()
            resp = (
                f"HTTP/1.1 101 Switching Protocols\r\n"
                f"Upgrade: websocket\r\n"
                f"Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n"
                f"\r\n"
            ).encode("latin1")
            conn.sendall(resp)
            if leftover:
                conn.sendall(leftover)
            while True:
                data = conn.recv(1024)
                if not data:
                    break
                conn.sendall(data)
            return

        if req_line.startswith("GET /hello"):
            conn.sendall(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/plain\r\n"
                b"Content-Length: 13\r\n"
                b"Connection: close\r\n"
                b"\r\n"
                b"port-proxy-ok"
            )
            return

        conn.sendall(b"HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n")
    finally:
        try:
            conn.close()
        except Exception:
            pass

s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("0.0.0.0", 8888))
s.listen(128)
while True:
    conn, _ = s.accept()
    threading.Thread(target=handle, args=(conn,), daemon=True).start()
`

func TestE2EFullStack(t *testing.T) {
	target := strings.TrimSpace(os.Getenv("ATE_ENV_API_TARGET"))
	if target == "" {
		t.Skip("set ATE_ENV_API_TARGET=host:port of a reachable ate-env-api")
	}

	httpTarget := e2eNormalizeHTTPTarget(t, target)
	readyTimeout := e2eParseReadyTimeout(t)
	templateName := os.Getenv("ATE_ENV_TEMPLATE")
	rootfsImage := os.Getenv("ATE_ENV_ROOTFS_IMAGE")
	authToken := os.Getenv("SUBSTRATE_ENV_AUTH_TOKEN")
	expectedMarker := os.Getenv("ATE_ENV_EXPECTED_MARKER")

	// When NAMESPACE is unset or the default atespace, leave request atespaces
	// empty so ate-env-api's default resolution to env.DefaultAtespace is
	// exercised, matching test_full_stack.py; otherwise route into NAMESPACE.
	ns := strings.TrimSpace(os.Getenv("NAMESPACE"))
	reqAtespace := ""
	wantAtespace := env.DefaultAtespace
	if ns != "" && ns != env.DefaultAtespace {
		reqAtespace = ns
		wantAtespace = ns
	}

	newAPIClient := func(t *testing.T) *env.Client {
		t.Helper()
		c, err := e2eAPIClient(t, target)
		if err != nil {
			t.Fatalf("NewClient(%q): %v", target, err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}

	t.Run("get_missing_environment", func(t *testing.T) {
		client := newAPIClient(t)
		missingID := "goe2e-missing-" + e2eRandomHex(t, 4)
		_, err := client.Get(t.Context(), reqAtespace, missingID)
		if !errors.Is(err, env.ErrNotFound) || status.Code(err) != codes.NotFound {
			t.Errorf("Get(%q): err = %v (code %v), want ErrNotFound / NotFound", missingID, err, status.Code(err))
		}
	})

	t.Run("full_lifecycle", func(t *testing.T) {
		client := newAPIClient(t)
		ctx := t.Context()
		envID := "goe2e-" + e2eRandomHex(t, 4)
		sb, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id:       envID,
			Atespace: reqAtespace,
			Template: e2eOptionalTemplate(templateName),
		})
		if err != nil {
			t.Fatalf("Create(%q): %v", envID, err)
		}
		deleted := false
		t.Cleanup(func() {
			if deleted {
				return
			}
			delCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if err := e2eDeleteEnv(delCtx, sb); err != nil && !errors.Is(err, env.ErrNotFound) {
				t.Errorf("cleanup delete of %s failed: %v", envID, err)
			}
		})

		if sb.ID() != envID {
			t.Errorf("ID() = %q, want %q", sb.ID(), envID)
		}
		if sb.Atespace() != wantAtespace {
			t.Errorf("Atespace() = %q, want %q", sb.Atespace(), wantAtespace)
		}

		info, err := sb.Info(ctx)
		if err != nil {
			t.Fatalf("Info: %v", err)
		}
		if info.GetId() != envID {
			t.Errorf("Info.Id = %q, want %q", info.GetId(), envID)
		}

		e2eWaitUntilServing(t, ctx, sb, readyTimeout)

		if expectedMarker != "" {
			res, err := sb.Shell(ctx, "echo $E2E_TEMPLATE_MARKER")
			if err != nil {
				t.Fatalf("Shell marker: %v", err)
			}
			if res.Stdout != expectedMarker+"\n" {
				t.Errorf("E2E_TEMPLATE_MARKER = %q, want %q", res.Stdout, expectedMarker+"\n")
			}
		}

		// Shell: output, stderr, exit codes.
		res, err := sb.Shell(ctx, "echo out; echo err >&2; exit 7")
		if err != nil {
			t.Fatalf("Shell: %v", err)
		}
		if res.Stdout != "out\n" || res.Stderr != "err\n" || res.ExitCode != 7 {
			t.Errorf("Shell = %+v, want stdout=%q stderr=%q exit=7", res, "out\n", "err\n")
		}

		// Files: binary roundtrip and NotFound mapping through the proxy.
		content := e2eRandomBytes(t, 128*1024+3)
		path := "/tmp/goe2e-" + e2eRandomHex(t, 4) + ".bin"
		if err := sb.WriteFile(ctx, path, bytes.NewReader(content), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if got := e2eReadFileBytes(t, ctx, sb, path); !bytes.Equal(got, content) {
			t.Errorf("ReadFile len = %d, want %d matching bytes", len(got), len(content))
		}
		rc, err := sb.ReadFile(ctx, "/tmp/goe2e-does-not-exist")
		if err == nil {
			_ = rc.Close()
		}
		if !errors.Is(err, env.ErrNotFound) {
			t.Errorf("ReadFile missing: err = %v, want ErrNotFound", err)
		}

		// Processes: follow-stream with exit, stdin, signals.
		proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sh", "-c", "echo one; echo two >&2"},
		})
		if err != nil {
			t.Fatalf("StartProcess: %v", err)
		}
		stdout, stderr, exit, _ := e2eCollectOutput(t, ctx, proc, &ateenvv1alpha.StreamProcessOutputRequest{Follow: true})
		if string(stdout) != "one\n" || string(stderr) != "two\n" {
			t.Errorf("output = (%q, %q), want (\"one\\n\", \"two\\n\")", stdout, stderr)
		}
		if exit == nil || exit.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED || exit.GetExitCode() != 0 {
			t.Errorf("exit = %v, want EXITED with 0", exit)
		}

		cat, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"cat"},
			Stdin:   true,
		})
		if err != nil {
			t.Fatalf("StartProcess(cat): %v", err)
		}
		w, err := cat.Stdin(ctx)
		if err != nil {
			t.Fatalf("cat.Stdin: %v", err)
		}
		if _, err := w.Write([]byte("through the proxy\n")); err != nil {
			t.Fatalf("cat.Write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("cat.Close: %v", err)
		}
		catInfo, err := cat.Wait(ctx)
		if err != nil {
			t.Fatalf("cat.Wait: %v", err)
		}
		if catInfo.GetExitCode() != 0 {
			t.Errorf("cat exit_code = %d, want 0", catInfo.GetExitCode())
		}
		catOut, _, _, _ := e2eCollectOutput(t, ctx, cat, nil)
		if string(catOut) != "through the proxy\n" {
			t.Errorf("cat stdout = %q, want %q", catOut, "through the proxy\n")
		}

		sleeper, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sleep", "300"},
		})
		if err != nil {
			t.Fatalf("StartProcess(sleep): %v", err)
		}
		if err := sleeper.Signal(ctx, ateenvv1alpha.Signal_SIGNAL_TERM); err != nil {
			t.Fatalf("sleeper.Signal(TERM): %v", err)
		}
		sleepInfo, err := sleeper.Wait(ctx)
		if err != nil {
			t.Fatalf("sleeper.Wait: %v", err)
		}
		if sleepInfo.GetExitCode() != 143 {
			t.Errorf("sleeper exit_code = %d, want 143", sleepInfo.GetExitCode())
		}

		// Lifecycle: suspend checkpoints the environment.
		if err := sb.Suspend(ctx); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		e2eWaitForStatus(t, ctx, sb, ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, 120*time.Second)

		if err := e2eDeleteEnv(ctx, sb); err != nil {
			t.Fatalf("Delete(%s): %v", envID, err)
		}
		deleted = true
		e2eWaitUntilDeleted(t, ctx, sb, 60*time.Second)
	})

	// ListEnvironments against the real control plane: Substrate's page token
	// goes to the caller and back, create_time comes from the actor, and an
	// atespace that the server does not list is refused. test_full_stack.py also
	// checks a status filter on a suspended environment.
	t.Run("list_environments", func(t *testing.T) {
		client := newAPIClient(t)
		ctx := t.Context()
		run := e2eRandomHex(t, 4)
		want := map[string]bool{}
		for i := range 2 {
			envID := fmt.Sprintf("goe2e-list-%s-%d", run, i)
			sb, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id:       envID,
				Atespace: reqAtespace,
				Template: e2eOptionalTemplate(templateName),
			})
			if err != nil {
				t.Fatalf("Create(%q): %v", envID, err)
			}
			t.Cleanup(func() {
				delCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()
				if err := e2eDeleteEnv(delCtx, sb); err != nil && !errors.Is(err, env.ErrNotFound) {
					t.Errorf("cleanup delete of %s failed: %v", envID, err)
				}
			})
			want[envID] = false
		}

		// One environment for each read, so the walk needs a token.
		token := ""
		seenTokens := map[string]bool{}
		for {
			resp, err := client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{Atespace: reqAtespace, PageSize: 1, PageToken: token})
			if err != nil {
				t.Fatalf("List(page_token=%q): %v", token, err)
			}
			for _, listed := range resp.GetEnvironments() {
				seen, ours := want[listed.GetId()]
				if !ours {
					continue
				}
				if seen {
					t.Errorf("List returned %s twice", listed.GetId())
				}
				want[listed.GetId()] = true
				if listed.GetAtespace() != wantAtespace {
					t.Errorf("listed %s atespace = %q, want %q", listed.GetId(), listed.GetAtespace(), wantAtespace)
				}
				got, err := client.Get(ctx, reqAtespace, listed.GetId())
				if err != nil {
					t.Fatalf("Get(%s): %v", listed.GetId(), err)
				}
				if listed.GetCreateTime() == nil || !listed.GetCreateTime().AsTime().Equal(got.GetCreateTime().AsTime()) {
					t.Errorf("listed %s create_time = %v, Get reports %v", listed.GetId(), listed.GetCreateTime(), got.GetCreateTime())
				}
			}
			token = resp.GetNextPageToken()
			if token == "" {
				break
			}
			if seenTokens[token] {
				t.Fatalf("next_page_token %q came twice", token)
			}
			seenTokens[token] = true
		}
		for id, seen := range want {
			if !seen {
				t.Errorf("List did not return %s", id)
			}
		}

		// The e2e target deploys ate-env-api without
		// -list-environments-atespaces, thus the server lists the default
		// atespace alone (AE-11) and refuses another one before the read.
		// The empty page of a named atespace that does not exist (AE-6) is
		// in TestListEnvironmentsAtespaceScope.
		missing := "goe2e-no-atespace-" + run
		_, err := client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{Atespace: missing})
		if !errors.Is(err, env.ErrPermissionDenied) || status.Code(err) != codes.PermissionDenied {
			t.Errorf("List(atespace %q): err = %v (code %v), want ErrPermissionDenied / PermissionDenied", missing, err, status.Code(err))
		}
	})

	t.Run("create_from_image_rejects_unpinned_image", func(t *testing.T) {
		client := newAPIClient(t)
		id := "goe2e-img-" + e2eRandomHex(t, 4)
		sb, err := client.Create(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id:          id,
			Atespace:    reqAtespace,
			RootfsImage: "python:3.12-slim",
		})
		if err == nil {
			_ = e2eDeleteEnv(t.Context(), sb)
		}
		if !errors.Is(err, env.ErrInvalidArgument) || status.Code(err) != codes.InvalidArgument {
			t.Errorf("Create unpinned image: err = %v (code %v), want ErrInvalidArgument / InvalidArgument", err, status.Code(err))
		}
	})

	t.Run("create_from_image_needs_a_base_template", func(t *testing.T) {
		client := newAPIClient(t)
		missing := "goe2e-nobase-" + e2eRandomHex(t, 4)
		id := "goe2e-img-" + e2eRandomHex(t, 4)
		sb, err := client.Create(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id:          id,
			Atespace:    reqAtespace,
			Template:    &ateenvv1alpha.Template{Name: missing},
			RootfsImage: "docker.io/library/busybox@sha256:" + strings.Repeat("0", 64),
		})
		if err == nil {
			_ = e2eDeleteEnv(t.Context(), sb)
		}
		if !errors.Is(err, env.ErrFailedPrecondition) || status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("Create missing base: err = %v (code %v), want ErrFailedPrecondition / FailedPrecondition", err, status.Code(err))
		}
		if !strings.Contains(err.Error(), missing) {
			t.Errorf("error = %q, want substring %q", err.Error(), missing)
		}
	})

	t.Run("create_from_image", func(t *testing.T) {
		if rootfsImage == "" {
			t.Skip("set ATE_ENV_ROOTFS_IMAGE=repo@sha256:... (an image with sh and python3) for the create-from-image test")
		}
		_, digestHex, ok := strings.Cut(rootfsImage, "@sha256:")
		if !ok || len(digestHex) < 12 {
			t.Fatalf("ATE_ENV_ROOTFS_IMAGE = %q, want digest-pinned repo@sha256:<hex>", rootfsImage)
		}
		base := templateName
		if base == "" {
			base = "default-template"
		}
		wantTemplate := base + "-" + digestHex[:12]

		client := newAPIClient(t)
		ctx := t.Context()
		var envs []*env.Env
		deleted := false
		t.Cleanup(func() {
			if deleted {
				return
			}
			var cleanupErrs []string
			for _, e := range envs {
				delCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				err := e2eDeleteEnv(delCtx, e)
				cancel()
				if err != nil && !errors.Is(err, env.ErrNotFound) {
					cleanupErrs = append(cleanupErrs, fmt.Sprintf("%s: %v", e.ID(), err))
				}
			}
			if len(cleanupErrs) > 0 {
				t.Errorf("cleanup delete failed: %s", strings.Join(cleanupErrs, ", "))
			}
		})

		sb, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id:          "goe2e-img-" + e2eRandomHex(t, 4),
			Atespace:    reqAtespace,
			Template:    e2eOptionalTemplate(templateName),
			RootfsImage: rootfsImage,
		})
		if err != nil {
			t.Fatalf("Create from image: %v", err)
		}
		envs = append(envs, sb)

		// The derived template is reported at once, before the actor serves.
		info, err := sb.Info(ctx)
		if err != nil {
			t.Fatalf("Info: %v", err)
		}
		if info.GetTemplate() == nil {
			t.Fatal("Info.Template is nil")
		}
		if info.GetTemplate().GetName() != wantTemplate {
			t.Errorf("Template.Name = %q, want %q", info.GetTemplate().GetName(), wantTemplate)
		}
		if info.GetTemplate().GetAtespace() != sb.Atespace() {
			t.Errorf("Template.Atespace = %q, want %q", info.GetTemplate().GetAtespace(), sb.Atespace())
		}

		e2eWaitUntilServing(t, ctx, sb, readyTimeout)

		if expectedMarker != "" {
			res, err := sb.Shell(ctx, "echo $E2E_TEMPLATE_MARKER")
			if err != nil {
				t.Fatalf("Shell marker: %v", err)
			}
			if res.Stdout != expectedMarker+"\n" {
				t.Errorf("E2E_TEMPLATE_MARKER = %q, want %q", res.Stdout, expectedMarker+"\n")
			}
		}

		// The process runs in the rootfs image's rootfs, with the guest coming
		// from the image volume rather than from the image itself.
		res, err := sb.Shell(ctx,
			"test -x /ate/ko-app/ate-env-guest && echo guest:volume; "+
				"test -e /ko-app/ate-env-guest && echo guest:baked; "+
				"test -r /etc/os-release && echo rootfs:ok")
		if err != nil {
			t.Fatalf("Shell guest check: %v", err)
		}
		if res.ExitCode != 0 {
			t.Fatalf("Shell guest check exit_code = %d, stdout = %q, stderr = %q", res.ExitCode, res.Stdout, res.Stderr)
		}
		lines := strings.Split(strings.TrimSuffix(res.Stdout, "\n"), "\n")
		if !slices.Contains(lines, "guest:volume") {
			t.Errorf("lines = %v, want \"guest:volume\"", lines)
		}
		if slices.Contains(lines, "guest:baked") {
			t.Errorf("lines = %v: the rootfs image must not carry the guest", lines)
		}
		if !slices.Contains(lines, "rootfs:ok") {
			t.Errorf("lines = %v, want \"rootfs:ok\"", lines)
		}

		// The workspace is writable and the guest file path works unchanged.
		content := e2eRandomBytes(t, 64*1024+1)
		path := "/tmp/goe2e-img-" + e2eRandomHex(t, 4) + ".bin"
		if err := sb.WriteFile(ctx, path, bytes.NewReader(content), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if got := e2eReadFileBytes(t, ctx, sb, path); !bytes.Equal(got, content) {
			t.Errorf("ReadFile len = %d, want %d matching bytes", len(got), len(content))
		}

		// Port proxy: verify port 80 is rejected.
		portBase := fmt.Sprintf("/v1alpha/atespaces/%s/envs/%s/ports", sb.Atespace(), sb.ID())
		code, _, err := e2eHTTPGet(ctx, httpTarget, portBase+"/80/", authToken, "", 15*time.Second)
		if err != nil {
			t.Fatalf("port 80 GET: %v", err)
		}
		if code != http.StatusBadRequest {
			t.Errorf("port 80 status = %d, want 400", code)
		}

		// Start in-sandbox TCP server on port 8888.
		serverProc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
			Command: []string{"python3", "-u", "-c", e2ePortServerPy},
		})
		if err != nil {
			t.Fatalf("StartProcess(server): %v", err)
		}

		// Poll until the port proxy forwards to the server.
		pollDeadline := time.Now().Add(20 * time.Second)
		var body []byte
		code = 0
		for time.Now().Before(pollDeadline) {
			var getErr error
			code, body, getErr = e2eHTTPGet(ctx, httpTarget, portBase+"/8888/hello", authToken, "", 5*time.Second)
			if getErr == nil && code == http.StatusOK {
				break
			}
			if err := e2eSleep(ctx, 500*time.Millisecond); err != nil {
				t.Fatalf("waiting for port 8888: %v", err)
			}
		}
		if code != http.StatusOK || string(body) != "port-proxy-ok" {
			t.Fatalf("port 8888 /hello: status=%d body=%q, want 200 \"port-proxy-ok\"", code, body)
		}

		// WebSocket capability authentication and echo over hijacked stream.
		if authToken != "" {
			capToken := e2eMintCapability(authToken, sb.Atespace(), sb.ID(), 8888, time.Now().Add(time.Hour))
			capHeader := e2eCapabilityAuthHeader(capToken)

			plainCode, _, err := e2eHTTPGet(ctx, httpTarget, portBase+"/8888/hello", "", capHeader, 15*time.Second)
			if err != nil {
				t.Fatalf("plain GET with capability: %v", err)
			}
			if plainCode != http.StatusUnauthorized {
				t.Errorf("plain GET with capability: status = %d, want 401", plainCode)
			}

			wsCode, wsReader, wsConn, err := e2eWSConnect(ctx, httpTarget, portBase+"/8888/", capHeader)
			if err != nil {
				t.Fatalf("wsConnect valid capability: %v", err)
			}
			func() {
				defer wsConn.Close()
				if wsCode != http.StatusSwitchingProtocols {
					t.Fatalf("wsConnect valid capability: status = %d, want 101", wsCode)
				}
				const payload = "ping-ws\n"
				if err := wsConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
					t.Fatalf("SetDeadline: %v", err)
				}
				if _, err := io.WriteString(wsConn, payload); err != nil {
					t.Fatalf("ws write: %v", err)
				}
				echo := make([]byte, len(payload))
				if _, err := io.ReadFull(wsReader, echo); err != nil {
					t.Fatalf("ws read: %v", err)
				}
				if string(echo) != payload {
					t.Errorf("ws echo = %q, want %q", echo, payload)
				}
			}()

			flip := byte('0')
			if capToken[len(capToken)-1] == '0' {
				flip = '1'
			}
			badCap := capToken[:len(capToken)-1] + string(flip)
			badCode, _, badConn, err := e2eWSConnect(ctx, httpTarget, portBase+"/8888/", e2eCapabilityAuthHeader(badCap))
			if err != nil {
				t.Fatalf("wsConnect bad capability: %v", err)
			}
			_ = badConn.Close()
			if badCode != http.StatusUnauthorized {
				t.Errorf("wsConnect bad capability: status = %d, want 401", badCode)
			}
		}

		// Suspend and transparent wake-on-request through the port proxy.
		if err := sb.Suspend(ctx); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		e2eWaitForStatus(t, ctx, sb, ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, 120*time.Second)

		wakeCode, wakeBody, err := e2eHTTPGet(ctx, httpTarget, portBase+"/8888/hello", authToken, "", readyTimeout)
		if err != nil {
			t.Fatalf("wake GET: %v", err)
		}
		if wakeCode != http.StatusOK || string(wakeBody) != "port-proxy-ok" {
			t.Fatalf("wake GET: status=%d body=%q, want 200 \"port-proxy-ok\"", wakeCode, wakeBody)
		}
		infoAfterWake, err := sb.Info(ctx)
		if err != nil {
			t.Fatalf("Info after wake: %v", err)
		}
		if infoAfterWake.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
			t.Errorf("status after wake = %v, want RUNNING", infoAfterWake.GetStatus())
		}

		if err := serverProc.Signal(ctx, ateenvv1alpha.Signal_SIGNAL_TERM); err != nil {
			t.Fatalf("serverProc.Signal(TERM): %v", err)
		}
		if _, err := serverProc.Wait(ctx); err != nil {
			t.Fatalf("serverProc.Wait: %v", err)
		}

		// A second environment on the same image reuses the derived template
		// instead of minting another one.
		sb2, err := client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id:          "goe2e-img-" + e2eRandomHex(t, 4),
			Atespace:    reqAtespace,
			Template:    e2eOptionalTemplate(templateName),
			RootfsImage: rootfsImage,
		})
		if err != nil {
			t.Fatalf("Create second env: %v", err)
		}
		envs = append(envs, sb2)
		info2, err := sb2.Info(ctx)
		if err != nil {
			t.Fatalf("sb2.Info: %v", err)
		}
		if info2.GetTemplate().GetName() != wantTemplate {
			t.Errorf("sb2 Template.Name = %q, want %q", info2.GetTemplate().GetName(), wantTemplate)
		}
		e2eWaitUntilServing(t, ctx, sb2, readyTimeout)
		res2, err := sb2.Shell(ctx, "echo second")
		if err != nil {
			t.Fatalf("sb2.Shell: %v", err)
		}
		if res2.Stdout != "second\n" {
			t.Errorf("sb2.Shell Stdout = %q, want %q", res2.Stdout, "second\n")
		}

		var cleanupErrs []string
		for _, e := range envs {
			if err := e2eDeleteEnv(ctx, e); err != nil {
				cleanupErrs = append(cleanupErrs, fmt.Sprintf("%s: %v", e.ID(), err))
			}
		}
		deleted = true
		if len(cleanupErrs) > 0 {
			t.Fatalf("cleanup delete failed: %s", strings.Join(cleanupErrs, ", "))
		}
		for _, e := range envs {
			e2eWaitUntilDeleted(t, ctx, e, 60*time.Second)
		}
	})
}

type e2eChunkReader struct {
	chunks [][]byte
}

func (r *e2eChunkReader) Read(p []byte) (int, error) {
	for len(r.chunks) > 0 && len(r.chunks[0]) == 0 {
		r.chunks = r.chunks[1:]
	}
	if len(r.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.chunks[0])
	r.chunks[0] = r.chunks[0][n:]
	if len(r.chunks[0]) == 0 {
		r.chunks = r.chunks[1:]
	}
	return n, nil
}

func e2eRandomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand.Read: %v", err)
	}
	return b
}

func e2eRandomHex(t *testing.T, nBytes int) string {
	t.Helper()
	return hex.EncodeToString(e2eRandomBytes(t, nBytes))
}

func e2eReadFileBytes(t *testing.T, ctx context.Context, sb *env.Env, path string) []byte {
	t.Helper()
	rc, err := sb.ReadFile(ctx, path)
	if err != nil {
		t.Fatalf("ReadFile(%q): %v", path, err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("reading %q: %v", path, err)
	}
	return got
}

func e2eCollectOutput(t *testing.T, ctx context.Context, proc *env.Process, req *ateenvv1alpha.StreamProcessOutputRequest) (stdout, stderr []byte, exit *ateenvv1alpha.Process, msgs []*ateenvv1alpha.ProcessOutput) {
	t.Helper()
	stream, err := proc.Output(ctx, req)
	if err != nil {
		t.Fatalf("Output: %v", err)
	}
	var outBuf, errBuf bytes.Buffer
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Output.Recv: %v", err)
		}
		msgs = append(msgs, msg)
		switch o := msg.GetOutput().(type) {
		case *ateenvv1alpha.ProcessOutput_Stdout:
			outBuf.Write(o.Stdout)
		case *ateenvv1alpha.ProcessOutput_Stderr:
			errBuf.Write(o.Stderr)
		case *ateenvv1alpha.ProcessOutput_Exit:
			exit = o.Exit
		}
	}
	return outBuf.Bytes(), errBuf.Bytes(), exit, msgs
}

func e2eWaitForStdout(t *testing.T, ctx context.Context, proc *env.Process, sub string, timeout time.Duration) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stream, err := proc.Output(waitCtx, &ateenvv1alpha.StreamProcessOutputRequest{Follow: true})
	if err != nil {
		t.Fatalf("Output: %v", err)
	}
	var buf bytes.Buffer
	for {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("waiting for %q on stdout: %v (got %q)", sub, err, buf.String())
		}
		if out := msg.GetStdout(); len(out) > 0 {
			buf.Write(out)
			if strings.Contains(buf.String(), sub) {
				return
			}
		}
	}
}

func e2eCleanupKill(t *testing.T, proc *env.Process) func() {
	t.Helper()
	var exited bool
	t.Cleanup(func() {
		if exited {
			return
		}
		kctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = proc.Kill(kctx)
	})
	return func() { exited = true }
}

func e2eDeleteEnv(ctx context.Context, sb *env.Env) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := sb.Delete(ctx)
		if err == nil {
			return nil
		}
		switch status.Code(err) {
		case codes.Aborted, codes.Unavailable, codes.ResourceExhausted:
			if time.Now().Before(deadline) {
				if serr := e2eSleep(ctx, min(time.Second, time.Until(deadline))); serr == nil {
					continue
				}
			}
		}
		return err
	}
}

func e2eOptionalTemplate(name string) *ateenvv1alpha.Template {
	if name == "" {
		return nil
	}
	return &ateenvv1alpha.Template{Name: name}
}

func e2eParseReadyTimeout(t *testing.T) time.Duration {
	t.Helper()
	const (
		defaultTimeout = 180 * time.Second
		maxTimeoutSec  = 24 * 60 * 60
	)
	raw := strings.TrimSpace(os.Getenv("ATE_ENV_READY_TIMEOUT"))
	if raw == "" {
		return defaultTimeout
	}
	if secs, err := strconv.ParseFloat(raw, 64); err == nil {
		if math.IsNaN(secs) || math.IsInf(secs, 0) || secs <= 0 || secs > maxTimeoutSec {
			t.Fatalf("ATE_ENV_READY_TIMEOUT must be in (0, %d] seconds, got %q", maxTimeoutSec, raw)
		}
		return time.Duration(secs * float64(time.Second))
	}
	if d, err := time.ParseDuration(raw); err == nil {
		if d <= 0 || d > maxTimeoutSec*time.Second {
			t.Fatalf("ATE_ENV_READY_TIMEOUT must be in (0, 24h], got %q", raw)
		}
		return d
	}
	t.Fatalf("invalid ATE_ENV_READY_TIMEOUT %q: want positive seconds or Go duration", raw)
	return 0
}

// e2eHTTPTarget is where the HTTP requests of the e2e tests go: host:port,
// with tls set for an https:// ATE_ENV_API_TARGET.
type e2eHTTPTarget struct {
	hostPort string
	tls      *tls.Config
}

func e2eNormalizeHTTPTarget(t *testing.T, raw string) e2eHTTPTarget {
	t.Helper()
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		u, err := url.Parse(trimmed)
		if err != nil || u.Host == "" {
			t.Fatalf("invalid ATE_ENV_API_TARGET %q: %v", raw, err)
		}
		return e2eHTTPTarget{hostPort: u.Host, tls: e2eAPITLS(t, u)}
	}
	e2eAPITLS(t, &url.URL{Scheme: "http", Host: trimmed})
	return e2eHTTPTarget{hostPort: trimmed}
}

// e2eAPITLS returns the TLS config of an https:// endpoint: the roots of
// SUBSTRATE_ENV_TLS_CA_FILE (the system roots when unset) and the name of
// SUBSTRATE_ENV_TLS_SERVER_NAME (the URL's host when unset). It returns nil
// for http://, and fails the test when a variable is set then, as the CLI
// and the Python client refuse it.
func e2eAPITLS(t *testing.T, u *url.URL) *tls.Config {
	t.Helper()
	if u.Scheme != "https" {
		for _, v := range []string{"SUBSTRATE_ENV_TLS_CA_FILE", "SUBSTRATE_ENV_TLS_SERVER_NAME"} {
			if strings.TrimSpace(os.Getenv(v)) != "" {
				t.Fatalf("%s is set with the plaintext ATE_ENV_API_TARGET %s: want https://", v, u)
			}
		}
		return nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: strings.TrimSpace(os.Getenv("SUBSTRATE_ENV_TLS_SERVER_NAME"))}
	if cfg.ServerName == "" {
		cfg.ServerName = u.Hostname()
	}
	if caFile := strings.TrimSpace(os.Getenv("SUBSTRATE_ENV_TLS_CA_FILE")); caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			t.Fatalf("SUBSTRATE_ENV_TLS_CA_FILE: %v", err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			t.Fatalf("SUBSTRATE_ENV_TLS_CA_FILE %s holds no PEM certificate", caFile)
		}
	}
	return cfg
}

// e2eAPIClient returns a client of ATE_ENV_API_TARGET with the options of
// e2eClientOptions.
func e2eAPIClient(t *testing.T, target string) (*env.Client, error) {
	t.Helper()
	return env.NewClient(e2eClientOptions(t, target))
}

// e2eClientOptions returns the options of a client of ATE_ENV_API_TARGET:
// SUBSTRATE_ENV_AUTH_TOKEN and the TLS config of e2eAPITLS.
func e2eClientOptions(t *testing.T, target string) env.ClientOptions {
	t.Helper()
	return env.ClientOptions{
		Endpoint:  target,
		AuthToken: os.Getenv("SUBSTRATE_ENV_AUTH_TOKEN"),
		TLSConfig: e2eNormalizeHTTPTarget(t, target).tls,
	}
}

func e2eSleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func e2eWaitUntilServing(t *testing.T, ctx context.Context, sb *env.Env, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		callCtx, cancel := context.WithDeadline(ctx, deadline)
		res, err := sb.Shell(callCtx, "echo ready")
		cancel()
		if err == nil && res.ExitCode == 0 && res.Stdout == "ready\n" {
			return
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
		}
		if err := e2eSleep(ctx, min(2*time.Second, time.Until(deadline))); err != nil {
			t.Fatalf("environment %s not reachable before context ended (%v): last error: %v", sb.ID(), err, lastErr)
		}
	}
	t.Fatalf("environment %s never became reachable within %v: %v", sb.ID(), timeout, lastErr)
}

func e2eWaitForStatus(t *testing.T, ctx context.Context, sb *env.Env, want ateenvv1alpha.EnvironmentStatus, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last ateenvv1alpha.EnvironmentStatus
	for time.Now().Before(deadline) {
		info, err := sb.Info(ctx)
		if err != nil {
			t.Fatalf("Info(%s): %v", sb.ID(), err)
		}
		last = info.GetStatus()
		if last == want {
			return
		}
		if err := e2eSleep(ctx, min(2*time.Second, time.Until(deadline))); err != nil {
			t.Fatalf("waiting for %s status %v: %v (last %v)", sb.ID(), want, err, last)
		}
	}
	t.Fatalf("environment %s stuck in %v, wanted %v", sb.ID(), last, want)
}

func e2eWaitUntilDeleted(t *testing.T, ctx context.Context, sb *env.Env, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_, err := sb.Info(ctx)
		if errors.Is(err, env.ErrNotFound) {
			return
		}
		if err != nil {
			t.Fatalf("Info(%s) after delete: unexpected error %v", sb.ID(), err)
		}
		if err := e2eSleep(ctx, min(2*time.Second, time.Until(deadline))); err != nil {
			t.Fatalf("waiting for %s deletion: %v", sb.ID(), err)
		}
	}
	t.Fatalf("environment %s still exists after delete", sb.ID())
}

func e2eMintCapability(token, atespace, id string, port int, expiry time.Time) string {
	e := expiry.Unix()
	msg := fmt.Sprintf("ate-env port capability v1\n%s\n%s\n%d\n%d", atespace, id, port, e)
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write([]byte(msg))
	return fmt.Sprintf("v1.%d.%s", e, hex.EncodeToString(mac.Sum(nil)))
}

func e2eCapabilityAuthHeader(capability string) string {
	raw := "ate-env-capability:" + capability
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
}

func e2eHTTPGet(ctx context.Context, target e2eHTTPTarget, path, authToken, authHeader string, timeout time.Duration) (int, []byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	scheme := "http://"
	if target.tls != nil {
		scheme = "https://"
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, scheme+target.hostPort+path, nil)
	if err != nil {
		return 0, nil, err
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	} else if authToken != "" {
		req.Header.Set("Authorization", "Bearer "+authToken)
	}
	tr := &http.Transport{DisableKeepAlives: true, TLSClientConfig: target.tls}
	defer tr.CloseIdleConnections()
	hc := &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

func e2eWSDialAddr(target e2eHTTPTarget) string {
	dialAddr := target.hostPort
	if _, _, err := net.SplitHostPort(dialAddr); err != nil {
		defaultPort := "80"
		if target.tls != nil {
			defaultPort = "443"
		}
		dialAddr = net.JoinHostPort(strings.Trim(dialAddr, "[]"), defaultPort)
	}
	return dialAddr
}

func e2eWSConnect(ctx context.Context, target e2eHTTPTarget, path, authHeader string) (int, *bufio.Reader, net.Conn, error) {
	hostPort := target.hostPort
	dialAddr := e2eWSDialAddr(target)
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var conn net.Conn
	var err error
	if target.tls != nil {
		// The upgrade needs HTTP/1.1: without ALPN the server speaks it.
		d := tls.Dialer{Config: target.tls}
		conn, err = d.DialContext(dialCtx, "tcp", dialAddr)
	} else {
		var d net.Dialer
		conn, err = d.DialContext(dialCtx, "tcp", dialAddr)
	}
	if err != nil {
		return 0, nil, nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		_ = conn.Close()
		return 0, nil, nil, err
	}
	var rawKey [16]byte
	if _, err := rand.Read(rawKey[:]); err != nil {
		_ = conn.Close()
		return 0, nil, nil, err
	}
	key := base64.StdEncoding.EncodeToString(rawKey[:])
	var hdr strings.Builder
	fmt.Fprintf(&hdr, "GET %s HTTP/1.1\r\n", path)
	fmt.Fprintf(&hdr, "Host: %s\r\n", hostPort)
	hdr.WriteString("Upgrade: websocket\r\n")
	hdr.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&hdr, "Sec-WebSocket-Key: %s\r\n", key)
	hdr.WriteString("Sec-WebSocket-Version: 13\r\n")
	if authHeader != "" {
		fmt.Fprintf(&hdr, "Authorization: %s\r\n", authHeader)
	}
	hdr.WriteString("\r\n")
	if _, err := io.WriteString(conn, hdr.String()); err != nil {
		_ = conn.Close()
		return 0, nil, nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		return 0, nil, nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = resp.Body.Close()
	}
	return resp.StatusCode, br, conn, nil
}

// The egress e2e tests (EG-17, EG-18, EG-29, EG-47) check DNS only: the sandbox's
// DNS relay answers a name that no rule of the environment's egress policy
// allows with NXDOMAIN, and forwards an allowed one to the worker's
// resolvers. A connection check needs the egress gateway and a reachable
// external host; EG-19 and EG-48 cover it on GKE. EG-17, EG-18 and EG-29 look
// the names up with python3 on ATE_ENV_ROOTFS_IMAGE, so the lookup does not
// depend on the DNS tools of the task image. EG-47 uses CheckEgress, the
// guest's ResolveHosts. Both names are cluster names that CoreDNS answers
// itself, thus the tests need no DNS outside the cluster, and the other name
// resolves without a policy: its NXDOMAIN comes from the policy.
const (
	e2eEgressAllowedHost = "kubernetes.default.svc.cluster.local"
	e2eEgressOtherHost   = "kube-dns.kube-system.svc.cluster.local"
	// e2eLookupTimeout bounds one lookup: glibc retries each search domain.
	e2eLookupTimeout = 30 * time.Second
)

// e2eEgressEnv creates an environment from ATE_ENV_ROOTFS_IMAGE with policy,
// waits until it serves, and deletes it when the test ends. It skips without
// ATE_ENV_API_TARGET or ATE_ENV_ROOTFS_IMAGE, and fails when the server does
// not list egress_policy or one of features.
func e2eEgressEnv(t *testing.T, policy *ateenvv1alpha.EgressPolicy, features ...string) *env.Env {
	t.Helper()
	target := strings.TrimSpace(os.Getenv("ATE_ENV_API_TARGET"))
	if target == "" {
		t.Skip("set ATE_ENV_API_TARGET=host:port of a reachable ate-env-api")
	}
	rootfsImage := os.Getenv("ATE_ENV_ROOTFS_IMAGE")
	if rootfsImage == "" {
		t.Skip("set ATE_ENV_ROOTFS_IMAGE=repo@sha256:... (an image with python3) for the egress tests")
	}
	atespace := ""
	if ns := strings.TrimSpace(os.Getenv("NAMESPACE")); ns != env.DefaultAtespace {
		atespace = ns
	}
	c, err := e2eAPIClient(t, target)
	if err != nil {
		t.Fatalf("NewClient(%q): %v", target, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	info, err := c.ServerInfo(t.Context())
	if err != nil {
		t.Fatalf("ServerInfo: %v", err)
	}
	for _, feature := range append([]string{"egress_policy"}, features...) {
		if !slices.Contains(info.GetFeatures(), feature) {
			t.Fatalf("the server does not list the feature %s: %v", feature, info.GetFeatures())
		}
	}
	sb, err := c.Create(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id:           "goe2e-eg-" + e2eRandomHex(t, 4),
		Atespace:     atespace,
		Template:     e2eOptionalTemplate(os.Getenv("ATE_ENV_TEMPLATE")),
		RootfsImage:  rootfsImage,
		EgressPolicy: policy,
	})
	if err != nil {
		t.Fatalf("Create with an egress policy: %v", err)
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

// e2eLookup resolves host inside the environment and returns "resolved",
// "nxdomain" (EAI_NONAME, the relay's answer for a denied name), or "error"
// with the reason for any other lookup failure. It fails the test when the
// lookup script itself does not run.
func e2eLookup(t *testing.T, ctx context.Context, sb *env.Env, host string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, e2eLookupTimeout)
	defer cancel()
	// The script comes on stdin and the host in the environment, so neither
	// needs quoting.
	res, err := sb.Run(ctx, env.ShellRequest{
		Command: "python3 -",
		Env:     map[string]string{"E2E_LOOKUP_HOST": host},
		Stdin: []byte(`import os, socket
try:
    socket.getaddrinfo(os.environ["E2E_LOOKUP_HOST"], 443)
    print("resolved")
except socket.gaierror as e:
    print("nxdomain" if e.errno == socket.EAI_NONAME else "error %s" % e)
`),
	})
	if err != nil {
		t.Fatalf("lookup of %s: %v", host, err)
	}
	out := strings.TrimSpace(res.Stdout)
	if res.ExitCode != 0 || out == "" {
		t.Fatalf("lookup of %s: exit %d, stdout %q, stderr %q", host, res.ExitCode, res.Stdout, res.Stderr)
	}
	return out
}

func e2ePassthroughPolicy(hosts ...string) *ateenvv1alpha.EgressPolicy {
	return &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{{
		Protocol: &ateenvv1alpha.EgressRule_TlsPassthrough{TlsPassthrough: &ateenvv1alpha.TlsPassthroughRule{
			Hostnames: hosts,
			Ports:     &ateenvv1alpha.Ports{Numbers: []int32{443}},
		}},
	}}}
}

// TestEG17E2EEgressPolicyDNS checks EG-17: in an environment created with a
// policy that allows one host, that host resolves and a host no rule allows
// gets NXDOMAIN.
func TestEG17E2EEgressPolicyDNS(t *testing.T) {
	sb := e2eEgressEnv(t, e2ePassthroughPolicy(e2eEgressAllowedHost))
	if got := e2eLookup(t, t.Context(), sb, e2eEgressAllowedHost); got != "resolved" {
		t.Errorf("lookup of the allowed %s = %q, want resolved", e2eEgressAllowedHost, got)
	}
	if got := e2eLookup(t, t.Context(), sb, e2eEgressOtherHost); got != "nxdomain" {
		t.Errorf("lookup of %s, which no rule allows = %q, want nxdomain", e2eEgressOtherHost, got)
	}
}

// TestEG29E2EDefaultEgressPolicyDNS checks EG-29: on a server whose default
// egress policy allows one host, that host resolves in an environment created
// without egress_policy and a host no rule allows gets NXDOMAIN. In an
// environment created with a policy that has no rules, the default's host
// gets NXDOMAIN. ATE_ENV_DEFAULT_EGRESS_HOST names the host the server's
// default allows: the test cannot read the default from the server.
func TestEG29E2EDefaultEgressPolicyDNS(t *testing.T) {
	defaultHost := strings.TrimSpace(os.Getenv("ATE_ENV_DEFAULT_EGRESS_HOST"))
	if defaultHost == "" {
		t.Skip("set ATE_ENV_DEFAULT_EGRESS_HOST to the host that the default egress policy of ate-env-api allows")
	}
	// A cluster name that resolves without a policy and that the default
	// does not allow, so its NXDOMAIN comes from the default.
	otherHost := e2eEgressOtherHost
	if defaultHost == otherHost {
		otherHost = e2eEgressAllowedHost
	}

	// No policy on the create: the server writes its default. The helper
	// fails before the create when the server does not list the feature.
	sb := e2eEgressEnv(t, nil, "default_egress_policy")
	policy, err := sb.EgressPolicy(t.Context())
	if err != nil {
		t.Fatalf("EgressPolicy of an environment created without one: %v, want the server's default", err)
	}
	if !proto.Equal(policy, e2ePassthroughPolicy(defaultHost)) {
		t.Errorf("policy of an environment created without one = %v, want the default that allows %s", policy, defaultHost)
	}
	if got := e2eLookup(t, t.Context(), sb, defaultHost); got != "resolved" {
		t.Errorf("without a policy: lookup of %s, which the default allows = %q, want resolved", defaultHost, got)
	}
	if got := e2eLookup(t, t.Context(), sb, otherHost); got != "nxdomain" {
		t.Errorf("without a policy: lookup of %s, which the default does not allow = %q, want nxdomain", otherHost, got)
	}

	// A policy with no rules replaces the default: deny all.
	denied := e2eEgressEnv(t, &ateenvv1alpha.EgressPolicy{})
	if got := e2eLookup(t, t.Context(), denied, defaultHost); got != "nxdomain" {
		t.Errorf("with a policy that has no rules: lookup of %s, which the default allows = %q, want nxdomain", defaultHost, got)
	}
}

// TestEG18E2ESetEgressPolicyLive checks EG-18: after
// SetEnvironmentEgressPolicy allows a second host on a running environment,
// that host resolves within 15 seconds.
func TestEG18E2ESetEgressPolicyLive(t *testing.T) {
	sb := e2eEgressEnv(t, e2ePassthroughPolicy(e2eEgressAllowedHost))
	ctx := t.Context()
	// The allowed host resolving shows DNS works, thus the NXDOMAIN below
	// comes from the policy.
	if got := e2eLookup(t, ctx, sb, e2eEgressAllowedHost); got != "resolved" {
		t.Fatalf("lookup of the allowed %s = %q, want resolved", e2eEgressAllowedHost, got)
	}
	if got := e2eLookup(t, ctx, sb, e2eEgressOtherHost); got != "nxdomain" {
		t.Fatalf("lookup of %s before the change = %q, want nxdomain", e2eEgressOtherHost, got)
	}
	if _, err := sb.SetEgressPolicy(ctx, e2ePassthroughPolicy(e2eEgressAllowedHost, e2eEgressOtherHost)); err != nil {
		t.Fatalf("SetEgressPolicy: %v", err)
	}
	start := time.Now()
	for {
		got := e2eLookup(t, ctx, sb, e2eEgressOtherHost)
		took := time.Since(start)
		if got == "resolved" {
			if took > 15*time.Second {
				t.Fatalf("%s resolved %v after the change, want within 15 s", e2eEgressOtherHost, took)
			}
			t.Logf("%s resolved %v after the change", e2eEgressOtherHost, took.Round(100*time.Millisecond))
			return
		}
		if took > 15*time.Second {
			t.Fatalf("lookup of %s 15 s after the change = %q, want resolved", e2eEgressOtherHost, got)
		}
		if err := e2eSleep(ctx, time.Second); err != nil {
			t.Fatal(err)
		}
	}
}

// TestEG47E2EWaitThenCheckDNS checks EG-47: on a running environment whose
// policy allows one host, SetEnvironmentEgressPolicy with no rules and
// wait_for_enforcement returns, and a CheckEnvironmentEgress right after it
// reports nxdomain for that host.
func TestEG47E2EWaitThenCheckDNS(t *testing.T) {
	// A server without the wait refuses WaitForEnforcement with
	// InvalidArgument, thus read its feature first.
	sb := e2eEgressEnv(t, e2ePassthroughPolicy(e2eEgressAllowedHost), "egress_policy_wait")
	ctx := t.Context()
	// The host resolving first shows DNS works, thus the nxdomain below
	// comes from the change.
	checks, err := sb.CheckEgress(ctx, []string{e2eEgressAllowedHost})
	if err != nil {
		t.Fatalf("CheckEgress before the change: %v", err)
	}
	if len(checks) != 1 || len(checks[0].GetAddresses().GetIps()) == 0 {
		t.Fatalf("CheckEgress of the allowed %s before the change = %v, want addresses", e2eEgressAllowedHost, checks)
	}
	resp, err := sb.SetEgressPolicy(ctx, &ateenvv1alpha.EgressPolicy{}, env.WaitForEnforcement())
	if err != nil {
		t.Fatalf("SetEgressPolicy with no rules and WaitForEnforcement: %v", err)
	}
	enf := resp.GetEnforcement()
	if !slices.Contains(enf.GetProbedHostnames(), e2eEgressAllowedHost) {
		t.Errorf("Enforcement.ProbedHostnames = %v, want %s", enf.GetProbedHostnames(), e2eEgressAllowedHost)
	}
	// A change that removes a host waits at least the DNS floor of the time
	// condition, max(TTL + 5s, 7s).
	if w := enf.GetWaited().AsDuration(); w < 7*time.Second {
		t.Errorf("Enforcement.Waited = %v, want at least 7s", w)
	}
	t.Logf("the wait took %v", enf.GetWaited().AsDuration().Round(100*time.Millisecond))
	checks, err = sb.CheckEgress(ctx, []string{e2eEgressAllowedHost})
	if err != nil {
		t.Fatalf("CheckEgress after the wait: %v", err)
	}
	if len(checks) != 1 || checks[0].GetNxdomain() == nil {
		t.Fatalf("CheckEgress of %s right after the wait = %v, want nxdomain", e2eEgressAllowedHost, checks)
	}
}

func TestE2EWSDialAddr(t *testing.T) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	cases := []struct {
		name   string
		target e2eHTTPTarget
		want   string
	}{
		{name: "http_with_port", target: e2eHTTPTarget{hostPort: "127.0.0.1:17777"}, want: "127.0.0.1:17777"},
		{name: "https_with_port", target: e2eHTTPTarget{hostPort: "127.0.0.1:17777", tls: tlsCfg}, want: "127.0.0.1:17777"},
		{name: "http_portless", target: e2eHTTPTarget{hostPort: "api.example.com"}, want: "api.example.com:80"},
		{name: "https_portless", target: e2eHTTPTarget{hostPort: "api.example.com", tls: tlsCfg}, want: "api.example.com:443"},
		{name: "http_ipv6_portless", target: e2eHTTPTarget{hostPort: "[::1]"}, want: "[::1]:80"},
		{name: "https_ipv6_portless", target: e2eHTTPTarget{hostPort: "[::1]", tls: tlsCfg}, want: "[::1]:443"},
		{name: "https_ipv6_with_port", target: e2eHTTPTarget{hostPort: "[::1]:8443", tls: tlsCfg}, want: "[::1]:8443"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := e2eWSDialAddr(tc.target); got != tc.want {
				t.Errorf("e2eWSDialAddr(%+v) = %q, want %q", tc.target, got, tc.want)
			}
		})
	}
}
