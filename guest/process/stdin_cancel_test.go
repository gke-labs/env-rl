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

package process

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"pgregory.net/rapid"
)

// wf30Script reads none of its stdin until the file "go" appears in its
// working directory, then copies stdin to the file "out". With a PTY it first
// puts the terminal in raw mode without echo, so that "out" holds the bytes
// as they were written.
const wf30Script = `touch ready; while [ ! -e go ]; do sleep 0.01; done; exec cat > out`

// wf30Start starts wf30Script in dir and waits until it is ready.
func wf30Start(tb rapid.TB, tracker *Tracker, dir string, tty bool) *ProcessState {
	tb.Helper()
	opts := StartOptions{Command: []string{"sh", "-c", wf30Script}, Cwd: dir, Stdin: true}
	if tty {
		opts.Command[2] = "stty raw -echo -iexten && " + wf30Script
		opts.TTY = &TTYOptions{Rows: 24, Cols: 80}
	}
	proc, err := tracker.Start(opts)
	if err != nil {
		tb.Fatalf("Start: %v", err)
	}
	wf30Await(tb, filepath.Join(dir, "ready"), 0, func(n int64) bool { return true })
	return proc
}

// wf30Await polls the size of path until ok accepts it, for 10 s at most.
// want is only for the failure message.
func wf30Await(tb rapid.TB, path string, want int64, ok func(int64) bool) int64 {
	tb.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if info, err := os.Stat(path); err == nil && ok(info.Size()) {
			return info.Size()
		}
		if time.Now().After(deadline) {
			info, err := os.Stat(path)
			tb.Fatalf("%s after 10 s: %v, %v (want size %d)", path, info, err, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// wf30Stream is one WriteProcessInput stream: it passes chunks to
// WriteInput, as the handler does, and stops at the first error or once ctx
// ends (stream.Recv fails then).
type wf30Stream struct {
	n        int
	err      error
	returned time.Time
	done     chan struct{}
}

func wf30Feed(ctx context.Context, tracker *Tracker, id string, chunks [][]byte) *wf30Stream {
	s := &wf30Stream{done: make(chan struct{})}
	go func() {
		defer close(s.done)
		defer func() { s.returned = time.Now() }()
		for _, c := range chunks {
			if s.err = ctx.Err(); s.err != nil {
				return
			}
			n, err := tracker.WriteInput(ctx, id, c)
			s.n += n
			if s.err = err; err != nil {
				return
			}
		}
	}()
	return s
}

// wf30Letters returns n random letters from 'a' (base 'a') or 'A' (base
// 'A'), so the bytes of two streams can be told apart in "out".
func wf30Letters(rng *rand.Rand, n int, base byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = base + byte(rng.IntN(26))
	}
	return b
}

// wf30PipeBytes returns the bytes queued in the stdin pipe of pid, through
// a read end of the same pipe opened from /proc.
func wf30PipeBytes(tb rapid.TB, pid int) int {
	tb.Helper()
	f, err := os.OpenFile("/proc/"+strconv.Itoa(pid)+"/fd/0", os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		tb.Fatalf("opening the stdin pipe of %d: %v", pid, err)
	}
	defer f.Close()
	var n int32
	if err := ioctl(f, syscall.TIOCINQ, unsafe.Pointer(&n)); err != nil {
		tb.Fatalf("FIONREAD: %v", err)
	}
	return int(n)
}

// TestWF30BlockedWriteInputHonorsCancel checks WF-30 on processes that read
// none of their stdin: a pipe or a raw PTY, written with 1 B to 4 MiB in 1
// to 8 messages, cancelled before the first message or 0 to 30 ms after it,
// optionally with a second stream queued behind the first, a close-input
// concurrent with or after the cancel, and a SIGCONT or SIGKILL after it.
// Each stream returns within reapWaitTimeout of its cancel, the close-input
// and the signal each return within reapWaitTimeout, and once the process
// reads, it reads exactly the bytes the streams reported as written, in
// order: nothing more arrives after they returned.
func TestWF30BlockedWriteInputHonorsCancel(t *testing.T) {
	if f := flag.Lookup("rapid.checks"); f != nil && f.Value.String() == f.DefValue {
		prev := f.Value.String()
		if err := f.Value.Set("30"); err != nil {
			t.Fatalf("set rapid.checks: %v", err)
		}
		t.Cleanup(func() { _ = f.Value.Set(prev) })
	}
	rapid.Check(t, checkWF30)
}

func checkWF30(rt *rapid.T) {
	tty := rapid.Bool().Draw(rt, "tty")
	total := rapid.OneOf(rapid.IntRange(1, 64<<10), rapid.IntRange(64<<10+1, 4<<20)).Draw(rt, "total")
	cuts := rapid.SliceOfN(rapid.IntRange(0, total), 0, 7).Draw(rt, "cuts")
	cancelDelay := rapid.IntRange(0, 31).Draw(rt, "cancelDelayMs")
	if cancelDelay == 31 {
		cancelDelay = -1 // before the first message
	}
	queued := rapid.IntRange(0, 128<<10).Draw(rt, "queuedBytes") // 0: no second stream
	// When late, the second stream is cancelled only once the first has
	// returned, so the first may wait for a token that the second holds.
	secondLate := rapid.Bool().Draw(rt, "secondCancelledLate")
	closeWhen := rapid.SampledFrom([]string{"none", "concurrent", "after"}).Draw(rt, "close")
	sig := rapid.SampledFrom([]syscall.Signal{0, syscall.SIGCONT, syscall.SIGKILL}).Draw(rt, "signal")
	signalFirst := rapid.Bool().Draw(rt, "signalFirst")
	rng := rand.New(rand.NewPCG(rapid.Uint64().Draw(rt, "seed"), 0))

	slices.Sort(cuts)
	data := wf30Letters(rng, total, 'a')
	var chunks [][]byte
	prev := 0
	for _, c := range append(cuts, total) {
		chunks = append(chunks, data[prev:c])
		prev = c
	}
	data2 := wf30Letters(rng, queued, 'A')

	goroutines := runtime.NumGoroutine()
	logDir, err := os.MkdirTemp("", "wf30-log-")
	if err != nil {
		rt.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "wf30-")
	if err != nil {
		rt.Fatal(err)
	}
	tracker, err := NewTracker(DefaultConfig(logDir))
	if err != nil {
		rt.Fatal(err)
	}
	proc := wf30Start(rt, tracker, dir, tty)

	var streams []*wf30Stream
	var cleanOnce sync.Once
	cleanup := func() {
		cleanOnce.Do(func() {
			_ = syscall.Kill(-proc.Pid, syscall.SIGKILL)
			<-proc.Done()
			for _, s := range streams {
				<-s.done
			}
			tracker.Close()
			_ = os.RemoveAll(dir)
			_ = os.RemoveAll(logDir)
		})
	}
	defer cleanup()

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel1()
	defer cancel2()
	feed := func() {
		streams = append(streams, wf30Feed(ctx1, tracker, proc.ProcessID, chunks))
		if queued > 0 {
			streams = append(streams, wf30Feed(ctx2, tracker, proc.ProcessID, [][]byte{data2}))
		}
	}
	if cancelDelay >= 0 {
		feed()
		time.Sleep(time.Duration(cancelDelay) * time.Millisecond)
	}
	type call struct {
		err error
		end time.Time
	}
	run := func(f func() error, done chan<- call) {
		err := f()
		done <- call{err: err, end: time.Now()}
	}
	// await waits for a call a little longer than its bound, so a late
	// return is reported with its time.
	await := func(what string, done <-chan call, from time.Time) call {
		select {
		case c := <-done:
			if took := c.end.Sub(from); took > reapWaitTimeout {
				rt.Fatalf("%s returned %v after it started or after the last cancel, want at most %v", what, took, reapWaitTimeout)
			}
			return c
		case <-time.After(time.Until(from.Add(reapWaitTimeout + 2*time.Second))):
			rt.Fatalf("%s still runs %v after it started or after the last cancel", what, time.Since(from))
		}
		panic("unreachable")
	}
	closeInput := func() error { return tracker.CloseInput(proc.ProcessID) }
	var closed *call
	closeDone := make(chan call, 1)
	if closeWhen == "concurrent" {
		go run(closeInput, closeDone)
	}
	cancelAt := time.Now()
	cancelAt2 := cancelAt
	if !secondLate {
		cancel2()
	}
	cancel1()
	if cancelDelay < 0 {
		feed()
	}

	// Each stream returns within reapWaitTimeout of the cancel. Wait a
	// little longer before giving up, so a late return is reported with
	// its time.
	for i, s := range streams {
		at := cancelAt
		if i == 1 && secondLate {
			cancelAt2 = time.Now()
			cancel2()
			at = cancelAt2
		}
		select {
		case <-s.done:
		case <-time.After(time.Until(at.Add(reapWaitTimeout + 2*time.Second))):
			rt.Fatalf("stream %d (pipe=%v) still writes %v after its cancel (wrote %d bytes so far)", i, !tty, time.Since(at), s.n)
		}
		if took := s.returned.Sub(at); took > reapWaitTimeout {
			rt.Fatalf("stream %d returned %v after its cancel, want at most %v", i, took, reapWaitTimeout)
		}
	}
	cancel2()
	if closeWhen == "concurrent" {
		c := await("CloseInput concurrent with the cancel", closeDone, cancelAt2)
		closed = &c
	}
	written := 0
	for i, s := range streams {
		want := total
		if i == 1 {
			want = queued
		}
		switch {
		case s.err == nil && s.n != want:
			rt.Fatalf("stream %d wrote %d of %d bytes without an error", i, s.n, want)
		case s.err != nil && !errors.Is(s.err, context.Canceled) && !errors.Is(s.err, ErrStdinClosed):
			rt.Fatalf("stream %d: %v, want nil, context.Canceled or ErrStdinClosed", i, s.err)
		}
		written += s.n
	}
	if !tty {
		if got := wf30PipeBytes(rt, proc.Pid); got != written {
			rt.Fatalf("the stdin pipe holds %d bytes once the streams returned, want the %d they wrote", got, written)
		}
	}

	followUps := []func(){}
	if closeWhen == "after" {
		followUps = append(followUps, func() {
			done := make(chan call, 1)
			go run(closeInput, done)
			c := await("CloseInput", done, time.Now())
			closed = &c
		})
	}
	if sig != 0 {
		signal := func() {
			done := make(chan call, 1)
			go run(func() error { return tracker.Signal(context.Background(), proc.ProcessID, sig) }, done)
			if c := await("Signal", done, time.Now()); c.err != nil {
				rt.Fatalf("Signal(%v): %v", sig, c.err)
			}
		}
		if signalFirst {
			followUps = append([]func(){signal}, followUps...)
		} else {
			followUps = append(followUps, signal)
		}
	}
	for _, f := range followUps {
		f()
	}
	eot := 0
	if closed != nil {
		switch {
		case closed.err == nil:
			if tty {
				eot = 1 // EOT on a PTY in raw mode is a byte like the others
			}
		case tty && errors.Is(closed.err, context.DeadlineExceeded):
			// The terminal input queue stayed full: no EOT.
		default:
			rt.Fatalf("CloseInput: %v", closed.err)
		}
	}
	if sig == syscall.SIGKILL {
		cleanup()
		wf30NoLeak(rt, goroutines)
		return
	}
	if !tty {
		if got := wf30PipeBytes(rt, proc.Pid); got != written {
			rt.Fatalf("the stdin pipe holds %d bytes after the follow-up calls, want %d", got, written)
		}
	}

	// Let the process read, and check it reads what the streams wrote and
	// nothing more.
	if err := os.WriteFile(filepath.Join(dir, "go"), nil, 0o644); err != nil {
		rt.Fatal(err)
	}
	want := int64(written + eot)
	out := filepath.Join(dir, "out")
	wf30Await(rt, out, want, func(n int64) bool { return n >= want })
	time.Sleep(50 * time.Millisecond)
	got, err := os.ReadFile(out)
	if err != nil {
		rt.Fatal(err)
	}
	if int64(len(got)) != want {
		rt.Fatalf("the process read %d bytes, want the %d the streams reported plus %d EOT", len(got), written, eot)
	}
	if eot == 1 {
		if got[len(got)-1] != 0x04 {
			rt.Fatalf("the process read %q last, want EOT", got[len(got)-1])
		}
		got = got[:len(got)-1]
	}
	var lower, upper []byte
	firstUpper, lastUpper := -1, -1
	for i, b := range got {
		switch {
		case b >= 'a' && b <= 'z':
			lower = append(lower, b)
		case b >= 'A' && b <= 'Z':
			upper = append(upper, b)
			if firstUpper < 0 {
				firstUpper = i
			}
			lastUpper = i
		default:
			rt.Fatalf("the process read byte %q at %d, which no stream wrote", b, i)
		}
	}
	if !bytes.Equal(lower, data[:streams[0].n]) {
		rt.Fatalf("the process read %d bytes of the first stream, not the %d it wrote, in order", len(lower), streams[0].n)
	}
	if len(streams) > 1 && !bytes.Equal(upper, data2[:streams[1].n]) {
		rt.Fatalf("the process read %d bytes of the second stream, not the %d it wrote, in order", len(upper), streams[1].n)
	}
	if firstUpper >= 0 && lastUpper-firstUpper+1 != len(upper) {
		rt.Fatalf("the bytes of the second stream are interleaved with the first between %d and %d", firstUpper, lastUpper)
	}
	cleanup()
	wf30NoLeak(rt, goroutines)
}

// wf30NoLeak waits up to 2 s for the goroutine count to fall back to before.
func wf30NoLeak(tb rapid.TB, before int) {
	tb.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			tb.Fatalf("%d goroutines, %d before:\n%s", runtime.NumGoroutine(), before, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestWF30WriteProcessInputDisconnectEndsHandler disconnects a client in the
// middle of a WriteProcessInput stream to a process that reads none of its
// stdin, through a pipe or a PTY in canonical mode: the handler returns
// within reapWaitTimeout, and a close-input and a SIGKILL sent after it each
// return within reapWaitTimeout. Before WF-30, the handler held the stdin
// lock until the process exited, and the close-input waited behind it.
func TestWF30WriteProcessInputDisconnectEndsHandler(t *testing.T) {
	for _, tty := range []bool{false, true} {
		t.Run(map[bool]string{false: "pipe", true: "pty"}[tty], func(t *testing.T) {
			tracker, err := NewTracker(DefaultConfig(t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(tracker.Close)
			returned := make(chan time.Time, 8)
			server := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				err := handler(srv, ss)
				if info.FullMethod == ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName {
					returned <- time.Now()
				}
				return err
			}))
			ateenvv1alpha.RegisterProcessServiceServer(server, NewService(tracker))
			lis := bufconn.Listen(1 << 20)
			go func() { _ = server.Serve(lis) }()
			t.Cleanup(server.Stop)
			dial := func() *grpc.ClientConn {
				conn, err := grpc.NewClient("passthrough://bufnet",
					grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
					grpc.WithTransportCredentials(insecure.NewCredentials()),
				)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.Close() })
				return conn
			}
			client := ateenvv1alpha.NewProcessServiceClient(dial())
			req := &ateenvv1alpha.StartProcessRequest{Command: []string{"sleep", "30"}, Stdin: !tty}
			if tty {
				req.Tty = &ateenvv1alpha.TTY{Rows: 24, Cols: 80}
			}
			started := start(t, client, req)
			id := started.GetProcessId()
			t.Cleanup(func() { _ = syscall.Kill(-int(started.GetPid()), syscall.SIGKILL) })

			writer := dial()
			in, err := ateenvv1alpha.NewProcessServiceClient(writer).WriteProcessInput(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			// 1 MiB of lines, so that a canonical PTY queues them instead of
			// dropping what overflows a line.
			if err := in.Send(&ateenvv1alpha.WriteProcessInputRequest{ProcessId: id, Data: bytes.Repeat([]byte("abcdefg\n"), 128<<10)}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond)
			select {
			case <-returned:
				t.Fatal("the handler returned before the disconnect, so the write did not block")
			default:
			}
			disconnectAt := time.Now()
			_ = writer.Close()
			select {
			case at := <-returned:
				if took := at.Sub(disconnectAt); took > reapWaitTimeout {
					t.Fatalf("the handler returned %v after the disconnect, want at most %v", took, reapWaitTimeout)
				}
			case <-time.After(reapWaitTimeout + 2*time.Second):
				t.Fatalf("the handler still runs %v after the disconnect", reapWaitTimeout+2*time.Second)
			}

			begin := time.Now()
			closer, err := client.WriteProcessInput(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := closer.Send(&ateenvv1alpha.WriteProcessInputRequest{ProcessId: id, Close: true}); err != nil {
				t.Fatal(err)
			}
			_, err = closer.CloseAndRecv()
			if took := time.Since(begin); took > reapWaitTimeout {
				t.Fatalf("close-input took %v, want at most %v", took, reapWaitTimeout)
			}
			// The PTY may still hold the queued lines, with no room for EOT.
			if err != nil && !(tty && status.Code(err) == codes.DeadlineExceeded) {
				t.Fatalf("close-input: %v", err)
			}

			begin = time.Now()
			if _, err := client.SignalProcess(context.Background(), &ateenvv1alpha.SignalProcessRequest{ProcessId: id, Signal: ateenvv1alpha.Signal_SIGNAL_KILL}); err != nil {
				t.Fatalf("SignalProcess: %v", err)
			}
			if took := time.Since(begin); took > reapWaitTimeout {
				t.Fatalf("SignalProcess took %v, want at most %v", took, reapWaitTimeout)
			}
		})
	}
}

// TestWF30CancelWhileQueuedBehindBlockedWrite pins the first counterexample
// of TestWF30BlockedWriteInputHonorsCancel: a stream that waits for the
// stdin token behind a write blocked on a full pipe returns within
// reapWaitTimeout of its own cancel, having written nothing, while the
// blocked write goes on. Before WF-30, it waited until the process read or
// exited.
func TestWF30CancelWhileQueuedBehindBlockedWrite(t *testing.T) {
	tracker, err := NewTracker(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)
	proc := wf30Start(t, tracker, t.TempDir(), false)
	t.Cleanup(func() { _ = syscall.Kill(-proc.Pid, syscall.SIGKILL) })

	blockedCtx, cancelBlocked := context.WithCancel(context.Background())
	defer cancelBlocked()
	blocked := wf30Feed(blockedCtx, tracker, proc.ProcessID, [][]byte{bytes.Repeat([]byte("A"), 128<<10)})
	// The pipe holds 64 KiB: wait until it is full, so the write blocks.
	deadline := time.Now().Add(10 * time.Second)
	for wf30PipeBytes(t, proc.Pid) < 4096 {
		if time.Now().After(deadline) {
			t.Fatal("the first write did not fill the pipe")
		}
		time.Sleep(5 * time.Millisecond)
	}
	ctx, cancel := context.WithCancel(context.Background())
	queued := wf30Feed(ctx, tracker, proc.ProcessID, [][]byte{[]byte("abc")})
	time.Sleep(20 * time.Millisecond)
	cancelAt := time.Now()
	cancel()
	select {
	case <-queued.done:
	case <-time.After(reapWaitTimeout + 2*time.Second):
		t.Fatalf("the queued stream still waits %v after its cancel", time.Since(cancelAt))
	}
	if took := queued.returned.Sub(cancelAt); took > reapWaitTimeout {
		t.Fatalf("the queued stream returned %v after its cancel, want at most %v", took, reapWaitTimeout)
	}
	if queued.n != 0 || !errors.Is(queued.err, context.Canceled) {
		t.Fatalf("the queued stream wrote %d bytes: %v, want 0 and context.Canceled", queued.n, queued.err)
	}
	select {
	case <-blocked.done:
		t.Fatalf("the blocked write returned (%d bytes, %v) before its cancel", blocked.n, blocked.err)
	default:
	}
	cancelBlocked()
	<-blocked.done
}

// TestWF30CloseOnlyCancelWhileQueuedBehindBlockedWrite verifies that a
// WriteProcessInput stream carrying only close=true returns within
// reapWaitTimeout when its context is canceled while waiting for the stdin
// token behind a blocked write, without marking stdin closed.
func TestWF30CloseOnlyCancelWhileQueuedBehindBlockedWrite(t *testing.T) {
	tracker, err := NewTracker(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	returned := make(chan time.Time, 8)
	server := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		err := handler(srv, ss)
		if info.FullMethod == ateenvv1alpha.ProcessService_WriteProcessInput_FullMethodName {
			returned <- time.Now()
		}
		return err
	}))
	ateenvv1alpha.RegisterProcessServiceServer(server, NewService(tracker))
	lis := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := ateenvv1alpha.NewProcessServiceClient(conn)

	dir := t.TempDir()
	started := start(t, client, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", wf30Script},
		Cwd:     dir,
		Stdin:   true,
	})
	id := started.GetProcessId()
	t.Cleanup(func() { _ = syscall.Kill(-int(started.GetPid()), syscall.SIGKILL) })
	wf30Await(t, filepath.Join(dir, "ready"), 0, func(int64) bool { return true })

	// Fill the 64 KiB stdin pipe with a 1 MiB write so the first stream holds
	// the stdin token inside writeStdin.
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	in1, err := client.WriteProcessInput(ctx1)
	if err != nil {
		t.Fatal(err)
	}
	if err := in1.Send(&ateenvv1alpha.WriteProcessInputRequest{
		ProcessId: id,
		Data:      bytes.Repeat([]byte("A"), 1<<20),
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for wf30PipeBytes(t, int(started.GetPid())) < 4096 {
		if time.Now().After(deadline) {
			t.Fatal("the first write did not fill the pipe")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Send a close-only stream that queues behind in1's token, then cancel it.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	in2, err := client.WriteProcessInput(ctx2)
	if err != nil {
		t.Fatal(err)
	}
	if err := in2.Send(&ateenvv1alpha.WriteProcessInputRequest{ProcessId: id, Close: true}); err != nil {
		t.Fatal(err)
	}
	close2Done := make(chan error, 1)
	go func() {
		_, err := in2.CloseAndRecv()
		close2Done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	select {
	case <-returned:
		t.Fatal("a WriteProcessInput handler returned before cancellation")
	default:
	}

	cancelAt := time.Now()
	cancel2()
	select {
	case at := <-returned:
		if took := at.Sub(cancelAt); took > reapWaitTimeout {
			t.Fatalf("close-only handler returned %v after cancel, want at most %v", took, reapWaitTimeout)
		}
	case <-time.After(reapWaitTimeout + 2*time.Second):
		t.Fatalf("close-only handler still waiting %v after cancel", time.Since(cancelAt))
	}
	select {
	case err := <-close2Done:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("close-only CloseAndRecv = %v (code %v), want Canceled", err, status.Code(err))
		}
	case <-time.After(reapWaitTimeout):
		t.Fatal("close-only CloseAndRecv did not finish after handler returned")
	}

	// The blocked writer should still be running until its own cancel.
	select {
	case <-returned:
		t.Fatal("the blocked write returned before its own cancel")
	default:
	}
	cancel1()
	_, _ = in1.CloseAndRecv()
	select {
	case <-returned:
	case <-time.After(reapWaitTimeout + 2*time.Second):
		t.Fatal("the blocked write handler did not return after cancel")
	}

	// The canceled close-only stream must not have marked stdin closed.
	in3, err := client.WriteProcessInput(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := in3.Send(&ateenvv1alpha.WriteProcessInputRequest{ProcessId: id, Close: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := in3.CloseAndRecv(); err != nil {
		t.Fatalf("follow-up close-only WriteProcessInput = %v, want nil", err)
	}
}
