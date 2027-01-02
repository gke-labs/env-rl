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

//go:build linux

package filesystem

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// gcBound is the time GC-5 and GC-6 allow a handler to return.
const gcBound = 2 * time.Second

// gcPeerBytes are the bytes a FIFO peer writes before a call. A handler that reads the FIFO sends
// or consumes them, and one that writes it adds to them.
var gcPeerBytes = []byte("peer")

type gcKind string

const (
	gcRegular     gcKind = "regular"
	gcFIFONoPeer  gcKind = "fifo-no-peer"
	gcFIFOPeer    gcKind = "fifo-with-peer"
	gcSocket      gcKind = "socket"
	gcDevNull     gcKind = "dev-null"
	gcMknodDevice gcKind = "mknod-chardev"
)

// gc5Kinds are the targets GC-5 lists.
var gc5Kinds = []gcKind{gcFIFONoPeer, gcFIFOPeer, gcSocket, gcDevNull, gcMknodDevice}

// gcTarget is an existing target of GC-5, or a regular file for GC-6, in a workspace.
type gcTarget struct {
	// rel is the request path with a root and abs the path without one.
	rel, abs string
	// real names the object that a descriptor of the target refers to (the symlink's target).
	real string
	// peerFD is the test's own end of a FIFO with a peer, or -1.
	peerFD int
	// unblock releases a handler stuck on the target, so that a failing case does not leak it.
	unblock func()
}

// gcTempDir returns a new directory that is removed at cleanup. It is shorter than
// t.TempDir, whose path holds the subtest name: a Unix socket path must fit in
// sun_path (108 bytes on Linux), and CI runs under a long TMPDIR.
func gcTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "gc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// makeGCTarget creates a target of kind in ws, reached through an in-root relative symlink when
// viaLink is set. It skips the test when mknod is not permitted.
func makeGCTarget(t *testing.T, ws string, kind gcKind, viaLink bool) *gcTarget {
	t.Helper()
	name := filepath.Join(ws, "target")
	tg := &gcTarget{peerFD: -1, unblock: func() {}}
	switch kind {
	case gcRegular:
		if err := os.WriteFile(name, bytes.Repeat([]byte("r"), 8<<20), 0644); err != nil {
			t.Fatal(err)
		}
	case gcFIFONoPeer, gcFIFOPeer:
		if err := syscall.Mkfifo(name, 0644); err != nil {
			t.Fatal(err)
		}
		// On Linux, opening a FIFO read-write never blocks and releases a blocked open. Closing it
		// and the peer then gives a blocked read EOF.
		tg.unblock = func() {
			fd, err := syscall.Open(name, syscall.O_RDWR|syscall.O_NONBLOCK, 0)
			if err == nil {
				time.Sleep(100 * time.Millisecond)
				_ = syscall.Close(fd)
			}
		}
		if kind == gcFIFOPeer {
			fd, err := syscall.Open(name, syscall.O_RDWR|syscall.O_NONBLOCK, 0)
			if err != nil {
				t.Fatal(err)
			}
			tg.peerFD = fd
			t.Cleanup(tg.closePeer)
			if _, err := syscall.Write(fd, gcPeerBytes); err != nil {
				t.Fatal(err)
			}
		}
	case gcSocket:
		l, err := net.Listen("unix", name)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
	case gcDevNull:
		name = "/dev/null"
	case gcMknodDevice:
		err := syscall.Mknod(name, syscall.S_IFCHR|0644, 1<<8|3) // 1:3, the device of /dev/null
		if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
			t.Skipf("mknod of a character device is not permitted: %v", err)
		}
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown kind %q", kind)
	}
	tg.real = name
	tg.rel, tg.abs = "target", name
	if kind == gcDevNull {
		tg.rel = name
	}
	if viaLink {
		link := filepath.Join(ws, "link")
		linkTarget := "target"
		if kind == gcDevNull {
			linkTarget = name
		}
		if err := os.Symlink(linkTarget, link); err != nil {
			t.Fatal(err)
		}
		tg.rel, tg.abs = "link", link
	}
	return tg
}

func (tg *gcTarget) closePeer() {
	if tg.peerFD >= 0 {
		_ = syscall.Close(tg.peerFD)
		tg.peerFD = -1
	}
}

// peerRead returns the bytes in the FIFO without blocking.
func (tg *gcTarget) peerRead(t *testing.T) []byte {
	t.Helper()
	buf := make([]byte, 4096)
	n, err := syscall.Read(tg.peerFD, buf)
	if errors.Is(err, syscall.EAGAIN) {
		return nil
	}
	if err != nil {
		t.Fatalf("peer read: %v", err)
	}
	return buf[:n]
}

type gcFileState struct {
	mode     os.FileMode
	uid, gid uint32
}

func gcStat(t *testing.T, name string) gcFileState {
	t.Helper()
	info, err := os.Stat(name)
	if err != nil {
		t.Fatalf("stat %s: %v", name, err)
	}
	st := info.Sys().(*syscall.Stat_t)
	return gcFileState{mode: info.Mode(), uid: st.Uid, gid: st.Gid}
}

// fdsReferring counts the descriptors of this process that refer to the object at name.
func fdsReferring(t *testing.T, name string) int {
	t.Helper()
	var want syscall.Stat_t
	if err := syscall.Stat(name, &want); err != nil {
		t.Fatalf("stat %s: %v", name, err)
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatalf("read /proc/self/fd: %v", err)
	}
	n := 0
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		var st syscall.Stat_t
		// The descriptor of ReadDir, or one closed since, fails to stat. It is not the target.
		if err := syscall.Stat("/proc/self/fd/"+e.Name(), &st); err != nil {
			continue
		}
		if st.Dev == want.Dev && st.Ino == want.Ino {
			n++
		}
	}
	return n
}

// waitFDsAtMost polls /proc/self/fd for up to gcBound until at most want descriptors refer to name.
func waitFDsAtMost(t *testing.T, name string, want int) {
	t.Helper()
	deadline := time.Now().Add(gcBound)
	for {
		got := fdsReferring(t, name)
		if got <= want {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("%d descriptors refer to %s after %v, want at most %d", got, name, gcBound, want)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type gcOp string

const (
	gcRead        gcOp = "read"
	gcReadMode    gcOp = "read-mode"
	gcPlainWrite  gcOp = "plain-write"
	gcOffsetWrite gcOp = "offset-write"
	gcStagedWrite gcOp = "staged-write"
)

func (op gcOp) isRead() bool { return op == gcRead || op == gcReadMode }

func gcReadRequest(op gcOp, path string) *ateenvv1alpha.ReadFileRequest {
	req := &ateenvv1alpha.ReadFileRequest{Path: path}
	if op == gcReadMode {
		req.Mode = 0600
	}
	return req
}

// gcWriteRequest is the first message of a write op on path. Its mode differs from the targets'
// 0644 so that a chmod of the target shows.
func gcWriteRequest(op gcOp, path string) *ateenvv1alpha.WriteFileRequest {
	req := &ateenvv1alpha.WriteFileRequest{Path: path, Chunk: []byte("written"), Mode: 0600}
	switch op {
	case gcOffsetWrite:
		req.SeekOffset = 3
	case gcStagedWrite:
		req.ExpectedSha256 = sha256Hex(req.GetChunk())
	}
	return req
}

// gcReadStream records what ReadFile sends and never fails a Send.
type gcReadStream struct {
	grpc.ServerStream
	ctx     context.Context
	sent    int
	onSend  func(sent int)
	onChunk func(chunk []byte)
}

func (s *gcReadStream) Context() context.Context { return s.ctx }

func (s *gcReadStream) Send(m *ateenvv1alpha.ReadFileResponse) error {
	s.sent++
	if s.onChunk != nil {
		s.onChunk(m.GetChunk())
	}
	if s.onSend != nil {
		s.onSend(s.sent)
	}
	return nil
}

// runBounded runs call and returns its error. When call does not return within gcBound, it
// reports a failure, cancels, and unblocks the target so that the handler does not leak.
func runBounded(t *testing.T, tg *gcTarget, cancel context.CancelFunc, call func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return err
	case <-time.After(gcBound):
	}
	t.Errorf("call did not return within %v", gcBound)
	cancel()
	tg.closePeer()
	tg.unblock()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		return errors.New("handler still blocked after unblocking the target")
	}
}

// TestGC5NonRegularTargetFailsFastProperty checks GC-5 over its whole domain, which is finite, so
// the test enumerates it: each target kind, reached directly or through an in-root symlink, with
// and without RootDirectory, for ReadFile with and without mode and plain and offset WriteFile.
// Each call returns FailedPrecondition within 2 seconds, sends no data, leaves the FIFO peer's
// bytes as they were, keeps the target's type, permission bits, and owner, and leaves no
// descriptor on the target. It does not call t.Parallel, so /proc/self/fd holds only its own
// descriptors.
func TestGC5NonRegularTargetFailsFastProperty(t *testing.T) {
	for _, kind := range gc5Kinds {
		for _, viaLink := range []bool{false, true} {
			for _, withRoot := range []bool{false, true} {
				if kind == gcDevNull && withRoot {
					continue // GC-5 uses /dev/null only without a root, which cannot reach it.
				}
				for _, op := range []gcOp{gcRead, gcReadMode, gcPlainWrite, gcOffsetWrite} {
					name := fmt.Sprintf("%s/link=%t/root=%t/%s", kind, viaLink, withRoot, op)
					t.Run(name, func(t *testing.T) { checkGC5(t, kind, viaLink, withRoot, op) })
				}
			}
		}
	}
}

func checkGC5(t *testing.T, kind gcKind, viaLink, withRoot bool, op gcOp) {
	ws := filepath.Join(gcTempDir(t), "workspace")
	if err := os.Mkdir(ws, 0755); err != nil {
		t.Fatal(err)
	}
	// The test process may hold /dev/null open for its own reasons. A target in ws has no
	// descriptor before the test makes it, and the peer's descriptor is closed before the check.
	baseline := 0
	if kind == gcDevNull {
		baseline = fdsReferring(t, "/dev/null")
	}
	tg := makeGCTarget(t, ws, kind, viaLink)
	cfg := Config{ReadBufferSize: 4096}
	path := tg.abs
	if withRoot {
		cfg.RootDirectory = ws
		path = tg.rel
	}
	svc := NewService(cfg)
	before := gcStat(t, tg.real)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sent := 0
	err := runBounded(t, tg, cancel, func() error {
		if op.isRead() {
			rs := &gcReadStream{ctx: ctx}
			err := svc.ReadFile(gcReadRequest(op, path), rs)
			sent = rs.sent
			return err
		}
		ws := &scriptedWriteStream{ctx: ctx, reqs: []*ateenvv1alpha.WriteFileRequest{gcWriteRequest(op, path)}}
		err := svc.WriteFile(ws)
		if ws.resp != nil {
			sent = 1
		}
		return err
	})
	if got := status.Code(err); got != codes.FailedPrecondition {
		t.Errorf("code = %v, want FailedPrecondition (%v)", got, err)
	}
	if sent != 0 {
		t.Errorf("handler sent %d messages, want 0", sent)
	}
	if tg.peerFD >= 0 {
		if got := tg.peerRead(t); !bytes.Equal(got, gcPeerBytes) {
			t.Errorf("FIFO holds %q after the call, want the peer's %q", got, gcPeerBytes)
		}
		tg.closePeer()
	}
	if after := gcStat(t, tg.real); after != before {
		t.Errorf("target state = %+v after the call, want %+v", after, before)
	}
	waitFDsAtMost(t, tg.real, baseline)
}

// gcServer serves the service over bufconn and reports when its one handler starts and ends.
type gcServer struct {
	client  ateenvv1alpha.FileSystemServiceClient
	started chan struct{}
	ended   chan error
}

func startGCServer(t *testing.T, cfg Config) *gcServer {
	t.Helper()
	gs := &gcServer{started: make(chan struct{}, 1), ended: make(chan error, 1)}
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.StreamInterceptor(
		func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			gs.started <- struct{}{}
			err := handler(srv, ss)
			gs.ended <- err
			return err
		}))
	ateenvv1alpha.RegisterFileSystemServiceServer(server, NewService(cfg))
	go func() { _ = server.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufnet: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		_ = lis.Close()
	})
	gs.client = ateenvv1alpha.NewFileSystemServiceClient(conn)
	return gs
}

// TestGC6CanceledStreamEndsHandler checks GC-6 behind a real gRPC server: for ReadFile with and
// without mode and plain, offset, and staged WriteFile, on a regular file and on each target of
// GC-5, with and without RootDirectory, canceling the client's context at a drawn delay after the
// handler starts ends the handler within 2 seconds of the cancel. The client never reads a
// response, so a read of the 8 MiB regular file is still sending at the cancel, and a write never
// closes its stream.
func TestGC6CanceledStreamEndsHandler(t *testing.T) {
	kinds := append([]gcKind{gcRegular}, gc5Kinds...)
	ops := []gcOp{gcRead, gcReadMode, gcPlainWrite, gcOffsetWrite, gcStagedWrite}
	delays := []time.Duration{0, 20 * time.Millisecond, 200 * time.Millisecond}
	for _, kind := range kinds {
		for _, withRoot := range []bool{false, true} {
			if kind == gcDevNull && withRoot {
				continue
			}
			for _, op := range ops {
				for _, delay := range delays {
					name := fmt.Sprintf("%s/root=%t/%s/cancel-after=%v", kind, withRoot, op, delay)
					t.Run(name, func(t *testing.T) { checkGC6(t, kind, withRoot, op, delay) })
				}
			}
		}
	}

	// The handler must not rely on Send failing after a cancel. With a stream whose Send keeps
	// succeeding, a read of a regular file still ends with Canceled instead of reading to EOF.
	t.Run("send-ignores-cancel", func(t *testing.T) {
		ws := gcTempDir(t)
		tg := makeGCTarget(t, ws, gcRegular, false)
		svc := NewService(Config{RootDirectory: ws, ReadBufferSize: 4096})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rs := &gcReadStream{ctx: ctx, onSend: func(sent int) {
			if sent == 1 {
				cancel()
			}
		}}
		err := runBounded(t, tg, cancel, func() error {
			return svc.ReadFile(gcReadRequest(gcRead, tg.rel), rs)
		})
		if status.Code(err) != codes.Canceled {
			t.Errorf("code = %v, want Canceled (%v)", status.Code(err), err)
		}
		if rs.sent != 1 {
			t.Errorf("handler sent %d messages, want 1 (none after the cancel)", rs.sent)
		}
	})
}

func checkGC6(t *testing.T, kind gcKind, withRoot bool, op gcOp, delay time.Duration) {
	ws := filepath.Join(gcTempDir(t), "workspace")
	if err := os.Mkdir(ws, 0755); err != nil {
		t.Fatal(err)
	}
	tg := makeGCTarget(t, ws, kind, false)
	cfg := Config{ReadBufferSize: 4096}
	path := tg.abs
	if withRoot {
		cfg.RootDirectory = ws
		path = tg.rel
	}
	gs := startGCServer(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if op.isRead() {
		if _, err := gs.client.ReadFile(ctx, gcReadRequest(op, path)); err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
	} else {
		stream, err := gs.client.WriteFile(ctx)
		if err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if err := stream.Send(gcWriteRequest(op, path)); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	select {
	case <-gs.started:
	case <-time.After(gcBound):
		t.Fatalf("handler did not start within %v", gcBound)
	}
	time.Sleep(delay)
	if kind == gcRegular {
		select {
		case err := <-gs.ended:
			t.Fatalf("handler ended before the cancel (%v), so the case cancels nothing", err)
		default:
		}
	}
	cancel()
	select {
	case err := <-gs.ended:
		// A GC-5 target usually fails before the cancel, so GC-6 asks only that its handler ends.
		if got := status.Code(err); kind == gcRegular && got != codes.Canceled {
			t.Errorf("handler returned %v (%v), want Canceled", got, err)
		}
		return
	case <-time.After(gcBound):
	}
	t.Errorf("handler did not end within %v of the cancel", gcBound)
	tg.closePeer()
	tg.unblock()
	select {
	case <-gs.ended:
	case <-time.After(5 * time.Second):
		t.Errorf("handler still blocked after unblocking the target")
	}
}

// TestGC5OpenRegularClearsNonblock checks that the O_NONBLOCK that keeps the GC-5 open from blocking
// is gone from the descriptor that ReadFile and WriteFile then use, with and without a root.
func TestGC5OpenRegularClearsNonblock(t *testing.T) {
	ws := gcTempDir(t)
	if err := os.WriteFile(filepath.Join(ws, "f"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	for _, withRoot := range []bool{false, true} {
		for _, flag := range []int{os.O_RDONLY, os.O_WRONLY, os.O_RDONLY | os.O_CREATE} {
			name := filepath.Join(ws, "f")
			var root *os.Root
			if withRoot {
				var err error
				if root, err = os.OpenRoot(ws); err != nil {
					t.Fatal(err)
				}
				name = "f"
			}
			f, err := openRegularAt(root, name, flag, 0644)
			if err != nil {
				t.Fatalf("root=%t flag=%#x: %v", withRoot, flag, err)
			}
			fl, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_GETFL, 0)
			_ = f.Close()
			if errno != 0 {
				t.Fatalf("fcntl: %v", errno)
			}
			if fl&syscall.O_NONBLOCK != 0 {
				t.Errorf("root=%t flag=%#x: descriptor flags %#x keep O_NONBLOCK", withRoot, flag, fl)
			}
		}
	}
}

// TestGC5RegularTargetsStillOpen is the accept side of GC-5: a regular file, empty or not, reached
// directly or through an in-root symlink, with and without RootDirectory, still works for ReadFile
// with and without mode and plain and offset WriteFile. Without a root, a /proc file (size 0 in
// stat) still reads, and ReadFile of a directory does not return FailedPrecondition.
func TestGC5RegularTargetsStillOpen(t *testing.T) {
	ops := []gcOp{gcRead, gcReadMode, gcPlainWrite, gcOffsetWrite}
	for _, content := range []string{"", "regular"} {
		for _, viaLink := range []bool{false, true} {
			for _, withRoot := range []bool{false, true} {
				for _, op := range ops {
					name := fmt.Sprintf("size=%d/link=%t/root=%t/%s", len(content), viaLink, withRoot, op)
					t.Run(name, func(t *testing.T) {
						ws := gcTempDir(t)
						if err := os.WriteFile(filepath.Join(ws, "target"), []byte(content), 0644); err != nil {
							t.Fatal(err)
						}
						path := filepath.Join(ws, "target")
						if viaLink {
							if err := os.Symlink("target", filepath.Join(ws, "link")); err != nil {
								t.Fatal(err)
							}
							path = filepath.Join(ws, "link")
						}
						cfg := Config{ReadBufferSize: 4096}
						if withRoot {
							cfg.RootDirectory = ws
							path = filepath.Base(path)
						}
						svc := NewService(cfg)
						if op.isRead() {
							got, err := gcReadAll(svc, gcReadRequest(op, path))
							if err != nil || got != content {
								t.Errorf("ReadFile = %q, %v; want %q, OK", got, err, content)
							}
							return
						}
						ws2 := &scriptedWriteStream{ctx: context.Background(), reqs: []*ateenvv1alpha.WriteFileRequest{gcWriteRequest(op, path)}}
						if err := svc.WriteFile(ws2); err != nil {
							t.Errorf("WriteFile: %v, want OK", err)
						}
					})
				}
			}
		}
	}
	t.Run("proc-file", func(t *testing.T) {
		got, err := gcReadAll(NewService(Config{}), gcReadRequest(gcRead, "/proc/self/status"))
		if err != nil || got == "" {
			t.Errorf("ReadFile(/proc/self/status) = %d bytes, %v; want content, OK", len(got), err)
		}
	})
	t.Run("directory", func(t *testing.T) {
		_, err := gcReadAll(NewService(Config{}), gcReadRequest(gcRead, gcTempDir(t)))
		if status.Code(err) == codes.FailedPrecondition {
			t.Errorf("ReadFile(directory) = %v, want any code but FailedPrecondition", err)
		}
	})
}

// gcReadAll returns the bytes ReadFile sends.
func gcReadAll(svc *Service, req *ateenvv1alpha.ReadFileRequest) (string, error) {
	var buf bytes.Buffer
	rs := &gcReadStream{ctx: context.Background(), onChunk: func(b []byte) { buf.Write(b) }}
	err := svc.ReadFile(req, rs)
	return buf.String(), err
}

// TestGC5SwapToFIFOFailsFast checks the swap clause of GC-5: while a goroutine renames a FIFO and
// a regular file over the target in turn, every ReadFile and plain WriteFile, with and without
// RootDirectory, returns within 2 seconds with OK or FailedPrecondition. A type check before a
// blocking open loses this race. The test requires both results to occur, so that it shows the
// race was reached.
func TestGC5SwapToFIFOFailsFast(t *testing.T) {
	const calls = 400
	for _, withRoot := range []bool{false, true} {
		for _, op := range []gcOp{gcRead, gcPlainWrite} {
			t.Run(fmt.Sprintf("root=%t/%s", withRoot, op), func(t *testing.T) {
				ws := gcTempDir(t)
				target := filepath.Join(ws, "target")
				if err := os.WriteFile(target, []byte("regular"), 0644); err != nil {
					t.Fatal(err)
				}
				stop := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					next := filepath.Join(ws, "next")
					for i := 0; ; i++ {
						select {
						case <-stop:
							return
						default:
						}
						var err error
						if i%2 == 0 {
							err = syscall.Mkfifo(next, 0644)
						} else {
							err = os.WriteFile(next, []byte("regular"), 0644)
						}
						if err == nil {
							err = os.Rename(next, target)
						}
						if err != nil {
							t.Errorf("swap: %v", err)
							return
						}
					}
				}()
				defer func() {
					close(stop)
					wg.Wait()
				}()

				cfg := Config{ReadBufferSize: 4096}
				path := target
				if withRoot {
					cfg.RootDirectory = ws
					path = "target"
				}
				svc := NewService(cfg)
				// A handler stuck on a FIFO that a later swap unlinked cannot be released by path.
				tg := &gcTarget{peerFD: -1, unblock: func() {}}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				counts := map[codes.Code]int{}
				for range calls {
					err := runBounded(t, tg, cancel, func() error {
						if op.isRead() {
							return svc.ReadFile(gcReadRequest(op, path), &gcReadStream{ctx: ctx})
						}
						return svc.WriteFile(&scriptedWriteStream{ctx: ctx,
							reqs: []*ateenvv1alpha.WriteFileRequest{gcWriteRequest(op, path)}})
					})
					if t.Failed() {
						return
					}
					code := status.Code(err)
					counts[code]++
					if code != codes.OK && code != codes.FailedPrecondition {
						t.Fatalf("call returned %v (%v), want OK or FailedPrecondition", code, err)
					}
				}
				t.Logf("results over %d calls: %v", calls, counts)
				if counts[codes.OK] == 0 || counts[codes.FailedPrecondition] == 0 {
					t.Errorf("results %v: want both OK and FailedPrecondition, so the swap reached the call", counts)
				}
			})
		}
	}
}

// TestGC5WaitingFIFOPeerNotDisturbed checks that ReadFile and WriteFile reject an existing FIFO
// without opening it, so a peer blocked in open(O_WRONLY) does not get EPIPE and a peer blocked in
// open(O_RDONLY) does not get EOF.
func TestGC5WaitingFIFOPeerNotDisturbed(t *testing.T) {
	for _, withRoot := range []bool{false, true} {
		t.Run(fmt.Sprintf("root=%t/read-waiting-writer", withRoot), func(t *testing.T) {
			ws := gcTempDir(t)
			fifo := filepath.Join(ws, "fifo")
			if err := syscall.Mkfifo(fifo, 0644); err != nil {
				t.Fatal(err)
			}
			peerErr := make(chan error, 1)
			go func() {
				f, err := os.OpenFile(fifo, os.O_WRONLY, 0)
				if err != nil {
					peerErr <- err
					return
				}
				_, err = f.Write(gcPeerBytes)
				_ = f.Close()
				peerErr <- err
			}()
			// Give the peer goroutine a moment to enter open(O_WRONLY).
			time.Sleep(20 * time.Millisecond)

			cfg := Config{ReadBufferSize: 4096}
			path := fifo
			if withRoot {
				cfg.RootDirectory = ws
				path = "fifo"
			}
			err := NewService(cfg).ReadFile(gcReadRequest(gcRead, path), &gcReadStream{ctx: context.Background()})
			if got := status.Code(err); got != codes.FailedPrecondition {
				t.Errorf("ReadFile code = %v, want FailedPrecondition (%v)", got, err)
			}
			select {
			case perr := <-peerErr:
				t.Fatalf("waiting writer woke up before real reader: %v", perr)
			default:
			}
			r, err := os.OpenFile(fifo, os.O_RDONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, len(gcPeerBytes)+1)
			n, readErr := r.Read(buf)
			_ = r.Close()
			if readErr != nil || !bytes.Equal(buf[:n], gcPeerBytes) {
				t.Errorf("reader got %q (%v), want %q", buf[:n], readErr, gcPeerBytes)
			}
			if perr := <-peerErr; perr != nil {
				t.Errorf("peer write failed: %v", perr)
			}
		})

		t.Run(fmt.Sprintf("root=%t/write-waiting-reader", withRoot), func(t *testing.T) {
			ws := gcTempDir(t)
			fifo := filepath.Join(ws, "fifo")
			if err := syscall.Mkfifo(fifo, 0644); err != nil {
				t.Fatal(err)
			}
			type readRes struct {
				data string
				err  error
			}
			peerRes := make(chan readRes, 1)
			go func() {
				f, err := os.OpenFile(fifo, os.O_RDONLY, 0)
				if err != nil {
					peerRes <- readRes{err: err}
					return
				}
				var buf bytes.Buffer
				_, err = buf.ReadFrom(f)
				_ = f.Close()
				peerRes <- readRes{data: buf.String(), err: err}
			}()
			time.Sleep(20 * time.Millisecond)

			cfg := Config{ReadBufferSize: 4096}
			path := fifo
			if withRoot {
				cfg.RootDirectory = ws
				path = "fifo"
			}
			err := NewService(cfg).WriteFile(&scriptedWriteStream{
				ctx:  context.Background(),
				reqs: []*ateenvv1alpha.WriteFileRequest{gcWriteRequest(gcPlainWrite, path)},
			})
			if got := status.Code(err); got != codes.FailedPrecondition {
				t.Errorf("WriteFile code = %v, want FailedPrecondition (%v)", got, err)
			}
			select {
			case res := <-peerRes:
				t.Fatalf("waiting reader woke up before real writer: %+v", res)
			default:
			}
			w, err := os.OpenFile(fifo, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, werr := w.Write(gcPeerBytes)
			_ = w.Close()
			if werr != nil {
				t.Fatal(werr)
			}
			res := <-peerRes
			if res.err != nil || res.data != string(gcPeerBytes) {
				t.Errorf("peer read = %+v, want %q", res, gcPeerBytes)
			}
		})
	}
}

// TestGC5ErrorOmitsProcessExitedMarker checks that rejecting a special file whose path contains
// "has exited" does not include "has exited" in the FailedPrecondition message, which clients map
// to a process-exited error.
func TestGC5ErrorOmitsProcessExitedMarker(t *testing.T) {
	ws := gcTempDir(t)
	name := "process has exited"
	fifo := filepath.Join(ws, name)
	if err := syscall.Mkfifo(fifo, 0644); err != nil {
		t.Fatal(err)
	}
	svc := NewService(Config{RootDirectory: ws, ReadBufferSize: 4096})
	for _, op := range []gcOp{gcRead, gcPlainWrite} {
		var err error
		if op.isRead() {
			err = svc.ReadFile(gcReadRequest(op, name), &gcReadStream{ctx: context.Background()})
		} else {
			err = svc.WriteFile(&scriptedWriteStream{
				ctx:  context.Background(),
				reqs: []*ateenvv1alpha.WriteFileRequest{gcWriteRequest(op, name)},
			})
		}
		st := status.Convert(err)
		if st.Code() != codes.FailedPrecondition {
			t.Errorf("%s code = %v, want FailedPrecondition (%v)", op, st.Code(), err)
		}
		if strings.Contains(st.Message(), "has exited") {
			t.Errorf("%s message %q contains %q", op, st.Message(), "has exited")
		}
	}
}
