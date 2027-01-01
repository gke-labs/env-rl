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
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"pgregory.net/rapid"
)

// gcSwapper swaps the directory root/d with a symlink to outside. It keeps a
// symlink root/d.real -> outside and exchanges the two names atomically with
// RENAME_EXCHANGE, so d is always either the real directory or the symlink,
// and the real directory is d.real (still in the root) while swapped.
type gcSwapper struct {
	root    string
	mu      sync.Mutex
	swapped bool
}

func newGCSwapper(root, outside string) (*gcSwapper, error) {
	if err := os.Mkdir(filepath.Join(root, "d"), 0755); err != nil {
		return nil, err
	}
	if err := os.Symlink(outside, filepath.Join(root, "d.real")); err != nil {
		return nil, err
	}
	return &gcSwapper{root: root}, nil
}

func (s *gcSwapper) set(swapped bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.swapped == swapped {
		return nil
	}
	if err := unix.Renameat2(unix.AT_FDCWD, filepath.Join(s.root, "d"),
		unix.AT_FDCWD, filepath.Join(s.root, "d.real"), unix.RENAME_EXCHANGE); err != nil {
		return err
	}
	s.swapped = swapped
	return nil
}

func (s *gcSwapper) toggle() error {
	s.mu.Lock()
	want := !s.swapped
	s.mu.Unlock()
	return s.set(want)
}

func (s *gcSwapper) isSwapped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.swapped
}

// gcTempEntries lists every .sha256-* or .sha256-mode-* entry under dir
// without following symlinks.
func gcTempEntries(t interface {
	Helper()
	Fatalf(string, ...any)
}, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(d.Name(), ".sha256-") {
			out = append(out, p)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%q): %v", dir, err)
	}
	return out
}

type gcCallKind int

const (
	gcPlain gcCallKind = iota
	gcOffset
	gcStagedMatch
	gcStagedMismatch
	gcStagedStreamError
	gcReadWithMode
	gcNumKinds
)

func (k gcCallKind) String() string {
	return [...]string{"plain", "offset", "staged-match", "staged-mismatch", "staged-stream-error", "read-with-mode"}[k]
}

func (k gcCallKind) staged() bool {
	return k == gcStagedMatch || k == gcStagedMismatch || k == gcStagedStreamError
}

// gcWriteRequests builds the messages of a WriteFile call of kind k to d/x.
func gcWriteRequests(k gcCallKind, chunks [][]byte, offset int64, mode uint32) []*ateenvv1alpha.WriteFileRequest {
	var all []byte
	for _, c := range chunks {
		all = append(all, c...)
	}
	first := &ateenvv1alpha.WriteFileRequest{Path: "d/x", Chunk: chunks[0], Mode: mode}
	switch k {
	case gcOffset:
		first.SeekOffset = offset
	case gcStagedMatch, gcStagedStreamError:
		first.ExpectedSha256 = sha256Hex(all)
	case gcStagedMismatch:
		first.ExpectedSha256 = sha256Hex(append(all, 'x'))
	}
	reqs := []*ateenvv1alpha.WriteFileRequest{first}
	for _, c := range chunks[1:] {
		reqs = append(reqs, &ateenvv1alpha.WriteFileRequest{Chunk: c})
	}
	return reqs
}

// gc4Reach counts the cases that reach the paths GC-4 is about, so that a
// review can check generator reach.
type gc4Reach struct {
	cases, loopCases, indexCases atomic.Int64
	stagedCalls, stagedFailed    atomic.Int64
	// Index mode: a .sha256-* entry was in d when call 0 swapped it, and
	// call 0 returned while d was still swapped. Mid-stream counts the
	// failures whose swap came before the last message.
	indexSwappedAtFailure, indexSwappedAtSuccess, indexSwappedMidStreamFailure atomic.Int64
	// Index mode, call 0 is a matching staged write whose target was made a
	// non-empty directory before EOF, and the call failed.
	renameBlockedFailure atomic.Int64
	// Cases that make applyProcessUmask probe (no Umask source) in which a
	// matching staged write returned OK.
	probeStagedSuccess atomic.Int64
}

// TestGC4SymlinkSwapLeavesNoTempFileProperty checks GC-4: with RootDirectory
// set, for 1 to 4 concurrent plain, offset, or staged WriteFile calls or
// ReadFile calls with mode to d/x while d is swapped for a symlink to outside
// (in a loop, or between two messages of a staged write), no .sha256-* or
// .sha256-mode-* entry remains under the root or under outside after the last
// call returns and the swap is undone.
func TestGC4SymlinkSwapLeavesNoTempFileProperty(t *testing.T) {
	var reach gc4Reach
	rapid.Check(t, func(rt *rapid.T) { checkGC4(rt, &reach) })
	t.Logf("GC-4 reach: cases=%d loop=%d index=%d staged=%d stagedFailed=%d "+
		"indexSwappedAtFailure=%d indexSwappedAtSuccess=%d indexSwappedMidStreamFailure=%d "+
		"renameBlockedFailure=%d probeStagedSuccess=%d",
		reach.cases.Load(), reach.loopCases.Load(), reach.indexCases.Load(),
		reach.stagedCalls.Load(), reach.stagedFailed.Load(),
		reach.indexSwappedAtFailure.Load(), reach.indexSwappedAtSuccess.Load(),
		reach.indexSwappedMidStreamFailure.Load(), reach.renameBlockedFailure.Load(),
		reach.probeStagedSuccess.Load())
	if t.Failed() {
		return
	}
	if reach.indexSwappedAtFailure.Load() == 0 {
		t.Errorf("generator never failed a staged write after its temp file existed and its parent was swapped")
	}
	// The rarer cases fire in about 5% of cases each, so they are required
	// only in runs of at least 500 cases (for example -rapid.checks=2000).
	if reach.cases.Load() < 500 {
		return
	}
	for name, n := range map[string]int64{
		"completed a staged write after its temp file existed and its parent was swapped": reach.indexSwappedAtSuccess.Load(),
		"failed a staged write whose rename was blocked":                                  reach.renameBlockedFailure.Load(),
		"completed a staged write that ran the umask probe":                               reach.probeStagedSuccess.Load(),
	} {
		if n == 0 {
			t.Errorf("generator never %s", name)
		}
	}
}

type gcCall struct {
	kind gcCallKind
	ws   *scriptedWriteStream
	data []byte
	err  error
	// swappedAtReturn records whether d was swapped when the call returned.
	swappedAtReturn bool
	// tempBeforeSwap records whether d held a .sha256-* entry when the call
	// swapped it (index mode only).
	tempBeforeSwap bool
	// renameBlocked records whether the test made x a non-empty directory
	// before EOF (index mode only).
	renameBlocked bool
}

func checkGC4(rt *rapid.T, reach *gc4Reach) {
	base, err := os.MkdirTemp("", "gc4-")
	if err != nil {
		rt.Fatal(err)
	}
	defer os.RemoveAll(base)
	root := filepath.Join(base, "workspace")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{root, outside} {
		if err := os.Mkdir(d, 0755); err != nil {
			rt.Fatal(err)
		}
	}
	sw, err := newGCSwapper(root, outside)
	if err != nil {
		rt.Fatal(err)
	}
	svc := NewService(Config{RootDirectory: root})
	// Without a Umask source, applyProcessUmask runs the .sha256-mode-*
	// probe, as on gVisor.
	probe := rapid.Bool().Draw(rt, "probe")
	if probe {
		svc.procStatusPath = filepath.Join(base, "no-proc-status")
	}
	reach.cases.Add(1)

	n := rapid.IntRange(1, 4).Draw(rt, "calls")
	loop := rapid.Bool().Draw(rt, "loopSwap")
	calls := make([]*gcCall, n)
	for i := range calls {
		kind := gcCallKind(rapid.IntRange(0, int(gcNumKinds)-1).Draw(rt, "kind"))
		if i == 0 && !loop {
			// Call 0 drives the swap at its message indexes, so it is a
			// staged write.
			kind = gcCallKind(rapid.IntRange(int(gcStagedMatch), int(gcStagedStreamError)).Draw(rt, "indexKind"))
		}
		c := &gcCall{kind: kind}
		if kind != gcReadWithMode {
			chunks := rapid.SliceOfN(rapid.SliceOfN(rapid.Byte(), 0, 16), 1, 4).Draw(rt, "chunks")
			offset := int64(rapid.IntRange(1, 8).Draw(rt, "offset"))
			mode := rapid.SampledFrom([]uint32{0, 0600, 0644, 0755}).Draw(rt, "mode")
			c.ws = &scriptedWriteStream{ctx: context.Background(), reqs: gcWriteRequests(kind, chunks, offset, mode)}
			for _, ch := range chunks {
				c.data = append(c.data, ch...)
			}
			if kind == gcStagedStreamError {
				c.ws.recvErr = status.Error(codes.Canceled, "client canceled")
			}
		}
		calls[i] = c
	}

	// In index mode, call 0 swaps before message swapAt and undoes the swap
	// before message undoAt, or after it returns when undoAt is -1. Index
	// len(reqs) is the Recv that returns io.EOF or the stream error.
	swapAt, undoAt := -1, -1
	if loop {
		reach.loopCases.Add(1)
	} else {
		reach.indexCases.Add(1)
		last := len(calls[0].ws.reqs)
		swapAt = rapid.IntRange(0, last).Draw(rt, "swapAt")
		if swapAt < last && rapid.Bool().Draw(rt, "undoDuringStream") {
			undoAt = rapid.IntRange(swapAt+1, last).Draw(rt, "undoAt")
		}
		// With blockRename, x in the real directory becomes a non-empty
		// directory just before EOF, so the rename of call 0 fails.
		blockRename := rapid.Bool().Draw(rt, "blockRename")
		calls[0].ws.onRecv = func(idx int) error {
			if idx == swapAt {
				if left := gcTempEntries(rt, filepath.Join(root, "d")); len(left) != 0 {
					calls[0].tempBeforeSwap = true
				}
				if err := sw.set(true); err != nil {
					return err
				}
			}
			if idx == undoAt {
				if err := sw.set(false); err != nil {
					return err
				}
			}
			if blockRename && idx == last {
				realDir := filepath.Join(root, "d")
				if sw.isSwapped() {
					realDir = filepath.Join(root, "d.real")
				}
				// A concurrent call may have created x as a file.
				if err := os.Remove(filepath.Join(realDir, "x")); err != nil && !errors.Is(err, fs.ErrNotExist) {
					return err
				}
				if err := os.MkdirAll(filepath.Join(realDir, "x", "keep"), 0755); err != nil {
					return err
				}
				calls[0].renameBlocked = true
			}
			return nil
		}
	}

	stop := make(chan struct{})
	swapDone := make(chan error, 1)
	go func() {
		for loop {
			select {
			case <-stop:
				swapDone <- nil
				return
			default:
			}
			if err := sw.toggle(); err != nil {
				swapDone <- err
				return
			}
			runtime.Gosched()
		}
		swapDone <- nil
	}()

	var wg sync.WaitGroup
	for _, c := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if c.kind == gcReadWithMode {
				c.err = svc.ReadFile(&ateenvv1alpha.ReadFileRequest{Path: "d/x", Mode: 0644},
					&failingReadStream{ctx: context.Background(), failAfter: 1 << 30})
			} else {
				c.err = svc.WriteFile(c.ws)
			}
			c.swappedAtReturn = sw.isSwapped()
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		close(stop)
		rt.Fatalf("calls did not return within 10s")
	}
	close(stop)
	if err := <-swapDone; err != nil {
		rt.Fatalf("swap loop: %v", err)
	}
	if err := sw.set(false); err != nil {
		rt.Fatalf("undo swap: %v", err)
	}

	codesSeen := make([]string, n)
	for i, c := range calls {
		codesSeen[i] = status.Code(c.err).String()
		if !c.kind.staged() {
			continue
		}
		reach.stagedCalls.Add(1)
		if c.err != nil {
			reach.stagedFailed.Add(1)
		}
		if probe && c.kind == gcStagedMatch && c.err == nil {
			reach.probeStagedSuccess.Add(1)
		}
		if i == 0 && c.renameBlocked && c.kind == gcStagedMatch && c.err != nil {
			reach.renameBlockedFailure.Add(1)
		}
		if i == 0 && c.tempBeforeSwap && c.swappedAtReturn {
			if c.err != nil {
				reach.indexSwappedAtFailure.Add(1)
				if swapAt < len(c.ws.reqs) {
					reach.indexSwappedMidStreamFailure.Add(1)
				}
			} else {
				reach.indexSwappedAtSuccess.Add(1)
			}
		}
	}

	for _, dir := range []string{root, outside} {
		if left := gcTempEntries(rt, dir); len(left) != 0 {
			kinds := make([]gcCallKind, n)
			for i, c := range calls {
				kinds[i] = c.kind
			}
			rt.Fatalf("temp entries left under %s: %v (kinds=%v codes=%v swapAt=%d undoAt=%d)",
				dir, left, kinds, codesSeen, swapAt, undoAt)
		}
	}
	// A matching staged write of call 0 that returned OK with d swapped from
	// after its temp file existed until it returned lands in the directory
	// that was d when it began, now back at d. A concurrent matching staged
	// write that also returned OK may have renamed over it.
	c0 := calls[0]
	if loop || c0.kind != gcStagedMatch || c0.err != nil || !c0.tempBeforeSwap || !c0.swappedAtReturn || c0.renameBlocked {
		return
	}
	got, err := os.ReadFile(filepath.Join(root, "d", "x"))
	if err != nil {
		rt.Fatalf("read d/x after swapped write: %v", err)
	}
	landed := false
	for _, c := range calls {
		if c.kind == gcStagedMatch && c.err == nil && bytes.Equal(got, c.data) {
			landed = true
		}
	}
	if !landed {
		rt.Fatalf("d/x = %q after a swapped staged write of %q (codes=%v)", got, c0.data, codesSeen)
	}
	if _, err := os.Lstat(filepath.Join(outside, "x")); !errors.Is(err, fs.ErrNotExist) {
		rt.Fatalf("outside/x exists after a swapped staged write (Lstat err=%v)", err)
	}
}

// TestGC4FailedRenameAfterSwapLeavesNoTempFile checks GC-4 for a staged write
// whose rename fails after its parent d was swapped for a symlink to outside:
// before EOF the target in the real directory becomes a non-empty directory,
// the call fails, and no temp entry remains after the swap is undone.
func TestGC4FailedRenameAfterSwapLeavesNoTempFile(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "workspace")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{root, outside} {
		if err := os.Mkdir(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	sw, err := newGCSwapper(root, outside)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("payload")
	ws := &scriptedWriteStream{
		ctx: context.Background(),
		reqs: []*ateenvv1alpha.WriteFileRequest{
			{Path: "d/x", ExpectedSha256: sha256Hex(data), Chunk: data[:3]},
			{Chunk: data[3:]},
		},
		onRecv: func(idx int) error {
			switch idx {
			case 1:
				return sw.set(true)
			case 2:
				// d.real is the real directory while swapped.
				return os.MkdirAll(filepath.Join(root, "d.real", "x", "keep"), 0755)
			}
			return nil
		},
	}
	writeErr := NewService(Config{RootDirectory: root}).WriteFile(ws)
	if writeErr == nil {
		t.Fatalf("WriteFile onto a non-empty directory succeeded")
	}
	if err := sw.set(false); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{root, outside} {
		if left := gcTempEntries(t, dir); len(left) != 0 {
			t.Errorf("temp entries left under %s: %v (err=%v)", dir, left, writeErr)
		}
	}
}

// TestGC4ModeProbeLeavesNoFileAfterSwap checks GC-4 for the umask probe that a
// staged write runs when /proc/self/status omits Umask: given a handle on d
// opened before d is swapped for a symlink to outside, probeModeWithUmask
// returns the mode a direct create gives and leaves no .sha256-mode-* entry
// under the root or under outside after the swap is undone.
func TestGC4ModeProbeLeavesNoFileAfterSwap(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "workspace")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{root, outside} {
		if err := os.Mkdir(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	sw, err := newGCSwapper(root, outside)
	if err != nil {
		t.Fatal(err)
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	dir, err := r.OpenRoot("d")
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if err := sw.set(true); err != nil {
		t.Fatal(err)
	}
	got, probeErr := probeModeWithUmask(dir, 0755)
	if err := sw.set(false); err != nil {
		t.Fatal(err)
	}
	if probeErr != nil {
		t.Fatalf("probeModeWithUmask after swap: %v", probeErr)
	}
	if want := directCreateMode(t, 0755); got != want {
		t.Errorf("probeModeWithUmask after swap = %04o, want %04o", got, want)
	}
	for _, d := range []string{root, outside} {
		if left := gcTempEntries(t, d); len(left) != 0 {
			t.Errorf("probe entries left under %s: %v", d, left)
		}
	}
}

// TestGC4SwappedParentWriteLandsInOriginalDirectory checks GC-4 for a staged
// write whose parent d is swapped for a symlink to outside after the first
// message and stays swapped past EOF: the call returns OK, its data is at x in
// the directory that was d when it began, nothing is at outside/x, and no
// temp entry remains after the swap is undone.
func TestGC4SwappedParentWriteLandsInOriginalDirectory(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "workspace")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{root, outside} {
		if err := os.Mkdir(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	sw, err := newGCSwapper(root, outside)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("payload")
	ws := &scriptedWriteStream{
		ctx: context.Background(),
		reqs: []*ateenvv1alpha.WriteFileRequest{
			{Path: "d/x", ExpectedSha256: sha256Hex(data), Chunk: data[:3]},
			{Chunk: data[3:]},
		},
		onRecv: func(idx int) error {
			if idx == 1 {
				return sw.set(true)
			}
			return nil
		},
	}
	if err := NewService(Config{RootDirectory: root}).WriteFile(ws); err != nil {
		t.Fatalf("WriteFile with parent swapped after the first message: %v", err)
	}
	if err := sw.set(false); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "d", "x")); err != nil || !bytes.Equal(got, data) {
		t.Errorf("d/x = %q, %v; want %q", got, err, data)
	}
	if _, err := os.Lstat(filepath.Join(outside, "x")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("outside/x exists (Lstat err=%v)", err)
	}
	for _, d := range []string{root, outside} {
		if left := gcTempEntries(t, d); len(left) != 0 {
			t.Errorf("temp entries left under %s: %v", d, left)
		}
	}
}

// TestGC4FIFOSwapDoesNotBlock checks GC-4: openDirAt and staged WriteFile calls
// fail fast instead of blocking forever when the parent directory d is a FIFO
// or is swapped with a FIFO via RENAME_EXCHANGE, both with and without
// RootDirectory.
func TestGC4FIFOSwapDoesNotBlock(t *testing.T) {
	runBounded := func(t *testing.T, timeout time.Duration, fifoPath string, fn func() error) (error, bool) {
		t.Helper()
		ch := make(chan error, 1)
		go func() {
			ch <- fn()
		}()
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case err := <-ch:
			return err, true
		case <-timer.C:
			// Unblock an open(O_RDONLY) stuck on fifoPath so the goroutine can exit.
			if fd, err := unix.Open(fifoPath, unix.O_WRONLY|unix.O_NONBLOCK, 0); err == nil {
				_ = unix.Close(fd)
			}
			return nil, false
		}
	}

	for _, withRoot := range []bool{true, false} {
		name := "without-root"
		if withRoot {
			name = "with-root"
		}
		t.Run(name+"/direct-fifo", func(t *testing.T) {
			rootDir := t.TempDir()
			fifoPath := filepath.Join(rootDir, "d")
			if err := unix.Mkfifo(fifoPath, 0600); err != nil {
				t.Fatalf("Mkfifo: %v", err)
			}
			var r *os.Root
			target := fifoPath
			if withRoot {
				var err error
				r, err = os.OpenRoot(rootDir)
				if err != nil {
					t.Fatalf("OpenRoot: %v", err)
				}
				defer r.Close()
				target = "d"
			}
			err, ok := runBounded(t, time.Second, fifoPath, func() error {
				dir, openErr := openDirAt(r, target)
				if dir != nil {
					_ = dir.Close()
				}
				return openErr
			})
			if !ok {
				t.Fatalf("openDirAt(%v, %q) blocked on FIFO", withRoot, target)
			}
			if err == nil {
				t.Fatalf("openDirAt(%v, %q) on FIFO succeeded, want error", withRoot, target)
			}
		})

		t.Run(name+"/swap-loop", func(t *testing.T) {
			rootDir := t.TempDir()
			dPath := filepath.Join(rootDir, "d")
			fifoPath := filepath.Join(rootDir, "d.fifo")
			if err := os.Mkdir(dPath, 0755); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			if err := unix.Mkfifo(fifoPath, 0600); err != nil {
				t.Fatalf("Mkfifo: %v", err)
			}

			var cfg Config
			reqPath := filepath.Join(dPath, "x")
			if withRoot {
				cfg.RootDirectory = rootDir
				reqPath = "d/x"
			}
			svc := NewService(cfg)
			data := []byte("payload")
			sum := sha256Hex(data)

			stop := make(chan struct{})
			swapErrCh := make(chan error, 1)
			go func() {
				for {
					select {
					case <-stop:
						swapErrCh <- nil
						return
					default:
					}
					if err := unix.Renameat2(unix.AT_FDCWD, dPath, unix.AT_FDCWD, fifoPath, unix.RENAME_EXCHANGE); err != nil {
						swapErrCh <- err
						return
					}
					runtime.Gosched()
				}
			}()

			const writes = 500
			_, ok := runBounded(t, 5*time.Second, dPath, func() error {
				for range writes {
					ws := &scriptedWriteStream{
						ctx: context.Background(),
						reqs: []*ateenvv1alpha.WriteFileRequest{
							{Path: reqPath, ExpectedSha256: sum, Chunk: data},
						},
					}
					_ = svc.WriteFile(ws)
				}
				return nil
			})
			close(stop)
			if swapErr := <-swapErrCh; swapErr != nil {
				t.Fatalf("Renameat2 swap loop: %v", swapErr)
			}
			if !ok {
				// Also try unblocking fifoPath in case the swap left the FIFO there.
				if fd, err := unix.Open(fifoPath, unix.O_WRONLY|unix.O_NONBLOCK, 0); err == nil {
					_ = unix.Close(fd)
				}
				t.Fatalf("staged WriteFile blocked while swapping d and a FIFO")
			}
			info, err := os.Lstat(dPath)
			if err != nil {
				t.Fatalf("Lstat(%q): %v", dPath, err)
			}
			if !info.IsDir() {
				if err := unix.Renameat2(unix.AT_FDCWD, dPath, unix.AT_FDCWD, fifoPath, unix.RENAME_EXCHANGE); err != nil {
					t.Fatalf("restore d directory: %v", err)
				}
			}
			if left := gcTempEntries(t, rootDir); len(left) != 0 {
				t.Errorf("temp entries left under %s: %v", rootDir, left)
			}
		})
	}
}
