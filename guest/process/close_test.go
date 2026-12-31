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

package process

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// wf35Pruner reports whether the prunerLoop goroutine of tr is alive. A
// goroutine trace prints the receiver, so other trackers do not count.
func wf35Pruner(tr *Tracker) bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Contains(string(buf[:n]), fmt.Sprintf("(*Tracker).prunerLoop(%p", tr))
		}
		buf = make([]byte, 2*len(buf))
	}
}

// wf35AwaitPruner waits up to 2 s for wf35Pruner(tr) to equal alive. A new
// goroutine can appear in a trace only once it has run.
func wf35AwaitPruner(tr *Tracker, alive bool) bool {
	deadline := time.Now().Add(2 * time.Second)
	for wf35Pruner(tr) != alive {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return true
}

// wf35Close calls tr.Close and returns what it panicked with, if anything.
func wf35Close(tr *Tracker) (p any) {
	defer func() { p = recover() }()
	tr.Close()
	return nil
}

// wf35Running reports whether pid is a live process that is not a zombie.
// Signal 0 succeeds on a zombie, so this reads the state in /proc instead.
func wf35Running(pid int) error {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return err
	}
	// The state follows the parenthesized command name.
	fields := strings.Fields(string(stat[strings.LastIndexByte(string(stat), ')')+1:]))
	if len(fields) == 0 || fields[0] == "Z" || fields[0] == "X" {
		return fmt.Errorf("pid %d state %v", pid, fields)
	}
	return nil
}

// TestWF35CloseTwice checks WF-35 on the smallest case: a second Close.
func TestWF35CloseTwice(t *testing.T) {
	tr, err := NewTracker(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	tr.Close()
	if p := wf35Close(tr); p != nil {
		t.Fatalf("second Close panicked: %v", p)
	}
}

// TestWF35ConcurrentFirstClose checks WF-35 under contention: 16 goroutines
// call Close at once on a new tracker. It catches a check-then-close guard
// without the race detector.
func TestWF35ConcurrentFirstClose(t *testing.T) {
	for i := range 500 {
		tr, err := NewTracker(DefaultConfig(t.TempDir()))
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				<-start
				runtime.Gosched()
				if p := wf35Close(tr); p != nil {
					t.Errorf("tracker %d: concurrent Close panicked: %v", i, p)
				}
			})
		}
		close(start)
		wg.Wait()
		if t.Failed() {
			return
		}
	}
}

// TestWF35CloseIsIdempotent checks WF-35: any number of Close calls,
// sequential or concurrent and interleaved with Start and Get, return
// without a panic, the pruner goroutine exits after the first, and Close
// leaves a running process running.
func TestWF35CloseIsIdempotent(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		// "burst" runs 1 to 32 Close calls at once, next to a Start and a Get.
		steps := rapid.SliceOfN(rapid.SampledFrom([]string{"close", "burst", "start", "get"}), 1, 12).Draw(rt, "steps")
		steps = append(steps, "close")

		logDir, err := os.MkdirTemp("", "wf35-")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = os.RemoveAll(logDir) }()
		tr, err := NewTracker(DefaultConfig(logDir))
		if err != nil {
			rt.Fatal(err)
		}
		// Without the wait, Close can run before the pruner goroutine starts.
		if rapid.Bool().Draw(rt, "awaitPruner") && !wf35AwaitPruner(tr, true) {
			rt.Fatal("no prunerLoop goroutine 2 s after NewTracker")
		}
		// long is a process that runs through the example, or nil.
		var long *ProcessState
		if rapid.Bool().Draw(rt, "long") {
			long, err = tr.Start(StartOptions{Command: []string{"sleep", "30"}})
			if err != nil {
				rt.Fatal(err)
			}
			defer func() {
				_ = tr.Signal(context.Background(), long.ProcessID, syscall.SIGKILL)
				<-long.Done()
			}()
		}

		// startGet starts true and gets it back, as a caller would after Close.
		startGet := func() error {
			p, err := tr.Start(StartOptions{Command: []string{"true"}})
			if err != nil {
				return fmt.Errorf("Start: %w", err)
			}
			if got, err := tr.Get(p.ProcessID); err != nil || got != p {
				return fmt.Errorf("Get(%s) = %p, %v, want %p", p.ProcessID, got, err, p)
			}
			<-p.Done()
			return nil
		}

		closes := 0
		for i, step := range steps {
			switch step {
			case "close":
				if p := wf35Close(tr); p != nil {
					rt.Fatalf("step %d: Close call %d panicked: %v", i, closes+1, p)
				}
				closes++
			case "burst":
				n := rapid.IntRange(1, 32).Draw(rt, fmt.Sprintf("burst%d", i))
				panics := make([]any, n)
				var opErr error
				var wg sync.WaitGroup
				start := make(chan struct{})
				for j := range n {
					wg.Go(func() {
						<-start
						runtime.Gosched()
						panics[j] = wf35Close(tr)
					})
				}
				wg.Go(func() {
					<-start
					opErr = startGet()
				})
				close(start)
				wg.Wait()
				for j, p := range panics {
					if p != nil {
						rt.Fatalf("step %d: concurrent Close %d of %d (after %d before) panicked: %v", i, j+1, n, closes, p)
					}
				}
				if opErr != nil {
					rt.Fatalf("step %d: next to %d Close calls: %v", i, n, opErr)
				}
				closes += n
			case "start":
				if err := startGet(); err != nil {
					rt.Fatalf("step %d: %v", i, err)
				}
			case "get":
				if long == nil {
					if _, err := tr.Get("proc-wf35-missing"); err == nil {
						rt.Fatalf("step %d: Get of an unknown ID succeeded", i)
					}
				} else if got, err := tr.Get(long.ProcessID); err != nil || got != long {
					rt.Fatalf("step %d: Get(%s) = %p, %v, want %p", i, long.ProcessID, got, err, long)
				}
			}
			if closes == 0 {
				continue
			}
			if !wf35AwaitPruner(tr, false) {
				rt.Fatalf("step %d: prunerLoop still runs 2 s after %d Close calls", i, closes)
			}
			if long != nil {
				if err := wf35Running(long.Pid); err != nil {
					rt.Fatalf("step %d: after %d Close calls, sleep 30 is not running: %v", i, closes, err)
				}
			}
		}

		if long == nil {
			return
		}
		if got, err := tr.Get(long.ProcessID); err != nil || got.Exited() {
			rt.Fatalf("after %d Close calls, Get(sleep 30) = %v, exited, want running", closes, err)
		}
	})
}
