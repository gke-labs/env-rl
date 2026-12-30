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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// wf29MaxFD returns the highest open file descriptor of the test binary.
func wf29MaxFD(t *testing.T) int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	highest := 0
	for _, e := range entries {
		if fd, err := strconv.Atoi(e.Name()); err == nil && fd > highest {
			highest = fd
		}
	}
	return highest
}

// wf29StartWithFDs runs tr.Start(opts) with exactly free file descriptors
// left to the process: it lowers RLIMIT_NOFILE to a little above the highest
// open descriptor, opens /dev/null until EMFILE, and closes free of those.
// It restores the limit and closes the fillers before it returns.
func wf29StartWithFDs(t *testing.T, tr *Tracker, opts StartOptions, orig syscall.Rlimit, free int) (*ProcessState, error) {
	lim := syscall.Rlimit{Cur: uint64(wf29MaxFD(t)) + 65, Max: orig.Max}
	if lim.Cur > orig.Cur {
		t.Skipf("RLIMIT_NOFILE soft limit %d is too low to leave headroom", orig.Cur)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		t.Skipf("cannot lower RLIMIT_NOFILE: %v", err)
	}
	var fill []int
	defer func() {
		for _, fd := range fill {
			_ = syscall.Close(fd)
		}
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &orig); err != nil {
			t.Fatalf("restoring RLIMIT_NOFILE: %v", err)
		}
	}()
	for {
		fd, err := syscall.Open("/dev/null", syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		if errors.Is(err, syscall.EMFILE) {
			break
		}
		if err != nil {
			t.Fatalf("filling the descriptor table: %v", err)
		}
		fill = append(fill, fd)
	}
	if free > len(fill) {
		t.Fatalf("only %d descriptors to free, want %d", len(fill), free)
	}
	for _, fd := range fill[len(fill)-free:] {
		_ = syscall.Close(fd)
	}
	fill = fill[:len(fill)-free]
	return tr.Start(opts)
}

// TestWF29FailedStartAtEveryFD checks WF-29 at every step of Start that opens
// a file descriptor: the stdout and stderr spool files, the stdout and stderr
// pipes, the stdin pipe, /dev/ptmx, /dev/pts/N and cmd.Start (/dev/null and
// fork/exec). For each PTY and stdin setting it runs Start with 0, 1, 2, ...
// free descriptors until Start succeeds. Each failed start must leave LogDir
// empty and the descriptor count where it was, and the start that succeeds
// must close its descriptors once the process is done. The test fails if a
// step never fails, so a change in Start that skips a step shows up. It does
// not run in parallel: it changes RLIMIT_NOFILE for the whole test binary.
func TestWF29FailedStartAtEveryFD(t *testing.T) {
	fixtures := wf29Fixtures(t)
	var orig syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &orig); err != nil {
		t.Skipf("cannot read RLIMIT_NOFILE: %v", err)
	}
	t.Cleanup(func() {
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &orig); err != nil {
			t.Errorf("restoring RLIMIT_NOFILE: %v", err)
		}
	})
	// The first start in the process probes pidfd support once and caches
	// the result. Run it now, while descriptors are free: with a full table
	// the probe fails with EMFILE and disables pidfd for the whole binary.
	if err := exec.Command("true").Run(); err != nil {
		t.Fatalf("warming up os/exec: %v", err)
	}

	common := []string{"creating stdout log", "creating stderr log", "starting process"}
	pipes := append([]string{"opening stdout pipe", "opening stderr pipe"}, common...)
	pty := append([]string{"opening /dev/ptmx", "opening /dev/pts/"}, common...)
	for _, c := range []struct {
		tty, stdin bool
		steps      []string
	}{
		{tty: false, stdin: false, steps: pipes},
		{tty: false, stdin: true, steps: append([]string{"opening stdin pipe"}, pipes...)},
		{tty: true, stdin: false, steps: pty},
		{tty: true, stdin: true, steps: pty},
	} {
		t.Run(fmt.Sprintf("tty=%v,stdin=%v", c.tty, c.stdin), func(t *testing.T) {
			// A descriptor that another goroutine closes during a start
			// raises the budget by one and can skip a step, so retry a
			// sweep that misses one.
			var missed []string
			for attempt := 0; attempt < 3; attempt++ {
				seen := wf29SweepFDs(t, fixtures, orig, c.tty, c.stdin, c.steps)
				missed = slices.DeleteFunc(slices.Clone(c.steps), func(s string) bool { return seen[s] > 0 })
				t.Logf("attempt %d: failures by step %v", attempt, seen)
				if len(missed) == 0 || t.Failed() {
					break
				}
			}
			if len(missed) > 0 {
				t.Errorf("Start never failed at %v", missed)
			}
		})
	}
}

// wf29SweepFDs runs Start with 0, 1, 2, ... free descriptors until it
// succeeds, checks each failure, and counts the failures by step.
func wf29SweepFDs(t *testing.T, fixtures string, orig syscall.Rlimit, tty, stdin bool, steps []string) map[string]int {
	logDir := t.TempDir()
	tr, err := NewTracker(DefaultConfig(logDir))
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	seen := map[string]int{}
	for free := 0; free < 32; free++ {
		fdBefore := wf29FDCount(t)
		state, err := wf29StartWithFDs(t, tr, wf29Options("ok", fixtures, tty, stdin), orig, free)
		if err == nil {
			select {
			case <-state.Done():
			case <-time.After(10 * time.Second):
				t.Fatalf("free=%d: process %s not done after 10s", free, state.ProcessID)
			}
			want := []string{state.ProcessID + ".stderr", state.ProcessID + ".stdout"}
			if got := wf29Listing(t, logDir); !slices.Equal(got, want) {
				t.Errorf("free=%d: started, LogDir = %v, want %v", free, got, want)
			}
			// reap closes the spool files after Done. Wait for them so
			// they do not close during the next sweep.
			if fdAfter := wf29WaitFDs(t, fdBefore); fdAfter > fdBefore {
				t.Errorf("free=%d: started and done, open fds = %d, want <= %d before", free, fdAfter, fdBefore)
			}
			return seen
		}
		if !errors.Is(err, syscall.EMFILE) {
			t.Errorf("free=%d: err = %v, want EMFILE", free, err)
		}
		step := "unknown"
		for _, s := range steps {
			if strings.Contains(err.Error(), s) {
				step = s
				break
			}
		}
		seen[step]++
		if got := wf29Listing(t, logDir); len(got) != 0 {
			t.Errorf("free=%d: %v left %v", free, err, got)
		}
		// A failed Start closes what it opened before it returns.
		if fdAfter := wf29FDCount(t); fdAfter > fdBefore {
			t.Errorf("free=%d: %v: open fds = %d, want <= %d before", free, err, fdAfter, fdBefore)
		}
	}
	t.Fatalf("Start failed with 0 to 31 free descriptors, last failures %v", seen)
	return nil
}
