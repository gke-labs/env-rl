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
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// wf29Start is one generated StartOptions and whether Start must fail.
type wf29Start struct {
	kind string
	opts StartOptions
}

// wf29Kinds are the ways a start can go, all but "ok" failing in Start.
var wf29Kinds = []string{"ok", "missing-binary", "missing-cwd", "cwd-is-file", "not-executable", "empty"}

// wf29Options builds the StartOptions of a kind. fixtures holds a regular,
// non-executable file outside LogDir.
func wf29Options(kind, fixtures string, tty, stdin bool) StartOptions {
	opts := StartOptions{Command: []string{"true"}, Stdin: stdin}
	if tty {
		opts.TTY = &TTYOptions{Rows: 24, Cols: 80}
	}
	file := filepath.Join(fixtures, "plain")
	switch kind {
	case "missing-binary":
		opts.Command = []string{"wf29-no-such-binary"}
	case "missing-cwd":
		opts.Cwd = filepath.Join(fixtures, "missing")
	case "cwd-is-file":
		opts.Cwd = file
	case "not-executable":
		opts.Command = []string{file}
	case "empty":
		opts.Command = nil
	}
	return opts
}

// wf29Fixtures makes a directory with the non-executable file "plain".
func wf29Fixtures(t testing.TB) string {
	dir, err := os.MkdirTemp("", "wf29-fixtures-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.WriteFile(filepath.Join(dir, "plain"), []byte("echo hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// wf29Listing returns the sorted names in dir.
func wf29Listing(t interface{ Fatal(...any) }, dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// wf29FDCount returns the number of open file descriptors of the test binary.
func wf29FDCount(t interface{ Fatal(...any) }) int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	return len(entries)
}

// TestWF29FailedStartLeavesNoSpool checks WF-29: for any sequence of starts,
// some failing (missing binary, missing or non-directory cwd, non-executable
// file, empty command, PTY on or off, stdin on or off), LogDir holds exactly
// {<id>.stdout, <id>.stderr} for the processes Get knows after every call, and
// a failed call leaves no file. Pruning is off, so Get knows every process
// that started. Once every process is done and the tracker is closed, the
// test binary holds no more file descriptors than before.
func TestWF29FailedStartLeavesNoSpool(t *testing.T) {
	fixtures := wf29Fixtures(t)
	rapid.Check(t, func(rt *rapid.T) {
		starts := rapid.SliceOfN(rapid.Custom(func(rt *rapid.T) wf29Start {
			kind := rapid.SampledFrom(wf29Kinds).Draw(rt, "kind")
			tty := rapid.Bool().Draw(rt, "tty")
			stdin := rapid.Bool().Draw(rt, "stdin")
			return wf29Start{kind: kind, opts: wf29Options(kind, fixtures, tty, stdin)}
		}), 1, 6).Draw(rt, "starts")

		logDir, err := os.MkdirTemp("", "wf29-logs-")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = os.RemoveAll(logDir) }()

		fdBefore := wf29FDCount(rt)
		cfg := DefaultConfig(logDir)
		cfg.MaxConcurrentProcesses = 0
		cfg.RetentionPeriod = 0
		cfg.MaxRetainedProcesses = 0
		tracker, err := NewTracker(cfg)
		if err != nil {
			rt.Fatal(err)
		}

		var started []*ProcessState
		var want []string
		for i, s := range starts {
			state, err := tracker.Start(s.opts)
			if (s.kind == "ok") != (err == nil) {
				tracker.Close()
				rt.Fatalf("start %d (%s, tty=%v, stdin=%v): err = %v", i, s.kind, s.opts.TTY != nil, s.opts.Stdin, err)
			}
			if err == nil {
				started = append(started, state)
				want = append(want, state.ProcessID+".stderr", state.ProcessID+".stdout")
			}
			for _, p := range started {
				if _, err := tracker.Get(p.ProcessID); err != nil {
					tracker.Close()
					rt.Fatalf("after start %d: Get(%s) = %v", i, p.ProcessID, err)
				}
			}
			slices.Sort(want)
			if got := wf29Listing(rt, logDir); !slices.Equal(got, want) {
				tracker.Close()
				rt.Fatalf("after start %d (%s, tty=%v, stdin=%v): LogDir = %v, want %v", i, s.kind, s.opts.TTY != nil, s.opts.Stdin, got, want)
			}
		}

		for _, p := range started {
			select {
			case <-p.Done():
			case <-time.After(10 * time.Second):
				tracker.Close()
				rt.Fatalf("process %s not done after 10s", p.ProcessID)
			}
		}
		tracker.Close()

		deadline := time.Now().Add(5 * time.Second)
		for {
			fdAfter := wf29FDCount(rt)
			if fdAfter <= fdBefore {
				break
			}
			if time.Now().After(deadline) {
				rt.Fatalf("open fds = %d after all processes are done, want <= %d before", fdAfter, fdBefore)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

// TestWF29FailedStartExamples pins the counterexamples that found WF-29's bug:
// each failing start, with and without a PTY, leaves LogDir empty.
func TestWF29FailedStartExamples(t *testing.T) {
	fixtures := wf29Fixtures(t)
	for _, kind := range wf29Kinds[1:] {
		for _, tty := range []bool{false, true} {
			logDir := t.TempDir()
			tracker, err := NewTracker(DefaultConfig(logDir))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tracker.Start(wf29Options(kind, fixtures, tty, false)); err == nil {
				t.Errorf("%s tty=%v: Start succeeded, want error", kind, tty)
			}
			tracker.Close()
			if got := wf29Listing(t, logDir); len(got) != 0 {
				t.Errorf("%s tty=%v: LogDir = %v, want empty", kind, tty, got)
			}
		}
	}
}
