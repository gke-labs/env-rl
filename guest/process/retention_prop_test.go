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
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"pgregory.net/rapid"
)

// wf31Proc is the test's model of one started process.
type wf31Proc struct {
	state            *ProcessState
	wantOut, wantErr int // bytes the command writes to stdout and stderr
}

// wf31Harness drives a tracker and checks WF-31 after each step.
type wf31Harness struct {
	tracker *Tracker
	dir     string
	max     int
	maxConc int
	procs   []*wf31Proc
}

func (h *wf31Harness) live() []*wf31Proc {
	var live []*wf31Proc
	for _, p := range h.procs {
		select {
		case <-p.state.Done():
		default:
			live = append(live, p)
		}
	}
	return live
}

// start starts cmd. A refusal is allowed only when the model counts
// MaxConcurrentProcesses processes whose Done is open.
func (h *wf31Harness) start(rt *rapid.T, cmd []string, wantOut, wantErr int) *wf31Proc {
	live := len(h.live())
	state, err := h.tracker.Start(StartOptions{Command: cmd, Timeout: 30 * time.Second})
	if errors.Is(err, ErrTooManyProcesses) {
		if live < h.maxConc {
			rt.Fatalf("Start refused with %d of %d processes live: %v", live, h.maxConc, err)
		}
		return nil
	}
	if err != nil {
		rt.Fatalf("Start(%q): %v", cmd, err)
	}
	p := &wf31Proc{state: state, wantOut: wantOut, wantErr: wantErr}
	h.procs = append(h.procs, p)
	h.check(rt)
	return p
}

// wait waits for Done of p and checks the bounds right after it.
func (h *wf31Harness) wait(rt *rapid.T, p *wf31Proc) {
	select {
	case <-p.state.Done():
	case <-time.After(10 * time.Second):
		rt.Fatalf("process %s did not finish", p.state.ProcessID)
	}
	h.check(rt)
}

func recordedAtOf(p *wf31Proc) time.Time {
	p.state.mu.RLock()
	defer p.state.mu.RUnlock()
	return p.state.recordedAt
}

// check asserts WF-31 at this point: among the started processes that have
// exited, the tracker holds the newest min(max, exited) ones by recordedAt
// and their spools, none of the others, and LogDir holds at most
// 2*(max+active) files. It holds t.mu so that no exit lands mid-check.
func (h *wf31Harness) check(rt *rapid.T) {
	active := len(h.live()) // before ReadDir: active only shrinks
	h.tracker.mu.RLock()
	defer h.tracker.mu.RUnlock()
	var kept, gone []*wf31Proc
	for _, p := range h.procs {
		if !p.state.Exited() {
			continue
		}
		if _, ok := h.tracker.processes[p.state.ProcessID]; ok {
			kept = append(kept, p)
		} else {
			gone = append(gone, p)
		}
	}
	if want := min(h.max, len(kept)+len(gone)); len(kept) != want {
		rt.Fatalf("tracker holds %d exited processes of %d, want %d (MaxRetainedProcesses %d)", len(kept), len(kept)+len(gone), want, h.max)
	}
	for _, k := range kept {
		for _, g := range gone {
			if recordedAtOf(g).After(recordedAtOf(k)) {
				rt.Fatalf("evicted %s recorded at %v but kept older %s recorded at %v", g.state.ProcessID, recordedAtOf(g), k.state.ProcessID, recordedAtOf(k))
			}
		}
		for _, path := range []string{k.state.StdoutPath, k.state.StderrPath} {
			if _, err := os.Stat(path); err != nil {
				rt.Fatalf("spool of kept %s: %v", k.state.ProcessID, err)
			}
		}
	}
	for _, g := range gone {
		for _, path := range []string{g.state.StdoutPath, g.state.StderrPath} {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				rt.Fatalf("spool of evicted %s: stat = %v, want ErrNotExist", g.state.ProcessID, err)
			}
		}
	}
	entries, err := os.ReadDir(h.dir)
	if err != nil {
		rt.Fatal(err)
	}
	if limit := 2 * (h.max + active); len(entries) > limit {
		rt.Fatalf("LogDir holds %d files, want at most 2*(%d+%d) = %d", len(entries), h.max, active, limit)
	}
	if limit := h.max + active; len(h.tracker.processes) > limit {
		rt.Fatalf("tracker holds %d processes, want at most %d+%d", len(h.tracker.processes), h.max, active)
	}
}

// stream reads the output of p with follow=false. When evict is true, it
// starts and waits for `true` processes during the first Send, up to max, so
// that p, if exited, is evicted while the stream is open. A stream either
// fails NotFound once p is gone, or sends all of the output of p before the
// exit, or (p running) a prefix and no exit (RS-48).
func (h *wf31Harness) stream(rt *rapid.T, p *wf31Proc, evict bool) {
	s := &hookStream{ctx: context.Background()}
	s.onSend = func() {
		if !evict || len(s.got) != 1 {
			return
		}
		for range h.max {
			if len(h.live()) >= h.maxConc {
				return
			}
			if q := h.start(rt, []string{"true"}, 0, 0); q != nil {
				h.wait(rt, q)
			}
		}
	}
	err := NewService(h.tracker).StreamProcessOutput(&ateenvv1alpha.StreamProcessOutputRequest{ProcessId: p.state.ProcessID}, s)
	var out, errOut int
	var exits int
	for i, msg := range s.got {
		switch o := msg.GetOutput().(type) {
		case *ateenvv1alpha.ProcessOutput_Stdout:
			out += len(o.Stdout)
		case *ateenvv1alpha.ProcessOutput_Stderr:
			errOut += len(o.Stderr)
		case *ateenvv1alpha.ProcessOutput_Exit:
			exits++
			if i != len(s.got)-1 {
				rt.Fatalf("stream of %s sent the exit before other messages", p.state.ProcessID)
			}
		}
	}
	switch {
	case status.Code(err) == codes.NotFound:
		if _, gerr := h.tracker.Get(p.state.ProcessID); !errors.Is(gerr, ErrNotFound) {
			rt.Fatalf("stream of %s failed NotFound but Get = %v", p.state.ProcessID, gerr)
		}
		if exits != 0 {
			rt.Fatalf("stream of %s sent an exit and failed NotFound", p.state.ProcessID)
		}
	case err != nil:
		rt.Fatalf("stream of %s: %v", p.state.ProcessID, err)
	case exits == 1:
		if out != p.wantOut || errOut != p.wantErr {
			rt.Fatalf("stream of %s sent %d/%d bytes and the exit, want %d/%d", p.state.ProcessID, out, errOut, p.wantOut, p.wantErr)
		}
	default:
		if out > p.wantOut || errOut > p.wantErr {
			rt.Fatalf("stream of running %s sent %d/%d bytes, want at most %d/%d", p.state.ProcessID, out, errOut, p.wantOut, p.wantErr)
		}
	}
	h.check(rt)
}

// TestWF31RetentionBoundIsContinuous checks WF-31: for any sequence of
// starts, exits, waits, streams and prunes, at each step the tracker holds the
// newest MaxRetainedProcesses exited processes and LogDir at most
// 2*(MaxRetainedProcesses + active) spool files, without waiting for the
// pruner's tick. A stream open on an evicted process keeps RS-48.
func TestWF31RetentionBoundIsContinuous(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		dir, err := os.MkdirTemp(t.TempDir(), "wf31-")
		if err != nil {
			rt.Fatal(err)
		}
		cfg := DefaultConfig(dir)
		cfg.MaxRetainedProcesses = rapid.IntRange(1, 6).Draw(rt, "maxRetained")
		cfg.MaxConcurrentProcesses = rapid.IntRange(1, 4).Draw(rt, "maxConcurrent")
		cfg.RetentionPeriod = time.Hour
		tracker, err := NewTracker(cfg)
		if err != nil {
			rt.Fatal(err)
		}
		h := &wf31Harness{tracker: tracker, dir: dir, max: cfg.MaxRetainedProcesses, maxConc: cfg.MaxConcurrentProcesses}
		defer func() {
			for _, p := range h.live() {
				_ = tracker.Signal(context.Background(), p.state.ProcessID, syscall.SIGKILL)
				<-p.state.Done()
			}
			tracker.Close()
			_ = os.RemoveAll(dir)
		}()

		size := rapid.OneOf(rapid.Just(0), rapid.IntRange(1, 64<<10))
		for range rapid.IntRange(5, 60).Draw(rt, "actions") {
			switch rapid.SampledFrom([]string{"start", "start", "wait", "stream", "prune"}).Draw(rt, "action") {
			case "start":
				switch rapid.SampledFrom([]string{"true", "head", "both", "sleep"}).Draw(rt, "cmd") {
				case "true":
					h.start(rt, []string{"true"}, 0, 0)
				case "head":
					k := size.Draw(rt, "k")
					h.start(rt, []string{"head", "-c", strconv.Itoa(k), "/dev/zero"}, k, 0)
				case "both":
					k1 := rapid.IntRange(1, 64<<10).Draw(rt, "k1")
					k2 := rapid.IntRange(1, 64<<10).Draw(rt, "k2")
					h.start(rt, []string{"sh", "-c", `head -c "$1" /dev/zero; head -c "$2" /dev/zero >&2`, "sh", strconv.Itoa(k1), strconv.Itoa(k2)}, k1, k2)
				case "sleep":
					d := rapid.IntRange(1, 5).Draw(rt, "sleep")
					h.start(rt, []string{"sleep", "0.0" + strconv.Itoa(d)}, 0, 0)
				}
			case "wait":
				if live := h.live(); len(live) > 0 {
					h.wait(rt, rapid.SampledFrom(live).Draw(rt, "waitFor"))
				}
			case "stream":
				if len(h.procs) > 0 {
					p := rapid.SampledFrom(h.procs).Draw(rt, "streamOf")
					h.stream(rt, p, rapid.Bool().Draw(rt, "evictDuringStream"))
				}
			case "prune":
				tracker.pruneExpired()
				h.check(rt)
			}
		}
		for _, p := range h.live() {
			h.wait(rt, p)
		}
		h.check(rt)
	})
}

// TestWF31ExitEvictsOldestWithoutPrune pins the counterexample of WF-31: with
// MaxRetainedProcesses 1, the second exit forgets the first process and
// removes its spool before Done of the second closes, with no pruner tick.
func TestWF31ExitEvictsOldestWithoutPrune(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.MaxRetainedProcesses = 1
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)
	var procs []*ProcessState
	for range 2 {
		p, err := tracker.Start(StartOptions{Command: []string{"echo", "hi"}})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-p.Done():
		case <-time.After(10 * time.Second):
			t.Fatal("process did not finish")
		}
		procs = append(procs, p)
	}
	if _, err := tracker.Get(procs[0].ProcessID); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get(first) = %v, want ErrNotFound", err)
	}
	if _, err := tracker.Get(procs[1].ProcessID); err != nil {
		t.Errorf("Get(second) = %v, want nil", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Errorf("LogDir holds %d files, want the 2 spools of the second process", len(entries))
	}
}

// TestWF31TrimRetainedKeepsMaxOnTies checks that trimRetained keeps exactly
// MaxRetainedProcesses exited processes when recorded exits tie, keeps a newer
// one, and leaves running processes alone (WF-31). Real exits never tie on
// Linux's nanosecond clock, so the states are built by hand.
func TestWF31TrimRetainedKeepsMaxOnTies(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.MaxRetainedProcesses = 2
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)
	tie := time.Now()
	add := func(id string, st ateenvv1alpha.ProcessState, at time.Time) {
		tracker.processes[id] = &ProcessState{
			ProcessID:  id,
			State:      st,
			recordedAt: at,
			StdoutPath: filepath.Join(dir, id+".stdout"),
			StderrPath: filepath.Join(dir, id+".stderr"),
		}
	}
	exited := ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED
	for _, id := range []string{"a", "b", "c"} {
		add(id, exited, tie)
	}
	add("newest", exited, tie.Add(time.Nanosecond))
	add("running", ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING, time.Time{})
	tracker.mu.Lock()
	tracker.trimRetained()
	tracker.mu.Unlock()
	if _, err := tracker.Get("newest"); err != nil {
		t.Errorf("Get(newest) = %v, want nil", err)
	}
	if _, err := tracker.Get("running"); err != nil {
		t.Errorf("Get(running) = %v, want nil", err)
	}
	var tied int
	for _, id := range []string{"a", "b", "c"} {
		if _, err := tracker.Get(id); err == nil {
			tied++
		}
	}
	if tied != 1 {
		t.Errorf("kept %d of the 3 tied processes, want 1", tied)
	}
}
