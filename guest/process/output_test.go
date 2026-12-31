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
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// lockedBuffer is a bytes.Buffer that a copier and a test share.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *lockedBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

// killAtCleanup kills the process whose PID is the first line of out when
// the test ends, and returns that PID.
func killAtCleanup(t *testing.T, out string) int {
	t.Helper()
	line, _, _ := strings.Cut(out, "\n")
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		t.Fatalf("descendant pid from output %q: %v", out, err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	return pid
}

// TestWF22ExitIsRecordedWhileDescendantHoldsOutput checks WF-22: a process
// that exits while a descendant still holds its stdout and stderr is
// recorded as exited about the output grace after its exit, with its exit
// status and a free slot, and
// SignalProcess then reports the exit. Before #43 the exit was recorded only
// when the descendant ended.
func TestWF22ExitIsRecordedWhileDescendantHoldsOutput(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	cfg.MaxConcurrentProcesses = 1
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	started := time.Now()
	proc, err := tracker.Start(StartOptions{Command: []string{"sh", "-c", `sleep 30 & echo $!; echo to-stderr >&2; exit 3`}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-proc.Done():
	case <-time.After(10 * time.Second):
		out, _, _ := ReadSpool(proc.StdoutPath, 0)
		killAtCleanup(t, string(out))
		t.Fatal("the exit was not recorded while the descendant held the output")
	}
	elapsed := time.Since(started)
	out, _, err := ReadSpool(proc.StdoutPath, 0)
	if err != nil {
		t.Fatal(err)
	}
	pid := killAtCleanup(t, string(out))
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("the descendant %d is gone, so it did not hold the output: %v", pid, err)
	}
	if elapsed > 5*time.Second {
		t.Errorf("exit recorded after %v; want soon after the process exits", elapsed)
	}
	if p := proc.ToProto(); p.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED || p.GetExitCode() != 3 {
		t.Errorf("state %v, exit_code %d; want EXITED, 3", p.GetState(), p.GetExitCode())
	}
	if errOut, _, _ := ReadSpool(proc.StderrPath, 0); string(errOut) != "to-stderr\n" {
		t.Errorf("stderr spool = %q, want %q", errOut, "to-stderr\n")
	}
	if err := tracker.Signal(context.Background(), proc.ProcessID, syscall.SIGTERM); !errors.Is(err, ErrExited) {
		t.Errorf("Signal after the exit: %v, want ErrExited", err)
	}
	next, err := tracker.Start(StartOptions{Command: []string{"true"}})
	if err != nil {
		t.Fatalf("Start at MaxConcurrentProcesses = 1 after the exit: %v", err)
	}
	<-next.Done()
}

// TestWF23OutputOfTheProcessIsInTheSpoolAtExit checks WF-23: when the exit is
// recorded, the spool holds all that the process wrote, although a
// descendant keeps the pipes open, so no end of file tells the copier that
// the output is complete. The output is larger than a pipe, and the process
// exits right after its last write.
func TestWF23OutputOfTheProcessIsInTheSpoolAtExit(t *testing.T) {
	tracker, err := NewTracker(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	const size = 300000
	script := `sleep 30 & echo $!; head -c ` + strconv.Itoa(size) + ` /dev/zero | tr '\0' x; head -c ` + strconv.Itoa(size) + ` /dev/zero | tr '\0' y >&2; echo END; echo END >&2`
	for i := range 5 {
		proc, err := tracker.Start(StartOptions{Command: []string{"sh", "-c", script}})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proc.Done():
		case <-time.After(20 * time.Second):
			out, _, _ := ReadSpool(proc.StdoutPath, 0)
			killAtCleanup(t, string(out))
			t.Fatalf("run %d: the exit was not recorded", i)
		}
		// Read at once: the test is about what the spool holds at the exit.
		stdout, err := os.ReadFile(proc.StdoutPath)
		if err != nil {
			t.Fatal(err)
		}
		stderr, err := os.ReadFile(proc.StderrPath)
		if err != nil {
			t.Fatal(err)
		}
		pid := killAtCleanup(t, string(stdout))
		_, rest, _ := strings.Cut(string(stdout), "\n")
		if want := strings.Repeat("x", size) + "END\n"; rest != want {
			t.Fatalf("run %d: stdout spool has %d bytes after the pid line, want %d ending in END", i, len(rest), len(want))
		}
		if want := strings.Repeat("y", size) + "END\n"; string(stderr) != want {
			t.Fatalf("run %d: stderr spool has %d bytes, want %d ending in END", i, len(stderr), len(want))
		}
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
}

// TestWF23StreamEndsAtExitWhileDescendantWrites checks WF-23 on the RPC: the
// output stream of a process ends with its exit message while a descendant
// keeps writing, it holds what the process wrote, and the spool does not
// change after it: what the descendant writes later is dropped, and the
// descendant keeps running.
func TestWF23StreamEndsAtExitWhileDescendantWrites(t *testing.T) {
	client, tracker := setupTestServerWithTracker(t, DefaultConfig(t.TempDir()))
	pidFile := filepath.Join(t.TempDir(), "pid")
	descendant := func() (int, error) {
		b, err := os.ReadFile(pidFile)
		if err != nil {
			return 0, err
		}
		return strconv.Atoi(strings.TrimSpace(string(b)))
	}
	killDescendant := func() {
		if pid, err := descendant(); err == nil {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	}
	t.Cleanup(killDescendant)
	// Without WF-23 the stream below does not end, so kill the descendant
	// after a time: the test then fails on the elapsed time.
	watchdog := time.AfterFunc(10*time.Second, killDescendant)
	defer watchdog.Stop()

	started := time.Now()
	// Not the start helper: this process can exit before StartProcess
	// returns, and the helper wants it RUNNING.
	proc, err := client.StartProcess(context.Background(), &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", `(while :; do echo late; done) & echo $! > ` + pidFile + `; echo own`},
	})
	if err != nil {
		t.Fatal(err)
	}
	stdout, _, exit := collect(t, client, &ateenvv1alpha.StreamProcessOutputRequest{ProcessId: proc.GetProcessId(), Follow: true})
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("the stream ended after %v; want soon after the process exits", elapsed)
	}
	if exit == nil || exit.GetExitCode() != 0 {
		t.Fatalf("exit = %v, want an exit message with exit_code 0", exit)
	}
	if !strings.Contains("\n"+stdout, "\nown\n") {
		t.Fatalf("stream stdout %q lacks the line the process wrote", stdout)
	}

	state, err := tracker.Get(proc.GetProcessId())
	if err != nil {
		t.Fatal(err)
	}
	size, err := spoolSize(state.StdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	if size != int64(len(stdout)) {
		t.Fatalf("the spool holds %d bytes after the exit, the stream delivered %d", size, len(stdout))
	}
	// The descendant writes without pause. Nothing of it reaches the spool
	// any more, and none of its writes fails: it still runs.
	time.Sleep(300 * time.Millisecond)
	if after, err := spoolSize(state.StdoutPath); err != nil || after != size {
		t.Fatalf("the spool went from %d to %d bytes after the exit (%v), want no change", size, after, err)
	}
	pid, err := descendant()
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("the descendant %d is gone after the exit of its command: %v", pid, err)
	}
	again, _, exit := collect(t, client, &ateenvv1alpha.StreamProcessOutputRequest{ProcessId: proc.GetProcessId(), StdoutOffset: int64(len(stdout))})
	if again != "" || exit == nil {
		t.Fatalf("a read from the end of the stream gave %q and exit %v, want no output and the exit message", again, exit)
	}
}

// TestWF24TimeoutDoesNotKillDescendantAfterExit checks WF-24: the timeout of
// a process stops when the process is reaped, so it does not kill a
// descendant that holds the output and is in the group of the process. The
// test keeps reap waiting for the output past the timeout: until the exit
// is recorded, a timeout that fires still signals the group.
// TestBackgroundServiceOutlivesItsCommand is the same for a descendant with
// its output redirected.
func TestWF24TimeoutDoesNotKillDescendantAfterExit(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	cfg.OutputExitGrace = 3 * time.Second
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	started := time.Now()
	proc, err := tracker.Start(StartOptions{Command: []string{"sh", "-c", `sleep 20 & echo $!`}, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	// The pid line is in the spool before the exit is recorded.
	var pid int
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		out, _, err := ReadSpool(proc.StdoutPath, 0)
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(string(out), "\n") {
			pid = killAtCleanup(t, string(out))
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the process did not print the pid of its descendant, stdout %q", out)
		}
	}
	// Past the timeout, within the grace.
	time.Sleep(1600*time.Millisecond - time.Since(started))
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("descendant %d is gone after the timeout of its command: %v", pid, err)
	}
	select {
	case <-proc.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the exit was not recorded after the grace")
	}
	if p := proc.ToProto(); p.GetExitCode() != 0 || p.GetTimedOut() {
		t.Fatalf("exit_code = %d, timed_out = %v; want 0, false", p.GetExitCode(), p.GetTimedOut())
	}
}

// TestWF23OutputThroughShortLivedChildIsInTheStream checks WF-23: output
// that the process sends through a child that ends right after it, here the
// reader of a process substitution, is in the stream before the exit
// message. The pipes reach end of file within outputExitGrace.
func TestWF23OutputThroughShortLivedChildIsInTheStream(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not found")
	}
	client := setupTestServer(t)
	for _, tc := range []struct{ script, stdout, stderr string }{
		{`exec > >(cat) 2>&1; echo line1; echo line2`, "line1\nline2\n", ""},
		{`echo hello > >(sed s/h/H/)`, "Hello\n", ""},
		{`exec 2> >(cat >&2); echo e1 >&2`, "", "e1\n"},
	} {
		for i := range 20 {
			proc, err := client.StartProcess(context.Background(), &ateenvv1alpha.StartProcessRequest{Command: []string{bash, "-c", tc.script}})
			if err != nil {
				t.Fatal(err)
			}
			stdout, stderr, exit := collect(t, client, &ateenvv1alpha.StreamProcessOutputRequest{ProcessId: proc.GetProcessId(), Follow: true})
			if exit == nil {
				t.Fatalf("%q run %d: no exit message", tc.script, i)
			}
			if stdout != tc.stdout || stderr != tc.stderr {
				t.Fatalf("%q run %d: stream stdout %q, stderr %q; want %q, %q", tc.script, i, stdout, stderr, tc.stdout, tc.stderr)
			}
		}
	}
}

// TestWF23DrainBringsPendingOutputIntoTheSpool checks WF-23 when the copier
// is behind at the exit: the test holds the copier in a write to the spool
// while the process fills its stdout pipe and exits, and a descendant holds
// the pipe. reap must bring what the pipe holds into the spool before it
// records the exit. The process makes the pipe 1 MiB, so the copier needs
// many reads for it.
func TestWF23DrainBringsPendingOutputIntoTheSpool(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs F_SETPIPE_SZ")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not found")
	}
	tracker, err := NewTracker(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)
	tracker.outputGrace = 0

	// The process prints the pid of its child and how many bytes it writes
	// after the next line on stdin: half of what its stdout pipe holds, so
	// the write does not block while the copier is held.
	proc, err := tracker.Start(StartOptions{Stdin: true, Command: []string{python, "-c", `
import fcntl, os, sys, time
child = os.fork()
if child == 0:
    time.sleep(30)
    os._exit(0)
try:
    fcntl.fcntl(1, 1031, 1 << 20)  # F_SETPIPE_SZ
except OSError:
    pass
size = fcntl.fcntl(1, 1032) // 2  # F_GETPIPE_SZ
os.write(1, b"%d %d\n" % (child, size))
sys.stdin.readline()
os.write(1, b"x" * size)
`}})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	var size int
	for {
		out, _, err := ReadSpool(proc.StdoutPath, 0)
		if err != nil {
			t.Fatal(err)
		}
		if line, _, ok := strings.Cut(string(out), "\n"); ok {
			pidText, sizeText, _ := strings.Cut(line, " ")
			killAtCleanup(t, pidText)
			if size, err = strconv.Atoi(sizeText); err != nil {
				t.Fatalf("first line %q: %v", line, err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the process did not print its first line, stdout %q", out)
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Hold the copier in its next write to the spool: cappedWriter reports
	// each write to the notifier, which takes this lock.
	proc.output.mu.Lock()
	held := true
	defer func() {
		if held {
			proc.output.mu.Unlock()
		}
	}()
	if _, err := tracker.WriteInput(context.Background(), proc.ProcessID, []byte("\n")); err != nil {
		t.Fatal(err)
	}
	for !errors.Is(proc.proc.Signal(syscall.Signal(0)), os.ErrProcessDone) {
		if time.Now().After(deadline) {
			t.Fatal("the process did not exit")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Let reap reach the drain. A shorter wait only makes the test weaker.
	time.Sleep(50 * time.Millisecond)
	if proc.Exited() {
		t.Fatal("reap recorded the exit while the copier was held in a write")
	}
	proc.output.mu.Unlock()
	held = false
	select {
	case <-proc.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the exit was not recorded")
	}
	out, err := os.ReadFile(proc.StdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, rest, _ := strings.Cut(string(out), "\n"); len(rest) != size {
		t.Fatalf("the stdout spool at the exit holds %d bytes after the first line, want %d", len(rest), size)
	}
}

// TestOutputCopierDrain checks the copier behind WF-23: drain returns once
// what the pipe held is in the destination, the copy goes on after it, and
// it ends when the write end closes.
func TestOutputCopierDrain(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var dst lockedBuffer
	c := newOutputCopier(r, &dst)
	go c.run()

	if _, err := w.WriteString("before"); err != nil {
		t.Fatal(err)
	}
	c.drain()
	if got := dst.String(); got != "before" {
		t.Fatalf("after drain the destination holds %q, want %q", got, "before")
	}
	select {
	case <-c.done:
		t.Fatal("the copier ended although the write end is open")
	default:
	}
	if _, err := w.WriteString(" after"); err != nil {
		t.Fatal(err)
	}
	w.Close()
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the copier did not end after the write end closed")
	}
	if got := dst.String(); got != "before after" {
		t.Fatalf("at the end the destination holds %q, want %q", got, "before after")
	}
}

// refillingWriter writes each chunk it gets back into a pipe, so the pipe
// never runs empty while a copier reads it, and counts the bytes.
type refillingWriter struct {
	w     *os.File
	total int
	limit int
}

func (r *refillingWriter) Write(p []byte) (int, error) {
	r.total += len(p)
	if r.total < r.limit {
		// The copier just took len(p) bytes out, so this does not block.
		if _, err := r.w.Write(p); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

// TestOutputCopierDrainStopsAtTheLimit checks the bound behind WF-23: a pipe
// that a writer keeps full does not hold a drain open. readAvailable copies
// outputDrainLimit bytes, and one buffer more at most, and returns. For
// WF-26, detach then gives the drain limit as the reason while the pipe is
// open, and no reason once the copier read the pipe to its end of file.
func TestOutputCopierDrainStopsAtTheLimit(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	buf := make([]byte, 32*1024)
	if _, err := w.Write(buf); err != nil {
		t.Fatal(err)
	}
	// Without the limit, the copy ends only when dst stops the refill.
	dst := &refillingWriter{w: w, limit: 4 * outputDrainLimit}
	c := newOutputCopier(r, dst)
	if eof := c.readAvailable(buf); eof {
		t.Fatal("readAvailable reported end of file on an open pipe")
	}
	if dst.total < outputDrainLimit || dst.total > outputDrainLimit+len(buf) {
		t.Fatalf("readAvailable copied %d bytes, want %d to %d", dst.total, outputDrainLimit, outputDrainLimit+len(buf))
	}
	// WF-26: the copier knows that the drain stopped at the limit, and
	// detach gives that as the reason while the pipe is open.
	if reason := c.detach(); reason != OutputDetachDrainLimit {
		t.Fatalf("detach after a drain that stopped at the limit = %q, want %q", reason, OutputDetachDrainLimit)
	}

	// A second copier stops at the limit too, and then reads the pipe to
	// its end of file before detach: nothing is lost, so no reason.
	r2, w2, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if _, err := w2.Write(buf); err != nil {
		t.Fatal(err)
	}
	dst2 := &refillingWriter{w: w2, limit: 4 * outputDrainLimit}
	c2 := newOutputCopier(r2, dst2)
	if eof := c2.readAvailable(buf); eof || !c2.limited.Load() {
		t.Fatalf("readAvailable on a pipe that stays full: end of file %v, limited %v; want false, true", eof, c2.limited.Load())
	}
	dst2.limit = 0 // no more refill
	w2.Close()
	go c2.run()
	select {
	case <-c2.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the copier did not end after the write end closed")
	}
	if reason := c2.detach(); reason != "" {
		t.Fatalf("detach after a drain that stopped at the limit and a copy to the end of file = %q, want no reason", reason)
	}
}

// TestOutputCopierDetach checks the copier behind WF-23 after detach: it
// writes nothing more to the destination, it keeps reading, so the writer
// does not block on a full pipe, and it ends when the write end closes. For
// WF-26, detach from an open pipe that the drain emptied gives the grace as
// the reason.
func TestOutputCopierDetach(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var dst lockedBuffer
	c := newOutputCopier(r, &dst)
	go c.run()
	if _, err := w.WriteString("kept"); err != nil {
		t.Fatal(err)
	}
	c.drain()
	// WF-26: the pipe is open and the drain emptied it.
	if reason := c.detach(); reason != OutputDetachGrace {
		t.Fatalf("detach from an open pipe = %q, want %q", reason, OutputDetachGrace)
	}
	// detach sets the destination to nil, so it can be freed while a
	// descendant holds the pipe. The write below shows that the copier
	// does not use it any more.
	c.writeMu.Lock()
	kept := c.dst
	c.writeMu.Unlock()
	if kept != nil {
		t.Fatal("the copier still holds the destination after detach")
	}
	// More than a pipe holds: the write returns only if the copier reads.
	wrote := make(chan error, 1)
	go func() {
		_, err := w.Write(make([]byte, 4*outputDrainLimit))
		wrote <- err
	}()
	select {
	case err := <-wrote:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("a write to the pipe blocked after detach")
	}
	w.Close()
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the copier did not end after the write end closed")
	}
	if got := dst.String(); got != "kept" {
		t.Fatalf("the destination holds %d bytes, want only %q from before detach", len(got), "kept")
	}
}

// gatedWriter lets one Write through for each value sent on release.
type gatedWriter struct {
	lockedBuffer
	entered chan struct{}
	release chan struct{}
}

func (g *gatedWriter) Write(p []byte) (int, error) {
	g.entered <- struct{}{}
	<-g.release
	return g.lockedBuffer.Write(p)
}

// TestOutputCopierDrainReadsWhatThePipeHolds checks the copier behind WF-23
// when it is behind: a read past its deadline returns without a look at the
// pipe, so the copier must read what the pipe holds before it reports the
// pipe drained.
func TestOutputCopierDrainReadsWhatThePipeHolds(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	dst := &gatedWriter{entered: make(chan struct{}), release: make(chan struct{})}
	c := newOutputCopier(r, dst)
	go c.run()
	if _, err := w.WriteString("first"); err != nil {
		t.Fatal(err)
	}
	<-dst.entered // the copier is in the write of "first"
	if _, err := w.WriteString(" second"); err != nil {
		t.Fatal(err)
	}
	drained := make(chan struct{})
	go func() { c.drain(); close(drained) }()
	// Let drain set the read deadline. A shorter wait only makes the test
	// weaker: it does not make it fail.
	time.Sleep(50 * time.Millisecond)
	dst.release <- struct{}{} // "first" is written
	<-dst.entered             // the copier is in the write of " second"
	select {
	case <-c.drained:
		t.Fatal("the copier reported the pipe drained before it wrote what the pipe held")
	default:
	}
	dst.release <- struct{}{}
	<-drained
	if got := dst.String(); got != "first second" {
		t.Fatalf("after drain the destination holds %q, want %q", got, "first second")
	}
}

// TestOutputCopierDetachWaitsForWriteInFlight checks the copier behind
// WF-23: detach returns only when no write to the destination is in flight,
// so the owner can take the destination as final.
func TestOutputCopierDetachWaitsForWriteInFlight(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	dst := &gatedWriter{entered: make(chan struct{}), release: make(chan struct{})}
	c := newOutputCopier(r, dst)
	go c.run()
	if _, err := w.WriteString("in flight"); err != nil {
		t.Fatal(err)
	}
	<-dst.entered
	detached := make(chan struct{})
	go func() { c.detach(); close(detached) }()
	select {
	case <-detached:
		t.Fatal("detach returned while a write to the destination was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	dst.release <- struct{}{}
	<-detached
	if got := dst.String(); got != "in flight" {
		t.Fatalf("the destination holds %q, want %q", got, "in flight")
	}
}

// TestOutputCopierDrainWithoutDeadline checks the copier behind WF-23 on a
// pipe that takes no read deadline: drain returns after outputDrainFallback
// at most, with what the copier had read by then.
func TestOutputCopierDrainWithoutDeadline(t *testing.T) {
	var fds [2]int
	if err := syscall.Pipe(fds[:]); err != nil {
		t.Fatal(err)
	}
	// A blocking descriptor is not registered with the poller, so the file
	// refuses a deadline.
	r := os.NewFile(uintptr(fds[0]), "blocking-pipe-read")
	w := os.NewFile(uintptr(fds[1]), "blocking-pipe-write")
	if err := r.SetReadDeadline(time.Now().Add(time.Hour)); err == nil {
		t.Skip("this platform takes a deadline on a blocking pipe")
	}
	var dst lockedBuffer
	c := newOutputCopier(r, &dst)
	go c.run()
	if _, err := w.WriteString("before"); err != nil {
		t.Fatal(err)
	}
	for dst.Len() == 0 {
		time.Sleep(time.Millisecond)
	}
	began := time.Now()
	c.drain()
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("drain took %v, want about %v", took, outputDrainFallback)
	}
	if got := dst.String(); got != "before" {
		t.Errorf("after drain the destination holds %q, want %q", got, "before")
	}
	w.Close()
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the copier did not end after the write end closed")
	}
}

// TestOutputCopierDetachAfterEndOfFile checks the copier behind WF-26: a
// copy that reached end of file lost nothing, so detach gives no reason.
func TestOutputCopierDetachAfterEndOfFile(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var dst lockedBuffer
	c := newOutputCopier(r, &dst)
	go c.run()
	if _, err := w.WriteString("all"); err != nil {
		t.Fatal(err)
	}
	w.Close()
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the copier did not end after the write end closed")
	}
	c.drain()
	if reason := c.detach(); reason != "" {
		t.Fatalf("detach after end of file = %q, want no reason", reason)
	}
	if got := dst.String(); got != "all" {
		t.Fatalf("the destination holds %q, want %q", got, "all")
	}
}

// TestOutputCopierDetachAfterDrainToEndOfFile checks the copier behind
// WF-26 when the drain itself finds the end of file, as reap does for a
// pipe that closes while the copier is behind: drain and detach come one
// after the other, and detach must give no reason. A copier that closed
// drained before done gave a reason here a few times in 3000 runs, so the
// test repeats.
func TestOutputCopierDetachAfterDrainToEndOfFile(t *testing.T) {
	for i := range 3000 {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.WriteString("all"); err != nil {
			t.Fatal(err)
		}
		w.Close()
		var dst lockedBuffer
		c := newOutputCopier(r, &dst)
		go c.run()
		c.drain()
		reason := c.detach()
		<-c.done
		if reason != "" || dst.String() != "all" {
			t.Fatalf("run %d: detach = %q with %q in the destination, want no reason and %q", i, reason, dst.String(), "all")
		}
	}
}

// captureLog sends the standard logger to a buffer until the test ends.
func captureLog(t *testing.T) *lockedBuffer {
	t.Helper()
	buf := &lockedBuffer{}
	prev := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return buf
}

// linesWith returns the lines of text that contain every one of parts.
func linesWith(text string, parts ...string) []string {
	var found []string
	for _, line := range strings.Split(text, "\n") {
		if !slices.ContainsFunc(parts, func(p string) bool { return !strings.Contains(line, p) }) {
			found = append(found, line)
		}
	}
	return found
}

// detachRecorder collects what TrackerConfig.OnOutputDetached gets.
type detachRecorder struct {
	mu      sync.Mutex
	reasons []string
}

func (d *detachRecorder) add(reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reasons = append(d.reasons, reason)
}

func (d *detachRecorder) get() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.reasons)
}

// TestWF26StreamLeftOpenIsLoggedAndReported checks WF-26: when the exit of a
// process is recorded while a descendant holds its stdout and stderr, the
// tracker has logged one line for each stream, with the process ID, the
// stream and the reason, and has called OnOutputDetached once for each. The
// line has neither the command line nor the output. A process whose output
// reached end of file gives no line and no call, and a stream that reached
// end of file gives none while the other stream of its process does.
func TestWF26StreamLeftOpenIsLoggedAndReported(t *testing.T) {
	logs := captureLog(t)
	var got detachRecorder
	cfg := DefaultConfig(t.TempDir())
	cfg.OnOutputDetached = got.add
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	proc, err := tracker.Start(StartOptions{Command: []string{"sh", "-c", `sleep 30 & echo $!; echo wf26-in-the-output; : wf26-in-the-command`}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-proc.Done():
	case <-time.After(10 * time.Second):
		out, _, _ := ReadSpool(proc.StdoutPath, 0)
		killAtCleanup(t, string(out))
		t.Fatal("the exit was not recorded while the descendant held the output")
	}
	// Read at once: the calls and the lines come before the exit.
	reasons, logged := got.get(), logs.String()
	out, _, err := ReadSpool(proc.StdoutPath, 0)
	if err != nil {
		t.Fatal(err)
	}
	killAtCleanup(t, string(out))
	if want := []string{OutputDetachGrace, OutputDetachGrace}; !slices.Equal(reasons, want) {
		t.Errorf("OnOutputDetached got %q when the exit was recorded, want %q", reasons, want)
	}
	for _, stream := range []string{"stdout", "stderr"} {
		if lines := linesWith(logged, "process "+proc.ProcessID+":", " "+stream+" ", "reason "+OutputDetachGrace, outputExitGrace.String()); len(lines) != 1 {
			t.Errorf("the log has %d lines for %s of %s with the reason and the grace, want 1; log:\n%s", len(lines), stream, proc.ProcessID, logged)
		}
	}
	for _, secret := range []string{"wf26-in-the-output", "wf26-in-the-command", "sleep"} {
		if strings.Contains(logged, secret) {
			t.Errorf("the log has %q of the command or its output:\n%s", secret, logged)
		}
	}

	whole, err := tracker.Start(StartOptions{Command: []string{"sh", "-c", `echo out; echo err >&2`}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-whole.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the second process did not exit")
	}
	if reasons := got.get(); len(reasons) != 2 {
		t.Errorf("OnOutputDetached got %q after a process whose output reached end of file, want the 2 calls from before", reasons)
	}
	if lines := linesWith(logs.String(), whole.ProcessID); len(lines) != 0 {
		t.Errorf("the log has lines for a process whose output reached end of file:\n%s", strings.Join(lines, "\n"))
	}

	// A descendant that holds stderr only: one call, and the line names
	// stderr.
	half, err := tracker.Start(StartOptions{Command: []string{"sh", "-c", `sleep 30 >/dev/null & echo $!`}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-half.Done():
	case <-time.After(10 * time.Second):
		out, _, _ := ReadSpool(half.StdoutPath, 0)
		killAtCleanup(t, string(out))
		t.Fatal("the third process did not exit")
	}
	reasons, logged = got.get(), logs.String()
	if out, _, err = ReadSpool(half.StdoutPath, 0); err != nil {
		t.Fatal(err)
	}
	killAtCleanup(t, string(out))
	if want := []string{OutputDetachGrace, OutputDetachGrace, OutputDetachGrace}; !slices.Equal(reasons, want) {
		t.Errorf("OnOutputDetached got %q after a process whose descendant holds stderr only, want %q", reasons, want)
	}
	if lines := linesWith(logged, "process "+half.ProcessID+":"); len(lines) != 1 || !strings.Contains(lines[0], " stderr ") {
		t.Errorf("the log has %q for a process whose descendant holds stderr only, want 1 line that names stderr", lines)
	}
}

// TestWF26ReportOutputDetached checks the line and the call of WF-26 for
// each reason, and that the line has the grace of the tracker.
func TestWF26ReportOutputDetached(t *testing.T) {
	logs := captureLog(t)
	var got detachRecorder
	cfg := DefaultConfig(t.TempDir())
	cfg.OnOutputDetached = got.add
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	tracker.reportOutputDetached("proc-0a", "stderr", OutputDetachDrainLimit)
	tracker.reportOutputDetached("proc-0b", "stdout", OutputDetachGrace)
	tracker.reportOutputDetached("proc-0e", "stdout", OutputDetachTimeout)
	if want := []string{OutputDetachDrainLimit, OutputDetachGrace, OutputDetachTimeout}; !slices.Equal(got.get(), want) {
		t.Errorf("OnOutputDetached got %q, want %q", got.get(), want)
	}
	logged := logs.String()
	if lines := linesWith(logged, "process proc-0a:", " stderr ", "reason "+OutputDetachDrainLimit, strconv.Itoa(outputDrainLimit)+" bytes"); len(lines) != 1 {
		t.Errorf("want 1 line for stderr of proc-0a with the reason and the limit; log:\n%s", logged)
	}
	if lines := linesWith(logged, "process proc-0b:", " stdout ", "reason "+OutputDetachGrace, outputExitGrace.String()); len(lines) != 1 {
		t.Errorf("want 1 line for stdout of proc-0b with the reason and the grace; log:\n%s", logged)
	}
	if lines := linesWith(logged, "process proc-0e:", " stdout ", "command timeout expired", "reason "+OutputDetachTimeout); len(lines) != 1 {
		t.Errorf("want 1 line for stdout of proc-0e with timeout detach reason; log:\n%s", logged)
	}

	// Without the callback, the tracker still logs.
	plain, err := NewTracker(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(plain.Close)
	plain.reportOutputDetached("proc-0c", "stdout", OutputDetachGrace)
	if lines := linesWith(logs.String(), "process proc-0c:"); len(lines) != 1 {
		t.Errorf("want 1 line for proc-0c from a tracker without OnOutputDetached; log:\n%s", logs.String())
	}

	// The line has the grace that the tracker uses.
	cfg = DefaultConfig(t.TempDir())
	cfg.OutputExitGrace = 700 * time.Millisecond
	slow, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(slow.Close)
	slow.reportOutputDetached("proc-0d", "stdout", OutputDetachGrace)
	if lines := linesWith(logs.String(), "process proc-0d:", "700ms"); len(lines) != 1 {
		t.Errorf("want 1 line for proc-0d with the grace of 700ms; log:\n%s", logs.String())
	}
}

// TestWF26DrainLimitIsReported checks WF-26 for a drain that stops at its
// limit: a child keeps the stdout pipe of its command full, at 1 MiB, and
// holds its stderr. The test holds the copier of stdout in a write to the
// spool until reap drains, so the drain finds the limit in the pipe. The
// tracker reports the drain limit for stdout and grace (or timeout when
// wait_for_output_eof=true) for stderr, confirming drain_limit is not
// overwritten by timeout.
func TestWF26DrainLimitIsReported(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs F_SETPIPE_SZ")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not found")
	}
	cases := []struct {
		name             string
		waitForOutputEOF bool
		timeout          time.Duration
		stderrReason     string
	}{
		{
			name:         "default_grace",
			stderrReason: OutputDetachGrace,
		},
		{
			name:             "wait_for_output_eof_timeout",
			waitForOutputEOF: true,
			timeout:          400 * time.Millisecond,
			stderrReason:     OutputDetachTimeout,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLog(t)
			var got detachRecorder
			cfg := DefaultConfig(t.TempDir())
			cfg.OnOutputDetached = got.add
			tracker, err := NewTracker(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(tracker.Close)

			// The process prints the pid of its child and the size of its stdout
			// pipe on stderr, and exits after the next line on stdin. The child
			// writes to stdout without pause.
			proc, err := tracker.Start(StartOptions{
				Stdin:            true,
				Timeout:          tc.timeout,
				WaitForOutputEOF: tc.waitForOutputEOF,
				Command: []string{python, "-c", `
import fcntl, os, sys
try:
    fcntl.fcntl(1, 1031, 1 << 20)  # F_SETPIPE_SZ
except OSError:
    pass
size = fcntl.fcntl(1, 1032)  # F_GETPIPE_SZ
child = os.fork()
if child == 0:
    os.close(0)
    block = b"y" * 65536
    while True:
        os.write(1, block)
os.write(2, b"%d %d\n" % (child, size))
sys.stdin.readline()
`},
			})
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(10 * time.Second)
			for {
				out, _, err := ReadSpool(proc.StderrPath, 0)
				if err != nil {
					t.Fatal(err)
				}
				if line, _, ok := strings.Cut(string(out), "\n"); ok {
					pidText, sizeText, _ := strings.Cut(line, " ")
					killAtCleanup(t, pidText)
					if size, err := strconv.Atoi(sizeText); err != nil {
						t.Fatalf("first line %q: %v", line, err)
					} else if size < outputDrainLimit {
						t.Skipf("the pipe holds %d bytes, less than the drain limit", size)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the process did not print its first line, stderr %q", out)
				}
				time.Sleep(5 * time.Millisecond)
			}
			// Hold the copier of stdout in its next write to the spool, as
			// TestWF23DrainBringsPendingOutputIntoTheSpool does. The child then
			// fills the pipe and blocks.
			proc.output.mu.Lock()
			held := true
			defer func() {
				if held {
					proc.output.mu.Unlock()
				}
			}()
			if _, err := tracker.WriteInput(context.Background(), proc.ProcessID, []byte("\n")); err != nil {
				t.Fatal(err)
			}
			for !errors.Is(proc.proc.Signal(syscall.Signal(0)), os.ErrProcessDone) {
				if time.Now().After(deadline) {
					t.Fatal("the process did not exit")
				}
				time.Sleep(5 * time.Millisecond)
			}
			// Let the grace/timeout pass and reap reach the drain, with the pipe full.
			waitForDrain := outputExitGrace + time.Second
			if tc.timeout > outputExitGrace {
				waitForDrain = tc.timeout + time.Second
			}
			time.Sleep(waitForDrain)
			if proc.Exited() {
				t.Fatal("reap recorded the exit while the copier was held in a write")
			}
			proc.output.mu.Unlock()
			held = false
			select {
			case <-proc.Done():
			case <-time.After(10 * time.Second):
				t.Fatal("the exit was not recorded")
			}
			if want := []string{OutputDetachDrainLimit, tc.stderrReason}; !slices.Equal(got.get(), want) {
				t.Errorf("OnOutputDetached got %q, want %q for stdout, then stderr", got.get(), want)
			}
			logged := logs.String()
			if lines := linesWith(logged, "process "+proc.ProcessID+":", " stdout ", "reason "+OutputDetachDrainLimit); len(lines) != 1 {
				t.Errorf("want 1 line for stdout with the reason %s; log:\n%s", OutputDetachDrainLimit, logged)
			}
			if lines := linesWith(logged, "process "+proc.ProcessID+":", " stderr ", "reason "+tc.stderrReason); len(lines) != 1 {
				t.Errorf("want 1 line for stderr with the reason %s; log:\n%s", tc.stderrReason, logged)
			}
		})
	}
}

// slowChildCommands are commands whose output a child still carries when
// the command ends. The child waits for delay first. The bash command sends
// its output through a process substitution. setsid forks when it leads a
// process group, as each command of the tracker does, and its parent exits
// at once.
func slowChildCommands(t *testing.T, delay string) map[string][]string {
	t.Helper()
	commands := map[string][]string{}
	if bash, err := exec.LookPath("bash"); err == nil {
		commands["SUMMARY: 1 passed\n"] = []string{bash, "-c", `exec > >(sleep ` + delay + `; cat); echo "SUMMARY: 1 passed"`}
	}
	if setsid, err := exec.LookPath("setsid"); err == nil {
		commands["done\n"] = []string{setsid, "sh", "-c", `sleep ` + delay + `; echo done`}
	}
	if len(commands) == 0 {
		t.Skip("neither bash nor setsid found")
	}
	return commands
}

// TestWF26OutputOfSlowChildIsCutAndReported checks WF-26 for a command whose
// output a child carries for longer than the output grace: the command
// returns with exit code 0 and without that output, and the tracker has
// logged and reported both streams, which the child holds.
func TestWF26OutputOfSlowChildIsCutAndReported(t *testing.T) {
	for want, command := range slowChildCommands(t, "3") {
		logs := captureLog(t)
		var got detachRecorder
		cfg := DefaultConfig(t.TempDir())
		cfg.OnOutputDetached = got.add
		tracker, err := NewTracker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tracker.Close)

		proc, err := tracker.Start(StartOptions{Command: command})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proc.Done():
		case <-time.After(10 * time.Second):
			t.Fatalf("%q: the exit was not recorded", command)
		}
		reasons, logged := got.get(), logs.String()
		out, err := os.ReadFile(proc.StdoutPath)
		if err != nil {
			t.Fatal(err)
		}
		if p := proc.ToProto(); p.GetExitCode() != 0 || len(out) != 0 {
			t.Errorf("%q: exit_code %d, stdout %q; want 0 and no output, because %q comes after the grace", command, p.GetExitCode(), out, want)
		}
		if wantReasons := []string{OutputDetachGrace, OutputDetachGrace}; !slices.Equal(reasons, wantReasons) {
			t.Errorf("%q: OnOutputDetached got %q, want %q", command, reasons, wantReasons)
		}
		for _, stream := range []string{"stdout", "stderr"} {
			if lines := linesWith(logged, "process "+proc.ProcessID+":", " "+stream+" ", "reason "+OutputDetachGrace); len(lines) != 1 {
				t.Errorf("%q: the log has %d lines for %s, want 1; log:\n%s", command, len(lines), stream, logged)
			}
		}
	}
}

// TestWF27LongerGraceKeepsOutputOfSlowChild checks WF-27: with
// TrackerConfig.OutputExitGrace longer than the child takes, the output the
// child carries is complete when the exit is recorded, the exit does not
// wait for the rest of the grace, and the tracker logs and reports nothing.
func TestWF27LongerGraceKeepsOutputOfSlowChild(t *testing.T) {
	for want, command := range slowChildCommands(t, "0.6") {
		logs := captureLog(t)
		var got detachRecorder
		cfg := DefaultConfig(t.TempDir())
		cfg.OutputExitGrace = 30 * time.Second
		cfg.OnOutputDetached = got.add
		tracker, err := NewTracker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tracker.Close)

		started := time.Now()
		proc, err := tracker.Start(StartOptions{Command: command})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proc.Done():
		case <-time.After(20 * time.Second):
			t.Fatalf("%q: the exit was not recorded 20 s after the start, so it waited for more than the child", command)
		}
		out, err := os.ReadFile(proc.StdoutPath)
		if err != nil {
			t.Fatal(err)
		}
		if p := proc.ToProto(); p.GetExitCode() != 0 || string(out) != want {
			t.Errorf("%q: exit_code %d, stdout %q after %v; want 0 and %q", command, p.GetExitCode(), out, time.Since(started), want)
		}
		if reasons := got.get(); len(reasons) != 0 {
			t.Errorf("%q: OnOutputDetached got %q, want no call", command, reasons)
		}
		if lines := linesWith(logs.String(), proc.ProcessID); len(lines) != 0 {
			t.Errorf("%q: the log has lines for the process:\n%s", command, strings.Join(lines, "\n"))
		}
	}
}

// TestWF27OutputExitGraceDefaultAndRange checks WF-27: a zero
// TrackerConfig.OutputExitGrace means 250 ms, and NewTracker refuses a
// negative one.
func TestWF27OutputExitGraceDefaultAndRange(t *testing.T) {
	tracker, err := NewTracker(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)
	if tracker.outputGrace != 250*time.Millisecond {
		t.Errorf("the grace of a tracker with no OutputExitGrace is %v, want 250ms", tracker.outputGrace)
	}

	cfg := DefaultConfig(t.TempDir())
	cfg.OutputExitGrace = -time.Millisecond
	if refused, err := NewTracker(cfg); err == nil {
		refused.Close()
		t.Error("NewTracker took a negative OutputExitGrace")
	} else if !strings.Contains(err.Error(), "OutputExitGrace") {
		t.Errorf("NewTracker with a negative OutputExitGrace: %v, want an error that names the field", err)
	}
}

// TestWF28WaitForOutputEOFKeepsSlowChildOutput checks WF-28: when
// WaitForOutputEOF is true, a command whose child holds stdout/stderr open
// past OutputExitGrace waits until the child closes them, captures complete
// output on both streams without waiting for the full timeout, and triggers
// no OnOutputDetached callback or log line.
func TestWF28WaitForOutputEOFKeepsSlowChildOutput(t *testing.T) {
	for want, command := range slowChildCommands(t, "0.6") {
		logs := captureLog(t)
		var got detachRecorder
		cfg := DefaultConfig(t.TempDir())
		cfg.OutputExitGrace = 50 * time.Millisecond
		cfg.OnOutputDetached = got.add
		tracker, err := NewTracker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tracker.Close)

		started := time.Now()
		proc, err := tracker.Start(StartOptions{
			Command:          command,
			Timeout:          20 * time.Second,
			WaitForOutputEOF: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proc.Done():
		case <-time.After(10 * time.Second):
			t.Fatalf("%q: exit was not recorded within 10s", command)
		}
		elapsed := time.Since(started)
		if elapsed > 10*time.Second {
			t.Errorf("%q: waited %v, expected return once child closed output", command, elapsed)
		}
		out, err := os.ReadFile(proc.StdoutPath)
		if err != nil {
			t.Fatal(err)
		}
		errOut, err := os.ReadFile(proc.StderrPath)
		if err != nil {
			t.Fatal(err)
		}
		if p := proc.ToProto(); p.GetExitCode() != 0 || string(out) != want || len(errOut) != 0 {
			t.Errorf("%q: exit_code %d, stdout %q, stderr %q after %v; want 0, %q, and empty stderr", command, p.GetExitCode(), out, errOut, elapsed, want)
		}
		if reasons := got.get(); len(reasons) != 0 {
			t.Errorf("%q: OnOutputDetached got %q, want no call", command, reasons)
		}
		if lines := linesWith(logs.String(), proc.ProcessID); len(lines) != 0 {
			t.Errorf("%q: log has unexpected lines:\n%s", command, strings.Join(lines, "\n"))
		}
	}
}

// TestWF28WaitForOutputEOFBoundedByTimeout checks WF-28: when a descendant
// holds stdout/stderr open past the command's timeout, WaitForOutputEOF keeps
// the concurrency slot until the timeout expires, then drains and detaches
// the open streams (reason timeout), releases the slot, leaves the child
// alive (WF-24), and records the leader's exit with timed_out=false.
func TestWF28WaitForOutputEOFBoundedByTimeout(t *testing.T) {
	logs := captureLog(t)
	var got detachRecorder
	cfg := DefaultConfig(t.TempDir())
	cfg.MaxConcurrentProcesses = 1
	cfg.OutputExitGrace = 50 * time.Millisecond
	cfg.OnOutputDetached = got.add
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	started := time.Now()
	proc, err := tracker.Start(StartOptions{
		Command:          []string{"sh", "-c", "sleep 30 & echo $!; echo before"},
		Timeout:          500 * time.Millisecond,
		WaitForOutputEOF: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// After the main shell exits (well before 500 ms), the slot stays held
	// while waiting for output EOF.
	time.Sleep(150 * time.Millisecond)
	if _, err := tracker.Start(StartOptions{Command: []string{"true"}}); !errors.Is(err, ErrTooManyProcesses) {
		out, _, _ := ReadSpool(proc.StdoutPath, 0)
		killAtCleanup(t, string(out))
		t.Fatalf("second Start during WaitForOutputEOF wait = %v, want ErrTooManyProcesses", err)
	}

	select {
	case <-proc.Done():
	case <-time.After(5 * time.Second):
		out, _, _ := ReadSpool(proc.StdoutPath, 0)
		killAtCleanup(t, string(out))
		t.Fatal("exit was not recorded after timeout expired")
	}
	elapsed := time.Since(started)
	if elapsed < 400*time.Millisecond {
		t.Errorf("exited after %v, expected wait until ~500ms timeout", elapsed)
	}

	out, err := os.ReadFile(proc.StdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	childPID := killAtCleanup(t, string(out))
	if !strings.HasSuffix(string(out), "\nbefore\n") {
		t.Errorf("stdout = %q, want trailing %q", out, "\nbefore\n")
	}
	// Surviving child stays alive (WF-24) until cleanup kills it.
	if err := syscall.Kill(childPID, 0); err != nil {
		t.Errorf("child pid %d should still be alive after timeout detach: %v", childPID, err)
	}
	p := proc.ToProto()
	if p.GetExitCode() != 0 {
		t.Errorf("exit_code = %d, want 0", p.GetExitCode())
	}
	if p.TimedOut == nil || p.GetTimedOut() {
		t.Errorf("timed_out = %v, want explicit false on EOF wait timeout detach", p.TimedOut)
	}
	if reasons := got.get(); !slices.Equal(reasons, []string{OutputDetachTimeout, OutputDetachTimeout}) {
		t.Errorf("OnOutputDetached = %q, want [%s %s]", reasons, OutputDetachTimeout, OutputDetachTimeout)
	}
	if lines := linesWith(logs.String(), "process "+proc.ProcessID+":", "command timeout expired", "reason "+OutputDetachTimeout); len(lines) != 2 {
		t.Errorf("want 2 timeout-detach log lines, got %d:\n%s", len(lines), logs.String())
	}

	// Slot must now be free.
	next, err := tracker.Start(StartOptions{Command: []string{"true"}})
	if err != nil {
		t.Fatalf("Start after timeout-bounded WaitForOutputEOF failed: %v", err)
	}
	<-next.Done()
}

// TestWF28WaitForOutputEOFDefaultPreservesGrace checks that leaving
// WaitForOutputEOF false preserves WF-22's output grace behavior.
func TestWF28WaitForOutputEOFDefaultPreservesGrace(t *testing.T) {
	var got detachRecorder
	cfg := DefaultConfig(t.TempDir())
	cfg.OutputExitGrace = 50 * time.Millisecond
	cfg.OnOutputDetached = got.add
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	started := time.Now()
	proc, err := tracker.Start(StartOptions{
		Command: []string{"sh", "-c", "sleep 30 & echo $!"},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-proc.Done():
	case <-time.After(3 * time.Second):
		out, _, _ := ReadSpool(proc.StdoutPath, 0)
		killAtCleanup(t, string(out))
		t.Fatal("default WaitForOutputEOF=false did not exit at OutputExitGrace")
	}
	out, err := os.ReadFile(proc.StdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	killAtCleanup(t, string(out))
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("exited after %v with 50ms grace, expected prompt exit", elapsed)
	}
	if reasons := got.get(); !slices.Equal(reasons, []string{OutputDetachGrace, OutputDetachGrace}) {
		t.Errorf("OnOutputDetached = %q, want [%s %s]", reasons, OutputDetachGrace, OutputDetachGrace)
	}
}

// TestWF28WaitForOutputEOFViaService checks StartProcessRequest.wait_for_output_eof
// end-to-end through Service.StartProcess and verifies idempotency rejects
// reusing a request_id with a different wait_for_output_eof value.
func TestWF28WaitForOutputEOFViaService(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	cfg.OutputExitGrace = 50 * time.Millisecond
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)
	svc := NewService(tracker)

	ctx := t.Context()
	proc, err := svc.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command:          []string{"sh", "-c", "(sleep 0.3; printf 'from-child\\n') &"},
		Timeout:          durationpb.New(5 * time.Second),
		RequestId:        "wf28-req-1",
		WaitForOutputEof: true,
	})
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	state, err := tracker.Get(proc.GetProcessId())
	if err != nil {
		t.Fatalf("tracker.Get: %v", err)
	}
	select {
	case <-state.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("process did not finish")
	}
	out, err := os.ReadFile(state.StdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "from-child\n" {
		t.Errorf("stdout = %q, want %q", out, "from-child\n")
	}

	// Reusing the same request_id with a different wait_for_output_eof must fail.
	_, err = svc.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command:          []string{"sh", "-c", "(sleep 0.3; printf 'from-child\\n') &"},
		Timeout:          durationpb.New(5 * time.Second),
		RequestId:        "wf28-req-1",
		WaitForOutputEof: false,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("reused request_id with different wait_for_output_eof = %v, want InvalidArgument", err)
	}
}

// TestWF28WaitForOutputEOFRetentionAndEvictionOrder checks that the tracker
// measures RetentionPeriod (pruneExpired) and MaxRetainedProcesses eviction
// order (trimRetained, WF-31) from when PROCESS_STATE_EXITED was recorded
// (after the EOF wait), not from leader exit.
func TestWF28WaitForOutputEOFRetentionAndEvictionOrder(t *testing.T) {
	t.Run("retention_after_long_eof_wait", func(t *testing.T) {
		cfg := DefaultConfig(t.TempDir())
		cfg.OutputExitGrace = 50 * time.Millisecond
		cfg.RetentionPeriod = 200 * time.Millisecond
		tracker, err := NewTracker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tracker.Close)

		proc, err := tracker.Start(StartOptions{
			Command:          []string{"sh", "-c", "(sleep 0.35; echo done) &"},
			Timeout:          5 * time.Second,
			WaitForOutputEOF: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proc.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("process did not finish")
		}
		// Leader finished ~350 ms ago (> RetentionPeriod), but exit was just
		// recorded: pruneExpired must keep the process and its spool.
		tracker.pruneExpired()
		if _, err := tracker.Get(proc.ProcessID); err != nil {
			t.Fatalf("Get immediately after EOF wait + pruneExpired = %v, want nil", err)
		}
		out, err := os.ReadFile(proc.StdoutPath)
		if err != nil {
			t.Fatalf("spool missing after pruneExpired: %v", err)
		}
		if string(out) != "done\n" {
			t.Errorf("stdout = %q, want %q", out, "done\n")
		}

		// Once RetentionPeriod passes after exit recording, pruneExpired removes it.
		time.Sleep(250 * time.Millisecond)
		tracker.pruneExpired()
		if _, err := tracker.Get(proc.ProcessID); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get after RetentionPeriod + pruneExpired = %v, want ErrNotFound", err)
		}
		if _, err := os.Stat(proc.StdoutPath); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("spool stat after expiry = %v, want os.ErrNotExist", err)
		}
	})

	t.Run("max_retained_eviction_order", func(t *testing.T) {
		cfg := DefaultConfig(t.TempDir())
		cfg.OutputExitGrace = 50 * time.Millisecond
		cfg.RetentionPeriod = time.Hour
		cfg.MaxRetainedProcesses = 1
		tracker, err := NewTracker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tracker.Close)

		// procA leader exits first, but its EOF wait finishes after procB.
		procA, err := tracker.Start(StartOptions{
			Command:          []string{"sh", "-c", "(sleep 0.35; echo fromA) &"},
			Timeout:          5 * time.Second,
			WaitForOutputEOF: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Let procA's leader exit before starting procB so A.FinishedAt < B.FinishedAt.
		deadline := time.Now().Add(5 * time.Second)
		for !procA.leaderReaped.Load() {
			if time.Now().After(deadline) {
				t.Fatal("procA leader did not exit")
			}
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(30 * time.Millisecond)

		procB, err := tracker.Start(StartOptions{Command: []string{"sh", "-c", "echo fromB"}})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-procB.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("procB did not finish")
		}
		select {
		case <-procA.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("procA did not finish")
		}

		tracker.pruneExpired()
		if _, err := tracker.Get(procA.ProcessID); err != nil {
			t.Errorf("procA (most recently recorded exit) was evicted: %v", err)
		}
		if _, err := tracker.Get(procB.ProcessID); !errors.Is(err, ErrNotFound) {
			t.Errorf("procB (older recorded exit) = %v, want ErrNotFound", err)
		}
	})
}

// TestWF28WaitForOutputEOFGraceFloor checks WF-28: wait_for_output_eof=true
// always waits at least OutputExitGrace after the leader exits, even when the
// leader exits near Timeout or Timeout is shorter than OutputExitGrace.
func TestWF28WaitForOutputEOFGraceFloor(t *testing.T) {
	cases := []struct {
		name    string
		timeout time.Duration
		cmd     string
	}{
		{
			name:    "near_timeout_exit",
			timeout: 400 * time.Millisecond,
			cmd:     "sleep 0.25; (sleep 0.25; echo late) &",
		},
		{
			name:    "timeout_shorter_than_grace",
			timeout: 150 * time.Millisecond,
			cmd:     "(sleep 0.25; echo late) &",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got detachRecorder
			cfg := DefaultConfig(t.TempDir())
			cfg.OutputExitGrace = 500 * time.Millisecond
			cfg.OnOutputDetached = got.add
			tracker, err := NewTracker(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(tracker.Close)

			proc, err := tracker.Start(StartOptions{
				Command:          []string{"sh", "-c", tc.cmd},
				Timeout:          tc.timeout,
				WaitForOutputEOF: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-proc.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("process did not finish")
			}
			out, err := os.ReadFile(proc.StdoutPath)
			if err != nil {
				t.Fatal(err)
			}
			if string(out) != "late\n" {
				t.Errorf("stdout = %q, want %q", out, "late\n")
			}
			if p := proc.ToProto(); p.GetExitCode() != 0 {
				t.Errorf("exit_code = %d, want 0", p.GetExitCode())
			}
			if reasons := got.get(); len(reasons) != 0 {
				t.Errorf("OnOutputDetached = %q, want no call", reasons)
			}
		})
	}
}

// TestWF28WaitForOutputEOFStderrOnly checks WF-28 when stdout closes
// immediately at leader exit and a child holds only stderr open past
// OutputExitGrace.
func TestWF28WaitForOutputEOFStderrOnly(t *testing.T) {
	var got detachRecorder
	cfg := DefaultConfig(t.TempDir())
	cfg.OutputExitGrace = 50 * time.Millisecond
	cfg.OnOutputDetached = got.add
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	proc, err := tracker.Start(StartOptions{
		Command:          []string{"sh", "-c", "(sleep 0.3; echo late-err >&2) >/dev/null &"},
		Timeout:          5 * time.Second,
		WaitForOutputEOF: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-proc.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("process did not finish")
	}
	stdout, err := os.ReadFile(proc.StdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := os.ReadFile(proc.StderrPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(stdout) != 0 {
		t.Errorf("stdout = %q, want empty", stdout)
	}
	if string(stderr) != "late-err\n" {
		t.Errorf("stderr = %q, want %q", stderr, "late-err\n")
	}
	if p := proc.ToProto(); p.GetExitCode() != 0 {
		t.Errorf("exit_code = %d, want 0", p.GetExitCode())
	}
	if reasons := got.get(); len(reasons) != 0 {
		t.Errorf("OnOutputDetached = %q, want no call", reasons)
	}
}

// TestWF28WaitForOutputEOFDefaultAndZeroTimeouts checks WF-28 when Timeout is
// zero: a nonzero DefaultProcessTimeout bounds the EOF wait, and both timeouts
// zero wait without a deadline until the child closes output.
func TestWF28WaitForOutputEOFDefaultAndZeroTimeouts(t *testing.T) {
	t.Run("default_process_timeout", func(t *testing.T) {
		var got detachRecorder
		cfg := DefaultConfig(t.TempDir())
		cfg.DefaultProcessTimeout = 400 * time.Millisecond
		cfg.OutputExitGrace = 50 * time.Millisecond
		cfg.OnOutputDetached = got.add
		tracker, err := NewTracker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tracker.Close)

		started := time.Now()
		proc, err := tracker.Start(StartOptions{
			Command:          []string{"sh", "-c", "sleep 30 & echo $!"},
			WaitForOutputEOF: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proc.Done():
		case <-time.After(5 * time.Second):
			out, _, _ := ReadSpool(proc.StdoutPath, 0)
			killAtCleanup(t, string(out))
			t.Fatal("process did not finish at DefaultProcessTimeout")
		}
		out, err := os.ReadFile(proc.StdoutPath)
		if err != nil {
			t.Fatal(err)
		}
		killAtCleanup(t, string(out))
		if elapsed := time.Since(started); elapsed < 300*time.Millisecond {
			t.Errorf("exited after %v, want wait bounded by ~400ms DefaultProcessTimeout", elapsed)
		}
		p := proc.ToProto()
		if p.GetExitCode() != 0 || p.TimedOut == nil || p.GetTimedOut() {
			t.Errorf("exit_code=%d timed_out=%v, want 0 and explicit false", p.GetExitCode(), p.TimedOut)
		}
		if reasons := got.get(); !slices.Equal(reasons, []string{OutputDetachTimeout, OutputDetachTimeout}) {
			t.Errorf("OnOutputDetached = %q, want [%s %s]", reasons, OutputDetachTimeout, OutputDetachTimeout)
		}
	})

	t.Run("both_timeouts_zero_unbounded", func(t *testing.T) {
		var got detachRecorder
		cfg := DefaultConfig(t.TempDir())
		cfg.DefaultProcessTimeout = 0
		cfg.OutputExitGrace = 50 * time.Millisecond
		cfg.OnOutputDetached = got.add
		tracker, err := NewTracker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tracker.Close)

		proc, err := tracker.Start(StartOptions{
			Command:          []string{"sh", "-c", "(sleep 0.3; echo unbounded) &"},
			WaitForOutputEOF: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proc.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("process did not finish")
		}
		out, err := os.ReadFile(proc.StdoutPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != "unbounded\n" {
			t.Errorf("stdout = %q, want %q", out, "unbounded\n")
		}
		if reasons := got.get(); len(reasons) != 0 {
			t.Errorf("OnOutputDetached = %q, want no call", reasons)
		}
	})
}

// TestWF28WaitForOutputEOFIgnoredOnPTY checks WF-28: WaitForOutputEOF has no
// effect on a PTY process, which still uses the PTY drain path rather than
// waiting for the command timeout.
func TestWF28WaitForOutputEOFIgnoredOnPTY(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	started := time.Now()
	proc, err := tracker.Start(StartOptions{
		Command:          []string{"sh", "-c", "sleep 30 & echo $!"},
		Timeout:          10 * time.Second,
		TTY:              &TTYOptions{Rows: 24, Cols: 80},
		WaitForOutputEOF: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-proc.Done():
	case <-time.After(3 * time.Second):
		out, _, _ := ReadSpool(proc.StdoutPath, 0)
		killAtCleanup(t, string(out))
		t.Fatal("PTY process with WaitForOutputEOF=true blocked past outputDrainFallback")
	}
	out, err := os.ReadFile(proc.StdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	killAtCleanup(t, string(out))
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("PTY process took %v, expected prompt exit", elapsed)
	}
}

// TestWF28CloseInputDuringEOFWait checks that CloseInput during a widened
// WaitForOutputEOF wait ignores os.ErrClosed from cmd.Wait having closed the
// stdin pipe instead of returning an internal error.
func TestWF28CloseInputDuringEOFWait(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	cfg.OutputExitGrace = 50 * time.Millisecond
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	proc, err := tracker.Start(StartOptions{
		Command:          []string{"sh", "-c", "(sleep 0.4; echo ok) &"},
		Stdin:            true,
		Timeout:          5 * time.Second,
		WaitForOutputEOF: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !proc.leaderReaped.Load() {
		if time.Now().After(deadline) {
			t.Fatal("leader did not exit")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if proc.Exited() {
		t.Fatal("process exited before child closed output")
	}
	if err := tracker.CloseInput(proc.ProcessID); err != nil {
		t.Fatalf("CloseInput during EOF wait = %v, want nil", err)
	}
	if err := tracker.CloseInput(proc.ProcessID); err != nil {
		t.Fatalf("second CloseInput = %v, want nil", err)
	}
	select {
	case <-proc.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("process did not finish")
	}
	out, err := os.ReadFile(proc.StdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "ok\n" {
		t.Errorf("stdout = %q, want %q", out, "ok\n")
	}
}

// TestWF28SignalDuringSetsidEOFWait checks that after a leader exits and its
// process group is empty while a setsid child holds stdout open, reap marks
// pgidGone before setting leaderReaped (stopping further kill(-pid, sig)
// calls), Signal returns nil after reapWaitTimeout, and the concurrency slot
// stays held until timeout expires.
func TestWF28SignalDuringSetsidEOFWait(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not found")
	}
	cfg := DefaultConfig(t.TempDir())
	cfg.MaxConcurrentProcesses = 1
	cfg.OutputExitGrace = 50 * time.Millisecond
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	proc, err := tracker.Start(StartOptions{
		Command: []string{python, "-c", `
import os, time
r, w = os.pipe()
child = os.fork()
if child == 0:
    os.setsid()
    os.write(w, b"x")
    time.sleep(30)
    os._exit(0)
os.read(r, 1)
print(child, flush=True)
`},
		Timeout:          1500 * time.Millisecond,
		WaitForOutputEOF: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		out, _, err := ReadSpool(proc.StdoutPath, 0)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(out), "\n") {
			childPID := killAtCleanup(t, string(out))
			t.Cleanup(func() { _ = syscall.Kill(-childPID, syscall.SIGKILL) })
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("did not read setsid child PID, stdout=%q", out)
		}
		time.Sleep(5 * time.Millisecond)
	}
	for !proc.leaderReaped.Load() {
		if time.Now().After(deadline) {
			t.Fatal("leader did not exit")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !proc.pgidGone.Load() {
		t.Errorf("pgidGone = false after setsid leader reaped, want true")
	}

	// SignalProcess(SIGKILL) waits reapWaitTimeout (1s) and returns nil while
	// the setsid child still holds stdout and keeps the concurrency slot held.
	if err := tracker.Signal(context.Background(), proc.ProcessID, syscall.SIGKILL); err != nil {
		t.Fatalf("Signal(SIGKILL) during setsid EOF wait = %v, want nil", err)
	}
	if proc.Exited() {
		t.Error("process marked exited before timeout while setsid child still holds stdout")
	}
	if _, err := tracker.Start(StartOptions{Command: []string{"true"}}); !errors.Is(err, ErrTooManyProcesses) {
		t.Fatalf("Start while setsid child holds slot = %v, want ErrTooManyProcesses", err)
	}

	select {
	case <-proc.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("process did not finish at timeout")
	}
	p := proc.ToProto()
	if p.GetExitCode() != 0 || p.TimedOut == nil || p.GetTimedOut() {
		t.Errorf("exit_code=%d timed_out=%v, want 0 and explicit false", p.GetExitCode(), p.TimedOut)
	}
}

// TestWF28SignalPGIDGoneTransitions covers both pgidGone branches in
// Tracker.Signal:
//  1. A short same-PGID child keeps the group populated when reap runs (so
//     pgidGone stays false), then exits while a setsid child keeps stdout open;
//     Tracker.Signal observes ESRCH with leaderReaped=true and sets pgidGone.
//  2. Once pgidGone is true, Tracker.Signal skips syscall.Kill(-pid, sig) and
//     does not signal an unrelated live process group sharing that PGID.
func TestWF28SignalPGIDGoneTransitions(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not found")
	}
	cfg := DefaultConfig(t.TempDir())
	cfg.OutputExitGrace = 50 * time.Millisecond
	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	gate := filepath.Join(t.TempDir(), "release-same-pgid")
	proc, err := tracker.Start(StartOptions{
		Command: []string{python, "-c", `
import os, sys, time
gate = sys.argv[1]
r, w = os.pipe()
setsid_child = os.fork()
if setsid_child == 0:
    os.setsid()
    os.write(w, b"x")
    time.sleep(30)
    os._exit(0)
os.read(r, 1)
same_pgid = os.fork()
if same_pgid == 0:
    os.close(1)
    os.close(2)
    while not os.path.exists(gate):
        time.sleep(0.01)
    os._exit(0)
print(f"{setsid_child} {same_pgid}", flush=True)
`, gate},
		Timeout:          4 * time.Second,
		WaitForOutputEOF: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	var samePGIDPID int
	for {
		out, _, err := ReadSpool(proc.StdoutPath, 0)
		if err != nil {
			t.Fatal(err)
		}
		if line, _, ok := strings.Cut(string(out), "\n"); ok {
			fields := strings.Fields(line)
			if len(fields) != 2 {
				t.Fatalf("unexpected stdout line %q", line)
			}
			setsidPID := killAtCleanup(t, fields[0])
			t.Cleanup(func() { _ = syscall.Kill(-setsidPID, syscall.SIGKILL) })
			samePGIDPID = killAtCleanup(t, fields[1])
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("did not read child PIDs, stdout=%q", out)
		}
		time.Sleep(5 * time.Millisecond)
	}

	for !proc.leaderReaped.Load() {
		if time.Now().After(deadline) {
			t.Fatal("leader was not reaped")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Same-PGID child is still alive, so reap must have left pgidGone=false.
	if proc.pgidGone.Load() {
		t.Fatal("pgidGone = true while same-PGID child is still alive")
	}

	// Release the same-PGID child and wait for the group to become empty.
	if err := os.WriteFile(gate, []byte("go"), 0o644); err != nil {
		t.Fatal(err)
	}
	for !errors.Is(syscall.Kill(-proc.Pid, 0), syscall.ESRCH) {
		if time.Now().After(deadline) {
			t.Fatalf("same-PGID child %d did not exit", samePGIDPID)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Branch 1: Signal gets ESRCH after leaderReaped=true and sets pgidGone.
	sigCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_ = tracker.Signal(sigCtx, proc.ProcessID, syscall.SIGTERM)
	if !proc.pgidGone.Load() {
		t.Fatal("pgidGone = false after Signal observed ESRCH on reaped leader")
	}

	// Branch 2: With pgidGone=true, Signal must skip kill(-pid, sig) and leave
	// a simulated reused PGID untouched.
	victim := exec.Command("sleep", "30")
	victim.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := victim.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-victim.Process.Pid, syscall.SIGKILL)
		_ = victim.Wait()
	})

	proc.mu.Lock()
	origPID := proc.Pid
	proc.Pid = victim.Process.Pid
	proc.mu.Unlock()
	t.Cleanup(func() {
		proc.mu.Lock()
		proc.Pid = origPID
		proc.mu.Unlock()
	})

	sigCtx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()
	// With pgidGone=true, Signal skips kill(-pid, SIGKILL) and falls through
	// to waitReaped, which blocks until sigCtx2 expires. If the guard were
	// missing, kill(-victim.Pid, SIGKILL) would succeed and return nil at once.
	if err := tracker.Signal(sigCtx2, proc.ProcessID, syscall.SIGKILL); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Signal(SIGKILL) with pgidGone=true = %v, want context.DeadlineExceeded", err)
	}
	var ws syscall.WaitStatus
	wpid, err := syscall.Wait4(victim.Process.Pid, &ws, syscall.WNOHANG, nil)
	if err != nil || wpid != 0 {
		t.Fatalf("victim PGID %d exited/signaled despite pgidGone=true (wpid=%d, status=%v, err=%v)", victim.Process.Pid, wpid, ws, err)
	}
}
