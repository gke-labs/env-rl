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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// DefaultLogDir is the primary location for log spooling on disk/volume.
	DefaultLogDir = "/var/log/ate-jobs"
	// DefaultMaxConcurrentProcesses is the default limit on active running jobs.
	DefaultMaxConcurrentProcesses = 10
	// DefaultMaxLogBytes is the default maximum log size per stream (10 MB).
	DefaultMaxLogBytes int64 = 10 * 1024 * 1024
	// DefaultProcessTimeout is the default watchdog timeout for running processes (1 hour).
	DefaultProcessTimeout = 1 * time.Hour
	// DefaultRetentionPeriod is the default time after completion before pruning logs (1 hour).
	DefaultRetentionPeriod = 1 * time.Hour
	// DefaultMaxRetainedProcesses is the maximum number of completed processes kept in history.
	DefaultMaxRetainedProcesses = 100
)

// Errors returned by Tracker operations. The gRPC service maps them to
// status codes.
var (
	// ErrNotFound is returned when no process has the given ID.
	ErrNotFound = errors.New("process not found")
	// ErrExited is returned when an operation needs a running process but it has exited.
	ErrExited = errors.New("process has exited")
	// ErrNoStdin is returned when writing input to a process started without stdin.
	ErrNoStdin = errors.New("process was started without stdin")
	// ErrStdinClosed is returned when writing input after stdin has been closed.
	ErrStdinClosed = errors.New("stdin is closed")
	// ErrNoTTY is returned when resizing a process started without a PTY.
	ErrNoTTY = errors.New("process was started without a tty")
	// ErrTooManyProcesses is returned when the concurrency limit is reached.
	ErrTooManyProcesses = errors.New("maximum concurrent processes limit reached")
)

// TrackerConfig holds resource management and isolation options for the process tracker.
type TrackerConfig struct {
	// LogDir is the directory where process stdout/stderr logs are stored.
	LogDir string
	// Workspace is the working and confinement directory for process operations.
	Workspace string
	// MaxConcurrentProcesses limits simultaneous active running commands. 0 means unlimited.
	MaxConcurrentProcesses int
	// MaxLogBytes caps stdout and stderr logs per command. 0 means unlimited.
	MaxLogBytes int64
	// DefaultProcessTimeout is the maximum duration a process is allowed to run
	// before being killed, unless the start request sets its own timeout.
	DefaultProcessTimeout time.Duration
	// RetentionPeriod is how long completed process logs are kept before being pruned.
	RetentionPeriod time.Duration
	// MaxRetainedProcesses caps total historical completed processes kept in memory.
	MaxRetainedProcesses int
	// OnExit, if set, is called once per process after it is reaped, with
	// its run time and how it ended: one of the ExitClass values.
	OnExit func(d time.Duration, exitClass string)
	// OutputExitGrace is how long the tracker waits, after a process started
	// without a PTY exited, for a descendant that still holds the stdout or
	// stderr of the process to close them, before it records the exit. The
	// tracker drops what is written to them after that. Zero means 250 ms,
	// and NewTracker refuses a negative value. The process keeps its
	// concurrency slot during the grace. With a grace of reapWaitTimeout
	// (1 s) or more, SignalProcess and WriteProcessInput on a process that
	// is gone can return during the grace, before the exit is recorded: the
	// first with no error, the second with ErrStdinClosed.
	OutputExitGrace time.Duration
	// OnOutputDetached, if set, is called once for each output stream
	// (stdout, stderr) that had not reached end of file when the tracker
	// stopped its copy, with the reason: OutputDetachGrace,
	// OutputDetachTimeout, or OutputDetachDrainLimit. The tracker also logs
	// each one. The call comes before the exit is recorded, so it must not
	// block.
	OnOutputDetached func(reason string)
}

// How a process ended, as passed to TrackerConfig.OnExit. A bounded
// vocabulary, fit for a metric label; the command never is.
const (
	ExitClassZero    = "zero"    // exited with status 0
	ExitClassNonzero = "nonzero" // exited with another status
	ExitClassSignal  = "signal"  // killed by a signal other than the timeout's
	ExitClassTimeout = "timeout" // killed by the tracker's timeout
)

// resolveDefaultLogDir returns /var/log/ate-jobs or falls back to os.TempDir if not writable.
func resolveDefaultLogDir() string {
	if env := os.Getenv("LOG_DIR"); env != "" {
		return env
	}
	if err := os.MkdirAll(DefaultLogDir, 0755); err == nil {
		return DefaultLogDir
	}
	return filepath.Join(os.TempDir(), "ate-jobs")
}

// DefaultConfig returns standard production settings for Tracker.
func DefaultConfig(logDir string) TrackerConfig {
	if logDir == "" {
		logDir = resolveDefaultLogDir()
	}
	return TrackerConfig{
		LogDir:                 logDir,
		MaxConcurrentProcesses: DefaultMaxConcurrentProcesses,
		MaxLogBytes:            DefaultMaxLogBytes,
		DefaultProcessTimeout:  DefaultProcessTimeout,
		RetentionPeriod:        DefaultRetentionPeriod,
		MaxRetainedProcesses:   DefaultMaxRetainedProcesses,
	}
}

// TTYOptions configures a pseudo-terminal for a process.
type TTYOptions struct {
	Rows uint32
	Cols uint32
}

// StartOptions describes a process to launch.
type StartOptions struct {
	// Command is the binary and its arguments.
	Command []string
	// Cwd is the working directory; empty means the tracker's Workspace.
	Cwd string
	// Env holds extra environment variables layered on the guest's environment.
	Env map[string]string
	// Stdin opens a pipe for standard input fed by WriteInput. When false,
	// stdin reads as empty (unless TTY is set, which implicitly enables stdin).
	Stdin bool
	// Timeout kills the process group after this duration. Zero uses the
	// tracker's DefaultProcessTimeout.
	Timeout time.Duration
	// TTY allocates a pseudo-terminal as the process's controlling terminal,
	// merges stdout/stderr onto stdout (exempt from MaxLogBytes), and enables
	// stdin and Resize.
	TTY *TTYOptions
	// WaitForOutputEOF, when true on a non-PTY process, waits until stdout and
	// stderr have reached end of file before recording the process as exited
	// instead of stopping after OutputExitGrace. Bounded by the process's
	// effective timeout (Timeout, or DefaultProcessTimeout when zero), floored
	// at OutputExitGrace after the leader exits so true never waits less than
	// false; unbounded when both Timeout and DefaultProcessTimeout are zero.
	// While waiting, the process keeps its concurrency slot and a background
	// child holding stdout or stderr open delays the exit until it closes them
	// or the timeout expires. On timeout expiry during the EOF wait, the
	// streams are drained and detached (OutputDetachTimeout), Process.timed_out
	// stays false, ExitCode stays the leader's status, and surviving children
	// are not killed.
	WaitForOutputEOF bool
}

// ProcessState tracks the execution state and I/O handles of a process.
type ProcessState struct {
	mu         sync.RWMutex
	ProcessID  string
	Command    []string
	Pid        int
	State      ateenvv1alpha.ProcessState
	ExitCode   int32          // valid once exited and Signal == 0
	Signal     syscall.Signal // nonzero if the process was terminated by a signal
	StartedAt  time.Time
	FinishedAt time.Time
	// recordedAt is when reap recorded PROCESS_STATE_EXITED, after any output
	// grace or EOF wait. pruneExpired uses it for RetentionPeriod and
	// trimRetained for MaxRetainedProcesses eviction order, while FinishedAt
	// keeps leader exit.
	recordedAt time.Time
	// forget sets pruned and the spool sizes it saw before it removes the
	// spool. A stream short of them lost output (RS-48).
	pruned                     bool
	prunedStdout, prunedStderr int64

	StdoutPath string
	StderrPath string

	// stdinLock holds one token, which WriteInput, CloseInput and reap take
	// to use stdin and stdinClosed. It is a channel, so that a WriteInput
	// whose caller cancels stops waiting for it (WF-30).
	stdinLock   chan struct{}
	stdin       *os.File // write end of the stdin pipe, or ptmx; nil when started without stdin or TTY
	stdinClosed bool

	ptmx    *os.File      // non-nil when started with a PTY
	ptyDone chan struct{} // closed once copyPTY drains ptmx

	output       *notifier
	done         chan struct{}
	timer        *time.Timer
	timedOut     atomic.Bool // set when the timeout fired and killed the process
	leaderReaped atomic.Bool // set once cmd.Wait returns in reap
	pgidGone     atomic.Bool // set once leaderReaped and kill(-pid, ...) returned ESRCH
	proc         *os.Process // cmd.Process, set before reap starts
}

// lostOutput reports whether forget removed the spool before a stream at these
// offsets read all of it (RS-48).
func (p *ProcessState) lostOutput(stdout, stderr int64) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.pruned && (stdout < p.prunedStdout || stderr < p.prunedStderr)
}

// Exited reports whether the process has been reaped.
func (p *ProcessState) Exited() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.State == ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED
}

// Done returns a channel closed once the process has exited, its exit is
// recorded and its log spool is final.
func (p *ProcessState) Done() <-chan struct{} { return p.done }

// lockStdin takes the stdin token, or returns ctx.Err() if ctx ends first.
func (p *ProcessState) lockStdin(ctx context.Context) error {
	select {
	case p.stdinLock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *ProcessState) unlockStdin() { <-p.stdinLock }

// writeStdin writes data to stdin until all of it is written, the write
// fails, or ctx ends. When ctx ends, an expired write deadline stops the
// write, which returns os.ErrDeadlineExceeded and the bytes written so far.
// Nothing is written after writeStdin returns (WF-30). The caller holds the
// stdin token, so no other write sees the deadline.
func (p *ProcessState) writeStdin(ctx context.Context, data []byte) (int, error) {
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = p.stdin.SetWriteDeadline(time.Now())
		close(interrupted)
	})
	n, err := p.stdin.Write(data)
	if !stop() {
		<-interrupted
		_ = p.stdin.SetWriteDeadline(time.Time{})
	}
	return n, err
}

// reapWaitTimeout bounds how long Signal, WriteInput and Resize wait for reap
// once a system call error shows that the process is gone (#25, #37).
const reapWaitTimeout = time.Second

// errReapWaitTimeout is returned by waitReaped when reap has not closed done
// within reapWaitTimeout.
var errReapWaitTimeout = errors.New("reap did not finish within reapWaitTimeout")

// waitReaped waits until reap has released the concurrency slot and closed
// done. It returns nil once done is closed, ctx.Err() if the caller's context
// ends first, and errReapWaitTimeout after reapWaitTimeout.
func (p *ProcessState) waitReaped(ctx context.Context) error {
	select {
	case <-p.done:
		return nil
	default:
	}
	timer := time.NewTimer(reapWaitTimeout)
	defer timer.Stop()
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return errReapWaitTimeout
	}
}

// OutputChanged returns a channel closed the next time bytes are appended to
// either output spool. Obtain it before reading the spool to avoid missing a
// wakeup.
func (p *ProcessState) OutputChanged() <-chan struct{} { return p.output.wait() }

// ToProto converts a ProcessState to the protobuf Process message.
func (p *ProcessState) ToProto() *ateenvv1alpha.Process {
	p.mu.RLock()
	defer p.mu.RUnlock()

	proto := &ateenvv1alpha.Process{
		ProcessId: p.ProcessID,
		Command:   append([]string(nil), p.Command...),
		Pid:       int32(p.Pid),
		State:     p.State,
		StartedAt: timestamppb.New(p.StartedAt),
	}
	if p.State == ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED {
		proto.ExitCode = p.ExitCode
		if p.Signal != 0 {
			proto.ExitCode = 128 + int32(FromSyscallSignal(p.Signal))
		}
	}
	if !p.FinishedAt.IsZero() {
		proto.FinishedAt = timestamppb.New(p.FinishedAt)
	}
	if p.State == ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED {
		// The signal guard is exitClassOf's: the timer can fire between
		// cmd.Wait and timer.Stop in reap, setting timedOut for a process
		// that had already exited on its own (see reap).
		timedOut := p.timedOut.Load() && p.Signal != 0
		proto.TimedOut = &timedOut
	}
	return proto
}

// notifier broadcasts "something changed" to any number of waiters by
// closing and replacing a channel.
type notifier struct {
	mu sync.Mutex
	ch chan struct{}
}

func newNotifier() *notifier { return &notifier{ch: make(chan struct{})} }

func (n *notifier) wait() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.ch
}

func (n *notifier) notify() {
	n.mu.Lock()
	close(n.ch)
	n.ch = make(chan struct{})
	n.mu.Unlock()
}

// Tracker manages process lifecycles, resource limits, and log cleanup.
type Tracker struct {
	mu              sync.RWMutex
	config          TrackerConfig
	processes       map[string]*ProcessState
	activeProcesses int
	stopPruner      chan struct{}
	closeOnce       sync.Once

	// outputGrace is how long reap waits for the output pipes of an exited
	// process to reach end of file before it records the exit:
	// config.OutputExitGrace, or outputExitGrace when that is zero. Tests
	// also set it here, to zero for no grace, which the configuration
	// cannot ask for.
	outputGrace time.Duration
}

// NewTracker creates a new process Tracker.
func NewTracker(cfg TrackerConfig) (*Tracker, error) {
	if cfg.LogDir == "" {
		cfg.LogDir = filepath.Join(os.TempDir(), "ate-jobs")
	}
	outputGrace := cfg.OutputExitGrace
	switch {
	case outputGrace < 0:
		return nil, fmt.Errorf("OutputExitGrace is negative: %v", outputGrace)
	case outputGrace == 0:
		outputGrace = outputExitGrace
	}
	if err := os.MkdirAll(cfg.LogDir, 0755); err != nil {
		return nil, fmt.Errorf("creating log directory: %w", err)
	}

	t := &Tracker{
		config:      cfg,
		processes:   make(map[string]*ProcessState),
		stopPruner:  make(chan struct{}),
		outputGrace: outputGrace,
	}
	go t.prunerLoop()
	return t, nil
}

// Close stops the background pruner. Close does not wait for the pruner to
// exit. Later calls do nothing. Close does not signal running processes, and
// Start and Get keep working after it.
func (t *Tracker) Close() {
	t.closeOnce.Do(func() { close(t.stopPruner) })
}

// generateUniqueID generates a cryptographically random, collision-free process ID.
func (t *Tracker) generateUniqueID() string {
	b := make([]byte, 12)
	for {
		_, _ = rand.Read(b)
		id := fmt.Sprintf("proc-%s", hex.EncodeToString(b))

		t.mu.RLock()
		_, exists := t.processes[id]
		t.mu.RUnlock()

		if !exists {
			return id
		}
	}
}

// cappedWriter limits total bytes written, appends a warning when exceeded,
// and reports every write to onWrite.
type cappedWriter struct {
	w       io.Writer
	limit   int64
	written int64
	warned  bool
	onWrite func()
}

func (cw *cappedWriter) Write(p []byte) (int, error) {
	if cw.onWrite != nil {
		defer cw.onWrite()
	}
	if cw.limit <= 0 {
		return cw.w.Write(p)
	}
	if cw.written >= cw.limit {
		cw.warnOnce()
		return len(p), nil
	}

	remaining := cw.limit - cw.written
	toWrite := p
	if int64(len(p)) > remaining {
		toWrite = p[:remaining]
	}

	n, err := cw.w.Write(toWrite)
	cw.written += int64(n)
	if int64(len(p)) > remaining {
		cw.warnOnce()
	}
	return len(p), err
}

func (cw *cappedWriter) warnOnce() {
	if cw.warned {
		return
	}
	cw.warned = true
	_, _ = fmt.Fprintf(cw.w, "\n\n[guest: maximum log limit of %d MB exceeded; remaining output truncated]\n", cw.limit/(1024*1024))
}

// Start launches a new background process, enforcing concurrency and resource limits.
func (t *Tracker) Start(opts StartOptions) (_ *ProcessState, err error) {
	if len(opts.Command) == 0 {
		return nil, errors.New("command cannot be empty")
	}

	t.mu.Lock()
	if t.config.MaxConcurrentProcesses > 0 && t.activeProcesses >= t.config.MaxConcurrentProcesses {
		t.mu.Unlock()
		return nil, fmt.Errorf("%w (%d)", ErrTooManyProcesses, t.config.MaxConcurrentProcesses)
	}
	t.activeProcesses++
	t.mu.Unlock()

	processID := t.generateUniqueID()
	stdoutPath := filepath.Join(t.config.LogDir, processID+".stdout")
	stderrPath := filepath.Join(t.config.LogDir, processID+".stderr")

	stdoutFile, err := os.OpenFile(stdoutPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		t.decrementActive()
		return nil, fmt.Errorf("creating stdout log: %w", err)
	}
	// A start that fails leaves no spool file (WF-29).
	defer func() {
		if err != nil {
			_ = os.Remove(stdoutPath)
			_ = os.Remove(stderrPath)
		}
	}()
	stderrFile, err := os.OpenFile(stderrPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		stdoutFile.Close()
		t.decrementActive()
		return nil, fmt.Errorf("creating stderr log: %w", err)
	}

	state := &ProcessState{
		ProcessID:  processID,
		Command:    append([]string(nil), opts.Command...),
		State:      ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING,
		StdoutPath: stdoutPath,
		StderrPath: stderrPath,
		output:     newNotifier(),
		done:       make(chan struct{}),
		stdinLock:  make(chan struct{}, 1),
	}

	cmd := exec.Command(opts.Command[0], opts.Command[1:]...)
	if opts.Cwd != "" {
		cmd.Dir = opts.Cwd
	} else if t.config.Workspace != "" {
		cmd.Dir = t.config.Workspace
	}
	if len(opts.Env) > 0 {
		cmd.Env = os.Environ()
		for k, v := range opts.Env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
	}
	var ttySlave *os.File
	// Without a PTY, the process writes to two pipes that the tracker owns,
	// and copiers move them into the spool. outW and errW are the write ends,
	// and stdinR the read end of the stdin pipe, closed here once the process
	// holds its own copies.
	var outW, errW, stdinR *os.File
	var copiers []*outputCopier
	closeAll := func(files ...*os.File) {
		for _, f := range files {
			if f != nil {
				_ = f.Close()
			}
		}
	}
	if opts.TTY != nil {
		ptmx, slave, err := openPTY(opts.TTY.Rows, opts.TTY.Cols)
		if err != nil {
			stdoutFile.Close()
			stderrFile.Close()
			t.decrementActive()
			return nil, fmt.Errorf("allocating pty: %w", err)
		}
		ttySlave = slave
		state.ptmx = ptmx
		state.stdin = ptmx
		state.ptyDone = make(chan struct{})
		cmd.Stdin = ttySlave
		cmd.Stdout = ttySlave
		cmd.Stderr = ttySlave
		cmd.SysProcAttr = ptySysProcAttr()
	} else {
		// The tracker makes the output pipes itself, and does not hand
		// os/exec an io.Writer: with a writer, cmd.Wait returns only when
		// every holder of the pipe closed it, so a descendant that outlives
		// the process would keep its exit from being recorded (#43).
		outR, w, err := os.Pipe()
		if err != nil {
			closeAll(stdoutFile, stderrFile)
			t.decrementActive()
			return nil, fmt.Errorf("opening stdout pipe: %w", err)
		}
		outW = w
		errR, w, err := os.Pipe()
		if err != nil {
			closeAll(outR, outW, stdoutFile, stderrFile)
			t.decrementActive()
			return nil, fmt.Errorf("opening stderr pipe: %w", err)
		}
		errW = w
		cmd.Stdout = outW
		cmd.Stderr = errW
		// Wrap the spool writers with byte limiters to prevent disk fill-up
		// and wake output streamers on every write.
		copiers = []*outputCopier{
			newOutputCopier(outR, &cappedWriter{w: stdoutFile, limit: t.config.MaxLogBytes, onWrite: state.output.notify}),
			newOutputCopier(errR, &cappedWriter{w: stderrFile, limit: t.config.MaxLogBytes, onWrite: state.output.notify}),
		}
		// Give the process its own group so signals reach the whole tree.
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

		if opts.Stdin {
			// cmd.StdinPipe hides its *os.File behind an io.WriteCloser.
			// WriteInput needs the file for the write deadline that
			// ends a write whose caller cancels (WF-30).
			r, w, err := os.Pipe()
			if err != nil {
				closeAll(outR, outW, errR, errW, stdoutFile, stderrFile)
				t.decrementActive()
				return nil, fmt.Errorf("opening stdin pipe: %w", err)
			}
			stdinR = r
			cmd.Stdin = r
			state.stdin = w
		}
	}

	state.StartedAt = time.Now()
	if err := cmd.Start(); err != nil {
		if ttySlave != nil {
			_ = ttySlave.Close()
		}
		if state.ptmx != nil {
			_ = state.ptmx.Close()
		}
		closeAll(outW, errW, stdinR)
		if state.ptmx == nil && state.stdin != nil {
			_ = state.stdin.Close()
		}
		for _, c := range copiers {
			_ = c.r.Close()
		}
		stdoutFile.Close()
		stderrFile.Close()
		t.decrementActive()
		return nil, fmt.Errorf("starting process: %w", err)
	}
	// The process holds its own copies of the write ends. Close these, so
	// the copiers reach EOF when the last holder closes its copy, and close
	// the read end of stdin, so writes fail with EPIPE once no process holds
	// it.
	closeAll(outW, errW, stdinR)
	for _, c := range copiers {
		go c.run()
	}
	if ttySlave != nil {
		// Close the parent's copy of the slave PTY so master reads observe
		// EIO/EOF as soon as the child closes its slave descriptor.
		_ = ttySlave.Close()
		// TTY processes are exempt from MaxLogBytes (limit: 0) so long-running
		// interactive sessions (top, vim, shells) do not get truncated.
		go copyPTY(state.ptmx, &cappedWriter{w: stdoutFile, limit: 0, onWrite: state.output.notify}, state.ptyDone)
	}
	state.Pid = cmd.Process.Pid
	state.proc = cmd.Process

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = t.config.DefaultProcessTimeout
	}
	var outputDeadline time.Time
	if timeout > 0 {
		outputDeadline = state.StartedAt.Add(timeout)
		state.timer = time.AfterFunc(timeout, func() {
			state.timedOut.Store(true)
			_ = t.Signal(context.Background(), processID, syscall.SIGKILL)
		})
	}

	t.mu.Lock()
	t.processes[processID] = state
	t.mu.Unlock()

	go t.reap(state, cmd, stdoutFile, stderrFile, copiers, opts.WaitForOutputEOF, outputDeadline)
	return state, nil
}

// copyPTY drains the PTY master into dst until EOF or EIO (returned on Linux
// when the last slave descriptor closes).
func copyPTY(ptmx *os.File, dst io.Writer, done chan<- struct{}) {
	defer close(done)
	buf := make([]byte, 32*1024)
	for {
		n, err := ptmx.Read(buf)
		if n > 0 {
			_, _ = dst.Write(buf[:n])
		}
		if err != nil {
			return
		}
	}
}

// reap waits for the process to exit, brings its output into the spool,
// releases its concurrency slot, records its exit and syncs the spool.
//
// The exit waits for a descendant that still holds the output for
// outputGrace at most (or until max(outputDeadline, now+outputGrace) when
// waitForOutputEOF is true, unbounded only when both Timeout and
// DefaultProcessTimeout are zero), and not for the spool sync (#43, #301).
// What such a descendant writes after that is dropped, as it is for a PTY:
// the spool does not change once the exit is recorded. reap reports each
// stream that it leaves before its end of file (reportOutputDetached).
func (t *Tracker) reap(state *ProcessState, cmd *exec.Cmd, stdoutFile, stderrFile *os.File, copiers []*outputCopier, waitForOutputEOF bool, outputDeadline time.Time) {
	// Wait returns once the process is reaped: the output goes through the
	// tracker's own pipes or a PTY, so os/exec has no copier to wait for.
	_ = cmd.Wait()
	finishedAt := time.Now()
	if state.ptmx == nil && state.stdin != nil {
		// Close the write end of the stdin pipe, as Wait does for
		// cmd.StdinPipe. Close interrupts a WriteInput blocked on a pipe that
		// a descendant holds and does not read, which holds the stdin token.
		// WriteInput maps the closed file to ErrExited.
		_ = state.stdin.Close()
	}
	// Stop the timeout as soon as the process is reaped. A timer that fires
	// during the waits below would SIGKILL the process group after the
	// process ended, and set timedOut, which turns a process that another
	// signal killed into a "timeout" exit class. state.timer is set before
	// this goroutine starts, so reading it here needs no lock.
	if state.timer != nil {
		state.timer.Stop()
	}
	if errors.Is(syscall.Kill(-state.Pid, 0), syscall.ESRCH) {
		state.pgidGone.Store(true)
	}
	state.leaderReaped.Store(true)

	if state.ptyDone != nil {
		select {
		case <-state.ptyDone:
		case <-time.After(outputDrainFallback):
			// A descendant still holds the slave open. Closing the master
			// ends copyPTY's read; output the descendant writes later is lost.
		}
		// ptmx is also stdin. Close it before taking the stdin token: Close
		// interrupts a WriteInput blocked on a full terminal input queue,
		// which holds the token. WriteInput maps the closed file to ErrExited.
		_ = state.ptmx.Close()
		_ = state.lockStdin(context.Background())
		state.stdinClosed = true
		state.unlockStdin()
		<-state.ptyDone
	}
	if len(copiers) > 0 {
		// Output of the process can still be on its way through a child
		// that ends right after it: the reader of a process substitution
		// (exec > >(tee log) 2>&1) writes what the process wrote. By default,
		// give the pipes outputGrace to reach end of file, which they do at
		// once when no descendant holds them; a descendant that lives longer
		// does not delay the exit past the grace. When waitForOutputEOF is
		// true, wait until both pipes reach end of file, bounded by
		// outputDeadline when a process timeout is in effect (#301).
		var (
			waitCtx context.Context
			cancel  context.CancelFunc
		)
		if waitForOutputEOF {
			if !outputDeadline.IsZero() {
				remaining := time.Until(outputDeadline)
				if remaining < t.outputGrace {
					remaining = t.outputGrace
				}
				waitCtx, cancel = context.WithTimeout(context.Background(), remaining)
			} else {
				waitCtx, cancel = context.Background(), func() {}
			}
		} else {
			waitCtx, cancel = context.WithTimeout(context.Background(), t.outputGrace)
		}
		for _, c := range copiers {
			select {
			case <-c.done:
			case <-waitCtx.Done():
			}
		}
		cancel()
		// Then bring what the pipes hold now into the spool, up to
		// outputDrainLimit for each, so a reader that sees the exit also
		// sees the output up to this point, and close the spool to the
		// copiers: a reader that sees the exit can take the spool as final.
		for _, c := range copiers {
			c.drain()
		}
		streams := [...]string{"stdout", "stderr"} // the order of copiers in Start
		for i, c := range copiers {
			if reason := c.detach(); reason != "" {
				if waitForOutputEOF && reason == OutputDetachGrace {
					reason = OutputDetachTimeout
				}
				t.reportOutputDetached(state.ProcessID, streams[i], reason)
			}
		}
	}

	// Release the concurrency slot before the exit becomes observable.
	// Invariant: a process a caller has observed as PROCESS_STATE_EXITED
	// never holds a slot. That state is observable once State reads EXITED
	// under state.mu (GetProcess, the Exited check of the output stream) or
	// once done closes, and a caller that chains a wait and a start at
	// MaxConcurrentProcesses counts on the slot being free by then (#332).
	// Nothing runs in the slot any more: Wait has reaped the process.
	// SignalProcess, WriteProcessInput and ResizeProcess can see the exit
	// before this line, from the error of a system call (ESRCH, EPIPE, a
	// closed pipe or PTY), so they wait for reap (waitReaped) before they
	// report ErrExited (#25, #37).
	t.decrementActive()

	// Record the exit and trim the history under t.mu, so that the tracker
	// never holds more than MaxRetainedProcesses exited processes (WF-31).
	t.mu.Lock()
	state.mu.Lock()
	state.FinishedAt = finishedAt
	state.recordedAt = time.Now()
	state.State = ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED
	state.ExitCode, state.Signal = exitStatus(cmd.ProcessState)
	exitClass := exitClassOf(state.ExitCode, state.Signal, state.timedOut.Load())
	runTime := finishedAt.Sub(state.StartedAt)
	state.mu.Unlock()
	t.trimRetained()
	t.mu.Unlock()
	if t.config.OnExit != nil {
		t.config.OnExit(runTime, exitClass)
	}

	_ = state.lockStdin(context.Background())
	state.stdinClosed = true
	state.unlockStdin()

	close(state.done)
	state.output.notify()

	// The spool is final: copyPTY ended, or the copiers are detached. A
	// reader does not need the sync: it reads the spool through the same
	// file system. A descendant that still holds the pipes keeps its two
	// copiers and their read ends, which drop what it writes, until it
	// closes them. No slot and no timeout bounds those.
	_ = stdoutFile.Sync()
	_ = stderrFile.Sync()
	_ = stdoutFile.Close()
	_ = stderrFile.Close()
}

// reportOutputDetached logs that the copy of one output stream of a process
// stopped before the end of file, and calls TrackerConfig.OnOutputDetached.
// Without it, a command whose output a child still carried would return
// that output cut, and nothing would show it (WF-26). The line has the
// process ID, the stream, the reason, and the grace or the limit. It has no
// command line and no output.
func (t *Tracker) reportOutputDetached(processID, stream, reason string) {
	switch reason {
	case OutputDetachDrainLimit:
		log.Printf("guest/process: process %s: the drain of %s at the exit stopped at its limit of %d bytes (reason %s); the guest drops what the pipe still holds and what is written to it later",
			processID, stream, outputDrainLimit, reason)
	case OutputDetachTimeout:
		log.Printf("guest/process: process %s: %s was still open when the command timeout expired while waiting for output EOF (reason %s); the guest drops what is written to it later",
			processID, stream, reason)
	default:
		log.Printf("guest/process: process %s: %s was still open at the end of the output grace of %v (reason %s); the guest drops what is written to it later",
			processID, stream, t.outputGrace, reason)
	}
	if t.config.OnOutputDetached != nil {
		t.config.OnOutputDetached(reason)
	}
}

// exitClassOf classifies a reaped process for TrackerConfig.OnExit.
func exitClassOf(code int32, sig syscall.Signal, timedOut bool) string {
	switch {
	case timedOut && sig != 0:
		return ExitClassTimeout
	case sig != 0:
		return ExitClassSignal
	case code == 0:
		return ExitClassZero
	default:
		return ExitClassNonzero
	}
}

// exitStatus decodes how a waited process ended: (code, 0) for a normal
// exit or (0, signal) when terminated by a signal.
func exitStatus(ps *os.ProcessState) (int32, syscall.Signal) {
	if ps == nil {
		return -1, 0
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok {
		if ws.Signaled() {
			return 0, ws.Signal()
		}
		if ws.Exited() {
			return int32(ws.ExitStatus()), 0
		}
	}
	return int32(ps.ExitCode()), 0
}

func (t *Tracker) decrementActive() {
	t.mu.Lock()
	if t.activeProcesses > 0 {
		t.activeProcesses--
	}
	t.mu.Unlock()
}

// Get returns the process state for the given process ID.
func (t *Tracker) Get(processID string) (*ProcessState, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	p, ok := t.processes[processID]
	if !ok {
		return nil, ErrNotFound
	}
	return p, nil
}

// Signal delivers sig to the process group of a running process, or to the
// process itself once it left its group and the group is empty. When the
// process turns out to be gone, Signal waits for reap, bounded by ctx and
// reapWaitTimeout: it returns ErrExited once reap has released the slot, and
// nil if reap has not recorded the exit by then. A process that left its group
// while descendants stayed in it is not reached: kill(-pid) succeeds on the
// descendants.
func (t *Tracker) Signal(ctx context.Context, processID string, sig syscall.Signal) error {
	state, err := t.Get(processID)
	if err != nil {
		return err
	}

	state.mu.RLock()
	running := state.State == ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING
	pid := state.Pid
	state.mu.RUnlock()
	if !running {
		return ErrExited
	}

	// Negative PID targets the whole process group (the leader's PGID == PID
	// thanks to Setpgid). Skip once the leader has been reaped and the group
	// is empty, so later calls during a long output wait do not hit a reused
	// PGID.
	if !state.pgidGone.Load() {
		reaped := state.leaderReaped.Load()
		err = syscall.Kill(-pid, sig)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.ESRCH) {
			return fmt.Errorf("sending %v: %w", sig, err)
		}
		if reaped {
			state.pgidGone.Store(true)
		}
	}
	// No process is left in the group, but the process itself can still run
	// after moving to another group (setpgid). Signal it directly: os.Process
	// signals through a pidfd, or, without one, Process.Wait marks the process
	// done before wait4 reaps it, so this never reaches a reused PID.
	err = state.proc.Signal(sig)
	if err == nil {
		return nil
	}
	if !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("sending %v: %w", sig, err)
	}
	// The process is gone, which can be before reap releases the slot (#25).
	switch err := state.waitReaped(ctx); {
	case err == nil:
		return ErrExited
	case errors.Is(err, errReapWaitTimeout):
		// reap has not recorded the exit: it still waits for the output of
		// the process (up to outputGrace, or up to the command timeout when
		// wait_for_output_eof is set) or drains it into the spool. Nothing is
		// left to signal, and GetProcess still reports the process as running,
		// so this is not an exit either (WF-14).
		return nil
	default:
		return err
	}
}

// WriteInput writes data to the stdin of a process started with Stdin. When
// ctx ends, WriteInput stops waiting for the stdin token or for room in
// stdin and returns ctx.Err() with the bytes written so far (WF-30). ctx
// also bounds the wait for reap when the write finds stdin broken.
func (t *Tracker) WriteInput(ctx context.Context, processID string, data []byte) (int, error) {
	state, err := t.Get(processID)
	if err != nil {
		return 0, err
	}
	if state.stdin == nil {
		return 0, ErrNoStdin
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	// The stdin token is released explicitly, not with defer: the error
	// path below waits for reap to close done, and reap takes the token to
	// mark stdin closed before it closes done. Waiting with the token held
	// would stall reap until reapWaitTimeout, and for a PTY before reap has
	// even released the concurrency slot (#25).
	if err := state.lockStdin(ctx); err != nil {
		return 0, err
	}
	if state.stdinClosed {
		state.unlockStdin()
		if state.Exited() {
			return 0, ErrExited
		}
		return 0, ErrStdinClosed
	}
	n, err := state.writeStdin(ctx, data)
	state.unlockStdin()
	if err == nil {
		return n, nil
	}
	if errors.Is(err, os.ErrDeadlineExceeded) && ctx.Err() != nil {
		return n, ctx.Err()
	}
	if state.Exited() {
		return n, ErrExited
	}
	if !errors.Is(err, syscall.EPIPE) && !errors.Is(err, os.ErrClosed) {
		return n, fmt.Errorf("writing stdin: %w", err)
	}
	// os.ErrClosed: cmd.Wait closed the stdin pipe, or reap closed the PTY
	// master, after the process exited. EPIPE also arrives when a running
	// process closed its own stdin. Both can arrive before reap releases the
	// slot (#25).
	switch err := state.waitReaped(ctx); {
	case err == nil:
		return n, ErrExited
	case errors.Is(err, errReapWaitTimeout):
		// reap has not recorded an exit: the process runs, or reap still
		// waits for its output. Its stdin takes no input either way, and
		// later writes fail at once instead of waiting again.
		_ = state.lockStdin(context.Background())
		state.stdinClosed = true
		state.unlockStdin()
		return n, ErrStdinClosed
	default:
		return n, err
	}
}

// eotWaitTimeout bounds how long CloseInput waits for room in the terminal
// input queue of a PTY to deliver EOT, below reapWaitTimeout (WF-30).
const eotWaitTimeout = reapWaitTimeout / 2

// CloseInput closes the stdin of a process, delivering EOF. It is idempotent.
// On a PTY whose terminal input queue stays full for eotWaitTimeout, it
// returns an error that wraps context.DeadlineExceeded and leaves stdin
// open, so that a later CloseInput can deliver EOT.
func (t *Tracker) CloseInput(processID string) error {
	return t.CloseInputContext(context.Background(), processID)
}

// CloseInputContext closes the stdin of a process, delivering EOF, while
// honoring ctx while waiting for the stdin token or for room in a PTY's
// terminal input queue (WF-30). It is idempotent. On a PTY whose terminal
// input queue stays full for eotWaitTimeout while ctx remains active, it
// returns an error that wraps context.DeadlineExceeded and leaves stdin open,
// so that a later CloseInputContext can deliver EOT.
func (t *Tracker) CloseInputContext(ctx context.Context, processID string) error {
	state, err := t.Get(processID)
	if err != nil {
		return err
	}
	if state.stdin == nil {
		return ErrNoStdin
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := state.lockStdin(ctx); err != nil {
		return err
	}
	defer state.unlockStdin()
	if state.stdinClosed {
		return nil
	}
	if state.ptmx != nil {
		// On a PTY, ptmx is shared with output reading and Resize; deliver
		// EOT (Ctrl-D) rather than closing the master fd prematurely. A
		// process that reads none of its input can keep the queue full.
		eotCtx, cancel := context.WithTimeout(ctx, eotWaitTimeout)
		defer cancel()
		if _, err := state.writeStdin(eotCtx, []byte{0x04}); errors.Is(err, os.ErrDeadlineExceeded) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("delivering EOT: the terminal input queue stayed full for %v: %w", eotWaitTimeout, context.DeadlineExceeded)
		}
		// As before WF-30, another error (reap closed ptmx) marks stdin
		// closed.
		state.stdinClosed = true
		return nil
	}
	state.stdinClosed = true
	if err := state.stdin.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		return fmt.Errorf("closing stdin: %w", err)
	}
	return nil
}

// Resize updates the terminal window size of a running PTY process and
// delivers SIGWINCH to its foreground process group. When the PTY turns out to
// be closed, Resize waits for reap, bounded by ctx and reapWaitTimeout: it
// returns ErrExited once reap has released the slot, and nil if reap has not
// recorded the exit by then.
func (t *Tracker) Resize(ctx context.Context, processID string, rows, cols uint32) error {
	state, err := t.Get(processID)
	if err != nil {
		return err
	}

	state.mu.RLock()
	running := state.State == ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING
	ptmx := state.ptmx
	state.mu.RUnlock()

	if !running {
		return ErrExited
	}
	if ptmx == nil {
		return ErrNoTTY
	}
	err = setWinsize(ptmx, rows, cols)
	if err == nil {
		return nil
	}
	if state.Exited() {
		return ErrExited
	}
	if !errors.Is(err, os.ErrClosed) {
		return err
	}
	// reap closed the PTY master after the process exited, which is before
	// it releases the slot (#37).
	switch err := state.waitReaped(ctx); {
	case err == nil:
		return ErrExited
	case errors.Is(err, errReapWaitTimeout):
		// reap has not recorded the exit, so GetProcess still reports the
		// process as running. No terminal is left to resize, and this is not
		// an exit either (WF-14).
		return nil
	default:
		return err
	}
}

// prunerLoop periodically removes expired process states and log files.
func (t *Tracker) prunerLoop() {
	ticker := time.NewTicker(2 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-t.stopPruner:
			return
		case <-ticker.C:
			t.pruneExpired()
		}
	}
}

// pruneExpired cleans up exited processes older than RetentionPeriod.
func (t *Tracker) pruneExpired() {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.config.RetentionPeriod <= 0 {
		return
	}
	now := time.Now()
	for _, state := range t.processes {
		state.mu.RLock()
		done := state.State == ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED
		recordedAt := state.recordedAt
		state.mu.RUnlock()
		if done && now.Sub(recordedAt) > t.config.RetentionPeriod {
			t.forget(state)
		}
	}
}

// trimRetained forgets the exited processes beyond MaxRetainedProcesses,
// oldest recordedAt first. reap calls it as it records each exit (WF-31).
// Caller holds t.mu.
func (t *Tracker) trimRetained() {
	if t.config.MaxRetainedProcesses <= 0 {
		return
	}
	var exited []*ProcessState
	for _, state := range t.processes {
		if state.Exited() {
			exited = append(exited, state)
		}
	}
	if len(exited) <= t.config.MaxRetainedProcesses {
		return
	}
	recordedAt := func(p *ProcessState) time.Time {
		p.mu.RLock()
		defer p.mu.RUnlock()
		return p.recordedAt
	}
	sort.Slice(exited, func(i, j int) bool { return recordedAt(exited[i]).Before(recordedAt(exited[j])) })
	for _, state := range exited[:len(exited)-t.config.MaxRetainedProcesses] {
		t.forget(state)
	}
}

// forget drops a process and its spool. Before it removes the spool, it records
// the spool sizes, so a stream that has not read them all fails (RS-48).
// Caller holds t.mu.
func (t *Tracker) forget(state *ProcessState) {
	size := func(path string) int64 {
		n, err := spoolSize(path)
		if err != nil {
			// An unknown size fails every stream that still reads it.
			return math.MaxInt64
		}
		return n
	}
	stdout, stderr := size(state.StdoutPath), size(state.StderrPath)
	state.mu.Lock()
	state.pruned, state.prunedStdout, state.prunedStderr = true, stdout, stderr
	state.mu.Unlock()
	_ = os.Remove(state.StdoutPath)
	_ = os.Remove(state.StderrPath)
	delete(t.processes, state.ProcessID)
}

// maxSpoolRead bounds one ReadSpool call, and so one output message, below
// gRPC's default 4 MiB receive limit (RS-1).
const maxSpoolRead = 1 << 20

// ReadSpool reads at most maxSpoolRead bytes from a log spool file starting at
// offset and returns them with the offset after them.
func ReadSpool(filePath string, offset int64) ([]byte, int64, error) {
	f, err := os.Open(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, offset, nil
		}
		return nil, offset, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, offset, err
	}
	size := info.Size()
	if offset >= size {
		// Never move the cursor backwards: an offset past the end means
		// "skip everything written so far".
		return nil, offset, nil
	}

	buf := make([]byte, min(size-offset, maxSpoolRead))
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, offset, err
	}
	return buf[:n], offset + int64(n), nil
}
