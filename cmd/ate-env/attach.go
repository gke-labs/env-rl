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

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/apiservice"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/spf13/cobra"
	"golang.org/x/term"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// defaultAttachShellScript is the inner script passed to /bin/sh -c when
	// attach runs without -- (AT-15, decision AT-E).
	defaultAttachShellScript = "if command -v bash >/dev/null 2>&1; then exec bash; else exec sh; fi"

	defaultAttachTerm = "xterm-256color"

	// attachHangupTimeout bounds the SignalProcess(SIGNAL_HUP) call sent when
	// attach receives SIGINT, SIGTERM or SIGHUP (AT-26).
	attachHangupTimeout = 5 * time.Second

	// attachUnwindGrace bounds how long attach waits for Process.Attach to
	// return after a stop signal cancels it, and for each best-effort
	// stop-path warning written to stderr (terminal restore and hang-up). Both
	// return at once unless stdout or stderr no longer drains, which context
	// cancellation cannot interrupt (AT-26, AT-36, AT-37).
	attachUnwindGrace = 500 * time.Millisecond

	// outputBudgetSuffix is the trailing text clients/go's followOutput appends
	// when all 11 consecutive StreamProcessOutput attempts deliver no message.
	// TestAT27AttachReportsLostSession exercises followOutput directly so a
	// wording change in clients/go fails the test.
	outputBudgetSuffix = " output stream attempts in a row delivered nothing)"

	// attachSignalAnnotation marks the per-environment attach command so
	// isAttachCommand does not match an environment named "attach" or a future
	// unrelated subcommand with the same name.
	attachSignalAnnotation = "ate-env.dev/attach-signals"
)

// exitError asks main to exit with code without printing an error line.
type exitError struct {
	code int
}

func (e exitError) Error() string {
	return fmt.Sprintf("exit status %d", e.code)
}

// exitCode maps a command's returned error to a process exit code. It writes
// non-exitError failures to stderr with the "ate-env:" prefix and returns 1.
func exitCode(err error, stderr io.Writer) int {
	if err == nil {
		return 0
	}
	var ee exitError
	if errors.As(err, &ee) {
		return ee.code
	}
	fmt.Fprintln(stderr, "ate-env:", err)
	return 1
}

type attachRunOptions struct {
	args    []string
	timeout time.Duration
	cwd     string
	stdin   io.Reader
	stdout  io.Writer
	stderr  io.Writer
	sigs    <-chan os.Signal
}

// newAttachCommand builds `ate-env <id> attach`. takeClient transfers ownership
// of the client created by the parent command's PersistentPreRunE so attach
// closes it on error and exitError returns as well (cobra skips
// PersistentPostRun when RunE returns an error).
func newAttachCommand(id string, atespace *string, takeClient func() *env.Client, sigs <-chan os.Signal) *cobra.Command {
	var (
		timeout time.Duration
		cwd     string
	)
	cmd := &cobra.Command{
		Use:         "attach [flags] [-- command...]",
		Short:       "Open an interactive terminal in the environment",
		Annotations: map[string]string{attachSignalAnnotation: "true"},
		Long: "Open an interactive PTY session in the environment. Stdin must be a terminal\n" +
			"(use shell -i for scripts), and the server must list the pty feature.\n\n" +
			"Without --, attach runs bash when available and falls back to sh. Pass\n" +
			"-- command... to run that argument list directly, without shell joining.\n" +
			"TERM comes from the local environment (xterm-256color when unset or empty).\n" +
			"Window resizes (SIGWINCH) are forwarded to the PTY. On SIGINT, SIGTERM or\n" +
			"SIGHUP, attach restores the terminal, sends SIGHUP to the remote process\n" +
			"(waiting up to 5s), and exits with 128 plus the signal number.",
		Args: validateAttachArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			client := takeClient()
			if client != nil {
				defer func() { _ = client.Close() }()
			}
			return runAttach(cmd.Context(), client, *atespace, id, attachRunOptions{
				args:    args,
				timeout: timeout,
				cwd:     cwd,
				stdin:   cmd.InOrStdin(),
				stdout:  cmd.OutOrStdout(),
				stderr:  cmd.ErrOrStderr(),
				sigs:    sigs,
			})
		},
	}
	cmd.Flags().DurationVar(&timeout, "timeout", 0, "kill the process after this duration (0 leaves the guest default, 1h)")
	cmd.Flags().StringVar(&cwd, "cwd", "", "working directory inside the environment (default: guest workspace)")
	return cmd
}

func validateAttachArgs(cmd *cobra.Command, args []string) error {
	dash := cmd.ArgsLenAtDash()
	if dash == -1 {
		if len(args) > 0 {
			return fmt.Errorf("unexpected argument %q (pass the command after --)", args[0])
		}
		return nil
	}
	if dash > 0 {
		return fmt.Errorf("unexpected argument %q before --", args[0])
	}
	if len(args) == 0 {
		return errors.New("missing command after --")
	}
	return nil
}

func runAttach(ctx context.Context, client *env.Client, atespace, id string, opts attachRunOptions) error {
	if opts.timeout < 0 {
		return fmt.Errorf("--timeout must not be negative, got %s", opts.timeout)
	}
	stdin, ok := opts.stdin.(*os.File)
	if !ok || !isTerminal(stdin) {
		return errors.New("stdin must be a terminal (use shell -i for scripts)")
	}
	size, err := terminalSize(stdin)
	if err != nil {
		return fmt.Errorf("reading terminal size: %w", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	resize := make(chan env.TerminalSize, 1)
	var stopSig atomic.Int32
	sigDone := make(chan struct{})
	go func() {
		defer close(sigDone)
		watchAttachSignals(runCtx, cancel, opts.sigs, stdin, resize, &stopSig)
	}()
	stopSignals := sync.OnceFunc(func() {
		cancel()
		<-sigDone
	})
	defer stopSignals()

	info, err := client.ServerInfo(runCtx)
	if err != nil {
		if sig := stopSig.Load(); sig != 0 {
			return exitError{code: 128 + int(sig)}
		}
		if status.Code(err) == codes.Unimplemented {
			return fmt.Errorf("server does not implement GetServerInfo, so attach cannot verify the %s feature: %w", apiservice.FeaturePTY, sanitizeErr(err))
		}
		return fmt.Errorf("checking server info: %w", sanitizeErr(err))
	}
	if !slices.Contains(info.GetFeatures(), apiservice.FeaturePTY) {
		ver := info.GetVersion()
		if ver == "" {
			ver = "unknown"
		}
		return fmt.Errorf("server version %s does not list the %s feature", escapeControl(ver), apiservice.FeaturePTY)
	}

	command := []string{"/bin/sh", "-c", defaultAttachShellScript}
	if len(opts.args) > 0 {
		command = slices.Clone(opts.args)
	}
	req := &ateenvv1alpha.StartProcessRequest{
		Command: command,
		Cwd:     opts.cwd,
		Env:     map[string]string{"TERM": envOr("TERM", defaultAttachTerm)},
		Tty:     &ateenvv1alpha.TTY{Rows: size.Rows, Cols: size.Cols},
	}
	if opts.timeout > 0 {
		req.Timeout = durationpb.New(opts.timeout)
	}

	proc, err := client.Env(atespace, id).StartProcess(runCtx, req)
	if err != nil {
		if sig := stopSig.Load(); sig != 0 {
			return exitError{code: 128 + int(sig)}
		}
		return sanitizeErr(err)
	}
	if sig := stopSig.Load(); sig != 0 {
		stopSignals()
		hangUpProcess(ctx, proc, opts.stderr)
		return exitError{code: 128 + int(sig)}
	}

	oldState, err := makeRaw(stdin)
	if err != nil {
		// Keep watching signals during hang-up so a stop signal arriving in
		// that window still exits with 128 plus the signal number.
		hangUpProcess(ctx, proc, opts.stderr)
		stopSignals()
		if sig := stopSig.Load(); sig != 0 {
			return exitError{code: 128 + int(sig)}
		}
		return fmt.Errorf("process %s: entering raw mode: %w", escapeControl(proc.ID()), sanitizeErr(err))
	}
	restore := sync.OnceFunc(func() {
		if rerr := restoreTerminal(stdin, oldState); rerr != nil {
			writeBestEffort(opts.stderr, fmt.Sprintf("ate-env: restoring terminal: %v\n", rerr))
		}
	})
	defer restore()

	exit, err := awaitAttach(runCtx, func() (*ateenvv1alpha.Process, error) {
		return proc.Attach(runCtx, env.AttachOptions{
			Stdin:  stdin,
			Stdout: opts.stdout,
			Resize: resize,
		})
	})
	stopSignals()
	// Restore before writing any diagnostic to stderr or waiting on SIGHUP so
	// newlines render normally and a SIGKILL during hang-up leaves a clean TTY.
	restore()

	if err != nil {
		if sig := stopSig.Load(); sig != 0 {
			hangUpProcess(ctx, proc, opts.stderr)
			return exitError{code: 128 + int(sig)}
		}
		return formatAttachError(proc.ID(), err)
	}
	if exit.GetTimedOut() {
		fmt.Fprintf(opts.stderr, "ate-env: the guest timeout ended process %s (use --timeout to change it)\n", escapeControl(proc.ID()))
	}
	if code := int(exit.GetExitCode()); code != 0 {
		return exitError{code: code}
	}
	return nil
}

// awaitAttach runs attach in a goroutine and returns its result. When ctx ends
// first (a stop signal or the caller), it waits at most attachUnwindGrace more
// and then returns ctx.Err(), so a write to a stdout that no longer drains
// cannot hold off the terminal restore and the hang-up. The goroutine of an
// abandoned attach ends when its write does; the CLI exits right after.
func awaitAttach(ctx context.Context, attach func() (*ateenvv1alpha.Process, error)) (*ateenvv1alpha.Process, error) {
	type result struct {
		exit *ateenvv1alpha.Process
		err  error
	}
	done := make(chan result, 1)
	go func() {
		exit, err := attach()
		done <- result{exit, err}
	}()
	select {
	case r := <-done:
		return r.exit, r.err
	case <-ctx.Done():
	}
	timer := time.NewTimer(attachUnwindGrace)
	defer timer.Stop()
	select {
	case r := <-done:
		return r.exit, r.err
	case <-timer.C:
		return nil, ctx.Err()
	}
}

// watchAttachSignals records the first stop signal and cancels ctx, and sends
// the latest stdin window size to resize on each SIGWINCH. It must be the sole
// sender on resize, which must have capacity 1.
func watchAttachSignals(ctx context.Context, cancel context.CancelFunc, sigs <-chan os.Signal, stdin *os.File, resize chan env.TerminalSize, stopSig *atomic.Int32) {
	winch := resizeSignal()
	for {
		select {
		case <-ctx.Done():
			return
		case sig, ok := <-sigs:
			if !ok {
				return
			}
			if n := stopSignalNumber(sig); n != 0 {
				stopSig.CompareAndSwap(0, int32(n))
				cancel()
				return
			}
			if ctx.Err() != nil {
				return
			}
			if winch != nil && sig == winch {
				sz, err := terminalSize(stdin)
				if err != nil {
					// A closed or revoked terminal (for example right before
					// SIGHUP) cannot report a size. Keep the session running
					// without writing into a raw terminal.
					continue
				}
				// Replace any unread size so a slow ResizeProcess cannot stall
				// signal handling and Attach sees the latest dimensions.
				select {
				case <-resize:
				default:
				}
				resize <- sz
			}
		}
	}
}

func stopSignalNumber(sig os.Signal) int {
	switch sig {
	case syscall.SIGINT:
		return int(syscall.SIGINT)
	case syscall.SIGTERM:
		return int(syscall.SIGTERM)
	case syscall.SIGHUP:
		return int(syscall.SIGHUP)
	default:
		return 0
	}
}

// hangUpProcess sends SIGNAL_HUP to proc, waiting at most attachHangupTimeout.
// Subsequent stop signals wait out the 5s cap so back-to-back signals (such as
// SIGHUP followed by SIGTERM) do not abort the hang-up before delivery. Any
// failure warning is written best effort so a full stderr cannot delay exit.
func hangUpProcess(ctx context.Context, proc *env.Process, stderr io.Writer) {
	hupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), attachHangupTimeout)
	defer cancel()
	if err := proc.Signal(hupCtx, ateenvv1alpha.Signal_SIGNAL_HUP); err != nil &&
		!errors.Is(err, env.ErrProcessExited) && !errors.Is(err, env.ErrNotFound) {
		writeBestEffort(stderr, fmt.Sprintf("ate-env: sending SIGHUP to process %s: %s\n", escapeControl(proc.ID()), escapeControl(err.Error())))
	}
}

// writeBestEffort writes msg to w, waiting at most attachUnwindGrace. If w does
// not drain in time (for example stderr sharing a full pipe with stdout via
// 2>&1), it returns so a stop-path diagnostic cannot hold off the hang-up or
// exit. An abandoned write ends when w unblocks; the CLI exits right after.
// Inherited blocking descriptors do not support SetWriteDeadline, and setting
// O_NONBLOCK would mutate a file description shared with stdout or the parent.
func writeBestEffort(w io.Writer, msg string) {
	if w == nil {
		return
	}
	done := make(chan struct{})
	var claimed atomic.Bool
	go func() {
		defer close(done)
		if claimed.CompareAndSwap(false, true) {
			_, _ = io.WriteString(w, msg)
		}
	}()
	timer := time.NewTimer(attachUnwindGrace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		if !claimed.CompareAndSwap(false, true) {
			select {
			case <-done:
			default:
			}
		}
	}
}

// isOutputBudgetError reports whether err is the spent-budget error returned by
// clients/go's followOutput. It checks the suffix added outside the wrapped
// error so a server status message carrying the same text cannot match.
func isOutputBudgetError(err error, procID string) bool {
	inner := errors.Unwrap(err)
	if inner == nil {
		return false
	}
	suffix, ok := strings.CutPrefix(err.Error(), inner.Error())
	if !ok {
		return false
	}
	rest, ok := strings.CutPrefix(suffix, " (process "+procID+": ")
	if !ok {
		return false
	}
	count, ok := strings.CutSuffix(rest, outputBudgetSuffix)
	if !ok {
		return false
	}
	n, err := strconv.Atoi(count)
	return err == nil && n > 0
}

func formatAttachError(procID string, err error) error {
	safeID := escapeControl(procID)
	safeErr := sanitizeErr(err)
	if isOutputBudgetError(err, procID) {
		return fmt.Errorf("process %s: %w (the process can keep running until its timeout)", safeID, safeErr)
	}
	var lost *env.ProcessLostError
	if errors.As(err, &lost) {
		return fmt.Errorf("process %s is gone: %w", safeID, safeErr)
	}
	return fmt.Errorf("process %s: %w", safeID, safeErr)
}

// escapeControl escapes non-printable runes and invalid UTF-8 bytes so server
// or guest text cannot inject terminal control sequences or extra lines into
// stderr diagnostics. Printable characters (including quotes) stay intact.
func escapeControl(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, width := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && width == 1 {
			fmt.Fprintf(&b, "\\x%02x", s[i])
			i++
			continue
		}
		if strconv.IsPrint(r) {
			b.WriteString(s[i : i+width])
		} else {
			q := strconv.QuoteRune(r)
			b.WriteString(q[1 : len(q)-1])
		}
		i += width
	}
	return b.String()
}

// escapedError renders err with control characters escaped while preserving
// the wrapped error chain for errors.Is, errors.As and status.Code.
type escapedError struct {
	msg string
	err error
}

func (e escapedError) Error() string { return e.msg }
func (e escapedError) Unwrap() error { return e.err }

func sanitizeErr(err error) error {
	return escapedError{msg: escapeControl(err.Error()), err: err}
}

// isAttachCommand reports whether args route to the per-environment attach
// subcommand, so main leaves default signal handling in place for all other
// commands.
func isAttachCommand(root *cobra.Command, args []string) bool {
	cmd, _, err := root.Find(args)
	return err == nil && cmd.Annotations[attachSignalAnnotation] == "true"
}

// notifyAttachSignals subscribes to SIGINT, SIGTERM, SIGHUP and (on Unix)
// SIGWINCH and forwards them to sigs, which must have capacity at least 1.
// Stop signals use a separate buffer so a burst of SIGWINCH cannot drop them.
// It also catches SIGPIPE on an unforwarded channel so a broken pipe on stdout
// or stderr returns EPIPE instead of killing the process before stdin leaves
// raw mode.
func notifyAttachSignals(sigs chan<- os.Signal) func() {
	stopCh := make(chan os.Signal, 4)
	signal.Notify(stopCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	pipeCh := make(chan os.Signal, 1)
	signal.Notify(pipeCh, syscall.SIGPIPE)
	var winchCh chan os.Signal
	if winch := resizeSignal(); winch != nil {
		winchCh = make(chan os.Signal, 1)
		signal.Notify(winchCh, winch)
	}
	done := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		forwardAttachSignals(done, stopCh, winchCh, sigs)
	}()
	return sync.OnceFunc(func() {
		signal.Stop(stopCh)
		signal.Stop(pipeCh)
		if winchCh != nil {
			signal.Stop(winchCh)
		}
		close(done)
		<-exited
	})
}

// forwardAttachSignals merges stopCh and winchCh into sigs (capacity at least
// 1), preferring stop signals. It drops a SIGWINCH only when sigs is full,
// because attach reads the current terminal size on each SIGWINCH and exits on
// any stop signal.
func forwardAttachSignals(done <-chan struct{}, stopCh, winchCh <-chan os.Signal, sigs chan<- os.Signal) {
	sendStop := func(sig os.Signal) bool {
		select {
		case sigs <- sig:
			return true
		case <-done:
			return false
		}
	}
	for {
		select {
		case <-done:
			return
		case sig := <-stopCh:
			if !sendStop(sig) {
				return
			}
			continue
		default:
		}
		select {
		case <-done:
			return
		case sig := <-stopCh:
			if !sendStop(sig) {
				return
			}
		case sig := <-winchCh:
			select {
			case sigs <- sig:
			default:
			}
		}
	}
}

// withFD runs fn with f's descriptor via SyscallConn. Unlike f.Fd(), this keeps
// a pollable file in non-blocking mode so Close still interrupts a pending
// Read, and it keeps f open for the duration of fn.
func withFD(f *os.File, fn func(fd int) error) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var fnErr error
	if err := rc.Control(func(fd uintptr) {
		fnErr = fn(int(fd))
	}); err != nil {
		return err
	}
	return fnErr
}

func isTerminal(f *os.File) bool {
	if f == nil {
		return false
	}
	var ok bool
	err := withFD(f, func(fd int) error {
		ok = term.IsTerminal(fd)
		return nil
	})
	return err == nil && ok
}

func terminalSize(f *os.File) (env.TerminalSize, error) {
	var width, height int
	err := withFD(f, func(fd int) error {
		var err error
		width, height, err = term.GetSize(fd)
		return err
	})
	if err != nil {
		return env.TerminalSize{}, err
	}
	return env.TerminalSize{
		Rows: clampTermDim(height),
		Cols: clampTermDim(width),
	}, nil
}

func clampTermDim(n int) uint32 {
	if n <= 0 {
		return 0
	}
	if n > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint32(n)
}

func makeRaw(f *os.File) (*term.State, error) {
	var state *term.State
	err := withFD(f, func(fd int) error {
		var err error
		state, err = term.MakeRaw(fd)
		return err
	})
	return state, err
}

func restoreTerminal(f *os.File, state *term.State) error {
	return withFD(f, func(fd int) error {
		return term.Restore(fd, state)
	})
}
