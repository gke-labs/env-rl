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

package env

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

const (
	// outputAttempts is how many StreamProcessOutput attempts in a row may
	// deliver no message before a follow fails: the first open and 10
	// reopens, as ShellRequest.Poll tolerates 10 failed polls.
	outputAttempts = 11
	// defaultOutputWindow is how long a follow stream stays open before
	// the client ends it and reopens it, and the age at which a
	// Process.Attach input stream rotates before the next read, below the
	// router's default five-minute route timeout.
	defaultOutputWindow = 4 * time.Minute
)

// errStreamEnded is the failure of a follow stream that ends without an
// exit message.
var errStreamEnded = errors.New("env: output stream ended before the process exited")

// followedOutput is where followOutput writes what it receives.
type followedOutput struct {
	// stdout and stderr receive the bytes of each stream in order, each
	// byte once. A nil writer discards that stream's bytes while still
	// advancing its offset.
	stdout, stderr io.Writer
	// disconnected, when set, is called on the follow's goroutine right
	// after a resumable failure that passes the budget check, before the
	// backoff and reopen. It must not block.
	disconnected func()
	// reconnected, when set, is called on the follow's goroutine after a
	// stream reopened following a failure delivers its response headers
	// or its first message, at most once per such stream. It must not
	// block: it runs before Recv while the stream's window timer ticks.
	reconnected func()
	// exit is the exit message, and exited the time it arrived. A read
	// without follow that ends without one leaves exit nil.
	exit   *ateenvv1alpha.Process
	exited time.Time
	// resumes counts the reopens after a failure, the span's
	// ate_env.output_resumes.
	resumes int
}

// followOutput reads p's output from offset on both streams until the exit
// message or, without follow, until the stream ends. It reopens
// StreamProcessOutput from the bytes received so far after a resumable
// failure (see resumable), at most outputAttempts times in a row without a
// message, with the poll bounds as backoff. It ends a follow stream itself
// once the window has passed and the response headers have arrived, and
// reopens it at once. A message or a window end resets the count and the
// backoff. An error from writing to out.stdout or out.stderr ends the
// follow without a reopen and is returned as is.
func (p *Process) followOutput(ctx context.Context, follow bool, offset int64, out *followedOutput) error {
	c := p.env.client
	minWait, maxWait := c.pollBounds()
	window := c.outputWindow
	if window <= 0 {
		window = defaultOutputWindow
	}
	stdout, stderr := out.stdout, out.stderr
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	req := &ateenvv1alpha.StreamProcessOutputRequest{Follow: follow, StdoutOffset: offset, StderrOffset: offset}
	var received int64
	var writeErr error
	failed, wait := 0, minWait
	var onHeaders func()
	for {
		progress, windowEnded, err := p.outputAttempt(ctx, req, window, onHeaders, func(msg *ateenvv1alpha.ProcessOutput) bool {
			switch o := msg.GetOutput().(type) {
			case *ateenvv1alpha.ProcessOutput_Stdout:
				if _, writeErr = stdout.Write(o.Stdout); writeErr != nil {
					return true
				}
				req.StdoutOffset = addOffset(req.StdoutOffset, len(o.Stdout))
				received = addOffset(received, len(o.Stdout))
			case *ateenvv1alpha.ProcessOutput_Stderr:
				if _, writeErr = stderr.Write(o.Stderr); writeErr != nil {
					return true
				}
				req.StderrOffset = addOffset(req.StderrOffset, len(o.Stderr))
				received = addOffset(received, len(o.Stderr))
			case *ateenvv1alpha.ProcessOutput_Exit:
				out.exit, out.exited = o.Exit, time.Now()
				return true
			}
			return false
		})
		onHeaders = nil
		switch {
		case writeErr != nil:
			return writeErr
		case out.exit != nil:
			return nil
		case err == nil && !follow:
			return nil
		case windowEnded:
			failed, wait = 0, minWait
			continue
		case err == nil:
			err = errStreamEnded
		}
		if stop := p.unresumable(ctx, err, received); stop != nil {
			return stop
		}
		if progress {
			failed, wait = 0, minWait
		} else {
			failed++
		}
		if failed >= outputAttempts {
			return fmt.Errorf("%w (process %s: %d output stream attempts in a row delivered nothing)", err, p.id, failed)
		}
		out.resumes++
		if out.disconnected != nil {
			out.disconnected()
		}
		onHeaders = out.reconnected
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(jittered(wait)):
		}
		wait = min(wait*2, maxWait)
	}
}

// outputAttempt opens one StreamProcessOutput and passes each message to
// onMsg until onMsg returns true, the stream ends or it fails. It reports
// whether a message arrived. A non-nil onHeaders is called at most once,
// when the response headers or the first message arrive. A follow stream
// that is still open once window has passed since the open and its
// response headers have arrived is ended by the client, and windowEnded is
// then true when Recv fails with that cancel.
func (p *Process) outputAttempt(ctx context.Context, req *ateenvv1alpha.StreamProcessOutputRequest, window time.Duration, onHeaders func(), onMsg func(*ateenvv1alpha.ProcessOutput) bool) (progress, windowEnded bool, err error) {
	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := p.Output(actx, req)
	if err != nil {
		return false, false, err
	}
	var ended atomic.Bool
	var headersReady chan struct{}
	var headersSignaled bool
	signalHeaders := func() {
		if headersReady != nil && !headersSignaled {
			close(headersReady)
			headersSignaled = true
		}
	}
	if req.GetFollow() {
		headersReady = make(chan struct{})
		done := make(chan struct{})
		defer close(done)
		go func(ready <-chan struct{}) {
			timer := time.NewTimer(window)
			defer timer.Stop()
			select {
			case <-done:
				return
			case <-timer.C:
			}
			// Never before the headers: until they arrive, ate-env-api
			// may still wait for a wake that belongs to this attempt.
			select {
			case <-done:
				return
			case <-ready:
				ended.Store(true)
				cancel()
			}
		}(headersReady)
	}
	if req.GetFollow() || onHeaders != nil {
		// Call Header on the follow goroutine so stream.Header and
		// stream.Recv never race. Header returns nil metadata and no
		// error for a stream that fails before its headers, and Recv
		// then reports that failure.
		if md, err := stream.Header(); err == nil && md != nil {
			if onHeaders != nil {
				onHeaders()
				onHeaders = nil
			}
			signalHeaders()
		}
	}
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return progress, false, nil
		}
		if err != nil {
			// Only the client's cancel is a window end: a server status
			// that arrives as the window passes is the attempt's failure.
			return progress, ended.Load() && ctx.Err() == nil && status.Code(err) == codes.Canceled, err
		}
		progress = true
		// Fallback for a mock ClientStream whose Header returns nil
		// metadata even though Recv delivers messages.
		if onHeaders != nil {
			onHeaders()
			onHeaders = nil
		}
		signalHeaders()
		if onMsg(msg) {
			return progress, false, nil
		}
	}
}

// unresumable returns the error that ends a follow after err, or nil when
// a reopen may resume it. In order: a StartError, the caller's cancel or
// deadline, a closed connection, a NotFound for the environment (err as
// is) or for the process (a ProcessLostError), then every code but
// Unavailable, DeadlineExceeded, Internal, Aborted, Canceled and Unknown.
func (p *Process) unresumable(ctx context.Context, err error, received int64) error {
	var se *StartError
	if errors.As(err, &se) {
		return err
	}
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	if dl, ok := ctx.Deadline(); ok && !time.Now().Before(dl) {
		return context.DeadlineExceeded
	}
	if p.env.conn.cc.GetState() == connectivity.Shutdown {
		return err
	}
	if errors.Is(err, errStreamEnded) {
		return nil
	}
	switch st := status.Convert(err); st.Code() {
	case codes.NotFound:
		if namesEnvironment(st.Message()) {
			return err
		}
		return &ProcessLostError{ProcessID: p.id, Received: received, err: err}
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Aborted, codes.Canceled, codes.Unknown:
		return nil
	}
	return err
}

// addOffset adds n bytes to an offset, saturating at math.MaxInt64.
func addOffset(off int64, n int) int64 {
	if off > math.MaxInt64-int64(n) {
		return math.MaxInt64
	}
	return off + int64(n)
}

// jittered returns d scaled by a random factor in [0.8, 1.2), so the
// clients of one ate-env-api rollout do not reopen at the same instant.
func jittered(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}
