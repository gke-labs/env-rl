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
	"io"
	"math"
	"sync"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc/status"
)

// TerminalSize is a window size in character cells.
type TerminalSize struct{ Rows, Cols uint32 }

// AttachOptions are the streams of an interactive session.
type AttachOptions struct {
	Stdin  io.Reader           // copied to the process's input; nil sends nothing
	Stdout io.Writer           // receives the process's output as it arrives; nil discards it
	Stderr io.Writer           // receives stderr of a process without a TTY; nil discards it
	Resize <-chan TerminalSize // each value resizes the PTY; nil never resizes
}

// Attach copies opts.Stdin to the process, writes its output to opts.Stdout and
// forwards sizes from opts.Resize until the process exits, and returns the exit.
// For a process without a TTY, stderr goes to opts.Stderr. A nil Stdout or
// Stderr discards that stream while still advancing its offset.
//
// Attach follows output from offset 0 with the same resume loop, 4-minute
// window and 11-attempt budget as Run. If writing to opts.Stdout, or to a
// non-nil opts.Stderr, returns an error, Attach stops without reopening and
// returns that error. A lost process returns a *ProcessLostError, and a
// NotFound naming the environment returns the environment error at once.
//
// Input streams open lazily on the first read and rotate with CloseAndRecv
// before the next read once the window has passed. Input is sent at most once:
// a failed send drops that stream without resending its bytes, and the next
// read opens a new stream. When an idle input stream is cut and the window has
// passed before the next read, rotation opens a new stream and delivers that
// read. When a stream is cut inside the window without a resumable output
// failure, reads sent before the window passes can be lost until a failed send
// drops the stream. A resumable output failure also drops any open input stream
// so the next read opens a new one. At io.EOF from opts.Stdin, Attach sends
// close (retrying a close-only message on resumable failures and disconnect
// drops within the 11-attempt budget, without resending data bytes) and keeps
// following output. A non-EOF read error stops reading opts.Stdin and closes
// any open input stream without sending close.
//
// Each size from opts.Resize is clamped to 65535 before calling ResizeProcess.
// A resumable output failure cancels any in-flight ResizeProcess. After a
// stream reopened following a resumable failure delivers its response headers
// or its first message, Attach cancels any ResizeProcess still in flight and
// resends the latest size it received, if any. Input and resize errors alone
// never end Attach.
//
// When ctx ends, Attach stops all three pumps and returns the context error.
// Writes to opts.Stdout and opts.Stderr run synchronously on the caller's
// goroutine, so a blocked Write delays return until the caller unblocks the
// writer. If that Write returns an error, Attach returns the write error. A
// Read on opts.Stdin that blocks can outlive Attach, as with io.Copy on a
// terminal. Bytes returned after Attach ends are discarded. Two concurrent
// Attach calls on the same Process (or process ID) are undefined behavior.
// Callers must serialize Attach per process.
func (p *Process) Attach(ctx context.Context, opts AttachOptions) (_ *ateenvv1alpha.Process, err error) {
	ctx, span := p.env.client.tracer.start(ctx, opAttach,
		AttrActorName.String(p.env.id), AttrAtespace.String(p.env.atespace))
	var out followedOutput
	defer func() {
		if out.resumes > 0 {
			span.SetAttributes(AttrOutputResumes.Int(out.resumes))
		}
		endSpan(span, err)
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	runCtx, cancel := context.WithCancel(ctx)
	var resizeDone chan struct{}
	defer func() {
		cancel()
		if resizeDone != nil {
			<-resizeDone
		}
	}()

	out.stdout = opts.Stdout
	out.stderr = opts.Stderr

	var inputSlot, resizeSlot *cancelSlot
	if opts.Stdin != nil {
		window := p.env.client.outputWindow
		if window <= 0 {
			window = defaultOutputWindow
		}
		inputSlot = &cancelSlot{}
		go p.pumpInput(runCtx, opts.Stdin, inputSlot, window)
	}

	if opts.Resize != nil {
		resend := make(chan struct{}, 1)
		resizeDone = make(chan struct{})
		resizeSlot = &cancelSlot{}
		out.reconnected = func() {
			// Drop before queueing so a call started before headers cannot
			// block the resend, and the resend itself is never dropped.
			resizeSlot.drop()
			select {
			case resend <- struct{}{}:
			default:
			}
		}
		go func() {
			defer close(resizeDone)
			p.pumpResize(runCtx, opts.Resize, resend, resizeSlot)
		}()
	}

	if inputSlot != nil || resizeSlot != nil {
		out.disconnected = func() {
			if inputSlot != nil {
				inputSlot.drop()
			}
			if resizeSlot != nil {
				resizeSlot.drop()
			}
		}
	}

	if err := p.followOutput(runCtx, true, 0, &out); err != nil {
		return nil, err
	}
	span.SetAttributes(AttrExitCode.Int(int(out.exit.GetExitCode())))
	if out.exit.TimedOut != nil {
		span.SetAttributes(AttrTimedOut.Bool(*out.exit.TimedOut))
	}
	return out.exit, nil
}

// cancelSlot holds the cancel function of an active RPC so the output follow
// goroutine can drop it without blocking or touching the RPC itself. Only one
// pump goroutine calls newContext and clear on a given slot.
type cancelSlot struct {
	mu     sync.Mutex
	cancel context.CancelFunc
}

func (s *cancelSlot) newContext(parent context.Context) (context.Context, context.CancelFunc) {
	sctx, cancel := context.WithCancel(parent)
	s.mu.Lock()
	s.cancel = cancel
	s.mu.Unlock()
	return sctx, cancel
}

func (s *cancelSlot) clear() {
	s.mu.Lock()
	s.cancel = nil
	s.mu.Unlock()
}

func (s *cancelSlot) drop() {
	s.mu.Lock()
	cancel := s.cancel
	s.cancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

type openInput struct {
	w      *stdinWriter
	ctx    context.Context
	cancel context.CancelFunc
	opened time.Time
}

// pumpInput copies r to p's stdin across lazy, windowed WriteProcessInput
// streams. Attach does not wait for it to return, so a blocked Read or Send
// never delays output or the return of Attach.
func (p *Process) pumpInput(ctx context.Context, r io.Reader, slot *cancelSlot, window time.Duration) {
	var cur *openInput
	drop := func() {
		if cur != nil {
			cur.cancel()
			slot.clear()
			cur = nil
		}
	}
	defer drop()

	buf := make([]byte, chunkSize)
	for ctx.Err() == nil {
		n, readErr := r.Read(buf)
		if ctx.Err() != nil {
			return
		}
		if n > 0 {
			for dropped := true; dropped; {
				cur, dropped, _ = p.ensureInputStream(ctx, slot, cur, window)
			}
			if cur != nil {
				if _, err := cur.w.Write(buf[:n]); err != nil {
					drop()
				}
			}
		}
		if errors.Is(readErr, io.EOF) {
			p.sendInputClose(ctx, slot, cur, window)
			cur = nil
			return
		}
		if readErr != nil {
			if cur != nil && cur.ctx.Err() == nil {
				_, _ = cur.w.stream.CloseAndRecv()
			}
			return
		}
	}
}

// sendInputClose sends a close-only WriteProcessInput message after opts.Stdin
// returns io.EOF. The guest's CloseInput is idempotent and the message carries
// no data bytes, so retrying on a resumable failure preserves at-most-once
// input delivery and keeps a process waiting on EOF from hanging across a
// disconnect. Every failed or dropped attempt counts toward the 11-attempt
// budget. A retry skips backoff when slot.drop canceled the stream, and
// otherwise uses the output follow's backoff.
func (p *Process) sendInputClose(ctx context.Context, slot *cancelSlot, cur *openInput, window time.Duration) {
	defer func() {
		if cur != nil {
			cur.cancel()
			slot.clear()
		}
	}()
	minWait, maxWait := p.env.client.pollBounds()
	wait := minWait
	for failed := 0; ctx.Err() == nil; {
		var (
			err     error
			dropped bool
		)
		cur, dropped, err = p.ensureInputStream(ctx, slot, cur, window)
		if cur != nil {
			sctx := cur.ctx
			err = cur.w.Close()
			dropped = sctx.Err() != nil && ctx.Err() == nil
			cur.cancel()
			slot.clear()
			cur = nil
		}
		if err == nil || p.unresumable(ctx, err, 0) != nil {
			return
		}
		failed++
		if failed >= outputAttempts {
			return
		}
		if dropped {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(jittered(wait)):
		}
		wait = min(wait*2, maxWait)
	}
}

// ensureInputStream returns a live input stream for the next send, or an error
// when ctx has ended or opening a stream failed. It reports dropped when
// slot.drop canceled an in-flight open before any byte was sent. A stream
// dropped by slot.drop is discarded at once. A stream past window is closed
// with CloseAndRecv (leaving stdin open) before the new stream opens, so
// earlier bytes finish in order.
func (p *Process) ensureInputStream(ctx context.Context, slot *cancelSlot, cur *openInput, window time.Duration) (*openInput, bool, error) {
	if cur != nil {
		if cur.ctx.Err() != nil {
			cur.cancel()
			slot.clear()
			cur = nil
		} else if time.Since(cur.opened) >= window {
			_, _ = cur.w.stream.CloseAndRecv()
			cur.cancel()
			slot.clear()
			cur = nil
		}
	}
	if cur != nil {
		return cur, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	sctx, cancel := slot.newContext(ctx)
	opened := time.Now()
	w, err := p.openStdin(sctx)
	if sctx.Err() != nil && ctx.Err() == nil {
		// The output stream failed while this stream was opening, before
		// any byte was sent on it.
		cancel()
		slot.clear()
		if err == nil {
			err = status.FromContextError(sctx.Err()).Err()
		}
		return nil, true, err
	}
	if err != nil {
		cancel()
		slot.clear()
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		cancel()
		slot.clear()
		return nil, false, err
	}
	return &openInput{w: w, ctx: sctx, cancel: cancel, opened: opened}, false, nil
}

// pumpResize forwards each size from sizes to ResizeProcess in order, clamped
// to 65535, and resends the latest size on each signal from resend. Each call
// runs under slot so a resumable output failure or reconnect cancels a stalled
// call before the reconnect resend.
func (p *Process) pumpResize(ctx context.Context, sizes <-chan TerminalSize, resend <-chan struct{}, slot *cancelSlot) {
	send := func(sz TerminalSize) {
		rctx, cancel := slot.newContext(ctx)
		_ = p.Resize(rctx, sz.Rows, sz.Cols)
		cancel()
		slot.clear()
	}
	var (
		latest TerminalSize
		has    bool
	)
	for {
		select {
		case <-ctx.Done():
			return
		case sz, ok := <-sizes:
			if !ok {
				if !has {
					return
				}
				// Keep waiting for resend so a reconnect still restores the
				// latest size after the caller closes sizes.
				sizes = nil
				continue
			}
			if ctx.Err() != nil {
				return
			}
			latest = TerminalSize{
				Rows: min(sz.Rows, math.MaxUint16),
				Cols: min(sz.Cols, math.MaxUint16),
			}
			has = true
			// This call already sends the latest size after any reconnect
			// queued so far. A later reconnect queues a new signal.
			select {
			case <-resend:
			default:
			}
			send(latest)
		case <-resend:
			if ctx.Err() != nil {
				return
			}
			if has {
				send(latest)
			}
		}
	}
}
