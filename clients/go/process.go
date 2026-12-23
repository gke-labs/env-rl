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
	"bytes"
	"context"
	"errors"
	"io"
	"math"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Process is a handle to a process inside an environment. Process state is
// reported with the ateenvv1alpha.Process message; its exit_code follows the
// shell convention (128 + signal number when killed by a signal).
type Process struct {
	id  string
	env *Env
}

// ID returns the process identifier.
func (p *Process) ID() string { return p.id }

// Env returns the environment the process runs in.
func (p *Process) Env() *Env { return p.env }

// Info returns the current state of the process, as Env.FindProcess does.
func (p *Process) Info(ctx context.Context) (*ateenvv1alpha.Process, error) {
	return p.env.FindProcess(ctx, p.id)
}

// StartProcess launches a process and returns a handle to it.
func (e *Env) StartProcess(ctx context.Context, req *ateenvv1alpha.StartProcessRequest) (_ *Process, err error) {
	ctx, span := e.startCommandSpan(ctx, opStartProcess, executableWords(req.GetCommand()))
	defer func() { endSpan(span, err) }()
	return e.startProcess(ctx, req)
}

func (e *Env) startProcess(ctx context.Context, req *ateenvv1alpha.StartProcessRequest) (*Process, error) {
	pb, err := e.conn.process.StartProcess(e.withEnv(ctx), req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return e.Process(pb.GetProcessId()), nil
}

// Process returns a handle to an existing process without checking that it exists.
func (e *Env) Process(id string) *Process {
	return &Process{id: id, env: e}
}

// FindProcess returns the current state of the process with the given ID,
// or an error wrapping ErrNotFound if the guest no longer tracks it.
func (e *Env) FindProcess(ctx context.Context, id string) (*ateenvv1alpha.Process, error) {
	pb, err := e.conn.process.GetProcess(e.withEnv(ctx), &ateenvv1alpha.GetProcessRequest{ProcessId: id})
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return pb, nil
}

// Wait blocks until the process exits or ctx is done, and returns its final
// state. It follows the output stream with offsets past the end of the
// spool, so no output is transferred, and reopens the stream after a
// transient failure, as Run does. If the guest no longer has the process,
// it returns a *ProcessLostError. When ctx ends, it returns ctx.Err().
func (p *Process) Wait(ctx context.Context) (*ateenvv1alpha.Process, error) {
	out := followedOutput{stdout: io.Discard, stderr: io.Discard}
	if err := p.followOutput(ctx, true, math.MaxInt64, &out); err != nil {
		return nil, err
	}
	return out.exit, nil
}

// Signal delivers sig to the process and its process group.
func (p *Process) Signal(ctx context.Context, sig ateenvv1alpha.Signal) error {
	_, err := p.env.conn.process.SignalProcess(p.env.withEnv(ctx), &ateenvv1alpha.SignalProcessRequest{ProcessId: p.id, Signal: sig})
	return fromGRPCError(err)
}

// Resize updates the window dimensions of the process's pseudo-terminal and
// delivers SIGWINCH to its foreground process group. The process must have
// been started with a TTY.
func (p *Process) Resize(ctx context.Context, rows, cols uint32) error {
	_, err := p.env.conn.process.ResizeProcess(p.env.withEnv(ctx), &ateenvv1alpha.ResizeProcessRequest{
		ProcessId: p.id,
		Rows:      rows,
		Cols:      cols,
	})
	return fromGRPCError(err)
}

// Kill sends SIGKILL and waits for the process to exit. Killing a process
// that has already exited is not an error.
func (p *Process) Kill(ctx context.Context) (*ateenvv1alpha.Process, error) {
	if err := p.Signal(ctx, ateenvv1alpha.Signal_SIGNAL_KILL); err != nil && !errors.Is(err, ErrProcessExited) {
		return nil, err
	}
	return p.Wait(ctx)
}

// Output streams the process's stdout and stderr as ateenvv1alpha.ProcessOutput
// messages. req may be nil for a snapshot of the output so far; its
// process_id is always set to this process. With follow, the stream ends
// with an exit message once the process has exited and the output the guest
// spooled has been delivered. What a descendant of the process writes to
// the same stdout or stderr after the guest recorded the exit is dropped.
// Cancel ctx to stop early. Recv (and RecvMsg) returns io.EOF at
// the end of the stream and otherwise the errors of every other call: a StartError when
// the environment cannot start, an error wrapping a sentinel, ... Output
// does not reopen a broken stream: pass the bytes received so far as the
// offsets of a new call to resume it.
func (p *Process) Output(ctx context.Context, req *ateenvv1alpha.StreamProcessOutputRequest) (grpc.ServerStreamingClient[ateenvv1alpha.ProcessOutput], error) {
	if req == nil {
		req = &ateenvv1alpha.StreamProcessOutputRequest{}
	} else {
		req = proto.Clone(req).(*ateenvv1alpha.StreamProcessOutputRequest)
	}
	req.ProcessId = p.id
	stream, err := p.env.conn.process.StreamProcessOutput(p.env.withEnv(ctx), req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return outputStream{stream}, nil
}

// outputStream maps the errors of Recv and RecvMsg as every other call
// does.
type outputStream struct {
	grpc.ServerStreamingClient[ateenvv1alpha.ProcessOutput]
}

func (s outputStream) Recv() (*ateenvv1alpha.ProcessOutput, error) {
	msg, err := s.ServerStreamingClient.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fromGRPCError(err)
	}
	return msg, err
}

func (s outputStream) RecvMsg(m any) error {
	err := s.ServerStreamingClient.RecvMsg(m)
	if err != nil && !errors.Is(err, io.EOF) {
		return fromGRPCError(err)
	}
	return err
}

// Stdin opens a writer to the process's standard input. Writes are delivered
// as they happen; Close sends EOF. The process must have been started with
// stdin enabled. Errors from the guest surface on Write or Close.
func (p *Process) Stdin(ctx context.Context) (io.WriteCloser, error) {
	w, err := p.openStdin(ctx)
	if err != nil {
		return nil, err
	}
	return w, nil
}

func (p *Process) openStdin(ctx context.Context) (*stdinWriter, error) {
	stream, err := p.env.conn.process.WriteProcessInput(p.env.withEnv(ctx))
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return &stdinWriter{stream: stream, id: p.id}, nil
}

type stdinWriter struct {
	stream ateenvv1alpha.ProcessService_WriteProcessInputClient
	id     string
	sent   bool
	closed bool
}

func (w *stdinWriter) Write(data []byte) (int, error) {
	if w.closed {
		return 0, errors.New("env: stdin is closed")
	}
	for i := 0; i < len(data); i += chunkSize {
		end := min(i+chunkSize, len(data))
		// Copy each chunk so callers that reuse data cannot mutate a request
		// retained by an interceptor or stats handler.
		if err := w.send(&ateenvv1alpha.WriteProcessInputRequest{Data: bytes.Clone(data[i:end])}); err != nil {
			return i, err
		}
	}
	return len(data), nil
}

// Close signals EOF on stdin and waits for the guest to acknowledge.
func (w *stdinWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if err := w.send(&ateenvv1alpha.WriteProcessInputRequest{Close: true}); err != nil {
		return err
	}
	_, err := w.stream.CloseAndRecv()
	return fromGRPCError(err)
}

// send forwards one message, resolving the guest's real error when the
// stream has already been torn down (grpc reports that as io.EOF on Send).
func (w *stdinWriter) send(req *ateenvv1alpha.WriteProcessInputRequest) error {
	if !w.sent {
		req.ProcessId = w.id
		w.sent = true
	}
	if err := w.stream.Send(req); err != nil {
		w.closed = true
		if errors.Is(err, io.EOF) {
			if _, err = w.stream.CloseAndRecv(); err == nil {
				return errShortWrite
			}
		}
		return fromGRPCError(err)
	}
	return nil
}
