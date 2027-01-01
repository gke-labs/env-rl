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
	"io"
	"math"
	"os"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const guestBootIDHeader = "x-ate-env-guest-boot-id"

// Service implements ateenvv1alpha.ProcessServiceServer on top of a Tracker.
type Service struct {
	ateenvv1alpha.UnimplementedProcessServiceServer
	tracker     *Tracker
	idempotency *idempotencyTable
	bootID      string
}

func newGuestBootID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("guest/process: reading random boot id: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}

// NewService creates a new ProcessServiceServer instance.
func NewService(tracker *Tracker) *Service {
	return &Service{
		tracker:     tracker,
		idempotency: newIdempotencyTable(defaultIdempotencyCapacity, defaultIdempotencyTTL),
		bootID:      newGuestBootID(),
	}
}

func (s *Service) setGuestCapsTrailer(ctx context.Context) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs("x-ate-env-guest-caps", "start-request-id"))
}

func (s *Service) setGuestBootIDTrailer(ctx context.Context) {
	if s.bootID != "" {
		_ = grpc.SetTrailer(ctx, metadata.Pairs(guestBootIDHeader, s.bootID))
	}
}

// StartProcess launches a process in the background and returns its resource.
func (s *Service) StartProcess(ctx context.Context, req *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
	s.setGuestCapsTrailer(ctx)

	if len(req.GetCommand()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "command cannot be empty")
	}
	if req.GetTimeout() != nil && !req.GetTimeout().IsValid() {
		return nil, status.Error(codes.InvalidArgument, "timeout is invalid")
	}

	var (
		entry     *idempotencyEntry
		processID string
		rpcErr    error
	)
	if requestID := req.GetRequestId(); requestID != "" && s.idempotency != nil {
		var exists bool
		var err error
		entry, exists, err = s.idempotency.getOrCreate(requestID, req)
		if err != nil {
			return nil, err
		}
		if exists {
			select {
			case <-entry.done:
				if entry.err != nil {
					return nil, entry.err
				}
				if state, err := s.tracker.Get(entry.processID); err == nil {
					return state.ToProto(), nil
				}
				return &ateenvv1alpha.Process{ProcessId: entry.processID}, nil
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
		}
		defer func() {
			s.idempotency.complete(entry, processID, rpcErr)
		}()
	}

	var tty *TTYOptions
	if req.GetTty() != nil {
		if err := checkWindowSize(req.GetTty().GetRows(), req.GetTty().GetCols()); err != nil {
			rpcErr = err
			return nil, err
		}
		tty = &TTYOptions{
			Rows: req.GetTty().GetRows(),
			Cols: req.GetTty().GetCols(),
		}
	}

	state, err := s.tracker.Start(StartOptions{
		Command:          req.GetCommand(),
		Cwd:              req.GetCwd(),
		Env:              req.GetEnv(),
		Stdin:            req.GetStdin(),
		TTY:              tty,
		Timeout:          req.GetTimeout().AsDuration(),
		WaitForOutputEOF: req.GetWaitForOutputEof(),
	})
	if err != nil {
		rpcErr = rpcError(err, "")
		return nil, rpcErr
	}
	processID = state.ProcessID
	return state.ToProto(), nil
}

// GetProcess returns the current state of a process.
func (s *Service) GetProcess(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	s.setGuestCapsTrailer(ctx)
	s.setGuestBootIDTrailer(ctx)
	state, err := s.lookup(req.GetProcessId())
	if err != nil {
		return nil, err
	}
	return state.ToProto(), nil
}

// StreamProcessOutput streams stdout and stderr, ending with an exit message
// once the process has exited and its output has been fully delivered.
func (s *Service) StreamProcessOutput(req *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	state, err := s.lookup(req.GetProcessId())
	if err != nil {
		return err
	}
	if req.GetStdoutOffset() < 0 || req.GetStderrOffset() < 0 {
		return status.Error(codes.InvalidArgument, "offsets cannot be negative")
	}

	ctx := stream.Context()
	cursor := &outputCursor{
		state:  state,
		stream: stream,
		stdout: req.GetStdoutOffset(),
		stderr: req.GetStderrOffset(),
		// An end of -1 reads to the end of the spool.
		stdoutEnd: -1,
		stderrEnd: -1,
	}
	if !req.GetFollow() {
		// A snapshot read stops at the spool sizes of its first read, so a
		// process that writes faster than the client reads cannot keep it open
		// (RS-46).
		if cursor.stdoutEnd, err = spoolSize(state.StdoutPath); err != nil {
			return err
		}
		if cursor.stderrEnd, err = spoolSize(state.StderrPath); err != nil {
			return err
		}
	}

	for {
		// Grab the change signal before reading so a write that lands between
		// the read and the select still wakes us.
		changed := state.OutputChanged()
		if err := cursor.flush(); err != nil {
			return err
		}

		if state.Exited() {
			// The reaper put the output in the spool and closed it to its
			// writers before marking the process exited; pick up anything
			// written after our last read, then finish. The spool no longer
			// grows, so this read has no bound.
			cursor.stdoutEnd, cursor.stderrEnd = -1, -1
			if err := cursor.flush(); err != nil {
				return err
			}
			// The pruner may have removed the spool before the stream read
			// all of it, and ReadSpool reads a removed spool as an end. Fail
			// as a new stream would rather than send an exit after missing
			// output (RS-48).
			if state.lostOutput(cursor.stdout, cursor.stderr) {
				return rpcError(ErrNotFound, state.ProcessID)
			}
			return stream.Send(&ateenvv1alpha.ProcessOutput{
				Output: &ateenvv1alpha.ProcessOutput_Exit{Exit: state.ToProto()},
			})
		}
		if !req.GetFollow() {
			return nil
		}

		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-changed:
		case <-state.Done():
		}
	}
}

// outputCursor tracks read offsets into a process's spool files and sends deltas.
type outputCursor struct {
	state  *ProcessState
	stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]
	stdout int64
	stderr int64
	// stdoutEnd and stderrEnd stop the reads at that offset. -1 means the end
	// of the spool.
	stdoutEnd int64
	stderrEnd int64
}

// spoolSize returns the size of a spool file, 0 when it does not exist yet.
func spoolSize(path string) (int64, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, status.Errorf(codes.Internal, "reading %s: %v", path, err)
	}
	return info.Size(), nil
}

// flush sends the spooled output after each offset in messages of at most
// maxSpoolRead bytes, one read of stdout and then one of stderr per round, so a
// busy stdout does not hold back stderr. It returns once both reads of a round
// reach the end of their spool or their end offset (RS-1, RS-2, RS-46).
func (c *outputCursor) flush() error {
	for {
		stdoutN, err := c.send(c.state.StdoutPath, &c.stdout, c.stdoutEnd, "stdout", func(data []byte) *ateenvv1alpha.ProcessOutput {
			return &ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: data}}
		})
		if err != nil {
			return err
		}
		stderrN, err := c.send(c.state.StderrPath, &c.stderr, c.stderrEnd, "stderr", func(data []byte) *ateenvv1alpha.ProcessOutput {
			return &ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stderr{Stderr: data}}
		})
		if err != nil {
			return err
		}
		if stdoutN < maxSpoolRead && stderrN < maxSpoolRead {
			return nil
		}
	}
}

// send reads one spool from *offset up to end (-1 for no end), sends the bytes
// as one message, advances *offset and returns the number of bytes read.
func (c *outputCursor) send(path string, offset *int64, end int64, name string, msg func([]byte) *ateenvv1alpha.ProcessOutput) (int, error) {
	if end >= 0 && *offset >= end {
		return 0, nil
	}
	data, next, err := ReadSpool(path, *offset)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "reading %s: %v", name, err)
	}
	if end >= 0 && next > end {
		data, next = data[:end-*offset], end
	}
	if len(data) > 0 {
		if err := c.stream.Send(msg(data)); err != nil {
			return 0, err
		}
	}
	*offset = next
	return len(data), nil
}

// WriteProcessInput feeds stdin from a client stream. stdin stays open across
// calls until a message sets close.
func (s *Service) WriteProcessInput(stream grpc.ClientStreamingServer[ateenvv1alpha.WriteProcessInputRequest, ateenvv1alpha.WriteProcessInputResponse]) error {
	var (
		processID string
		total     int64
	)
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if processID == "" {
			processID = req.GetProcessId()
			if processID == "" {
				return status.Error(codes.InvalidArgument, "process_id is required on the first message")
			}
			if _, err := s.tracker.Get(processID); err != nil {
				return rpcError(err, processID)
			}
		}
		if len(req.GetData()) > 0 {
			n, err := s.tracker.WriteInput(stream.Context(), processID, req.GetData())
			total += int64(n)
			if err != nil {
				return rpcError(err, processID)
			}
		}
		if req.GetClose() {
			if err := s.tracker.CloseInputContext(stream.Context(), processID); err != nil {
				return rpcError(err, processID)
			}
		}
	}
	if processID == "" {
		return status.Error(codes.InvalidArgument, "process_id is required on the first message")
	}
	return stream.SendAndClose(&ateenvv1alpha.WriteProcessInputResponse{BytesWritten: total})
}

// SignalProcess delivers a signal to the process group (or to the process
// itself once it left its group) and returns the process state right after
// delivery. For a process that is gone while its exit is not recorded yet,
// nothing is delivered and the state still reads RUNNING.
func (s *Service) SignalProcess(ctx context.Context, req *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
	s.setGuestCapsTrailer(ctx)
	state, err := s.lookup(req.GetProcessId())
	if err != nil {
		return nil, err
	}
	sig, ok := ToSyscallSignal(req.GetSignal())
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "unsupported signal %v", req.GetSignal())
	}
	if err := s.tracker.Signal(ctx, req.GetProcessId(), sig); err != nil {
		return nil, rpcError(err, req.GetProcessId())
	}
	return state.ToProto(), nil
}

// ResizeProcess updates the window dimensions of a process's pseudo-terminal.
func (s *Service) ResizeProcess(ctx context.Context, req *ateenvv1alpha.ResizeProcessRequest) (*ateenvv1alpha.ResizeProcessResponse, error) {
	if req.GetProcessId() == "" {
		return nil, status.Error(codes.InvalidArgument, "process_id cannot be empty")
	}
	if err := checkWindowSize(req.GetRows(), req.GetCols()); err != nil {
		return nil, err
	}
	if err := s.tracker.Resize(ctx, req.GetProcessId(), req.GetRows(), req.GetCols()); err != nil {
		return nil, rpcError(err, req.GetProcessId())
	}
	return &ateenvv1alpha.ResizeProcessResponse{}, nil
}

// checkWindowSize rejects terminal dimensions that do not fit the kernel's
// 16-bit winsize fields.
func checkWindowSize(rows, cols uint32) error {
	if rows > math.MaxUint16 || cols > math.MaxUint16 {
		return status.Errorf(codes.InvalidArgument, "rows and cols must be at most %d, got %dx%d", math.MaxUint16, rows, cols)
	}
	return nil
}

func (s *Service) lookup(processID string) (*ProcessState, error) {
	if processID == "" {
		return nil, status.Error(codes.InvalidArgument, "process_id cannot be empty")
	}
	state, err := s.tracker.Get(processID)
	if err != nil {
		return nil, rpcError(err, processID)
	}
	return state, nil
}

// rpcError maps Tracker errors to gRPC statuses.
func rpcError(err error, processID string) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrNotFound):
		return status.Errorf(codes.NotFound, "process %q not found", processID)
	case errors.Is(err, ErrExited):
		return status.Errorf(codes.FailedPrecondition, "process %q has exited", processID)
	case errors.Is(err, ErrNoStdin):
		return status.Errorf(codes.FailedPrecondition, "process %q was started without stdin", processID)
	case errors.Is(err, ErrStdinClosed):
		return status.Errorf(codes.FailedPrecondition, "stdin of process %q is closed", processID)
	case errors.Is(err, ErrNoTTY):
		return status.Errorf(codes.FailedPrecondition, "process %q was started without a tty", processID)
	case errors.Is(err, ErrTooManyProcesses):
		return status.Errorf(codes.ResourceExhausted, "%v; wait for running processes to exit or signal them", err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Errorf(codes.Internal, "%v", err)
	}
}
