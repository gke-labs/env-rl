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

package apiservice_test

import (
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/apiservice"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type scriptedStreamAttempt struct {
	msgs    []*ateenvv1alpha.ProcessOutput
	trailer metadata.MD
	err     error
	hook    func(req *ateenvv1alpha.StreamProcessOutputRequest)
}

type scriptedOutputProcessService struct {
	ateenvv1alpha.UnimplementedProcessServiceServer

	mu       sync.Mutex
	attempts []scriptedStreamAttempt
	reqs     []*ateenvv1alpha.StreamProcessOutputRequest
	reqTimes []time.Time

	probeHook  func(ctx context.Context) error
	probeCalls atomic.Int32
}

func (s *scriptedOutputProcessService) GetProcess(ctx context.Context, _ *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	s.probeCalls.Add(1)
	if s.probeHook != nil {
		if err := s.probeHook(ctx); err != nil {
			return nil, err
		}
	}
	return nil, status.Error(codes.NotFound, "wake probe")
}

func (s *scriptedOutputProcessService) StreamProcessOutput(req *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	s.mu.Lock()
	idx := len(s.reqs)
	s.reqs = append(s.reqs, proto.Clone(req).(*ateenvv1alpha.StreamProcessOutputRequest))
	s.reqTimes = append(s.reqTimes, time.Now())
	var att scriptedStreamAttempt
	if idx < len(s.attempts) {
		att = s.attempts[idx]
	} else {
		att = scriptedStreamAttempt{err: status.Error(codes.Internal, "unexpected extra StreamProcessOutput attempt")}
	}
	s.mu.Unlock()

	if att.hook != nil {
		att.hook(req)
	}
	for _, msg := range att.msgs {
		if err := stream.Send(msg); err != nil {
			return err
		}
	}
	if len(att.trailer) > 0 {
		stream.SetTrailer(att.trailer)
	}
	return att.err
}

func (s *scriptedOutputProcessService) recordedReqs() []*ateenvv1alpha.StreamProcessOutputRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*ateenvv1alpha.StreamProcessOutputRequest, len(s.reqs))
	copy(out, s.reqs)
	return out
}

func (s *scriptedOutputProcessService) recordedReqTimes() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]time.Time, len(s.reqTimes))
	copy(out, s.reqTimes)
	return out
}

type directOutputStream struct {
	grpc.ServerStream
	ctx    context.Context
	mu     sync.Mutex
	msgs   []*ateenvv1alpha.ProcessOutput
	onSend func(msg *ateenvv1alpha.ProcessOutput)
}

func (d *directOutputStream) Context() context.Context     { return d.ctx }
func (d *directOutputStream) SetHeader(metadata.MD) error  { return nil }
func (d *directOutputStream) SendHeader(metadata.MD) error { return nil }
func (d *directOutputStream) SetTrailer(metadata.MD)       {}
func (d *directOutputStream) Send(m *ateenvv1alpha.ProcessOutput) error {
	d.mu.Lock()
	d.msgs = append(d.msgs, proto.Clone(m).(*ateenvv1alpha.ProcessOutput))
	d.mu.Unlock()
	if d.onSend != nil {
		d.onSend(m)
	}
	return nil
}

// pastDeadlineContext reports a deadline in the past while Err() stays nil,
// modelling the window before Go's context timer fires.
type pastDeadlineContext struct {
	context.Context
	dl time.Time
}

func (c pastDeadlineContext) Deadline() (time.Time, bool) { return c.dl, true }
func (c pastDeadlineContext) Err() error                  { return nil }

func registerScriptedGuest(t *testing.T, te *testEnv, envID string, svc ateenvv1alpha.ProcessServiceServer) context.Context {
	t.Helper()
	ctx := context.Background()
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: envID}); err != nil {
		t.Fatalf("CreateEnvironment(%s): %v", envID, err)
	}
	grpcSrv := grpc.NewServer()
	ateenvv1alpha.RegisterProcessServiceServer(grpcSrv, svc)
	t.Cleanup(grpcSrv.Stop)
	te.router.Register(envID, grpcSrv)
	return metadata.AppendToOutgoingContext(ctx, "x-env-id", envID, "x-env-atespace", "ate-env")
}

func incomingEnvCtx(ctx context.Context, envID string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs("x-env-id", envID, "x-env-atespace", "ate-env"))
}

func readAllOutput(t *testing.T, stream grpc.ServerStreamingClient[ateenvv1alpha.ProcessOutput]) (stdout, stderr string, exits []*ateenvv1alpha.Process, err error) {
	t.Helper()
	for {
		msg, rerr := stream.Recv()
		if errors.Is(rerr, io.EOF) {
			return stdout, stderr, exits, nil
		}
		if rerr != nil {
			return stdout, stderr, exits, rerr
		}
		switch out := msg.GetOutput().(type) {
		case *ateenvv1alpha.ProcessOutput_Stdout:
			stdout += string(out.Stdout)
		case *ateenvv1alpha.ProcessOutput_Stderr:
			stderr += string(out.Stderr)
		case *ateenvv1alpha.ProcessOutput_Exit:
			exits = append(exits, out.Exit)
		}
	}
}

func stdoutMsg(s string) *ateenvv1alpha.ProcessOutput {
	return &ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte(s)}}
}

func stderrMsg(s string) *ateenvv1alpha.ProcessOutput {
	return &ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stderr{Stderr: []byte(s)}}
}

func exitMsg(code int32) *ateenvv1alpha.ProcessOutput {
	return &ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Exit{Exit: &ateenvv1alpha.Process{ProcessId: "p1", ExitCode: code}}}
}

// TestStreamProcessOutputResumesMidStream checks RS-33: when StreamOutputResume
// is enabled, every RS-C resumable guest failure after at least one forwarded
// message reopens through guestSession with a wake and offsets equal to request
// offset plus forwarded bytes (saturating at math.MaxInt64). When
// StreamOutputResume is false (the default), mid-stream failures are not
// reopened server-side and buffered guest errors are preserved even if ctx
// cancels before the second Recv.
func TestStreamProcessOutputResumesMidStream(t *testing.T) {
	t.Run("default off does not reopen mid-stream", func(t *testing.T) {
		te := newFullTestEnv(t)
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("abc")}, err: status.Error(codes.Unavailable, "cut")},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("def"), exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs33-off", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, exits, err := readAllOutput(t, stream)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable when StreamOutputResume is false", err)
		}
		if stdout != "abc" || len(exits) != 0 {
			t.Fatalf("stdout=%q exits=%d, want abc / 0", stdout, len(exits))
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest calls = %d, want 1", got)
		}
	})

	t.Run("default off preserves guest NotFound when ctx cancels before second Recv", func(t *testing.T) {
		te := newFullTestEnv(t)
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("abc")}, err: status.Error(codes.NotFound, "process gone")},
			},
		}
		registerScriptedGuest(t, te, "rs33-off-cancel", guest)
		callCtx, cancel := context.WithCancel(incomingEnvCtx(context.Background(), "rs33-off-cancel"))
		defer cancel()
		ds := &directOutputStream{
			ctx: callCtx,
			onSend: func(_ *ateenvv1alpha.ProcessOutput) {
				cancel()
			},
		}
		err := te.srv.StreamProcessOutput(&ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		}, ds)
		// Depending on transport timing, gRPC may deliver either the buffered
		// guest NotFound or Canceled; when the guest NotFound arrives first,
		// StreamProcessOutput must not overwrite it with Canceled.
		if code := status.Code(err); code != codes.NotFound && code != codes.Canceled {
			t.Fatalf("err = %v, want NotFound (or transport Canceled)", err)
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest calls = %d, want 1", got)
		}
	})

	for _, code := range []codes.Code{
		codes.Unavailable,
		codes.DeadlineExceeded,
		codes.Internal,
		codes.Aborted,
		codes.Canceled,
		codes.Unknown,
	} {
		t.Run("resumable code "+code.String(), func(t *testing.T) {
			te := newFullTestEnv(t)
			te.srv.StreamOutputResume = true
			guest := &scriptedOutputProcessService{
				attempts: []scriptedStreamAttempt{
					{
						msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("hello "), stderrMsg("e1")},
						err:  status.Error(code, "mid-stream cut"),
					},
					{
						msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("world"), stderrMsg("e23"), exitMsg(0)},
					},
				},
			}
			envCtx := registerScriptedGuest(t, te, "rs33-"+strings.ToLower(code.String()), guest)
			stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
				ProcessId:    "p1",
				StdoutOffset: 10,
				StderrOffset: 4,
				Follow:       true,
			})
			if err != nil {
				t.Fatalf("StreamProcessOutput: %v", err)
			}
			stdout, stderr, exits, err := readAllOutput(t, stream)
			if err != nil {
				t.Fatalf("readAllOutput: %v", err)
			}
			if stdout != "hello world" || stderr != "e1e23" || len(exits) != 1 || exits[0].GetExitCode() != 0 {
				t.Fatalf("got stdout=%q stderr=%q exits=%v", stdout, stderr, exits)
			}
			reqs := guest.recordedReqs()
			if len(reqs) != 2 {
				t.Fatalf("guest calls = %d, want 2", len(reqs))
			}
			if reqs[0].GetStdoutOffset() != 10 || reqs[0].GetStderrOffset() != 4 {
				t.Fatalf("attempt 0 offsets = (%d, %d), want (10, 4)", reqs[0].GetStdoutOffset(), reqs[0].GetStderrOffset())
			}
			if reqs[1].GetStdoutOffset() != 16 || reqs[1].GetStderrOffset() != 6 {
				t.Fatalf("attempt 1 offsets = (%d, %d), want (16, 6)", reqs[1].GetStdoutOffset(), reqs[1].GetStderrOffset())
			}
			if guest.probeCalls.Load() < 2 {
				t.Fatalf("wake probe calls = %d, want >= 2 (initial + reopen)", guest.probeCalls.Load())
			}
		})
	}

	t.Run("saturates offsets at MaxInt64", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("12345"), stderrMsg("xy")},
					err:  status.Error(codes.Unavailable, "cut"),
				},
				{
					msgs: []*ateenvv1alpha.ProcessOutput{exitMsg(0)},
				},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs33-sat", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId:    "p1",
			StdoutOffset: math.MaxInt64 - 2,
			StderrOffset: math.MaxInt64,
			Follow:       true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		if _, _, exits, err := readAllOutput(t, stream); err != nil || len(exits) != 1 {
			t.Fatalf("readAllOutput err=%v exits=%d, want nil / 1", err, len(exits))
		}
		reqs := guest.recordedReqs()
		if len(reqs) != 2 {
			t.Fatalf("guest calls = %d, want 2", len(reqs))
		}
		if reqs[1].GetStdoutOffset() != math.MaxInt64 || reqs[1].GetStderrOffset() != math.MaxInt64 {
			t.Fatalf("attempt 1 offsets = (%d, %d), want (MaxInt64, MaxInt64)", reqs[1].GetStdoutOffset(), reqs[1].GetStderrOffset())
		}
	})
}

// TestStreamProcessOutputMidStreamBudget checks RS-34: mid-stream reopen waits
// a jittered backoff before reopening, stops after 3 consecutive reopens that
// forward no non-empty output or exit (including zero-byte frames and follow
// EOFs), resets the counter on non-empty progress, and returns reopen
// guestSession errors (with StartFailureKey trailers) directly.
func TestStreamProcessOutputMidStreamBudget(t *testing.T) {
	t.Run("stops after 3 consecutive empty reopens with backoff spacing", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("a")}, err: status.Error(codes.Unavailable, "cut 0")},
				{err: status.Error(codes.Unavailable, "empty 1")},
				{err: status.Error(codes.Internal, "empty 2")},
				{err: status.Error(codes.Aborted, "empty 3")},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("unreachable"), exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-budget", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, _, err := readAllOutput(t, stream)
		if status.Code(err) != codes.Aborted {
			t.Fatalf("err = %v, want Aborted (last status)", err)
		}
		if stdout != "a" {
			t.Fatalf("stdout = %q, want a", stdout)
		}
		if got := len(guest.recordedReqs()); got != 4 {
			t.Fatalf("guest calls = %d, want 4 (1 initial + 3 empty reopens)", got)
		}
		times := guest.recordedReqTimes()
		// 3 reopens with [25ms,75ms), [50ms,150ms), [100ms,300ms) -> at least 175ms total.
		if elapsed := times[3].Sub(times[0]); elapsed < 150*time.Millisecond {
			t.Fatalf("total reopen span = %v, want >= 150ms jittered backoff across 3 reopens", elapsed)
		}
	})

	t.Run("zero-byte frames do not reset empty reopen budget", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("a")}, err: status.Error(codes.Unavailable, "cut 0")},
				{msgs: []*ateenvv1alpha.ProcessOutput{{}, stdoutMsg("")}, err: status.Error(codes.Unavailable, "zero 1")},
				{msgs: []*ateenvv1alpha.ProcessOutput{{}, stderrMsg("")}, err: status.Error(codes.Unavailable, "zero 2")},
				{msgs: []*ateenvv1alpha.ProcessOutput{{}}, err: status.Error(codes.Unavailable, "zero 3")},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("unreachable"), exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-zerobyte", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, _, err := readAllOutput(t, stream)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if stdout != "a" {
			t.Fatalf("stdout = %q, want a", stdout)
		}
		if got := len(guest.recordedReqs()); got != 4 {
			t.Fatalf("guest calls = %d, want 4 (zero-byte frames must not reset emptyReopens)", got)
		}
	})

	t.Run("follow=true stops cleanly after 3 consecutive empty EOFs", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("a")}, err: nil},
				{err: nil},
				{err: nil},
				{err: nil},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("unreachable"), exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-eof-budget", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, exits, err := readAllOutput(t, stream)
		if err != nil {
			t.Fatalf("err = %v, want nil (clean EOF) after 3 empty EOF reopens", err)
		}
		if stdout != "a" || len(exits) != 0 {
			t.Fatalf("stdout=%q exits=%d, want a / 0", stdout, len(exits))
		}
		if got := len(guest.recordedReqs()); got != 4 {
			t.Fatalf("guest calls = %d, want 4 (1 initial + 3 empty EOF reopens)", got)
		}
	})

	t.Run("progress resets consecutive empty reopen count", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("a")}, err: status.Error(codes.Unavailable, "cut 0")},
				{err: status.Error(codes.Unavailable, "empty 1")},
				{err: status.Error(codes.Unavailable, "empty 2")},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("b")}, err: status.Error(codes.Unavailable, "cut 3")},
				{err: status.Error(codes.Unavailable, "empty 4")},
				{err: status.Error(codes.Unavailable, "empty 5")},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("c"), exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-reset", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, exits, err := readAllOutput(t, stream)
		if err != nil || stdout != "abc" || len(exits) != 1 {
			t.Fatalf("got stdout=%q exits=%d err=%v, want abc / 1 / nil", stdout, len(exits), err)
		}
		if got := len(guest.recordedReqs()); got != 7 {
			t.Fatalf("guest calls = %d, want 7", got)
		}
	})

	t.Run("reopen wake error returns to caller with StartFailureKey trailer", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("a")},
					err:  status.Error(codes.Unavailable, "cut"),
					hook: func(_ *ateenvv1alpha.StreamProcessOutputRequest) {
						te.control.MutateActor("rs34-crashed", func(a *ateapipb.Actor) {
							a.Status.State = ateapipb.ActorState_ACTOR_STATE_CRASHED
							a.Status.Crash = &ateapipb.ActorCrash{Message: "oom"}
						})
					},
				},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-crashed", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, _, err := readAllOutput(t, stream)
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("err = %v, want FailedPrecondition from crashed reopen", err)
		}
		if got := stream.Trailer().Get(apiservice.StartFailureKey); len(got) != 1 || got[0] != apiservice.StartFailureCrashed {
			t.Fatalf("trailer %s = %v, want [%q]", apiservice.StartFailureKey, got, apiservice.StartFailureCrashed)
		}
		if stdout != "a" {
			t.Fatalf("stdout = %q, want a", stdout)
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest calls = %d, want 1", got)
		}
	})
}

// TestStreamProcessOutputMidStreamNonResumable checks RS-34: non-resumable
// guest statuses and start-failure trailers pass through with no reopen, and
// pre-first-message replay (WF-11) is unchanged.
func TestStreamProcessOutputMidStreamNonResumable(t *testing.T) {
	for _, code := range []codes.Code{
		codes.NotFound,
		codes.PermissionDenied,
		codes.FailedPrecondition,
		codes.InvalidArgument,
		codes.ResourceExhausted,
	} {
		t.Run(code.String(), func(t *testing.T) {
			te := newFullTestEnv(t)
			te.srv.StreamOutputResume = true
			guest := &scriptedOutputProcessService{
				attempts: []scriptedStreamAttempt{
					{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("a")}, err: status.Error(code, "non-resumable")},
					{msgs: []*ateenvv1alpha.ProcessOutput{exitMsg(0)}},
				},
			}
			envCtx := registerScriptedGuest(t, te, "rs34-"+strings.ToLower(code.String()), guest)
			stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
				ProcessId: "p1", Follow: true,
			})
			if err != nil {
				t.Fatalf("StreamProcessOutput: %v", err)
			}
			_, _, _, err = readAllOutput(t, stream)
			if status.Code(err) != code {
				t.Fatalf("err = %v, want %v", err, code)
			}
			if got := len(guest.recordedReqs()); got != 1 {
				t.Fatalf("guest calls = %d, want 1", got)
			}
		})
	}

	t.Run("start-failure trailer is not resumable", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{
					msgs:    []*ateenvv1alpha.ProcessOutput{stdoutMsg("a")},
					trailer: metadata.Pairs(apiservice.StartFailureKey, apiservice.StartFailureCrashed),
					err:     status.Error(codes.Unavailable, "crashed"),
				},
				{msgs: []*ateenvv1alpha.ProcessOutput{exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-trailer", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		_, _, _, err = readAllOutput(t, stream)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest calls = %d, want 1", got)
		}
	})

	t.Run("pre-first-message cold failure is not reopened", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{err: status.Error(codes.Unavailable, "before first msg")},
				{msgs: []*ateenvv1alpha.ProcessOutput{exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-prefirst", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		_, _, _, err = readAllOutput(t, stream)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest calls = %d, want 1", got)
		}
	})

	t.Run("WF-11 fast-path pre-first-message replay then mid-stream resume", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		te.srv.ReactiveWake = true
		te.srv.RouterPoolSize = 2
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{err: status.Error(codes.Unavailable, "stale fast-path before first msg")},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("part1-")}, err: status.Error(codes.Internal, "mid-stream cut")},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("part2"), exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-wf11-then-resume", guest)
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "prime"})
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, exits, err := readAllOutput(t, stream)
		if err != nil || stdout != "part1-part2" || len(exits) != 1 {
			t.Fatalf("got stdout=%q exits=%d err=%v, want part1-part2 / 1 / nil", stdout, len(exits), err)
		}
		reqs := guest.recordedReqs()
		if len(reqs) != 3 {
			t.Fatalf("guest calls = %d, want 3 (fast-path fail + WF-11 replay + mid-stream resume)", len(reqs))
		}
		if reqs[1].GetStdoutOffset() != 0 || reqs[2].GetStdoutOffset() != 6 {
			t.Fatalf("offsets = (%d, %d), want (0, 6)", reqs[1].GetStdoutOffset(), reqs[2].GetStdoutOffset())
		}
	})

	t.Run("WF-11 fast-path two empty Unavailables stop without mid-stream resume", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		te.srv.ReactiveWake = true
		te.srv.RouterPoolSize = 2
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{err: status.Error(codes.Unavailable, "stale fast-path 1")},
				{err: status.Error(codes.Unavailable, "replay still unavailable")},
				{msgs: []*ateenvv1alpha.ProcessOutput{exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs34-wf11-two-empty", guest)
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "prime"})
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		_, _, _, err = readAllOutput(t, stream)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if got := len(guest.recordedReqs()); got != 2 {
			t.Fatalf("guest calls = %d, want 2 (1 fast-path + 1 WF-11 replay, no mid-stream resume)", got)
		}
	})
}

// TestStreamProcessOutputMidStreamReactiveWake checks RS-35: mid-stream reopen
// works with and without -reactive-wake, and under -reactive-wake removes the
// boundedAwakeCache entry per WF-12 before waking.
func TestStreamProcessOutputMidStreamReactiveWake(t *testing.T) {
	for _, reactive := range []bool{false, true} {
		name := "ensureAwake"
		if reactive {
			name = "reactiveWake"
		}
		t.Run(name, func(t *testing.T) {
			te := newFullTestEnv(t)
			te.srv.StreamOutputResume = true
			te.srv.ReactiveWake = reactive
			if reactive {
				te.srv.RouterPoolSize = 2
			}
			var cacheEvictedBeforeWake atomic.Bool
			var probesBeforeReopen int32
			guest := &scriptedOutputProcessService{
				attempts: []scriptedStreamAttempt{
					{
						msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("part1-")},
						err:  status.Error(codes.Internal, "suspended mid-stream"),
					},
					{
						msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("part2"), exitMsg(0)},
					},
				},
			}
			envCtx := registerScriptedGuest(t, te, "rs35-"+strings.ToLower(name), guest)
			if reactive {
				// Prime the awake cache with a GetProcess call.
				_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "prime"})
				if !te.srv.IsAwakeCached("ate-env/rs35-" + strings.ToLower(name)) {
					t.Fatal("expected environment to be cached awake before StreamProcessOutput")
				}
				probesBeforeReopen = guest.probeCalls.Load()
				guest.probeHook = func(_ context.Context) error {
					if !te.srv.IsAwakeCached("ate-env/rs35-" + strings.ToLower(name)) {
						cacheEvictedBeforeWake.Store(true)
					}
					return nil
				}
			}

			stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
				ProcessId: "p1", Follow: true,
			})
			if err != nil {
				t.Fatalf("StreamProcessOutput: %v", err)
			}
			stdout, _, exits, err := readAllOutput(t, stream)
			if err != nil || stdout != "part1-part2" || len(exits) != 1 {
				t.Fatalf("got stdout=%q exits=%d err=%v, want part1-part2 / 1 / nil", stdout, len(exits), err)
			}
			if got := len(guest.recordedReqs()); got != 2 {
				t.Fatalf("guest calls = %d, want 2", got)
			}
			if reactive {
				if !cacheEvictedBeforeWake.Load() {
					t.Fatal("expected boundedAwakeCache entry to be evicted before mid-stream wake probe")
				}
				if guest.probeCalls.Load() <= probesBeforeReopen {
					t.Fatalf("expected wake probe on mid-stream reopen under -reactive-wake")
				}
			}
		})
	}
}

// TestStreamProcessOutputMidStreamCancel checks RS-36: caller cancellation or
// deadline expiry during a mid-stream reopen wake probe or backoff (including a
// passed Deadline() with Err() == nil) ends the server handler with Canceled or
// DeadlineExceeded and makes no further guest StreamProcessOutput call.
func TestStreamProcessOutputMidStreamCancel(t *testing.T) {
	t.Run("cancel during reopen wake probe", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		te.srv.ReactiveWake = true
		te.srv.RouterPoolSize = 2

		reopenProbeEntered := make(chan struct{})
		var blockProbe atomic.Bool
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("first")},
					err:  status.Error(codes.Unavailable, "cut"),
					hook: func(_ *ateenvv1alpha.StreamProcessOutputRequest) {
						blockProbe.Store(true)
					},
				},
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("should-not-run"), exitMsg(0)},
				},
			},
		}
		guest.probeHook = func(ctx context.Context) error {
			if blockProbe.CompareAndSwap(true, false) {
				close(reopenProbeEntered)
				<-ctx.Done()
				return status.FromContextError(ctx.Err()).Err()
			}
			return nil
		}

		envCtx := registerScriptedGuest(t, te, "rs36-cancel-probe", guest)
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "prime"})

		callCtx, cancel := context.WithCancel(incomingEnvCtx(context.Background(), "rs36-cancel-probe"))
		defer cancel()
		ds := &directOutputStream{ctx: callCtx}
		handlerDone := make(chan error, 1)
		go func() {
			handlerDone <- te.srv.StreamProcessOutput(&ateenvv1alpha.StreamProcessOutputRequest{
				ProcessId: "p1", Follow: true,
			}, ds)
		}()

		select {
		case <-reopenProbeEntered:
		case <-time.After(10 * time.Second):
			t.Fatal("mid-stream reopen did not enter wake probe within 10s")
		}
		cancel()

		select {
		case herr := <-handlerDone:
			if status.Code(herr) != codes.Canceled {
				t.Fatalf("handler err = %v, want Canceled", herr)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("handler did not return after cancel within 10s")
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest StreamProcessOutput calls = %d, want 1 (no reopen after cancel)", got)
		}
	})

	t.Run("deadline exceeded during reopen wake probe", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		te.srv.ReactiveWake = true
		te.srv.RouterPoolSize = 2

		reopenProbeEntered := make(chan struct{})
		var blockProbe atomic.Bool
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("first")},
					err:  status.Error(codes.Unavailable, "cut"),
					hook: func(_ *ateenvv1alpha.StreamProcessOutputRequest) {
						blockProbe.Store(true)
					},
				},
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("should-not-run"), exitMsg(0)},
				},
			},
		}
		guest.probeHook = func(ctx context.Context) error {
			if blockProbe.CompareAndSwap(true, false) {
				close(reopenProbeEntered)
				<-ctx.Done()
				return status.FromContextError(ctx.Err()).Err()
			}
			return nil
		}

		envCtx := registerScriptedGuest(t, te, "rs36-deadline-probe", guest)
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "prime"})

		callCtx, cancel := context.WithTimeout(incomingEnvCtx(context.Background(), "rs36-deadline-probe"), 350*time.Millisecond)
		defer cancel()
		ds := &directOutputStream{ctx: callCtx}
		handlerDone := make(chan error, 1)
		go func() {
			handlerDone <- te.srv.StreamProcessOutput(&ateenvv1alpha.StreamProcessOutputRequest{
				ProcessId: "p1", Follow: true,
			}, ds)
		}()

		select {
		case <-reopenProbeEntered:
		case <-time.After(10 * time.Second):
			t.Fatal("mid-stream reopen did not enter wake probe within 10s")
		}

		select {
		case herr := <-handlerDone:
			if status.Code(herr) != codes.DeadlineExceeded {
				t.Fatalf("handler err = %v, want DeadlineExceeded", herr)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("handler did not return after deadline within 10s")
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest StreamProcessOutput calls = %d, want 1 (no reopen after deadline)", got)
		}
	})

	t.Run("cancel during reopen backoff makes zero wake probes and zero reopen calls", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		te.srv.ReactiveWake = true
		te.srv.RouterPoolSize = 2

		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("first")},
					err:  status.Error(codes.Internal, "cut"),
				},
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("should-not-run"), exitMsg(0)},
				},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs36-cancel-backoff", guest)
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "prime"})
		probesBefore := guest.probeCalls.Load()

		callCtx, cancel := context.WithCancel(incomingEnvCtx(context.Background(), "rs36-cancel-backoff"))
		defer cancel()
		ds := &directOutputStream{
			ctx: callCtx,
			onSend: func(_ *ateenvv1alpha.ProcessOutput) {
				// Cancel right after first message is forwarded so backoff observes ctx.Done().
				go func() {
					time.Sleep(5 * time.Millisecond)
					cancel()
				}()
			},
		}
		herr := te.srv.StreamProcessOutput(&ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		}, ds)
		if status.Code(herr) != codes.Canceled {
			t.Fatalf("handler err = %v, want Canceled", herr)
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest calls = %d, want 1", got)
		}
		if got := guest.probeCalls.Load(); got != probesBefore {
			t.Fatalf("wake probes after cancel = %d, want 0", got-probesBefore)
		}
	})

	t.Run("passed deadline with Err()==nil returns DeadlineExceeded without evicting awake cache", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		te.srv.ReactiveWake = true
		te.srv.RouterPoolSize = 2

		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{
					msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("first")},
					err:  status.Error(codes.DeadlineExceeded, "guest deadline"),
				},
				{
					msgs: []*ateenvv1alpha.ProcessOutput{exitMsg(0)},
				},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs36-past-deadline", guest)
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "prime"})
		if !te.srv.IsAwakeCached("ate-env/rs36-past-deadline") {
			t.Fatal("expected awake cache to be primed")
		}

		// Use a live deadline during initial open, then shift deadline into the past
		// before the mid-stream error is handled by flipping a shared atomic timestamp.
		var pastDL atomic.Int64
		pastDL.Store(time.Now().Add(30 * time.Second).UnixNano())
		ctx := &dynamicPastDeadlineContext{
			Context: incomingEnvCtx(context.Background(), "rs36-past-deadline"),
			dlNano:  &pastDL,
		}
		ds := &directOutputStream{
			ctx: ctx,
			onSend: func(_ *ateenvv1alpha.ProcessOutput) {
				pastDL.Store(time.Now().Add(-time.Second).UnixNano())
			},
		}
		herr := te.srv.StreamProcessOutput(&ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		}, ds)
		if status.Code(herr) != codes.DeadlineExceeded {
			t.Fatalf("handler err = %v, want DeadlineExceeded", herr)
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest calls = %d, want 1", got)
		}
		if !te.srv.IsAwakeCached("ate-env/rs36-past-deadline") {
			t.Fatal("expected boundedAwakeCache entry to remain present when caller deadline already passed")
		}
	})
}

type dynamicPastDeadlineContext struct {
	context.Context
	dlNano *atomic.Int64
}

func (c *dynamicPastDeadlineContext) Deadline() (time.Time, bool) {
	return time.Unix(0, c.dlNano.Load()), true
}
func (c *dynamicPastDeadlineContext) Err() error { return nil }

// TestStreamProcessOutputMidStreamExitThenFailure checks RS-43: once an exit
// message has been forwarded, a subsequent guest failure ends the call with no
// reopen and no second exit.
func TestStreamProcessOutputMidStreamExitThenFailure(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.StreamOutputResume = true
	guest := &scriptedOutputProcessService{
		attempts: []scriptedStreamAttempt{
			{
				msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("done"), exitMsg(0)},
				err:  status.Error(codes.Unavailable, "trailing transport drop"),
			},
			{
				msgs: []*ateenvv1alpha.ProcessOutput{exitMsg(0)},
			},
		},
	}
	envCtx := registerScriptedGuest(t, te, "rs43-exit", guest)
	stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
		ProcessId: "p1", Follow: true,
	})
	if err != nil {
		t.Fatalf("StreamProcessOutput: %v", err)
	}
	stdout, _, exits, err := readAllOutput(t, stream)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("err = %v, want Unavailable", err)
	}
	if stdout != "done" || len(exits) != 1 {
		t.Fatalf("stdout=%q exits=%d, want done / 1", stdout, len(exits))
	}
	if got := len(guest.recordedReqs()); got != 1 {
		t.Fatalf("guest calls = %d, want 1 (no reopen after exit)", got)
	}
}

// TestStreamProcessOutputMidStreamEOFNoFollow checks RS-44: a guest EOF without
// an exit message is resumable mid-stream only when follow is true; a
// follow=false stream ends cleanly at that EOF.
func TestStreamProcessOutputMidStreamEOFNoFollow(t *testing.T) {
	t.Run("follow=false ends cleanly at EOF", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("chunk1")}, err: nil},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("chunk2"), exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs44-nofollow", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: false,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, exits, err := readAllOutput(t, stream)
		if err != nil {
			t.Fatalf("readAllOutput: %v", err)
		}
		if stdout != "chunk1" || len(exits) != 0 {
			t.Fatalf("stdout=%q exits=%d, want chunk1 / 0", stdout, len(exits))
		}
		if got := len(guest.recordedReqs()); got != 1 {
			t.Fatalf("guest calls = %d, want 1", got)
		}
	})

	t.Run("follow=true reopens on EOF without exit", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.StreamOutputResume = true
		guest := &scriptedOutputProcessService{
			attempts: []scriptedStreamAttempt{
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("chunk1")}, err: nil},
				{msgs: []*ateenvv1alpha.ProcessOutput{stdoutMsg("chunk2"), exitMsg(0)}},
			},
		}
		envCtx := registerScriptedGuest(t, te, "rs44-follow", guest)
		stream, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{
			ProcessId: "p1", Follow: true,
		})
		if err != nil {
			t.Fatalf("StreamProcessOutput: %v", err)
		}
		stdout, _, exits, err := readAllOutput(t, stream)
		if err != nil {
			t.Fatalf("readAllOutput: %v", err)
		}
		if stdout != "chunk1chunk2" || len(exits) != 1 {
			t.Fatalf("stdout=%q exits=%d, want chunk1chunk2 / 1", stdout, len(exits))
		}
		reqs := guest.recordedReqs()
		if len(reqs) != 2 {
			t.Fatalf("guest calls = %d, want 2", len(reqs))
		}
		if reqs[1].GetStdoutOffset() != 6 {
			t.Fatalf("second stdout offset = %d, want 6", reqs[1].GetStdoutOffset())
		}
	})
}
