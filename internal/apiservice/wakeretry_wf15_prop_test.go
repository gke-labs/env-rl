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

package apiservice

import (
	"context"
	"io"
	"log"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/synctestrapid"
	"github.com/agent-substrate/env/internal/telemetry"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

type wf15OpKind int

const (
	wf15OpGetProcess wf15OpKind = iota
	wf15OpResizeProcess
	wf15OpStartProcess
	wf15OpSignalProcess
	wf15OpStreamProcessOutput
	wf15OpReadFile
	wf15OpWriteProcessInput
	wf15OpWriteFile
)

var wf15Ops = []wf15OpKind{
	wf15OpGetProcess,
	wf15OpResizeProcess,
	wf15OpStartProcess,
	wf15OpSignalProcess,
	wf15OpStreamProcessOutput,
	wf15OpReadFile,
	wf15OpWriteProcessInput,
	wf15OpWriteFile,
}

func (k wf15OpKind) String() string {
	switch k {
	case wf15OpGetProcess:
		return "GetProcess"
	case wf15OpResizeProcess:
		return "ResizeProcess"
	case wf15OpStartProcess:
		return "StartProcess"
	case wf15OpSignalProcess:
		return "SignalProcess"
	case wf15OpStreamProcessOutput:
		return "StreamProcessOutput"
	case wf15OpReadFile:
		return "ReadFile"
	case wf15OpWriteProcessInput:
		return "WriteProcessInput"
	case wf15OpWriteFile:
		return "WriteFile"
	default:
		return "unknown"
	}
}

type wf15Router struct {
	mu               sync.Mutex
	ctrl             *fakecontrol.Server
	exists           bool
	state            ateapipb.ActorState
	modernGuest      bool
	wakeOnProbe      bool
	routerCrashText  bool
	transientDrop    bool
	streamFailOnOpen bool

	routerCalls int
	wakeProbes  int
	guestCalls  int
}

func (r *wf15Router) snapshotCounters() (routerCalls, wakeProbes, guestCalls int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.routerCalls, r.wakeProbes, r.guestCalls
}

func (r *wf15Router) unavailableErrLocked() error {
	if r.state == ateapipb.ActorState_ACTOR_STATE_CRASHED && r.routerCrashText {
		return status.Error(codes.Unavailable, "503: actor ate-env/env-1 unavailable: AssignWorker prerequisite not met for Actor: ate-env/env-1 "+routerActorCrashedText+" want ACTOR_STATE_SUSPENDED)")
	}
	return status.Error(codes.Unavailable, "503: actor ate-env/env-1 unavailable")
}

func (r *wf15Router) attachCaps(opts []grpc.CallOption) {
	md := metadata.Pairs(guestCapsHeader, guestCapStartRequestID)
	for _, opt := range opts {
		if tOpt, ok := opt.(grpc.TrailerCallOption); ok && tOpt.TrailerAddr != nil {
			*tOpt.TrailerAddr = metadata.Join(*tOpt.TrailerAddr, md)
		}
	}
}

func (r *wf15Router) unary(ctx context.Context, method string, req, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	r.mu.Lock()
	r.routerCalls++
	isProbe := false
	if method == "/ateenv.v1alpha.ProcessService/GetProcess" {
		if gp, ok := req.(*ateenvv1alpha.GetProcessRequest); ok && gp.GetProcessId() == "ate-env-wake-probe" {
			isProbe = true
		}
	}
	if isProbe {
		r.wakeProbes++
	} else {
		r.guestCalls++
	}

	if !r.exists {
		r.mu.Unlock()
		return status.Error(codes.Unavailable, "503: no actor ate-env/env-1")
	}
	if r.transientDrop {
		r.transientDrop = false
		r.mu.Unlock()
		return status.Error(codes.Unavailable, "503: transient router unavailable")
	}
	if r.state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		err := r.unavailableErrLocked()
		if isProbe && r.state == ateapipb.ActorState_ACTOR_STATE_SUSPENDED && r.wakeOnProbe {
			r.state = ateapipb.ActorState_ACTOR_STATE_RUNNING
			r.ctrl.SetState(synctestEnvID, ateapipb.ActorState_ACTOR_STATE_RUNNING)
		}
		r.mu.Unlock()
		return err
	}
	modern := r.modernGuest
	r.mu.Unlock()

	if modern {
		r.attachCaps(opts)
	}
	if isProbe {
		return status.Error(codes.NotFound, "no such process")
	}
	return nil
}

func (r *wf15Router) stream(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, method string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	r.mu.Lock()
	r.routerCalls++
	r.guestCalls++
	if !r.exists {
		r.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "503: no actor ate-env/env-1")
	}
	if r.transientDrop {
		r.transientDrop = false
		err := status.Error(codes.Unavailable, "503: transient router unavailable")
		failOnOpen := r.streamFailOnOpen
		r.mu.Unlock()
		if failOnOpen {
			return nil, err
		}
		return &wf15ClientStream{ctx: ctx, recvErr: err}, nil
	}
	if r.state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		err := r.unavailableErrLocked()
		failOnOpen := r.streamFailOnOpen
		r.mu.Unlock()
		if failOnOpen {
			return nil, err
		}
		return &wf15ClientStream{ctx: ctx, recvErr: err}, nil
	}
	modern := r.modernGuest
	r.mu.Unlock()

	return &wf15ClientStream{ctx: ctx, modern: modern, method: method}, nil
}

type wf15ClientStream struct {
	grpc.ClientStream
	ctx     context.Context
	modern  bool
	method  string
	recvErr error
	sent    bool
}

func (s *wf15ClientStream) Context() context.Context     { return s.ctx }
func (s *wf15ClientStream) Header() (metadata.MD, error) { return nil, nil }
func (s *wf15ClientStream) SendMsg(any) error            { return nil }
func (s *wf15ClientStream) CloseSend() error             { return nil }
func (s *wf15ClientStream) Trailer() metadata.MD {
	if s.modern && s.recvErr == nil {
		return metadata.Pairs(guestCapsHeader, guestCapStartRequestID)
	}
	return nil
}

func (s *wf15ClientStream) RecvMsg(m any) error {
	if s.recvErr != nil {
		return s.recvErr
	}
	switch msg := m.(type) {
	case *ateenvv1alpha.WriteProcessInputResponse, *ateenvv1alpha.WriteFileResponse:
		return nil
	case *ateenvv1alpha.ProcessOutput:
		if s.sent {
			return io.EOF
		}
		s.sent = true
		proto.Merge(msg, &ateenvv1alpha.ProcessOutput{Output: &ateenvv1alpha.ProcessOutput_Stdout{Stdout: []byte("ok")}})
	case *ateenvv1alpha.ReadFileResponse:
		if s.sent {
			return io.EOF
		}
		s.sent = true
		proto.Merge(msg, &ateenvv1alpha.ReadFileResponse{Chunk: []byte("ok")})
	}
	return nil
}

type wf15TransportStream struct {
	mu      sync.Mutex
	trailer metadata.MD
}

func (*wf15TransportStream) Method() string               { return "/test/WF15" }
func (*wf15TransportStream) SetHeader(metadata.MD) error  { return nil }
func (*wf15TransportStream) SendHeader(metadata.MD) error { return nil }
func (t *wf15TransportStream) SetTrailer(md metadata.MD) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.trailer = metadata.Join(t.trailer, md)
	return nil
}

func (t *wf15TransportStream) startFailure() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if v := t.trailer.Get(StartFailureKey); len(v) > 0 {
		return v[0]
	}
	return ""
}

type wf15ServerStream[Res any] struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *wf15ServerStream[Res]) Context() context.Context     { return s.ctx }
func (s *wf15ServerStream[Res]) Send(*Res) error              { return nil }
func (s *wf15ServerStream[Res]) SendHeader(metadata.MD) error { return nil }

type wf15ClientStreamingServer[Req, Res any] struct {
	grpc.ServerStream
	ctx   context.Context
	first *Req
	done  bool
}

func (s *wf15ClientStreamingServer[Req, Res]) Context() context.Context { return s.ctx }
func (s *wf15ClientStreamingServer[Req, Res]) SendAndClose(*Res) error  { return nil }
func (s *wf15ClientStreamingServer[Req, Res]) Recv() (*Req, error) {
	if s.done {
		return nil, io.EOF
	}
	s.done = true
	return s.first, nil
}

type wf15SM struct {
	bt   *testing.T
	srv  *Server
	ctrl *fakecontrol.Server
	r    *wf15Router

	existsInControl bool
	state           ateapipb.ActorState
	crashReason     string
	modernGuest     bool
	wakeOnProbe     bool
	routerCrashText bool
	transientDrop   bool
	failGets        int

	// Independent model of boundedAwakeCache for targetActor.
	awakeUntil     time.Time
	capUntil       time.Time
	cachedStartCap bool
}

func (sm *wf15SM) modelAwake() bool {
	return sm.srv.ReactiveWake && !sm.awakeUntil.IsZero() && !time.Now().After(sm.awakeUntil)
}

func (sm *wf15SM) modelHasStartCap() bool {
	return sm.srv.ReactiveWake && sm.cachedStartCap && !sm.capUntil.IsZero() && !time.Now().After(sm.capUntil)
}

func (sm *wf15SM) clearCacheModel() {
	sm.awakeUntil = time.Time{}
	sm.capUntil = time.Time{}
	sm.cachedStartCap = false
}

func (sm *wf15SM) markAwakeModel(now time.Time) {
	if !sm.srv.ReactiveWake {
		return
	}
	exp := now.Add(defaultAwakeTTL)
	sm.awakeUntil = exp
	sm.capUntil = exp
	sm.cachedStartCap = sm.modernGuest
}

func newWF15SM(bt *testing.T, rt *rapid.T) *wf15SM {
	ctrl := fakecontrol.New()
	srv := New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
	srv.RouterPoolSize = 1
	srv.ReactiveWake = rapid.Bool().Draw(rt, "reactive_wake")
	srv.WakeBudget = 4 * time.Second
	srv.WakeRunningBudget = time.Second
	srv.WakeStateReadCap = 500 * time.Millisecond
	srv.Metrics = telemetry.NewMetrics()

	r := &wf15Router{ctrl: ctrl}
	conn, err := grpc.NewClient(
		"passthrough:///wf15-router",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(srv.routerUnaryInterceptor(""), r.unary),
		grpc.WithChainStreamInterceptor(srv.routerStreamInterceptor(""), r.stream),
	)
	if err != nil {
		bt.Fatalf("grpc.NewClient: %v", err)
	}
	srv.routerConns = []*grpc.ClientConn{conn}
	bt.Cleanup(srv.Close)

	return &wf15SM{
		bt:   bt,
		srv:  srv,
		ctrl: ctrl,
		r:    r,
	}
}

func (sm *wf15SM) syncRouter() {
	sm.r.mu.Lock()
	sm.r.exists = sm.existsInControl
	sm.r.state = sm.state
	sm.r.modernGuest = sm.modernGuest
	sm.r.wakeOnProbe = sm.wakeOnProbe
	sm.r.routerCrashText = sm.routerCrashText
	sm.r.transientDrop = sm.transientDrop
	sm.r.mu.Unlock()
}

func (sm *wf15SM) Create(rt *rapid.T) {
	if sm.existsInControl {
		rt.Skip("environment already exists")
	}
	modern := rapid.Bool().Draw(rt, "modern_guest")
	startSuspended := rapid.Bool().Draw(rt, "start_suspended")
	wakeOnProbe := rapid.Bool().Draw(rt, "wake_on_probe")
	_, err := sm.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{Id: synctestEnvID})
	if err != nil {
		rt.Fatalf("CreateEnvironment: %v", err)
	}
	initState := ateapipb.ActorState_ACTOR_STATE_RUNNING
	if startSuspended {
		initState = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
		sm.ctrl.SetState(synctestEnvID, initState)
	}
	sm.existsInControl = true
	sm.state = initState
	sm.crashReason = ""
	sm.modernGuest = modern
	sm.wakeOnProbe = wakeOnProbe
	sm.routerCrashText = false
	sm.transientDrop = false
	sm.clearCacheModel()
	sm.syncRouter()
	synctest.Wait()

	targetActor := DefaultAtespace + "/" + synctestEnvID
	if sm.srv.IsAwakeCached(targetActor) {
		rt.Fatal("Create left environment cached awake")
	}
	if sm.srv.hasGuestCap(targetActor, guestCapStartRequestID) {
		rt.Fatal("Create kept stale guest capability")
	}
}

func (sm *wf15SM) Delete(rt *rapid.T) {
	if !sm.existsInControl {
		rt.Skip("no environment")
	}
	if _, err := sm.srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: synctestEnvID}); err != nil {
		rt.Fatalf("DeleteEnvironment: %v", err)
	}
	sm.existsInControl = false
	sm.state = ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED
	sm.crashReason = ""
	sm.transientDrop = false
	sm.clearCacheModel()
	sm.syncRouter()
	synctest.Wait()

	targetActor := DefaultAtespace + "/" + synctestEnvID
	if sm.srv.IsAwakeCached(targetActor) {
		rt.Fatal("Delete left environment cached awake")
	}
	if sm.srv.hasGuestCap(targetActor, guestCapStartRequestID) {
		rt.Fatal("Delete kept stale guest capability")
	}
}

func (sm *wf15SM) DeleteOutOfBand(rt *rapid.T) {
	if !sm.existsInControl {
		rt.Skip("no environment")
	}
	if _, err := sm.ctrl.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: synctestEnvID},
	}); err != nil {
		rt.Fatalf("out-of-band DeleteActor: %v", err)
	}
	sm.existsInControl = false
	sm.state = ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED
	sm.crashReason = ""
	sm.transientDrop = false
	sm.syncRouter()
	synctest.Wait()
}

func (sm *wf15SM) Crash(rt *rapid.T) {
	if !sm.existsInControl || sm.state == ateapipb.ActorState_ACTOR_STATE_CRASHED || sm.state == ateapipb.ActorState_ACTOR_STATE_DELETING {
		rt.Skip("environment not crashable")
	}
	reason := rapid.SampledFrom([]string{"", "OOMKilled", "worker node drained"}).Draw(rt, "crash_reason")
	routerText := rapid.Bool().Draw(rt, "router_crash_text")
	if reason != "" {
		sm.ctrl.Crash(synctestEnvID, reason)
	} else if rapid.Bool().Draw(rt, "nil_crash") {
		sm.ctrl.SetState(synctestEnvID, ateapipb.ActorState_ACTOR_STATE_CRASHED)
	} else {
		sm.ctrl.Crash(synctestEnvID, "")
	}
	sm.state = ateapipb.ActorState_ACTOR_STATE_CRASHED
	sm.crashReason = reason
	sm.routerCrashText = routerText
	sm.syncRouter()
	synctest.Wait()
}

func (sm *wf15SM) MarkDeleting(rt *rapid.T) {
	if !sm.existsInControl || sm.state == ateapipb.ActorState_ACTOR_STATE_DELETING {
		rt.Skip("not transitioning to deleting")
	}
	sm.ctrl.SetState(synctestEnvID, ateapipb.ActorState_ACTOR_STATE_DELETING)
	sm.state = ateapipb.ActorState_ACTOR_STATE_DELETING
	sm.syncRouter()
	synctest.Wait()
}

func (sm *wf15SM) SuspendOutOfBand(rt *rapid.T) {
	if !sm.existsInControl || sm.state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		rt.Skip("not running")
	}
	wakeOnProbe := rapid.Bool().Draw(rt, "oob_wake_on_probe")
	sm.ctrl.SetState(synctestEnvID, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	sm.state = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	sm.wakeOnProbe = wakeOnProbe
	sm.syncRouter()
	synctest.Wait()
}

func (sm *wf15SM) SuspendViaAPI(rt *rapid.T) {
	if !sm.existsInControl || sm.state == ateapipb.ActorState_ACTOR_STATE_CRASHED || sm.state == ateapipb.ActorState_ACTOR_STATE_DELETING {
		rt.Skip("cannot suspend")
	}
	wakeOnProbe := rapid.Bool().Draw(rt, "api_wake_on_probe")
	if _, err := sm.srv.SuspendEnvironment(context.Background(), &ateenvv1alpha.SuspendEnvironmentRequest{Id: synctestEnvID}); err != nil {
		rt.Fatalf("SuspendEnvironment: %v", err)
	}
	sm.state = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	sm.wakeOnProbe = wakeOnProbe
	sm.clearCacheModel()
	sm.syncRouter()
	synctest.Wait()

	targetActor := DefaultAtespace + "/" + synctestEnvID
	if sm.srv.IsAwakeCached(targetActor) {
		rt.Fatal("SuspendEnvironment left environment cached awake")
	}
	if sm.srv.hasGuestCap(targetActor, guestCapStartRequestID) {
		rt.Fatal("SuspendEnvironment kept stale guest capability")
	}
}

func (sm *wf15SM) InjectFaults(rt *rapid.T) {
	sm.transientDrop = rapid.Bool().Draw(rt, "transient_router_drop")
	failCount := rapid.IntRange(0, 3).Draw(rt, "fail_gets")
	sm.failGets = failCount
	if failCount > 0 {
		code := rapid.SampledFrom([]codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted}).Draw(rt, "fail_gets_code")
		sm.ctrl.FailGets(failCount, code)
	} else {
		sm.ctrl.FailGets(0, codes.OK)
	}
	sm.syncRouter()
}

func (sm *wf15SM) AdvanceClock(rt *rapid.T) {
	d := rapid.SampledFrom([]time.Duration{
		100 * time.Millisecond,
		2 * time.Second,
		defaultAwakeTTL + time.Second,
	}).Draw(rt, "advance_dur")
	time.Sleep(d)
	synctest.Wait()
}

func (sm *wf15SM) GuestCall(rt *rapid.T) {
	targetActor := DefaultAtespace + "/" + synctestEnvID
	if !sm.existsInControl && !sm.modelAwake() {
		rt.Skip("no environment and not cached awake")
	}
	op := rapid.SampledFrom(wf15Ops).Draw(rt, "op")
	streamFailOnOpen := rapid.Bool().Draw(rt, "stream_fail_on_open")
	sm.r.mu.Lock()
	sm.r.streamFailOnOpen = streamFailOnOpen
	sm.r.mu.Unlock()

	modelAwakeBefore := sm.modelAwake()
	modelCapBefore := sm.modelHasStartCap()
	if got := sm.srv.IsAwakeCached(targetActor); got != modelAwakeBefore {
		rt.Fatalf("pre-call IsAwakeCached=%t != modelAwake=%t", got, modelAwakeBefore)
	}
	if got := sm.srv.hasGuestCap(targetActor, guestCapStartRequestID); got != modelCapBefore {
		rt.Fatalf("pre-call hasGuestCap=%t != modelHasStartCap=%t", got, modelCapBefore)
	}

	forceWake := op == wf15OpWriteProcessInput || op == wf15OpWriteFile
	effectiveFastPath := modelAwakeBefore && !forceWake
	isIdempotent := op != wf15OpSignalProcess && (op != wf15OpStartProcess || modelCapBefore)

	existsBefore := sm.existsInControl
	stateBefore := sm.state
	reasonBefore := sm.crashReason
	wakeOnProbeBefore := sm.wakeOnProbe
	crashTextBefore := sm.routerCrashText
	dropBefore := sm.transientDrop
	failGetsBefore := sm.failGets

	getsBefore := sm.ctrl.Gets()
	routerBefore, probesBefore, guestBefore := sm.r.snapshotCounters()

	ts := &wf15TransportStream{}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"x-env-id", synctestEnvID,
		"x-env-atespace", DefaultAtespace,
	))
	ctx = grpc.NewContextWithServerTransportStream(ctx, ts)

	start := time.Now()
	var err error
	switch op {
	case wf15OpGetProcess:
		_, err = sm.srv.GetProcess(ctx, &ateenvv1alpha.GetProcessRequest{ProcessId: "p-1"})
	case wf15OpResizeProcess:
		_, err = sm.srv.ResizeProcess(ctx, &ateenvv1alpha.ResizeProcessRequest{ProcessId: "p-1", Rows: 24, Cols: 80})
	case wf15OpStartProcess:
		_, err = sm.srv.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
	case wf15OpSignalProcess:
		_, err = sm.srv.SignalProcess(ctx, &ateenvv1alpha.SignalProcessRequest{ProcessId: "p-1", Signal: ateenvv1alpha.Signal_SIGNAL_TERM})
	case wf15OpStreamProcessOutput:
		err = sm.srv.StreamProcessOutput(&ateenvv1alpha.StreamProcessOutputRequest{ProcessId: "p-1"}, &wf15ServerStream[ateenvv1alpha.ProcessOutput]{ctx: ctx})
	case wf15OpReadFile:
		err = sm.srv.ReadFile(&ateenvv1alpha.ReadFileRequest{Path: "x"}, &wf15ServerStream[ateenvv1alpha.ReadFileResponse]{ctx: ctx})
	case wf15OpWriteProcessInput:
		err = sm.srv.WriteProcessInput(&wf15ClientStreamingServer[ateenvv1alpha.WriteProcessInputRequest, ateenvv1alpha.WriteProcessInputResponse]{
			ctx:   ctx,
			first: &ateenvv1alpha.WriteProcessInputRequest{ProcessId: "p-1", Data: []byte("in")},
		})
	case wf15OpWriteFile:
		err = sm.srv.WriteFile(&wf15ClientStreamingServer[ateenvv1alpha.WriteFileRequest, ateenvv1alpha.WriteFileResponse]{
			ctx:   ctx,
			first: &ateenvv1alpha.WriteFileRequest{Path: "x", Mode: 0644, Chunk: []byte("in")},
		})
	}
	now := time.Now()
	elapsed := now.Sub(start)
	synctest.Wait()

	getsDelta := sm.ctrl.Gets() - getsBefore
	routerAfter, probesAfter, guestAfter := sm.r.snapshotCounters()
	routerDelta := routerAfter - routerBefore
	probesDelta := probesAfter - probesBefore
	guestDelta := guestAfter - guestBefore
	code := status.Code(err)
	trailer := ts.startFailure()

	// Sync modeled state after router updates (wakeOnProbe, transientDrop, failGets).
	sm.r.mu.Lock()
	sm.state = sm.r.state
	sm.transientDrop = sm.r.transientDrop
	sm.r.mu.Unlock()
	sm.failGets = max(0, failGetsBefore-getsDelta)

	remFailGets := max(0, failGetsBefore-1)

	switch {
	// 1. Healthy calls (fast-path or cold/forced-wake).
	case existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_RUNNING && !dropBefore:
		if err != nil {
			rt.Fatalf("%s on healthy env: %v", op, err)
		}
		if getsDelta != 0 || elapsed != 0 {
			rt.Fatalf("%s on healthy env gets=%d elapsed=%s, want 0/0s", op, getsDelta, elapsed)
		}
		if effectiveFastPath {
			if probesDelta != 0 || guestDelta != 1 || routerDelta != 1 {
				rt.Fatalf("%s healthy fast-path probes=%d guest=%d router=%d, want 0/1/1", op, probesDelta, guestDelta, routerDelta)
			}
		} else {
			if probesDelta != 1 || guestDelta != 1 || routerDelta != 2 {
				rt.Fatalf("%s healthy cold/forced probes=%d guest=%d router=%d, want 1/1/2", op, probesDelta, guestDelta, routerDelta)
			}
			sm.markAwakeModel(now)
		}

	// 2. Fast-path Unavailable paths (effectiveFastPath == true).
	case effectiveFastPath && !existsBefore && failGetsBefore == 0:
		// BC1: out-of-band delete returns NotFound at once with zero second router probe.
		if code != codes.NotFound || routerDelta != 1 || probesDelta != 0 || getsDelta != 1 || elapsed != 0 {
			rt.Fatalf("%s fastPath deleted code=%v router=%d probes=%d gets=%d elapsed=%s, want NotFound/1/0/1/0s",
				op, code, routerDelta, probesDelta, getsDelta, elapsed)
		}
		sm.clearCacheModel()

	case effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && failGetsBefore == 0:
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed || elapsed != 0 || routerDelta != 1 || probesDelta != 0 || getsDelta != 1 {
			rt.Fatalf("%s fastPath CRASHED = (%v, %q, %s, router=%d, probes=%d, gets=%d)",
				op, err, trailer, elapsed, routerDelta, probesDelta, getsDelta)
		}
		if reasonBefore != "" && !strings.Contains(err.Error(), reasonBefore) {
			rt.Fatalf("%s fastPath CRASHED err %q missing crash reason %q", op, err, reasonBefore)
		}
		if reasonBefore == "" && !strings.Contains(err.Error(), "unavailable") && !strings.Contains(err.Error(), routerActorCrashedText) {
			rt.Fatalf("%s fastPath CRASHED empty reason err %q missing router fallback", op, err)
		}
		sm.clearCacheModel()

	case effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_DELETING && failGetsBefore == 0:
		if code != codes.NotFound || elapsed != 0 || routerDelta != 1 || probesDelta != 0 || getsDelta != 1 {
			rt.Fatalf("%s fastPath DELETING = (%v, %s, router=%d, probes=%d, gets=%d)",
				op, err, elapsed, routerDelta, probesDelta, getsDelta)
		}
		sm.clearCacheModel()

	case effectiveFastPath && !isIdempotent:
		// Non-idempotent fast-path Unavailable with transient GetActor error, RUNNING+drop, or SUSPENDED returns Unavailable without replaying.
		if code != codes.Unavailable || routerDelta != 1 || probesDelta != 0 || getsDelta != 1 || elapsed != 0 {
			rt.Fatalf("%s fastPath non-idempotent = (%v, router=%d, probes=%d, gets=%d, elapsed=%s), want Unavailable/1/0/1/0s",
				op, err, routerDelta, probesDelta, getsDelta, elapsed)
		}
		sm.clearCacheModel()

	case effectiveFastPath && isIdempotent && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_RUNNING:
		// dropBefore consumed on fast-path RPC; ensureAwake probes once and retries.
		if err != nil || probesDelta != 1 || guestDelta != 2 || routerDelta != 3 || getsDelta != 1 || elapsed != 0 {
			rt.Fatalf("%s fastPath idempotent RUNNING+drop = (%v, probes=%d, guest=%d, router=%d, gets=%d, elapsed=%s)",
				op, err, probesDelta, guestDelta, routerDelta, getsDelta, elapsed)
		}
		sm.markAwakeModel(now)

	case effectiveFastPath && isIdempotent && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_SUSPENDED && wakeOnProbeBefore:
		if err != nil || probesDelta != 2 || guestDelta != 2 || routerDelta != 4 || getsDelta != 2 || elapsed != wakeRetryInitialBackoff {
			rt.Fatalf("%s fastPath idempotent SUSPENDED+wakeOnProbe = (%v, probes=%d, guest=%d, router=%d, gets=%d, elapsed=%s)",
				op, err, probesDelta, guestDelta, routerDelta, getsDelta, elapsed)
		}
		sm.markAwakeModel(now)

	case effectiveFastPath && isIdempotent && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_SUSPENDED && !wakeOnProbeBefore:
		if code != codes.Unavailable || elapsed < sm.srv.WakeBudget || guestDelta != 1 {
			rt.Fatalf("%s fastPath idempotent SUSPENDED !wakeOnProbe = (%v, elapsed=%s, guest=%d)",
				op, err, elapsed, guestDelta)
		}
		sm.clearCacheModel()

	case effectiveFastPath && isIdempotent && (!existsBefore || stateBefore == ateapipb.ActorState_ACTOR_STATE_DELETING):
		// failGetsBefore >= 1: fastPathUnavailableStateErr hit transient error, ensureAwake drains remFailGets then sees NotFound.
		if code != codes.NotFound || probesDelta != remFailGets+1 || getsDelta != failGetsBefore+1 || guestDelta != 1 {
			rt.Fatalf("%s fastPath idempotent missing/DELETING = (%v, probes=%d, gets=%d, guest=%d)",
				op, err, probesDelta, getsDelta, guestDelta)
		}
		sm.clearCacheModel()

	case effectiveFastPath && isIdempotent && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && remFailGets == 0:
		// failGetsBefore == 1 consumed by fastPathUnavailableStateErr; probe 1 sees CRASHED via WF-2.
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed || elapsed != 0 || probesDelta != 1 || guestDelta != 1 || routerDelta != 2 || getsDelta != 2 {
			rt.Fatalf("%s fastPath idempotent CRASHED remFailGets=0 = (%v, %q, %s, probes=%d, guest=%d, router=%d, gets=%d)",
				op, err, trailer, elapsed, probesDelta, guestDelta, routerDelta, getsDelta)
		}
		if reasonBefore != "" && !strings.Contains(err.Error(), reasonBefore) {
			rt.Fatalf("%s fastPath CRASHED err %q missing crash reason %q", op, err, reasonBefore)
		}
		sm.clearCacheModel()

	case effectiveFastPath && isIdempotent && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && remFailGets >= 1 && crashTextBefore:
		// WF-15 + WF-17: fastPath read failed transiently, probe 1 fails fast on router ACTOR_STATE_CRASHED text.
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed || elapsed != 0 || probesDelta != 1 || guestDelta != 1 || routerDelta != 2 || getsDelta != 2 {
			rt.Fatalf("%s fastPath WF-15+WF-17 = (%v, %q, %s, probes=%d, guest=%d, router=%d, gets=%d)",
				op, err, trailer, elapsed, probesDelta, guestDelta, routerDelta, getsDelta)
		}
		if !strings.Contains(err.Error(), routerActorCrashedText) {
			rt.Fatalf("%s WF-15+WF-17 err %q missing %q", op, err, routerActorCrashedText)
		}
		sm.clearCacheModel()

	case effectiveFastPath && isIdempotent && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && remFailGets >= 1 && !crashTextBefore:
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed || elapsed == 0 || probesDelta != remFailGets+1 || guestDelta != 1 || getsDelta != failGetsBefore+1 {
			rt.Fatalf("%s fastPath idempotent CRASHED !crashText = (%v, %q, %s, probes=%d, guest=%d, gets=%d)",
				op, err, trailer, elapsed, probesDelta, guestDelta, getsDelta)
		}
		if reasonBefore != "" && !strings.Contains(err.Error(), reasonBefore) {
			rt.Fatalf("%s CRASHED err %q missing crash reason %q", op, err, reasonBefore)
		}
		sm.clearCacheModel()

	// 3. Cold / forced-wake non-healthy paths (effectiveFastPath == false).
	case !effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_RUNNING && dropBefore:
		if err != nil || probesDelta != 2 || guestDelta != 1 || routerDelta != 3 || getsDelta != 1 || elapsed != wakeRetryInitialBackoff {
			rt.Fatalf("%s cold/forced RUNNING+drop = (%v, probes=%d, guest=%d, router=%d, gets=%d, elapsed=%s)",
				op, err, probesDelta, guestDelta, routerDelta, getsDelta, elapsed)
		}
		sm.markAwakeModel(now)

	case !effectiveFastPath && (!existsBefore || stateBefore == ateapipb.ActorState_ACTOR_STATE_DELETING):
		if code != codes.NotFound || probesDelta != failGetsBefore+1 || guestDelta != 0 || getsDelta != failGetsBefore+1 {
			rt.Fatalf("%s cold/forced missing/DELETING = (%v, probes=%d, guest=%d, gets=%d)",
				op, err, probesDelta, guestDelta, getsDelta)
		}
		if (failGetsBefore == 0) != (elapsed == 0) {
			rt.Fatalf("%s cold/forced missing/DELETING failGets=%d elapsed=%s", op, failGetsBefore, elapsed)
		}
		sm.clearCacheModel()

	case !effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && failGetsBefore == 0:
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed || elapsed != 0 || routerDelta != 1 || probesDelta != 1 || guestDelta != 0 || getsDelta != 1 {
			rt.Fatalf("%s cold/forced CRASHED = (%v, %q, %s, router=%d, probes=%d, guest=%d, gets=%d)",
				op, err, trailer, elapsed, routerDelta, probesDelta, guestDelta, getsDelta)
		}
		if reasonBefore != "" && !strings.Contains(err.Error(), reasonBefore) {
			rt.Fatalf("%s cold/forced CRASHED err %q missing crash reason %q", op, err, reasonBefore)
		}
		if reasonBefore == "" && !strings.Contains(err.Error(), "unavailable") && !strings.Contains(err.Error(), routerActorCrashedText) {
			rt.Fatalf("%s cold/forced CRASHED empty reason err %q missing router fallback", op, err)
		}
		sm.clearCacheModel()

	case !effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && failGetsBefore >= 1 && !dropBefore && crashTextBefore:
		// Cold/forced WF-17: probe 1 carries ACTOR_STATE_CRASHED and state read fails transiently.
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed || elapsed != 0 || routerDelta != 1 || probesDelta != 1 || guestDelta != 0 || getsDelta != 1 {
			rt.Fatalf("%s cold/forced WF-17 = (%v, %q, %s, router=%d, probes=%d, guest=%d, gets=%d)",
				op, err, trailer, elapsed, routerDelta, probesDelta, guestDelta, getsDelta)
		}
		if !strings.Contains(err.Error(), routerActorCrashedText) {
			rt.Fatalf("%s cold/forced WF-17 err %q missing %q", op, err, routerActorCrashedText)
		}
		sm.clearCacheModel()

	case !effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && failGetsBefore >= 1 && dropBefore && crashTextBefore:
		// Probe 1 consumes transient drop (no crash text), probe 2 hits CRASHED or WF-17.
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed || elapsed != wakeRetryInitialBackoff || probesDelta != 2 || guestDelta != 0 || getsDelta != 2 {
			rt.Fatalf("%s cold/forced CRASHED+drop+crashText = (%v, %q, %s, probes=%d, guest=%d, gets=%d)",
				op, err, trailer, elapsed, probesDelta, guestDelta, getsDelta)
		}
		if failGetsBefore >= 2 && !strings.Contains(err.Error(), routerActorCrashedText) {
			rt.Fatalf("%s cold/forced CRASHED+drop+WF-17 err %q missing %q", op, err, routerActorCrashedText)
		}
		sm.clearCacheModel()

	case !effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_CRASHED && failGetsBefore >= 1 && !crashTextBefore:
		if code != codes.FailedPrecondition || trailer != StartFailureCrashed || elapsed == 0 || probesDelta != failGetsBefore+1 || guestDelta != 0 || getsDelta != failGetsBefore+1 {
			rt.Fatalf("%s cold/forced CRASHED !crashText = (%v, %q, %s, probes=%d, guest=%d, gets=%d)",
				op, err, trailer, elapsed, probesDelta, guestDelta, getsDelta)
		}
		if reasonBefore != "" && !strings.Contains(err.Error(), reasonBefore) {
			rt.Fatalf("%s cold/forced CRASHED err %q missing crash reason %q", op, err, reasonBefore)
		}
		sm.clearCacheModel()

	case !effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_SUSPENDED && wakeOnProbeBefore:
		wantProbes, wantGets, wantRouter, wantElapsed := 2, 1, 3, wakeRetryInitialBackoff
		if dropBefore {
			wantProbes, wantGets, wantRouter, wantElapsed = 3, 2, 4, 3*wakeRetryInitialBackoff
		}
		if err != nil || probesDelta != wantProbes || getsDelta != wantGets || guestDelta != 1 || routerDelta != wantRouter || elapsed != wantElapsed {
			rt.Fatalf("%s cold/forced SUSPENDED+wakeOnProbe(drop=%t) = (%v, probes=%d/%d, gets=%d/%d, guest=%d, router=%d/%d, elapsed=%s/%s)",
				op, dropBefore, err, probesDelta, wantProbes, getsDelta, wantGets, guestDelta, routerDelta, wantRouter, elapsed, wantElapsed)
		}
		sm.markAwakeModel(now)

	case !effectiveFastPath && existsBefore && stateBefore == ateapipb.ActorState_ACTOR_STATE_SUSPENDED && !wakeOnProbeBefore:
		if code != codes.Unavailable || elapsed < sm.srv.WakeBudget || guestDelta != 0 {
			rt.Fatalf("%s cold/forced SUSPENDED !wakeOnProbe = (%v, elapsed=%s, guest=%d)",
				op, err, elapsed, guestDelta)
		}
		sm.clearCacheModel()

	default:
		rt.Fatalf("unhandled GuestCall combination: op=%s effectiveFastPath=%t isIdempotent=%t exists=%t state=%s drop=%t failGets=%d wakeOnProbe=%t crashText=%t err=%v",
			op, effectiveFastPath, isIdempotent, existsBefore, stateBefore, dropBefore, failGetsBefore, wakeOnProbeBefore, crashTextBefore, err)
	}

	// Universal post-call invariants.
	if err == nil && trailer != "" {
		rt.Fatalf("%s succeeded with non-empty trailer %q", op, trailer)
	}
	if code == codes.FailedPrecondition && trailer != StartFailureCrashed {
		rt.Fatalf("%s returned FailedPrecondition with trailer %q, want %q", op, trailer, StartFailureCrashed)
	}
	if code != codes.FailedPrecondition && trailer != "" {
		rt.Fatalf("%s returned %v with unexpected trailer %q", op, code, trailer)
	}
	if err != nil && sm.srv.IsAwakeCached(targetActor) {
		rt.Fatalf("%s failed (%v) but left environment cached awake", op, err)
	}
	if got := sm.srv.IsAwakeCached(targetActor); got != sm.modelAwake() {
		rt.Fatalf("%s post-call IsAwakeCached=%t != modelAwake=%t", op, got, sm.modelAwake())
	}
	if got := sm.srv.hasGuestCap(targetActor, guestCapStartRequestID); got != sm.modelHasStartCap() {
		rt.Fatalf("%s post-call hasGuestCap=%t != modelHasStartCap=%t", op, got, sm.modelHasStartCap())
	}
}

func (sm *wf15SM) Check(rt *rapid.T) {
	targetActor := DefaultAtespace + "/" + synctestEnvID
	if got := sm.srv.IsAwakeCached(targetActor); got != sm.modelAwake() {
		rt.Fatalf("Check IsAwakeCached=%t != modelAwake=%t", got, sm.modelAwake())
	}
	if got := sm.srv.hasGuestCap(targetActor, guestCapStartRequestID); got != sm.modelHasStartCap() {
		rt.Fatalf("Check hasGuestCap=%t != modelHasStartCap=%t", got, sm.modelHasStartCap())
	}
}

// TestPropWF15ReactiveWakeCrashedStateMachine runs a rapid state machine inside
// synctestrapid.Check covering WF-15 (with WF-10, WF-11, WF-12, WF-13, WF-17)
// across unary, server-streaming, and client-streaming guest calls, reactive
// wake on/off, empty (nil and non-nil) and non-empty crash reasons, deleting,
// out-of-band delete/suspend, delete/recreate under the same ID, and transient
// router/control-plane faults.
func TestPropWF15ReactiveWakeCrashedStateMachine(t *testing.T) {
	prevOut := log.Writer()
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(prevOut) })

	synctestrapid.Check(t, func(bt *testing.T, rt *rapid.T) {
		sm := newWF15SM(bt, rt)
		rt.Repeat(rapid.StateMachineActions(sm))
	})
}
