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
	"io"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/guest"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/fakerouter"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type interceptGetActorClient struct {
	ateapipb.ControlClient
	onGetActor func(context.Context, *ateapipb.GetActorRequest, ...grpc.CallOption) (*ateapipb.Actor, error)
}

func (c *interceptGetActorClient) GetActor(ctx context.Context, req *ateapipb.GetActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	if c.onGetActor != nil {
		return c.onGetActor(ctx, req, opts...)
	}
	return c.ControlClient.GetActor(ctx, req, opts...)
}

// TestWF15ReactiveWakeCrashedNonIdempotentReturnsFailedPrecondition checks
// WF-15 for SignalProcess and StartProcess to an older guest without
// start-request-id: healthy fast-path calls issue zero GetActor reads, while a
// fast-path Unavailable runs a bounded actor-state check that fails at once on
// CRASHED (with StartFailureCrashed and crash reason or router fallback),
// DELETING, or deleted (NotFound), and returns the original Unavailable without
// replaying on other states or transient actor-read failures.
func TestWF15ReactiveWakeCrashedNonIdempotentReturnsFailedPrecondition(t *testing.T) {
	const routerBody = "actor ate-env/%s unavailable: AssignWorker prerequisite not met for Actor: ate-env/%s (got: ACTOR_STATE_CRASHED, want ACTOR_STATE_SUSPENDED)"

	setupEnv := func(t *testing.T, id string, modern bool) (*testEnv, context.Context, *atomic.Int32) {
		t.Helper()
		te := newFullTestEnv(t)
		te.srv.ReactiveWake = true
		te.srv.RouterPoolSize = 2
		te.srv.WakeBudget = 5 * time.Second
		t.Cleanup(te.srv.Close)

		var routerHits atomic.Int32
		te.router.Running = func(actorID string) bool {
			routerHits.Add(1)
			return te.control.Status(actorID) == ateapipb.ActorState_ACTOR_STATE_RUNNING
		}
		te.router.NotRunningBody = func(actorID string) string {
			return strings.ReplaceAll(routerBody, "%s", actorID)
		}

		if _, err := te.envClient.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
			t.Fatalf("CreateEnvironment(%s): %v", id, err)
		}
		if modern {
			guestSvc, cleanup, err := guest.NewServer(guest.Config{
				Workspace:     t.TempDir(),
				EnableProcess: true,
			})
			if err != nil {
				t.Fatalf("guest.NewServer: %v", err)
			}
			t.Cleanup(cleanup)
			te.router.Register(id, guestSvc)
		} else {
			oldGuest := &inspectingGuestServer{
				onStart: func(context.Context, *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
					return &ateenvv1alpha.Process{ProcessId: "old-p"}, nil
				},
			}
			grpcSrv := grpc.NewServer()
			ateenvv1alpha.RegisterProcessServiceServer(grpcSrv, oldGuest)
			t.Cleanup(grpcSrv.Stop)
			te.router.Register(id, grpcSrv)
		}

		envCtx := metadata.AppendToOutgoingContext(context.Background(),
			"x-env-id", id,
			"x-env-atespace", apiservice.DefaultAtespace,
		)
		// Warm the awake cache.
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "ate-env-wake-probe"})
		if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
			t.Fatalf("expected %s to be cached awake", id)
		}
		return te, envCtx, &routerHits
	}

	type callSpec struct {
		name   string
		modern bool
		invoke func(*testEnv, context.Context, *metadata.MD) error
	}
	calls := []callSpec{
		{
			name:   "SignalProcess",
			modern: true,
			invoke: func(te *testEnv, envCtx context.Context, trailer *metadata.MD) error {
				_, err := te.procClient.SignalProcess(envCtx, &ateenvv1alpha.SignalProcessRequest{
					ProcessId: "p-missing",
					Signal:    ateenvv1alpha.Signal_SIGNAL_TERM,
				}, grpc.Trailer(trailer))
				return err
			},
		},
		{
			name:   "StartProcess_OldGuest",
			modern: false,
			invoke: func(te *testEnv, envCtx context.Context, trailer *metadata.MD) error {
				_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{
					Command: []string{"true"},
				}, grpc.Trailer(trailer))
				return err
			},
		},
	}

	for _, cs := range calls {
		t.Run(cs.name+"/healthy_zero_get_actor", func(t *testing.T) {
			id := "wf15-ni-healthy-" + strings.ToLower(cs.name)
			te, envCtx, routerHits := setupEnv(t, id, cs.modern)

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			var trailer metadata.MD
			err := cs.invoke(te, envCtx, &trailer)
			if cs.modern {
				if status.Code(err) != codes.NotFound {
					t.Fatalf("healthy SignalProcess code = %v (%v), want guest NotFound", status.Code(err), err)
				}
			} else if err != nil {
				t.Fatalf("healthy StartProcess_OldGuest = %v", err)
			}
			if got := startFailure(trailer); got != "" {
				t.Errorf("trailer = %q, want empty", got)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 0 {
				t.Errorf("GetActor calls = %d, want 0", got)
			}
			if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache entry to remain cached")
			}
		})

		t.Run(cs.name+"/crashed_with_reason", func(t *testing.T) {
			id := "wf15-ni-reason-" + strings.ToLower(cs.name)
			te, envCtx, routerHits := setupEnv(t, id, cs.modern)
			te.control.Crash(id, "worker OOM")

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			var trailer metadata.MD
			start := time.Now()
			err := cs.invoke(te, envCtx, &trailer)
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("code = %v (%v), want FailedPrecondition", status.Code(err), err)
			}
			if !strings.Contains(status.Convert(err).Message(), "worker OOM") {
				t.Errorf("message %q does not carry crash reason", err)
			}
			if got := startFailure(trailer); got != apiservice.StartFailureCrashed {
				t.Errorf("trailer = %q, want %q", got, apiservice.StartFailureCrashed)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Errorf("took %s, want fast fail without backoff", elapsed)
			}
		})

		t.Run(cs.name+"/crashed_empty_reason_router_fallback", func(t *testing.T) {
			id := "wf15-ni-empty-" + strings.ToLower(cs.name)
			te, envCtx, routerHits := setupEnv(t, id, cs.modern)
			te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_CRASHED)

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			var trailer metadata.MD
			err := cs.invoke(te, envCtx, &trailer)
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("code = %v (%v), want FailedPrecondition", status.Code(err), err)
			}
			if !strings.Contains(status.Convert(err).Message(), "ACTOR_STATE_CRASHED") {
				t.Errorf("message %q should fall back to router error", err)
			}
			if got := startFailure(trailer); got != apiservice.StartFailureCrashed {
				t.Errorf("trailer = %q, want %q", got, apiservice.StartFailureCrashed)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})

		t.Run(cs.name+"/deleting_returns_not_found", func(t *testing.T) {
			id := "wf15-ni-del-" + strings.ToLower(cs.name)
			te, envCtx, routerHits := setupEnv(t, id, cs.modern)
			te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_DELETING)

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			var trailer metadata.MD
			err := cs.invoke(te, envCtx, &trailer)
			if status.Code(err) != codes.NotFound {
				t.Fatalf("code = %v (%v), want NotFound", status.Code(err), err)
			}
			if got := startFailure(trailer); got != "" {
				t.Errorf("trailer = %q, want empty", got)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})

		t.Run(cs.name+"/deleted_returns_not_found", func(t *testing.T) {
			id := "wf15-ni-gone-" + strings.ToLower(cs.name)
			te, envCtx, routerHits := setupEnv(t, id, cs.modern)
			if _, err := te.control.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{
				Actor: &ateapipb.ObjectRef{Atespace: apiservice.DefaultAtespace, Name: id},
			}); err != nil {
				t.Fatalf("DeleteActor: %v", err)
			}

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			var trailer metadata.MD
			err := cs.invoke(te, envCtx, &trailer)
			if status.Code(err) != codes.NotFound {
				t.Fatalf("code = %v (%v), want NotFound", status.Code(err), err)
			}
			if got := startFailure(trailer); got != "" {
				t.Errorf("trailer = %q, want empty", got)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})

		t.Run(cs.name+"/suspended_returns_original_unavailable", func(t *testing.T) {
			id := "wf15-ni-susp-" + strings.ToLower(cs.name)
			te, envCtx, routerHits := setupEnv(t, id, cs.modern)
			te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			var trailer metadata.MD
			err := cs.invoke(te, envCtx, &trailer)
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("code = %v (%v), want Unavailable without replaying", status.Code(err), err)
			}
			if got := startFailure(trailer); got != "" {
				t.Errorf("trailer = %q, want empty", got)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1 (no replay)", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})

		t.Run(cs.name+"/transient_get_actor_error_returns_original_unavailable", func(t *testing.T) {
			id := "wf15-ni-err-" + strings.ToLower(cs.name)
			te, envCtx, routerHits := setupEnv(t, id, cs.modern)
			te.control.Crash(id, "worker OOM")
			te.control.FailGets(1, codes.Unavailable)

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			var trailer metadata.MD
			err := cs.invoke(te, envCtx, &trailer)
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("code = %v (%v), want Unavailable without replaying", status.Code(err), err)
			}
			if got := startFailure(trailer); got != "" {
				t.Errorf("trailer = %q, want empty", got)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1 (no replay)", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})
	}

	t.Run("SignalProcess/canceled_context_skips_state_check", func(t *testing.T) {
		const id = "wf15-ni-canceled-signal"
		te, _, routerHits := setupEnv(t, id, true)
		te.control.Crash(id, "worker OOM")

		callCtx := &cancelOnFlagContext{
			Context: metadata.NewIncomingContext(context.Background(), metadata.Pairs(
				"x-env-id", id,
				"x-env-atespace", apiservice.DefaultAtespace,
			)),
		}
		origRunning := te.router.Running
		te.router.Running = func(actorID string) bool {
			callCtx.canceled.Store(true)
			return origRunning(actorID)
		}

		hitsBefore := routerHits.Load()
		getsBefore := te.control.Gets()
		_, err := te.srv.SignalProcess(callCtx, &ateenvv1alpha.SignalProcessRequest{
			ProcessId: "p-missing",
			Signal:    ateenvv1alpha.Signal_SIGNAL_TERM,
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("SignalProcess with canceled caller ctx = %v, want Unavailable", err)
		}
		if got := routerHits.Load() - hitsBefore; got != 1 {
			t.Errorf("router hits = %d, want 1", got)
		}
		if got := te.control.Gets() - getsBefore; got != 0 {
			t.Errorf("GetActor calls = %d, want 0 when caller ctx ended", got)
		}
		if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
			t.Error("expected canceled caller context to keep awake cache entry")
		}
	})

	t.Run("SignalProcess/canceled_during_state_read_returns_canceled", func(t *testing.T) {
		const id = "wf15-ni-cancel-during-read"
		ctrl := fakecontrol.New()
		router := fakerouter.New()
		var routerHits atomic.Int32
		router.Running = func(actorID string) bool {
			routerHits.Add(1)
			return ctrl.Status(actorID) == ateapipb.ActorState_ACTOR_STATE_RUNNING
		}
		router.NotRunningBody = func(actorID string) string {
			return strings.ReplaceAll(routerBody, "%s", actorID)
		}
		routerAddr, stopRouter := router.Serve()
		t.Cleanup(stopRouter)

		guestSvc, cleanup, err := guest.NewServer(guest.Config{
			Workspace:     t.TempDir(),
			EnableProcess: true,
		})
		if err != nil {
			t.Fatalf("guest.NewServer: %v", err)
		}
		t.Cleanup(cleanup)
		router.Register(id, guestSvc)

		callCtx, cancel := context.WithCancel(metadata.NewIncomingContext(context.Background(), metadata.Pairs(
			"x-env-id", id,
			"x-env-atespace", apiservice.DefaultAtespace,
		)))
		defer cancel()

		var cancelOnGet atomic.Bool
		wrappedCtrl := &interceptGetActorClient{
			ControlClient: ctrl.Client(),
			onGetActor: func(gctx context.Context, req *ateapipb.GetActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
				if cancelOnGet.Load() {
					_, _ = ctrl.Client().GetActor(gctx, req, opts...)
					cancel()
					<-gctx.Done()
					return nil, status.FromContextError(gctx.Err()).Err()
				}
				return ctrl.Client().GetActor(gctx, req, opts...)
			},
		}
		srv := apiservice.New(ate.NewControlClient(wrappedCtrl), routerAddr, "")
		srv.ReactiveWake = true
		srv.RouterPoolSize = 2
		srv.WakeBudget = 5 * time.Second
		t.Cleanup(srv.Close)

		if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
			t.Fatalf("CreateEnvironment: %v", err)
		}
		if err := srv.Wake(context.Background(), apiservice.DefaultAtespace, id); err != nil {
			t.Fatalf("Wake: %v", err)
		}
		if !srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
			t.Fatal("expected environment to be cached awake")
		}

		ctrl.Crash(id, "worker OOM")
		cancelOnGet.Store(true)
		hitsBefore := routerHits.Load()
		getsBefore := ctrl.Gets()

		_, err = srv.SignalProcess(callCtx, &ateenvv1alpha.SignalProcessRequest{
			ProcessId: "p-missing",
			Signal:    ateenvv1alpha.Signal_SIGNAL_TERM,
		})
		if status.Code(err) != codes.Canceled {
			t.Fatalf("SignalProcess code = %v (%v), want Canceled", status.Code(err), err)
		}
		if got := routerHits.Load() - hitsBefore; got != 1 {
			t.Errorf("router hits = %d, want 1", got)
		}
		if got := ctrl.Gets() - getsBefore; got != 1 {
			t.Errorf("GetActor calls = %d, want 1", got)
		}
		if srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
			t.Error("expected awake cache to be evicted on fast-path Unavailable")
		}
	})
}

// TestWF15ReactiveWakeCrashedIdempotentSkipsSecondProbe checks WF-15 across
// all five idempotent fast-path calls (GetProcess, ResizeProcess, ReadFile,
// StreamProcessOutput, and StartProcess with start-request-id): healthy calls
// add zero GetActor reads, CRASHED fails at once with zero second router
// probe, DELETING or deleted returns NotFound, and a suspended actor (or a
// transient GetActor failure) falls through to wake and retry per WF-11.
func TestWF15ReactiveWakeCrashedIdempotentSkipsSecondProbe(t *testing.T) {
	const routerBody = "actor ate-env/%s unavailable: not running"

	setupGuest := func(t *testing.T, id string) (*testEnv, context.Context, string, *atomic.Int32) {
		t.Helper()
		te := newFullTestEnv(t)
		te.srv.ReactiveWake = true
		te.srv.RouterPoolSize = 2
		te.srv.WakeBudget = 5 * time.Second
		t.Cleanup(te.srv.Close)

		var routerHits atomic.Int32
		te.router.Running = func(actorID string) bool {
			routerHits.Add(1)
			return te.control.Status(actorID) == ateapipb.ActorState_ACTOR_STATE_RUNNING
		}
		te.router.NotRunningBody = func(actorID string) string {
			return strings.ReplaceAll(routerBody, "%s", actorID)
		}

		if _, err := te.envClient.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
			t.Fatalf("CreateEnvironment(%s): %v", id, err)
		}
		guestSvc, cleanup, err := guest.NewServer(guest.Config{
			Workspace:        t.TempDir(),
			EnableProcess:    true,
			EnableFileSystem: true,
		})
		if err != nil {
			t.Fatalf("guest.NewServer: %v", err)
		}
		t.Cleanup(cleanup)
		te.router.Register(id, guestSvc)

		envCtx := metadata.AppendToOutgoingContext(context.Background(),
			"x-env-id", id,
			"x-env-atespace", apiservice.DefaultAtespace,
		)
		ws, err := te.fsClient.WriteFile(envCtx)
		if err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if err := ws.Send(&ateenvv1alpha.WriteFileRequest{Path: "file.txt", Mode: 0644, Chunk: []byte("hello")}); err != nil {
			t.Fatalf("WriteFile send: %v", err)
		}
		if _, err := ws.CloseAndRecv(); err != nil {
			t.Fatalf("WriteFile close: %v", err)
		}
		// Keep a live process (with a PTY on Linux) for ResizeProcess and StreamProcessOutput.
		startReq := &ateenvv1alpha.StartProcessRequest{
			Command: []string{"sleep", "60"},
		}
		if runtime.GOOS == "linux" {
			startReq.Tty = &ateenvv1alpha.TTY{Rows: 24, Cols: 80}
		}
		liveProc, err := te.procClient.StartProcess(envCtx, startReq)
		if err != nil {
			t.Fatalf("StartProcess live: %v", err)
		}
		t.Cleanup(func() {
			if te.control.Status(id) == ateapipb.ActorState_ACTOR_STATE_RUNNING {
				_, _ = te.procClient.SignalProcess(envCtx, &ateenvv1alpha.SignalProcessRequest{
					ProcessId: liveProc.GetProcessId(),
					Signal:    ateenvv1alpha.Signal_SIGNAL_KILL,
				})
			}
		})

		if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
			t.Fatalf("expected %s to be cached awake", id)
		}
		return te, envCtx, liveProc.GetProcessId(), &routerHits
	}

	type opCase struct {
		name   string
		invoke func(*testEnv, context.Context, string) (string, error)
	}
	ops := []opCase{
		{
			name: "GetProcess",
			invoke: func(te *testEnv, envCtx context.Context, procID string) (string, error) {
				var tr metadata.MD
				_, err := te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: procID}, grpc.Trailer(&tr))
				return startFailure(tr), err
			},
		},
		{
			name: "ResizeProcess",
			invoke: func(te *testEnv, envCtx context.Context, procID string) (string, error) {
				var tr metadata.MD
				_, err := te.procClient.ResizeProcess(envCtx, &ateenvv1alpha.ResizeProcessRequest{ProcessId: procID, Rows: 24, Cols: 80}, grpc.Trailer(&tr))
				return startFailure(tr), err
			},
		},
		{
			name: "StartProcess",
			invoke: func(te *testEnv, envCtx context.Context, _ string) (string, error) {
				var tr metadata.MD
				_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&tr))
				return startFailure(tr), err
			},
		},
		{
			name: "StreamProcessOutput",
			invoke: func(te *testEnv, envCtx context.Context, procID string) (string, error) {
				st, err := te.procClient.StreamProcessOutput(envCtx, &ateenvv1alpha.StreamProcessOutputRequest{ProcessId: procID, Follow: false})
				if err != nil {
					return "", err
				}
				for {
					_, rerr := st.Recv()
					if rerr == io.EOF {
						return startFailure(st.Trailer()), nil
					}
					if rerr != nil {
						return startFailure(st.Trailer()), rerr
					}
				}
			},
		},
		{
			name: "ReadFile",
			invoke: func(te *testEnv, envCtx context.Context, _ string) (string, error) {
				st, err := te.fsClient.ReadFile(envCtx, &ateenvv1alpha.ReadFileRequest{Path: "file.txt"})
				if err != nil {
					return "", err
				}
				for {
					_, rerr := st.Recv()
					if rerr == io.EOF {
						return startFailure(st.Trailer()), nil
					}
					if rerr != nil {
						return startFailure(st.Trailer()), rerr
					}
				}
			},
		},
	}

	for _, op := range ops {
		t.Run(op.name+"/healthy_zero_get_actor", func(t *testing.T) {
			id := "wf15-healthy-" + strings.ToLower(op.name)
			te, envCtx, procID, routerHits := setupGuest(t, id)
			getsBefore := te.control.Gets()
			hitsBefore := routerHits.Load()
			tr, err := op.invoke(te, envCtx, procID)
			if op.name == "ResizeProcess" && runtime.GOOS != "linux" {
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("healthy non-linux %s = %v, want FailedPrecondition (non-PTY)", op.name, err)
				}
			} else if err != nil {
				t.Fatalf("healthy %s: %v", op.name, err)
			}
			if tr != "" {
				t.Errorf("healthy %s trailer = %q, want empty", op.name, tr)
			}
			if got := te.control.Gets() - getsBefore; got != 0 {
				t.Errorf("healthy %s GetActor calls = %d, want 0", op.name, got)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("healthy %s router hits = %d, want 1", op.name, got)
			}
		})

		t.Run(op.name+"/crashed_with_reason", func(t *testing.T) {
			id := "wf15-reason-" + strings.ToLower(op.name)
			te, envCtx, procID, routerHits := setupGuest(t, id)
			te.control.Crash(id, "node lost")

			getsBefore := te.control.Gets()
			hitsBefore := routerHits.Load()
			start := time.Now()
			tr, err := op.invoke(te, envCtx, procID)
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("code = %v (%v), want FailedPrecondition", status.Code(err), err)
			}
			if tr != apiservice.StartFailureCrashed {
				t.Errorf("trailer = %q, want %q", tr, apiservice.StartFailureCrashed)
			}
			if !strings.Contains(status.Convert(err).Message(), "node lost") {
				t.Errorf("message %q does not carry crash reason", err)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1 (zero second probe)", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Errorf("took %s, want fast fail without backoff", elapsed)
			}
		})

		t.Run(op.name+"/crashed_empty_reason", func(t *testing.T) {
			id := "wf15-empty-" + strings.ToLower(op.name)
			te, envCtx, procID, routerHits := setupGuest(t, id)
			te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_CRASHED)

			getsBefore := te.control.Gets()
			hitsBefore := routerHits.Load()
			tr, err := op.invoke(te, envCtx, procID)
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("code = %v (%v), want FailedPrecondition", status.Code(err), err)
			}
			if tr != apiservice.StartFailureCrashed {
				t.Errorf("trailer = %q, want %q", tr, apiservice.StartFailureCrashed)
			}
			if !strings.Contains(status.Convert(err).Message(), "unavailable: not running") {
				t.Errorf("message %q should fall back to router error", err)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})

		t.Run(op.name+"/deleting", func(t *testing.T) {
			id := "wf15-del-" + strings.ToLower(op.name)
			te, envCtx, procID, routerHits := setupGuest(t, id)
			te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_DELETING)

			getsBefore := te.control.Gets()
			hitsBefore := routerHits.Load()
			tr, err := op.invoke(te, envCtx, procID)
			if status.Code(err) != codes.NotFound {
				t.Fatalf("code = %v (%v), want NotFound", status.Code(err), err)
			}
			if tr != "" {
				t.Errorf("trailer = %q, want empty", tr)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})

		t.Run(op.name+"/deleted_returns_not_found", func(t *testing.T) {
			id := "wf15-gone-" + strings.ToLower(op.name)
			te, envCtx, procID, routerHits := setupGuest(t, id)
			if _, err := te.control.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{
				Actor: &ateapipb.ObjectRef{Atespace: apiservice.DefaultAtespace, Name: id},
			}); err != nil {
				t.Fatalf("DeleteActor: %v", err)
			}

			getsBefore := te.control.Gets()
			hitsBefore := routerHits.Load()
			tr, err := op.invoke(te, envCtx, procID)
			if status.Code(err) != codes.NotFound {
				t.Fatalf("code = %v (%v), want NotFound", status.Code(err), err)
			}
			if tr != "" {
				t.Errorf("trailer = %q, want empty", tr)
			}
			if got := routerHits.Load() - hitsBefore; got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})

		t.Run(op.name+"/suspended_wakes_and_retries_per_wf11", func(t *testing.T) {
			id := "wf15-susp-" + strings.ToLower(op.name)
			te, envCtx, procID, routerHits := setupGuest(t, id)
			te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

			// First router hit is the fast-path call (SUSPENDED -> 503); second hit
			// is ensureAwake's probe, which wakes the actor for the retry.
			origRunning := te.router.Running
			var probeCount atomic.Int32
			te.router.Running = func(actorID string) bool {
				if probeCount.Add(1) >= 2 {
					te.control.SetState(actorID, ateapipb.ActorState_ACTOR_STATE_RUNNING)
				}
				return origRunning(actorID)
			}

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			tr, err := op.invoke(te, envCtx, procID)
			if op.name == "ResizeProcess" && runtime.GOOS != "linux" {
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("wake-and-retry non-linux %s = %v, want FailedPrecondition (non-PTY)", op.name, err)
				}
			} else if err != nil {
				t.Fatalf("wake-and-retry %s: %v", op.name, err)
			}
			if tr != "" {
				t.Errorf("trailer = %q, want empty", tr)
			}
			if got := routerHits.Load() - hitsBefore; got != 3 {
				t.Errorf("router hits = %d, want 3 (fast-path, wake probe, retry)", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1 (fast-path state check)", got)
			}
			if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be repopulated after wake")
			}
		})

		t.Run(op.name+"/transient_read_error_wakes_and_retries_per_wf11", func(t *testing.T) {
			id := "wf15-retry-" + strings.ToLower(op.name)
			te, envCtx, procID, routerHits := setupGuest(t, id)
			te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
			te.control.FailGets(1, codes.Unavailable)

			// First router hit is the fast-path call (SUSPENDED -> 503); second hit
			// is ensureAwake's probe, which wakes the actor for the retry.
			origRunning := te.router.Running
			var probeCount atomic.Int32
			te.router.Running = func(actorID string) bool {
				if probeCount.Add(1) >= 2 {
					te.control.SetState(actorID, ateapipb.ActorState_ACTOR_STATE_RUNNING)
				}
				return origRunning(actorID)
			}

			hitsBefore := routerHits.Load()
			getsBefore := te.control.Gets()
			tr, err := op.invoke(te, envCtx, procID)
			if op.name == "ResizeProcess" && runtime.GOOS != "linux" {
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("wake-and-retry non-linux %s = %v, want FailedPrecondition (non-PTY)", op.name, err)
				}
			} else if err != nil {
				t.Fatalf("wake-and-retry %s: %v", op.name, err)
			}
			if tr != "" {
				t.Errorf("trailer = %q, want empty", tr)
			}
			if got := routerHits.Load() - hitsBefore; got != 3 {
				t.Errorf("router hits = %d, want 3 (fast-path, wake probe, retry)", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1 (fast-path state check)", got)
			}
			if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be repopulated after wake")
			}
		})
	}
}
