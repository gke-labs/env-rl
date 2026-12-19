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
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type probeControlWrapper struct {
	ateapipb.ControlClient
	mu        sync.Mutex
	onGet     func(ctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool)
	getCalls  int
	deadlines []time.Time
}

func (w *probeControlWrapper) GetActor(ctx context.Context, req *ateapipb.GetActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	w.mu.Lock()
	w.getCalls++
	call := w.getCalls
	if dl, ok := ctx.Deadline(); ok {
		w.deadlines = append(w.deadlines, dl)
	} else {
		w.deadlines = append(w.deadlines, time.Time{})
	}
	fn := w.onGet
	w.mu.Unlock()
	if fn != nil {
		if actor, err, handled := fn(ctx, call, req); handled {
			return actor, err
		}
	}
	return w.ControlClient.GetActor(ctx, req, opts...)
}

type probeGuestInterceptor struct {
	mu        sync.Mutex
	calls     int
	at        []time.Time
	deadlines []time.Time
	fn        func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error)
}

func (g *probeGuestInterceptor) intercept(ctx context.Context, method string, req, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	g.mu.Lock()
	g.calls++
	call := g.calls
	g.at = append(g.at, time.Now())
	if dl, ok := ctx.Deadline(); ok {
		g.deadlines = append(g.deadlines, dl)
	} else {
		g.deadlines = append(g.deadlines, time.Time{})
	}
	fn := g.fn
	g.mu.Unlock()
	if method != ateenvv1alpha.ProcessService_GetProcess_FullMethodName {
		return status.Errorf(codes.Unimplemented, "unexpected method %s", method)
	}
	var md metadata.MD
	var err error
	if fn != nil {
		md, err = fn(ctx, call, req.(*ateenvv1alpha.GetProcessRequest))
	}
	if md != nil {
		for _, opt := range opts {
			if to, ok := opt.(grpc.TrailerCallOption); ok && to.TrailerAddr != nil {
				*to.TrailerAddr = md
			}
		}
	}
	return err
}

func newProbeTestServer(guest *probeGuestInterceptor, ctrlWrap *probeControlWrapper) (*Server, *fakecontrol.Server, error) {
	ctrl := fakecontrol.New()
	var cc ateapipb.ControlClient = ctrl.Client()
	if ctrlWrap != nil {
		ctrlWrap.ControlClient = cc
		cc = ctrlWrap
	}
	srv := New(ate.NewControlClient(cc), "127.0.0.1:1", "")
	conn, err := grpc.NewClient("passthrough:///probe-guest",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(guest.intercept))
	if err != nil {
		return nil, nil, err
	}
	srv.RouterPoolSize = 1
	srv.routerConns = []*grpc.ClientConn{conn}
	return srv, ctrl, nil
}

func newSynctestProbeServer(t *testing.T, guest *probeGuestInterceptor, ctrlWrap *probeControlWrapper) (*Server, *fakecontrol.Server) {
	t.Helper()
	srv, ctrl, err := newProbeTestServer(guest, ctrlWrap)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(srv.Close)
	return srv, ctrl
}

func seedRunningActor(t *testing.T, ctrl *fakecontrol.Server, id string) string {
	t.Helper()
	a, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
		Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: DefaultAtespace, Name: id}},
	})
	if err != nil {
		t.Fatalf("CreateActor(%s): %v", id, err)
	}
	ctrl.SetState(id, ateapipb.ActorState_ACTOR_STATE_RUNNING)
	return a.GetMetadata().GetUid()
}

// TestAE26ProbeUnreachableAfterBudget checks AE-26: when the actor stays
// RUNNING and every try returns Unavailable, ProbeEnvironment backs off and
// retries until Server.ProbeRunningBudget (DefaultProbeRunningBudget, 3 s)
// passes, then succeeds with RUNNING and GUEST_PROBE_UNREACHABLE.
func TestAE26ProbeUnreachableAfterBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guest := &probeGuestInterceptor{
			fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
				return nil, status.Error(codes.Unavailable, "guest not listening")
			},
		}
		srv, ctrl := newSynctestProbeServer(t, guest, nil)
		uid := seedRunningActor(t, ctrl, "dead-guest")

		if srv.ProbeRunningBudget != DefaultProbeRunningBudget || DefaultProbeRunningBudget != 3*time.Second {
			t.Fatalf("DefaultProbeRunningBudget = %s, srv.ProbeRunningBudget = %s; want 3s", DefaultProbeRunningBudget, srv.ProbeRunningBudget)
		}

		start := time.Now()
		resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "dead-guest"})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("ProbeEnvironment: %v", err)
		}
		if elapsed != DefaultProbeRunningBudget {
			t.Errorf("elapsed = %s, want %s", elapsed, DefaultProbeRunningBudget)
		}
		if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
			t.Errorf("status = %v, want RUNNING", resp.GetStatus())
		}
		if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE {
			t.Errorf("guest = %v, want GUEST_PROBE_UNREACHABLE", resp.GetGuest())
		}
		if resp.GetUid() != uid {
			t.Errorf("uid = %q, want %q", resp.GetUid(), uid)
		}
		if resp.GetGuestBootId() != "" {
			t.Errorf("guest_boot_id = %q, want empty", resp.GetGuestBootId())
		}
		if guest.calls < 2 {
			t.Errorf("guest.calls = %d, want >= 2 backed-off retries", guest.calls)
		}
		// Verify backoff increased between tries and every try carried the budget deadline.
		if len(guest.at) >= 3 && guest.at[2].Sub(guest.at[1]) <= guest.at[1].Sub(guest.at[0]) {
			t.Errorf("try times %v did not back off", guest.at)
		}
		wantDeadline := start.Add(DefaultProbeRunningBudget)
		for i, dl := range guest.deadlines {
			if !dl.Equal(wantDeadline) {
				t.Errorf("try %d deadline = %v, want %v", i+1, dl, wantDeadline)
			}
		}

		// Custom Server.ProbeRunningBudget overrides the default.
		guest.calls = 0
		guest.deadlines = nil
		srv.ProbeRunningBudget = 1 * time.Second
		start = time.Now()
		resp, err = srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "dead-guest"})
		elapsed = time.Since(start)
		if err != nil {
			t.Fatalf("ProbeEnvironment(1s): %v", err)
		}
		if elapsed != 1*time.Second || resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE {
			t.Errorf("custom budget: elapsed = %s, guest = %v; want 1s, UNREACHABLE", elapsed, resp.GetGuest())
		}

		// Zero or negative Server.ProbeRunningBudget falls back to DefaultProbeRunningBudget
		// and returns an empty guest_boot_id when unreachable (AE-26).
		for _, badBudget := range []time.Duration{0, -1 * time.Second} {
			guest.calls = 0
			guest.deadlines = nil
			srv.ProbeRunningBudget = badBudget
			start = time.Now()
			resp, err = srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "dead-guest"})
			elapsed = time.Since(start)
			if err != nil {
				t.Fatalf("ProbeEnvironment(%s): %v", badBudget, err)
			}
			if elapsed != DefaultProbeRunningBudget || resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE || resp.GetGuestBootId() != "" {
				t.Errorf("budget %s fallback: elapsed = %s, guest = %v, boot_id = %q; want %s, UNREACHABLE, empty",
					badBudget, elapsed, resp.GetGuest(), resp.GetGuestBootId(), DefaultProbeRunningBudget)
			}
		}
	})
}

// TestAE26ProbeGuestAnswersWithinBudget checks AE-26: when initial tries return
// Unavailable and a retry within ProbeRunningBudget gets a guest answer,
// ProbeEnvironment returns GUEST_PROBE_REACHABLE and guest_boot_id at once.
func TestAE26ProbeGuestAnswersWithinBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const wantBoot = "fedcba9876543210fedcba9876543210"
		guest := &probeGuestInterceptor{
			fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
				if call < 3 {
					return nil, status.Error(codes.Unavailable, "starting up")
				}
				return metadata.Pairs(guestBootIDHeader, wantBoot), status.Error(codes.NotFound, "no such process")
			},
		}
		srv, ctrl := newSynctestProbeServer(t, guest, nil)
		uid := seedRunningActor(t, ctrl, "warming-guest")

		start := time.Now()
		resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "warming-guest"})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("ProbeEnvironment: %v", err)
		}
		if elapsed >= DefaultProbeRunningBudget {
			t.Errorf("elapsed = %s, want < %s", elapsed, DefaultProbeRunningBudget)
		}
		if guest.calls != 3 {
			t.Errorf("guest.calls = %d, want 3", guest.calls)
		}
		if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
			resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE ||
			resp.GetUid() != uid ||
			resp.GetGuestBootId() != wantBoot {
			t.Errorf("resp = %+v, want RUNNING/REACHABLE uid=%q boot=%q", resp, uid, wantBoot)
		}
	})
}

// TestAE26ProbeBudgetBoundsASlowRouterAndRead checks AE-26: each try and each
// state read gets the rest of ProbeRunningBudget as its deadline, and when the
// budget ends a slow try or a slow re-read, ProbeEnvironment returns RUNNING
// and GUEST_PROBE_UNREACHABLE at the budget.
func TestAE26ProbeBudgetBoundsASlowRouterAndRead(t *testing.T) {
	t.Run("slow_router_try", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, nil)
			uid := seedRunningActor(t, ctrl, "slow-router")

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			start := time.Now()
			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "slow-router"})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("ProbeEnvironment: %v", err)
			}
			if elapsed != DefaultProbeRunningBudget {
				t.Errorf("elapsed = %s, want %s", elapsed, DefaultProbeRunningBudget)
			}
			if len(guest.deadlines) != 1 || !guest.deadlines[0].Equal(start.Add(DefaultProbeRunningBudget)) {
				t.Errorf("try deadline = %v, want %v", guest.deadlines, start.Add(DefaultProbeRunningBudget))
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
				resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE ||
				resp.GetUid() != uid {
				t.Errorf("resp = %+v, want RUNNING/UNREACHABLE uid=%q", resp, uid)
			}
		})
	})

	t.Run("slow_retry_try_uses_remaining_budget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					if call == 1 {
						return nil, status.Error(codes.Unavailable, "try 1 unavailable")
					}
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, nil)
			uid := seedRunningActor(t, ctrl, "slow-retry-router")

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			start := time.Now()
			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "slow-retry-router"})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("ProbeEnvironment: %v", err)
			}
			if elapsed != DefaultProbeRunningBudget {
				t.Errorf("elapsed = %s, want %s", elapsed, DefaultProbeRunningBudget)
			}
			wantDeadline := start.Add(DefaultProbeRunningBudget)
			if len(guest.deadlines) != 2 {
				t.Fatalf("guest.deadlines = %v, want 2 attempts", guest.deadlines)
			}
			if !guest.deadlines[0].Equal(wantDeadline) || !guest.deadlines[1].Equal(wantDeadline) {
				t.Errorf("try deadlines = %v, want both equal to %v", guest.deadlines, wantDeadline)
			}
			if !guest.at[1].After(start) {
				t.Errorf("retry try ran at %v, want after %v", guest.at[1], start)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
				resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE ||
				resp.GetUid() != uid {
				t.Errorf("resp = %+v, want RUNNING/UNREACHABLE uid=%q", resp, uid)
			}
		})
	})

	t.Run("slow_reread_and_shrinking_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctrlWrap := &probeControlWrapper{}
			ctrlWrap.onGet = func(ctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
				if call == 2 {
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err(), true
				}
				return nil, nil, false
			}
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
			uid := seedRunningActor(t, ctrl, "slow-read")

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			start := time.Now()
			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "slow-read"})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("ProbeEnvironment: %v", err)
			}
			if elapsed != DefaultProbeRunningBudget {
				t.Errorf("elapsed = %s, want %s", elapsed, DefaultProbeRunningBudget)
			}
			wantDeadline := start.Add(DefaultProbeRunningBudget)
			if len(ctrlWrap.deadlines) < 2 || !ctrlWrap.deadlines[1].Equal(wantDeadline) {
				t.Errorf("reread deadline = %v, want %v", ctrlWrap.deadlines, wantDeadline)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
				resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE ||
				resp.GetUid() != uid {
				t.Errorf("resp = %+v, want RUNNING/UNREACHABLE uid=%q", resp, uid)
			}
		})
	})

	t.Run("reread_wrapped_context_canceled_at_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctrlWrap := &probeControlWrapper{}
			ctrlWrap.onGet = func(ctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
				if call == 2 {
					<-ctx.Done()
					return nil, fmt.Errorf("control read aborted: %w", context.Canceled), true
				}
				return nil, nil, false
			}
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
			uid := seedRunningActor(t, ctrl, "slow-read-cancel")

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			start := time.Now()
			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "slow-read-cancel"})
			if err != nil {
				t.Fatalf("ProbeEnvironment: %v", err)
			}
			if elapsed := time.Since(start); elapsed != DefaultProbeRunningBudget {
				t.Errorf("elapsed = %s, want %s", elapsed, DefaultProbeRunningBudget)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
				resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE ||
				resp.GetUid() != uid {
				t.Errorf("resp = %+v, want RUNNING/UNREACHABLE uid=%q", resp, uid)
			}
		})
	})
}

// TestAE31ProbeStateChangeDuringBudget checks AE-31: before each retry of
// AE-26, ProbeEnvironment reads the actor again and answers as in AE-24 when
// the actor left RUNNING (CRASHED, SUSPENDED, PAUSED, DELETING), sending no
// further router try.
func TestAE31ProbeStateChangeDuringBudget(t *testing.T) {
	cases := []struct {
		name       string
		transition func(ctrl *fakecontrol.Server, id string)
		wantStatus ateenvv1alpha.EnvironmentStatus
		wantCrash  string
	}{
		{
			name:       "crashed",
			transition: func(ctrl *fakecontrol.Server, id string) { ctrl.Crash(id, "oom killed") },
			wantStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED,
			wantCrash:  "oom killed",
		},
		{
			name: "suspended",
			transition: func(ctrl *fakecontrol.Server, id string) {
				ctrl.SetState(id, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
			},
			wantStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
		},
		{
			name: "paused",
			transition: func(ctrl *fakecontrol.Server, id string) {
				_, _ = ctrl.SuspendActor(context.Background(), &ateapipb.SuspendActorRequest{
					Actor:   &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: id},
					Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
				})
			},
			wantStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSED,
		},
		{
			name:       "deleting",
			transition: func(ctrl *fakecontrol.Server, id string) { ctrl.SetState(id, ateapipb.ActorState_ACTOR_STATE_DELETING) },
			wantStatus: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var ctrl *fakecontrol.Server
				guest := &probeGuestInterceptor{
					fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
						if call == 1 {
							tc.transition(ctrl, "flip-env")
						}
						return nil, status.Error(codes.Unavailable, "unavailable")
					},
				}
				var srv *Server
				srv, ctrl = newSynctestProbeServer(t, guest, nil)
				uid := seedRunningActor(t, ctrl, "flip-env")

				resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "flip-env"})
				if err != nil {
					t.Fatalf("ProbeEnvironment: %v", err)
				}
				if guest.calls != 1 {
					t.Errorf("guest.calls = %d, want 1 (no retry after leaving RUNNING)", guest.calls)
				}
				if resp.GetStatus() != tc.wantStatus ||
					resp.GetCrashReason() != tc.wantCrash ||
					resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED ||
					resp.GetUid() != uid ||
					resp.GetGuestBootId() != "" {
					t.Errorf("resp = %+v, want status=%v crash=%q NOT_PROBED uid=%q", resp, tc.wantStatus, tc.wantCrash, uid)
				}
			})
		})
	}
}

// TestAE31ProbeRereadTakesNewUID checks AE-31: when an actor is deleted and
// created again under the same ID during the retry budget, the re-read takes
// the new UID for both REACHABLE and UNREACHABLE outcomes.
func TestAE31ProbeRereadTakesNewUID(t *testing.T) {
	for _, reachable := range []bool{true, false} {
		name := "unreachable"
		if reachable {
			name = "reachable"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var ctrl *fakecontrol.Server
				var uid2 string
				guest := &probeGuestInterceptor{
					fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
						if call == 1 {
							_, _ = ctrl.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{
								Actor: &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: "swap-env"},
							})
							uid2 = seedRunningActor(t, ctrl, "swap-env")
							return nil, status.Error(codes.Unavailable, "old actor gone")
						}
						if reachable {
							return metadata.Pairs(guestBootIDHeader, "aaaabbbbccccddddaaaabbbbccccdddd"), status.Error(codes.NotFound, "probe")
						}
						return nil, status.Error(codes.Unavailable, "new actor not listening")
					},
				}
				var srv *Server
				srv, ctrl = newSynctestProbeServer(t, guest, nil)
				uid1 := seedRunningActor(t, ctrl, "swap-env")

				resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "swap-env"})
				if err != nil {
					t.Fatalf("ProbeEnvironment: %v", err)
				}
				if uid2 == "" || uid2 == uid1 {
					t.Fatalf("expected new uid different from %q, got %q", uid1, uid2)
				}
				if resp.GetUid() != uid2 {
					t.Errorf("uid = %q, want new uid %q (old was %q)", resp.GetUid(), uid2, uid1)
				}
				wantGuest := ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE
				if reachable {
					wantGuest = ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE
				}
				if resp.GetGuest() != wantGuest {
					t.Errorf("guest = %v, want %v", resp.GetGuest(), wantGuest)
				}
			})
		})
	}
}

// TestAE31ProbeTransientRereadKeepsState checks AE-31: a re-read that fails
// with Unavailable, DeadlineExceeded, or ResourceExhausted keeps the previous
// read's status, crash_reason, and uid and continues retrying within the budget.
func TestAE31ProbeTransientRereadKeepsState(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrlWrap := &probeControlWrapper{}
				ctrlWrap.onGet = func(ctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
					if call == 2 {
						return nil, status.Error(code, "transient control plane error"), true
					}
					return nil, nil, false
				}
				const wantBoot = "11112222333344445555666677778888"
				guest := &probeGuestInterceptor{
					fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
						if call == 1 {
							return nil, status.Error(codes.Unavailable, "try 1")
						}
						return metadata.Pairs(guestBootIDHeader, wantBoot), status.Error(codes.NotFound, "answered")
					},
				}
				srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
				uid := seedRunningActor(t, ctrl, "transient-read")

				resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "transient-read"})
				if err != nil {
					t.Fatalf("ProbeEnvironment: %v", err)
				}
				if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
					resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE ||
					resp.GetUid() != uid ||
					resp.GetGuestBootId() != wantBoot {
					t.Errorf("resp = %+v, want RUNNING/REACHABLE uid=%q boot=%q", resp, uid, wantBoot)
				}

				// If every re-read fails transiently and the guest never answers,
				// the call still returns RUNNING + UNREACHABLE with the kept UID at the budget.
				ctrlWrap.mu.Lock()
				ctrlWrap.getCalls = 0
				ctrlWrap.onGet = func(ctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
					if call >= 2 {
						return nil, status.Error(code, "transient control plane error"), true
					}
					return nil, nil, false
				}
				ctrlWrap.mu.Unlock()
				guest.mu.Lock()
				guest.calls = 0
				guest.fn = func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "still dead")
				}
				guest.mu.Unlock()

				resp, err = srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "transient-read"})
				if err != nil {
					t.Fatalf("ProbeEnvironment(unreachable): %v", err)
				}
				if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING ||
					resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE ||
					resp.GetUid() != uid {
					t.Errorf("resp = %+v, want RUNNING/UNREACHABLE uid=%q", resp, uid)
				}
			})
		})
	}
}

// TestAE31ProbeOtherRereadErrorEndsCall checks AE-31: any non-transient error
// on a re-read (including NotFound for a deleted actor) ends ProbeEnvironment
// immediately with the error mapped by toGRPCError.
func TestAE31ProbeOtherRereadErrorEndsCall(t *testing.T) {
	t.Run("deleted_actor_not_found", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var ctrl *fakecontrol.Server
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					_, _ = ctrl.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{
						Actor: &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: "gone-env"},
					})
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			var srv *Server
			srv, ctrl = newSynctestProbeServer(t, guest, nil)
			seedRunningActor(t, ctrl, "gone-env")

			start := time.Now()
			resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "gone-env"})
			if status.Code(err) != codes.NotFound {
				t.Fatalf("ProbeEnvironment = (%+v, %v), want NotFound", resp, err)
			}
			if time.Since(start) >= DefaultProbeRunningBudget {
				t.Errorf("took %s, want immediate failure on NotFound", time.Since(start))
			}
			if guest.calls != 1 {
				t.Errorf("guest.calls = %d, want 1", guest.calls)
			}
		})
	})

	for _, code := range []codes.Code{codes.PermissionDenied, codes.Internal, codes.FailedPrecondition} {
		t.Run(code.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrlWrap := &probeControlWrapper{}
				ctrlWrap.onGet = func(ctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
					if call == 2 {
						return nil, status.Error(code, "control plane error"), true
					}
					return nil, nil, false
				}
				guest := &probeGuestInterceptor{
					fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
						return nil, status.Error(codes.Unavailable, "unavailable")
					},
				}
				srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
				seedRunningActor(t, ctrl, "err-env")

				start := time.Now()
				resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "err-env"})
				if status.Code(err) != code {
					t.Fatalf("ProbeEnvironment = (%+v, %v), want %v", resp, err, code)
				}
				if time.Since(start) >= DefaultProbeRunningBudget {
					t.Errorf("took %s, want immediate failure", time.Since(start))
				}
			})
		})
	}
}

// TestAE32ProbeCallerDeadline checks AE-32: a caller context that expires or is
// canceled before ProbeRunningBudget returns DeadlineExceeded or Canceled at
// once, both during retry backoff and while a try is in flight.
func TestAE32ProbeCallerDeadline(t *testing.T) {
	t.Run("deadline_during_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, nil)
			seedRunningActor(t, ctrl, "dl-backoff")

			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			start := time.Now()
			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "dl-backoff"})
			elapsed := time.Since(start)
			if status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("ProbeEnvironment = (%+v, %v), want DeadlineExceeded", resp, err)
			}
			if elapsed != 500*time.Millisecond {
				t.Errorf("elapsed = %s, want 500ms", elapsed)
			}
		})
	})

	t.Run("deadline_during_slow_try", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, nil)
			seedRunningActor(t, ctrl, "dl-try")

			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			start := time.Now()
			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "dl-try"})
			elapsed := time.Since(start)
			if status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("ProbeEnvironment = (%+v, %v), want DeadlineExceeded", resp, err)
			}
			if elapsed != 500*time.Millisecond {
				t.Errorf("elapsed = %s, want 500ms", elapsed)
			}
		})
	})

	t.Run("deadline_during_reread", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctrlWrap := &probeControlWrapper{}
			ctrlWrap.onGet = func(ctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
				if call == 2 {
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err(), true
				}
				return nil, nil, false
			}
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
			seedRunningActor(t, ctrl, "dl-reread")

			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			start := time.Now()
			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "dl-reread"})
			elapsed := time.Since(start)
			if status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("ProbeEnvironment = (%+v, %v), want DeadlineExceeded", resp, err)
			}
			if elapsed != 500*time.Millisecond {
				t.Errorf("elapsed = %s, want 500ms", elapsed)
			}
		})
	})

	t.Run("canceled_before_budget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, nil)
			seedRunningActor(t, ctrl, "cancel-env")

			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				time.Sleep(300 * time.Millisecond)
				cancel()
			}()
			start := time.Now()
			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "cancel-env"})
			elapsed := time.Since(start)
			if status.Code(err) != codes.Canceled {
				t.Fatalf("ProbeEnvironment = (%+v, %v), want Canceled", resp, err)
			}
			if elapsed != 300*time.Millisecond {
				t.Errorf("elapsed = %s, want 300ms", elapsed)
			}
		})
	})

	t.Run("canceled_during_successful_reread_before_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			ctrlWrap := &probeControlWrapper{}
			ctrlWrap.onGet = func(getCtx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
				if call == 2 {
					// Fetch RUNNING actor cleanly while canceling caller context so the
					// reread succeeds and hits callerContextErr(ctx) after the reread branch.
					a, err := ctrlWrap.ControlClient.GetActor(context.WithoutCancel(getCtx), req)
					cancel()
					return a, err, true
				}
				return nil, nil, false
			}
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
			seedRunningActor(t, ctrl, "cancel-reread-before-dl")

			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "cancel-reread-before-dl"})
			if status.Code(err) != codes.Canceled {
				t.Fatalf("ProbeEnvironment = (%+v, %v), want Canceled", resp, err)
			}
			if guest.calls != 1 {
				t.Errorf("guest.calls = %d, want 1 (no extra GetProcess after canceled reread)", guest.calls)
			}
		})
	})

	t.Run("canceled_during_successful_reread_at_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			ctrlWrap := &probeControlWrapper{}
			ctrlWrap.onGet = func(getCtx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
				if call == 2 {
					// Advance to the exact budget deadline, cancel caller, and still return
					// the RUNNING actor so the reread succeeds and hits callerContextErr(ctx).
					if dl, ok := getCtx.Deadline(); ok {
						time.Sleep(time.Until(dl))
					}
					a, err := ctrlWrap.ControlClient.GetActor(context.WithoutCancel(getCtx), req)
					cancel()
					return a, err, true
				}
				return nil, nil, false
			}
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
			seedRunningActor(t, ctrl, "cancel-reread-at-dl")

			resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "cancel-reread-at-dl"})
			if status.Code(err) != codes.Canceled {
				t.Fatalf("ProbeEnvironment = (%+v, %v), want Canceled (not GUEST_PROBE_UNREACHABLE)", resp, err)
			}
			if guest.calls != 1 {
				t.Errorf("guest.calls = %d, want 1", guest.calls)
			}
		})
	})
}

// TestAE32ProbeRouterDeadlineIsReturned checks AE-32: a try that returns
// DeadlineExceeded or Canceled while both ProbeRunningBudget and the caller
// context are live returns that status unchanged and is never answered as
// GUEST_PROBE_UNREACHABLE.
func TestAE32ProbeRouterDeadlineIsReturned(t *testing.T) {
	for _, tc := range []struct {
		code codes.Code
		msg  string
	}{
		{codes.DeadlineExceeded, "router upstream deadline"},
		{codes.Canceled, "router upstream canceled"},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				guest := &probeGuestInterceptor{
					fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
						return nil, status.Error(tc.code, tc.msg)
					},
				}
				srv, ctrl := newSynctestProbeServer(t, guest, nil)
				seedRunningActor(t, ctrl, "router-err")

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				start := time.Now()
				resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "router-err"})
				if status.Code(err) != tc.code {
					t.Fatalf("ProbeEnvironment = (%+v, %v), want %v", resp, err, tc.code)
				}
				if !strings.Contains(status.Convert(err).Message(), tc.msg) {
					t.Errorf("message = %q, want %q", status.Convert(err).Message(), tc.msg)
				}
				if time.Since(start) != 0 {
					t.Errorf("elapsed = %s, want 0 (returned at once)", time.Since(start))
				}
			})
		})
	}
}
