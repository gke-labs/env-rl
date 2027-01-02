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
	"testing"
	"testing/synctest"
	"time"

	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestAE51ProbeRunningBudgetFastFail checks AE-51 deterministically with a fake
// clock (synctest): budgets <= 200 ms (the initial retry backoff) run one guest
// attempt with no retry and no AE-31 GetActor re-read, budgets > 200 ms
// (200ms+1ns) perform the AE-31 re-read and retry, and the budget excludes only
// the initial GetActor, in-memory routerConn creation, and closeFn (DNS, TCP,
// TLS, and HTTP/2 setup run inside GetProcess under the budget).
func TestAE51ProbeRunningBudgetFastFail(t *testing.T) {
	t.Run("fast_fail_150ms_and_crashed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "guest down")
				},
			}
			ctrlWrap := &probeControlWrapper{}
			srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
			uid := seedRunningActor(t, ctrl, "fast-unreach")
			srv.ProbeRunningBudget = 150 * time.Millisecond

			start := time.Now()
			resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "fast-unreach"})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("ProbeEnvironment(150ms): %v", err)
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
			if elapsed != 150*time.Millisecond {
				t.Errorf("elapsed = %s, want exact 150ms", elapsed)
			}
			if guest.calls != 1 {
				t.Errorf("guest.calls = %d, want 1 (150ms <= 200ms initial backoff)", guest.calls)
			}
			if ctrlWrap.getCalls != 1 {
				t.Errorf("GetActor calls = %d, want 1 (no AE-31 re-read at <= 200ms)", ctrlWrap.getCalls)
			}

			// CRASHED actor returns immediately with 0 guest calls.
			guest.calls = 0
			ctrlWrap.getCalls = 0
			ctrl.Crash("fast-unreach", "guest pid 1 killed")
			crashedStart := time.Now()
			resp, err = srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "fast-unreach"})
			crashedElapsed := time.Since(crashedStart)
			if err != nil {
				t.Fatalf("ProbeEnvironment(crashed): %v", err)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED {
				t.Errorf("status = %v, want CRASHED", resp.GetStatus())
			}
			if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED {
				t.Errorf("guest = %v, want GUEST_PROBE_NOT_PROBED", resp.GetGuest())
			}
			if guest.calls != 0 || crashedElapsed != 0 || ctrlWrap.getCalls != 1 {
				t.Errorf("crashed probe: guest.calls = %d, elapsed = %s, getCalls = %d; want 0, 0s, 1", guest.calls, crashedElapsed, ctrlWrap.getCalls)
			}
		})
	})

	t.Run("200ms_boundary_and_200ms_plus_1ns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// At exact 200ms: 1 guest attempt, no retry, no AE-31 re-read even if actor crashes during attempt 1.
			var ctrlRef *probeControlWrapper
			var fakeCtrl interface{ Crash(string, string) }
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					if call == 1 && fakeCtrl != nil {
						fakeCtrl.Crash("boundary-200", "oom killed")
					}
					return nil, status.Error(codes.Unavailable, "guest down")
				},
			}
			ctrlWrap := &probeControlWrapper{}
			ctrlRef = ctrlWrap
			srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
			fakeCtrl = ctrl
			seedRunningActor(t, ctrl, "boundary-200")
			srv.ProbeRunningBudget = 200 * time.Millisecond

			start := time.Now()
			resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "boundary-200"})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("ProbeEnvironment(200ms): %v", err)
			}
			if elapsed != 200*time.Millisecond {
				t.Errorf("200ms elapsed = %s, want 200ms", elapsed)
			}
			if guest.calls != 1 || ctrlRef.getCalls != 1 {
				t.Errorf("200ms calls: guest=%d getActor=%d, want 1, 1", guest.calls, ctrlRef.getCalls)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING || resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE {
				t.Errorf("200ms result = (%v, %v), want (RUNNING, GUEST_PROBE_UNREACHABLE)", resp.GetStatus(), resp.GetGuest())
			}

			// At 200ms+1ns while staying RUNNING: 2 guest attempts and 1 AE-31 GetActor re-read.
			guest.calls = 0
			ctrlWrap.getCalls = 0
			fakeCtrl = nil
			seedRunningActor(t, ctrl, "boundary-200-running")
			srv.ProbeRunningBudget = 200*time.Millisecond + time.Nanosecond

			start = time.Now()
			resp, err = srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "boundary-200-running"})
			elapsed = time.Since(start)
			if err != nil {
				t.Fatalf("ProbeEnvironment(200ms+1ns running): %v", err)
			}
			if elapsed != 200*time.Millisecond+time.Nanosecond {
				t.Errorf("200ms+1ns running elapsed = %s, want 200ms+1ns", elapsed)
			}
			if guest.calls != 2 || ctrlWrap.getCalls != 2 {
				t.Errorf("200ms+1ns running calls: guest=%d getActor=%d, want 2, 2", guest.calls, ctrlWrap.getCalls)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING || resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE {
				t.Errorf("200ms+1ns running result = (%v, %v), want (RUNNING, GUEST_PROBE_UNREACHABLE)", resp.GetStatus(), resp.GetGuest())
			}

			// At 200ms+1ns when actor crashes during attempt 1: AE-31 re-read observes CRASHED.
			guest.calls = 0
			ctrlWrap.getCalls = 0
			seedRunningActor(t, ctrl, "boundary-200-crash")
			guest.fn = func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
				if call == 1 {
					ctrl.Crash("boundary-200-crash", "oom killed")
				}
				return nil, status.Error(codes.Unavailable, "guest down")
			}

			resp, err = srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "boundary-200-crash"})
			if err != nil {
				t.Fatalf("ProbeEnvironment(200ms+1ns crash): %v", err)
			}
			if guest.calls != 1 || ctrlWrap.getCalls != 2 {
				t.Errorf("200ms+1ns crash calls: guest=%d getActor=%d, want 1, 2", guest.calls, ctrlWrap.getCalls)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED || resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED || resp.GetCrashReason() != "oom killed" {
				t.Errorf("200ms+1ns crash result = (%v, %v, %q), want (CRASHED, GUEST_PROBE_NOT_PROBED, %q)", resp.GetStatus(), resp.GetGuest(), resp.GetCrashReason(), "oom killed")
			}
		})
	})

	t.Run("slow_initial_get_actor_excluded_from_budget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &probeGuestInterceptor{
				fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
					return nil, status.Error(codes.Unavailable, "guest down")
				},
			}
			ctrlWrap := &probeControlWrapper{
				onGet: func(ctx context.Context, call int, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
					if call == 1 {
						time.Sleep(500 * time.Millisecond)
					}
					return nil, nil, false
				},
			}
			srv, ctrl := newSynctestProbeServer(t, guest, ctrlWrap)
			seedRunningActor(t, ctrl, "slow-initial-get")
			srv.ProbeRunningBudget = 150 * time.Millisecond

			start := time.Now()
			resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "slow-initial-get"})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("ProbeEnvironment(slow GetActor): %v", err)
			}
			if elapsed != 650*time.Millisecond {
				t.Errorf("elapsed = %s, want 650ms (500ms initial GetActor + 150ms budget)", elapsed)
			}
			if guest.calls != 1 || ctrlWrap.getCalls != 1 {
				t.Errorf("calls: guest=%d getActor=%d, want 1, 1", guest.calls, ctrlWrap.getCalls)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING || resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE {
				t.Errorf("result = (%v, %v), want (RUNNING, GUEST_PROBE_UNREACHABLE)", resp.GetStatus(), resp.GetGuest())
			}
		})
	})
}
