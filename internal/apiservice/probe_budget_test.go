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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestAE46ProbeRunningBudgetFastFail checks AE-46 deterministically with a fake
// clock (synctest): a 150 ms ProbeRunningBudget (below the 200 ms initial
// backoff) bounds the guest retry loop to exact 150 ms with 1 guest attempt on
// Unavailable, while a CRASHED actor returns immediately with 0 guest calls.
// Note: ProbeRunningBudget bounds the guest retry loop only (excluding initial
// GetActor and router setup).
func TestAE46ProbeRunningBudgetFastFail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guest := &probeGuestInterceptor{
			fn: func(ctx context.Context, call int, req *ateenvv1alpha.GetProcessRequest) (metadata.MD, error) {
				return nil, status.Error(codes.Unavailable, "guest down")
			},
		}
		srv, ctrl := newSynctestProbeServer(t, guest, nil)
		seedRunningActor(t, ctrl, "fast-unreach")
		srv.ProbeRunningBudget = 150 * time.Millisecond

		start := time.Now()
		resp, err := srv.ProbeEnvironment(context.Background(), &ateenvv1alpha.ProbeEnvironmentRequest{Id: "fast-unreach"})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("ProbeEnvironment(150ms): %v", err)
		}
		if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE {
			t.Errorf("guest = %v, want GUEST_PROBE_UNREACHABLE", resp.GetGuest())
		}
		if elapsed != 150*time.Millisecond {
			t.Errorf("elapsed = %s, want exact 150ms", elapsed)
		}
		if guest.calls != 1 {
			t.Errorf("guest.calls = %d, want 1 (150ms < 200ms initial backoff)", guest.calls)
		}

		// CRASHED actor returns immediately with 0 guest calls.
		guest.calls = 0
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
		if guest.calls != 0 || crashedElapsed != 0 {
			t.Errorf("crashed probe: guest.calls = %d, elapsed = %s; want 0, 0s", guest.calls, crashedElapsed)
		}
	})
}
