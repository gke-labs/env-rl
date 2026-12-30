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
	"crypto/tls"
	"encoding/hex"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/apiservice"
	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	"github.com/gke-labs/env-rl/internal/internaltest/testcerts"
	"github.com/gke-labs/env-rl/internal/routertls"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type stubProcessServer struct {
	ateenvv1alpha.UnimplementedProcessServiceServer
	fn func(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error)
}

func (s *stubProcessServer) GetProcess(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	return s.fn(ctx, req)
}

func registerStubProcess(t *testing.T, te *testEnv, id string, fn func(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error)) {
	t.Helper()
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterProcessServiceServer(srv, &stubProcessServer{fn: fn})
	t.Cleanup(srv.Stop)
	te.router.Register(id, srv)
}

// TestAE23ProbeReturnsStatusCrashReasonAndUID checks AE-23: ProbeEnvironment
// reads the actor from the control plane, returns status and crash_reason as
// GetEnvironment does (AE-20) plus the actor's UID, defaults an empty atespace
// to DefaultAtespace, and returns a new UID after delete and recreate.
func TestAE23ProbeReturnsStatusCrashReasonAndUID(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	registerGuest(t, te, "p1")
	actor1, err := te.control.GetActor(ctx, &ateapipb.GetActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: apiservice.DefaultAtespace, Name: "p1"},
	})
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}

	// Empty atespace defaults to DefaultAtespace.
	resp, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "p1"})
	if err != nil {
		t.Fatalf("ProbeEnvironment(running): %v", err)
	}
	if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
		t.Errorf("status = %v, want RUNNING", resp.GetStatus())
	}
	if resp.GetCrashReason() != "" {
		t.Errorf("crash_reason = %q, want empty", resp.GetCrashReason())
	}
	if resp.GetUid() == "" || resp.GetUid() != actor1.GetMetadata().GetUid() {
		t.Errorf("uid = %q, want %q", resp.GetUid(), actor1.GetMetadata().GetUid())
	}
	if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE {
		t.Errorf("guest = %v, want REACHABLE", resp.GetGuest())
	}

	// Stale crash message on a non-crashed actor stays empty, matching AE-20.
	te.control.MutateActor("p1", func(a *ateapipb.Actor) {
		a.Status = &ateapipb.ActorStatus{
			State: ateapipb.ActorState_ACTOR_STATE_RUNNING,
			Crash: &ateapipb.ActorCrash{Message: "stale crash"},
		}
	})
	resp, err = te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "p1"})
	if err != nil {
		t.Fatalf("ProbeEnvironment(stale crash): %v", err)
	}
	if resp.GetCrashReason() != "" {
		t.Errorf("crash_reason on RUNNING actor with stale crash = %q, want empty", resp.GetCrashReason())
	}

	// Crashed actor reports CRASHED and its crash_reason matching GetEnvironment.
	const wantCrash = "restore failed: snapshot corrupt\nline 2"
	te.control.Crash("p1", wantCrash)
	getResp, err := te.envClient.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "p1"})
	if err != nil {
		t.Fatalf("GetEnvironment: %v", err)
	}
	resp, err = te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "p1"})
	if err != nil {
		t.Fatalf("ProbeEnvironment(crashed): %v", err)
	}
	if resp.GetStatus() != getResp.GetEnvironment().GetStatus() || resp.GetCrashReason() != getResp.GetEnvironment().GetCrashReason() {
		t.Errorf("probe = (%v, %q), GetEnvironment = (%v, %q)",
			resp.GetStatus(), resp.GetCrashReason(),
			getResp.GetEnvironment().GetStatus(), getResp.GetEnvironment().GetCrashReason())
	}
	if resp.GetCrashReason() != wantCrash {
		t.Errorf("crash_reason = %q, want %q", resp.GetCrashReason(), wantCrash)
	}

	// Delete and recreate under the same ID returns another UID.
	if _, err := te.envClient.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "p1"}); err != nil {
		t.Fatalf("DeleteEnvironment: %v", err)
	}
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "p1"}); err != nil {
		t.Fatalf("re-CreateEnvironment: %v", err)
	}
	resp2, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "p1"})
	if err != nil {
		t.Fatalf("ProbeEnvironment(recreated): %v", err)
	}
	if resp2.GetUid() == "" || resp2.GetUid() == resp.GetUid() {
		t.Errorf("recreated uid = %q, want non-empty and different from %q", resp2.GetUid(), resp.GetUid())
	}

	// Explicit atespace targets that atespace, not DefaultAtespace.
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "other-space", Atespace: "team-a"}); err != nil {
		t.Fatalf("CreateEnvironment(team-a): %v", err)
	}
	te.control.SetState("other-space", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	respOther, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "other-space", Atespace: "team-a"})
	if err != nil {
		t.Fatalf("ProbeEnvironment(team-a): %v", err)
	}
	if respOther.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED || respOther.GetUid() == "" {
		t.Errorf("team-a probe = %+v, want SUSPENDED with uid", respOther)
	}
	if _, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "other-space"}); status.Code(err) != codes.NotFound {
		t.Errorf("ProbeEnvironment(default atespace for team-a env): err = %v, want NotFound", err)
	}
}

// TestAE23ProbeRequestErrors checks AE-23: missing id is InvalidArgument,
// missing environment is NotFound, and other control-plane errors on the first
// read are mapped by toGRPCError.
func TestAE23ProbeRequestErrors(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	if _, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("empty id: err = %v, want InvalidArgument", err)
	}
	if _, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "missing"}); status.Code(err) != codes.NotFound {
		t.Errorf("missing env: err = %v, want NotFound", err)
	}

	for _, code := range []codes.Code{codes.Unavailable, codes.PermissionDenied, codes.ResourceExhausted, codes.Internal} {
		te.control.FailGets(1, code)
		if _, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "any"}); status.Code(err) != code {
			t.Errorf("first read %v: got %v (%v), want %v", code, status.Code(err), err, code)
		}
	}
}

// TestAE24ProbeSendsNoRouterRequestUnlessRunning checks AE-24: every
// non-RUNNING status returns GUEST_PROBE_NOT_PROBED and empty guest_boot_id,
// sends zero requests to the router, never resumes SUSPENDED or PAUSED, and
// never produces GUEST_PROBE_UNSPECIFIED or PAUSING.
func TestAE24ProbeSendsNoRouterRequestUnlessRunning(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	var routed atomic.Int32
	te.router.Running = func(id string) bool {
		routed.Add(1)
		return true
	}

	registerGuest(t, te, "non-running")

	cases := []struct {
		name  string
		setup func()
		want  ateenvv1alpha.EnvironmentStatus
	}{
		{
			name:  "resuming",
			setup: func() { te.control.SetState("non-running", ateapipb.ActorState_ACTOR_STATE_RESUMING) },
			want:  ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RESUMING,
		},
		{
			name:  "suspending",
			setup: func() { te.control.SetState("non-running", ateapipb.ActorState_ACTOR_STATE_SUSPENDING) },
			want:  ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDING,
		},
		{
			name: "suspended",
			setup: func() {
				te.control.MutateActor("non-running", func(a *ateapipb.Actor) {
					a.Status = &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_SUSPENDED}
				})
			},
			want: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED,
		},
		{
			name: "paused",
			setup: func() {
				te.control.SetState("non-running", ateapipb.ActorState_ACTOR_STATE_RUNNING)
				if _, err := te.envClient.SuspendEnvironment(ctx, &ateenvv1alpha.SuspendEnvironmentRequest{
					Id:   "non-running",
					Mode: ateenvv1alpha.SuspendMode_SUSPEND_MODE_LOCAL,
				}); err != nil {
					t.Fatalf("SuspendEnvironment(local): %v", err)
				}
			},
			want: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSED,
		},
		{
			name:  "crashed",
			setup: func() { te.control.Crash("non-running", "boom") },
			want:  ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED,
		},
		{
			name:  "deleting",
			setup: func() { te.control.SetState("non-running", ateapipb.ActorState_ACTOR_STATE_DELETING) },
			want:  ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING,
		},
		{
			name:  "reverting_unspecified",
			setup: func() { te.control.SetState("non-running", ateapipb.ActorState_ACTOR_STATE_REVERTING) },
			want:  ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED,
		},
		{
			name:  "unknown_state_unspecified",
			setup: func() { te.control.SetState("non-running", ateapipb.ActorState(999)) },
			want:  ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup()
			resp, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "non-running"})
			if err != nil {
				t.Fatalf("ProbeEnvironment: %v", err)
			}
			if resp.GetStatus() != tc.want {
				t.Errorf("status = %v, want %v", resp.GetStatus(), tc.want)
			}
			if resp.GetStatus() == ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSING {
				t.Errorf("PAUSING must never be produced")
			}
			if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED {
				t.Errorf("guest = %v, want GUEST_PROBE_NOT_PROBED", resp.GetGuest())
			}
			if resp.GetGuestBootId() != "" {
				t.Errorf("guest_boot_id = %q, want empty", resp.GetGuestBootId())
			}
			if resp.GetUid() == "" {
				t.Errorf("uid is empty")
			}
		})
	}

	if got := routed.Load(); got != 0 {
		t.Errorf("router received %d requests for non-RUNNING environments, want 0", got)
	}
	if got := te.router.AcceptedConns(); got != 0 {
		t.Errorf("router accepted %d connections for non-RUNNING environments, want 0", got)
	}
	if got := te.control.Resumes(); got != 0 {
		t.Errorf("control plane received %d resumes, want 0", got)
	}
}

// TestAE25ProbeRunningGuestReachable checks AE-25: on a RUNNING actor,
// ProbeEnvironment calls ProcessService.GetProcess with the wake probe ID over
// routerConn without ensureAwake; any status other than Unavailable, Canceled,
// or DeadlineExceeded returns GUEST_PROBE_REACHABLE and x-ate-env-guest-boot-id.
func TestAE25ProbeRunningGuestReachable(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	// Real guest returns NotFound for ate-env-wake-probe with a 16-byte hex boot ID.
	registerGuest(t, te, "real-guest")
	resp, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "real-guest"})
	if err != nil {
		t.Fatalf("ProbeEnvironment(real-guest): %v", err)
	}
	if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
		t.Errorf("status = %v, want RUNNING", resp.GetStatus())
	}
	if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE {
		t.Errorf("guest = %v, want REACHABLE", resp.GetGuest())
	}
	raw, err := hex.DecodeString(resp.GetGuestBootId())
	if err != nil || len(raw) != 16 || len(resp.GetGuestBootId()) != 32 {
		t.Errorf("guest_boot_id = %q, want 16 random bytes in hex", resp.GetGuestBootId())
	}
	_, total := te.router.GuestRequests(ateenvv1alpha.ProcessService_GetProcess_FullMethodName)
	if total != 1 {
		t.Errorf("router forwarded %d GetProcess requests, want 1 (no ensureAwake double probe)", total)
	}

	// Verify every guest answer code other than Unavailable, Canceled, and DeadlineExceeded
	// is treated as GUEST_PROBE_REACHABLE and carries the wake probe ID and boot ID.
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "stub-guest"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	const wantBoot = "0123456789abcdef0123456789abcdef"
	var gotProcessID string
	var answerErr error
	registerStubProcess(t, te, "stub-guest", func(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
		gotProcessID = req.GetProcessId()
		_ = grpc.SetTrailer(ctx, metadata.Pairs("x-ate-env-guest-boot-id", wantBoot))
		if answerErr != nil {
			return nil, answerErr
		}
		return &ateenvv1alpha.Process{ProcessId: req.GetProcessId()}, nil
	})

	for _, errCase := range []error{
		nil,
		status.Error(codes.NotFound, "not found"),
		status.Error(codes.InvalidArgument, "bad arg"),
		status.Error(codes.FailedPrecondition, "precondition"),
		status.Error(codes.PermissionDenied, "denied"),
		status.Error(codes.Internal, "internal"),
		status.Error(codes.Unimplemented, "unimplemented"),
	} {
		gotProcessID = ""
		answerErr = errCase
		got, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "stub-guest"})
		if err != nil {
			t.Fatalf("guest answer %v: ProbeEnvironment err = %v", errCase, err)
		}
		if gotProcessID != "ate-env-wake-probe" {
			t.Errorf("guest answer %v: process_id = %q, want ate-env-wake-probe", errCase, gotProcessID)
		}
		if got.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE {
			t.Errorf("guest answer %v: guest = %v, want REACHABLE", errCase, got.GetGuest())
		}
		if got.GetGuestBootId() != wantBoot {
			t.Errorf("guest answer %v: guest_boot_id = %q, want %q", errCase, got.GetGuestBootId(), wantBoot)
		}
	}

	// Pooled router + ReactiveWake: routerUnaryInterceptor's grpc.Trailer must
	// not interfere with ProbeEnvironment reading x-ate-env-guest-boot-id.
	t.Run("pooled_reactive_wake", func(t *testing.T) {
		tePool := newFullTestEnv(t)
		tePool.srv.RouterPoolSize = 2
		tePool.srv.ReactiveWake = true
		registerGuest(t, tePool, "pooled-guest")
		got, err := tePool.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "pooled-guest"})
		if err != nil {
			t.Fatalf("ProbeEnvironment(pooled): %v", err)
		}
		if got.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
			t.Errorf("status = %v, want RUNNING", got.GetStatus())
		}
		if got.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE {
			t.Errorf("guest = %v, want REACHABLE", got.GetGuest())
		}
		raw, err := hex.DecodeString(got.GetGuestBootId())
		if err != nil || len(raw) != 16 || len(got.GetGuestBootId()) != 32 {
			t.Errorf("guest_boot_id = %q, want 16 random bytes in hex", got.GetGuestBootId())
		}
	})
}

// TestAE25ProbeOlderGuestHasNoBootID checks AE-25: a guest that sends no
// x-ate-env-guest-boot-id trailer returns GUEST_PROBE_REACHABLE with empty
// guest_boot_id.
func TestAE25ProbeOlderGuestHasNoBootID(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "old-guest"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	registerStubProcess(t, te, "old-guest", func(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
		return nil, status.Error(codes.NotFound, "process not found")
	})

	resp, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "old-guest"})
	if err != nil {
		t.Fatalf("ProbeEnvironment(old-guest): %v", err)
	}
	if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
		t.Errorf("status = %v, want RUNNING", resp.GetStatus())
	}
	if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE {
		t.Errorf("guest = %v, want REACHABLE", resp.GetGuest())
	}
	if resp.GetGuestBootId() != "" {
		t.Errorf("guest_boot_id = %q, want empty for older guest", resp.GetGuestBootId())
	}
	if resp.GetUid() == "" {
		t.Errorf("uid is empty")
	}
}

// TestAE25ProbeInvalidBootIDTrailerIgnored checks AE-25: ProbeEnvironment
// accepts only a single 32-character hexadecimal x-ate-env-guest-boot-id
// trailer value and returns an empty guest_boot_id (still GUEST_PROBE_REACHABLE,
// never an error) for invalid UTF-8, non-hex, wrong-length, oversized, or
// multiple trailer values.
func TestAE25ProbeInvalidBootIDTrailerIgnored(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "bad-boot"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}

	var md metadata.MD
	registerStubProcess(t, te, "bad-boot", func(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
		if md != nil {
			_ = grpc.SetTrailer(ctx, md)
		}
		return nil, status.Error(codes.NotFound, "no such process")
	})

	cases := []struct {
		name     string
		md       metadata.MD
		wantBoot string
	}{
		{
			name:     "invalid_utf8_short",
			md:       metadata.Pairs("x-ate-env-guest-boot-id", string([]byte{0xff, 0xfe, 0xfd})),
			wantBoot: "",
		},
		{
			name:     "invalid_utf8_32_bytes",
			md:       metadata.Pairs("x-ate-env-guest-boot-id", strings.Repeat(string([]byte{0xff}), 32)),
			wantBoot: "",
		},
		{
			name:     "non_hex_32_chars",
			md:       metadata.Pairs("x-ate-env-guest-boot-id", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"),
			wantBoot: "",
		},
		{
			name:     "too_short_hex",
			md:       metadata.Pairs("x-ate-env-guest-boot-id", "0123456789abcdef"),
			wantBoot: "",
		},
		{
			name:     "too_long_33_hex",
			md:       metadata.Pairs("x-ate-env-guest-boot-id", "0123456789abcdef0123456789abcdef0"),
			wantBoot: "",
		},
		{
			name:     "oversized_64kib",
			md:       metadata.Pairs("x-ate-env-guest-boot-id", strings.Repeat("a", 64*1024)),
			wantBoot: "",
		},
		{
			name: "multiple_values",
			md: metadata.Pairs(
				"x-ate-env-guest-boot-id", "0123456789abcdef0123456789abcdef",
				"x-ate-env-guest-boot-id", "fedcba9876543210fedcba9876543210",
			),
			wantBoot: "",
		},
		{
			name:     "valid_hex_32_chars",
			md:       metadata.Pairs("x-ate-env-guest-boot-id", "0123456789abcdefABCDEF0123456789"),
			wantBoot: "0123456789abcdefABCDEF0123456789",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			md = tc.md
			resp, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "bad-boot"})
			if err != nil {
				t.Fatalf("ProbeEnvironment(%s): %v", tc.name, err)
			}
			if resp.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
				t.Errorf("status = %v, want RUNNING", resp.GetStatus())
			}
			if resp.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE {
				t.Errorf("guest = %v, want REACHABLE", resp.GetGuest())
			}
			if resp.GetGuestBootId() != tc.wantBoot {
				t.Errorf("guest_boot_id = %q, want %q", resp.GetGuestBootId(), tc.wantBoot)
			}
		})
	}
}

// TestAE25ProbeCanceledIsNotReachable checks AE-25: a Canceled response from
// the router/guest is returned unchanged and is never answered as reachable or
// unreachable.
func TestAE25ProbeCanceledIsNotReachable(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := context.Background()

	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "canceled-guest"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	registerStubProcess(t, te, "canceled-guest", func(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
		_ = grpc.SetTrailer(ctx, metadata.Pairs("x-ate-env-guest-boot-id", "should-not-return"))
		return nil, status.Error(codes.Canceled, "router canceled")
	})

	resp, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "canceled-guest"})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("ProbeEnvironment = (%+v, %v), want Canceled", resp, err)
	}
	if !strings.Contains(status.Convert(err).Message(), "router canceled") {
		t.Errorf("message = %q, want router canceled", status.Convert(err).Message())
	}
}

// TestAE25ProbeRouterErrorsAreReturned checks AE-25: a failure of routerConn
// (unconfigured router or closed server) is returned unchanged, and a router
// rejecting the server's client certificate returns FailedPrecondition as in
// awaitWake, never GUEST_PROBE_UNREACHABLE.
func TestAE25ProbeRouterErrorsAreReturned(t *testing.T) {
	ctx := context.Background()

	t.Run("no_router_configured", func(t *testing.T) {
		ctrl := fakecontrol.New()
		if _, err := ctrl.CreateActor(ctx, &ateapipb.CreateActorRequest{
			Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: apiservice.DefaultAtespace, Name: "e1"}},
		}); err != nil {
			t.Fatalf("CreateActor: %v", err)
		}
		srv := apiservice.New(ate.NewControlClient(ctrl.Client()), "", "")
		resp, err := srv.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e1"})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("ProbeEnvironment without router = (%+v, %v), want FailedPrecondition", resp, err)
		}
	})

	t.Run("server_closed", func(t *testing.T) {
		te := newFullTestEnv(t)
		registerGuest(t, te, "e-closed")
		te.srv.Close()
		resp, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "e-closed"})
		if status.Code(err) != codes.Unavailable || !strings.Contains(status.Convert(err).Message(), "server is closed") {
			t.Fatalf("ProbeEnvironment after Close = (%+v, %v), want Unavailable (server is closed)", resp, err)
		}
	})

	t.Run("rejected_client_certificate", func(t *testing.T) {
		ca := testcerts.NewAuthority(t, "test podcert")
		serverTLS := &tls.Config{
			Certificates:          []tls.Certificate{ca.Server(t, "atenet-router.ate-system.svc")},
			ClientAuth:            tls.RequireAndVerifyClientCert,
			ClientCAs:             ca.Pool(),
			VerifyPeerCertificate: testcerts.Allow(routertls.SPIFFEID("ate-env", "someone-else")),
		}
		dir := t.TempDir()
		id := routertls.SPIFFEID("ate-env", "ate-env-api")
		clientTLS, err := routertls.Options{
			CredentialBundleFile: testcerts.WriteFile(t, dir, "bundle.pem", ca.ClientBundle(t, id)),
			TrustBundleFile:      testcerts.WriteFile(t, dir, "trust.pem", ca.PEM),
			ServerName:           "atenet-router.ate-system.svc",
		}.Config()
		if err != nil {
			t.Fatal(err)
		}
		te := newFullTestEnvTLS(t, serverTLS, clientTLS)
		te.srv.RouterIdentity = id
		registerGuest(t, te, "cert-reject")

		start := time.Now()
		resp, err := te.envClient.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: "cert-reject"})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("ProbeEnvironment with rejected cert = (%+v, %v), want FailedPrecondition", resp, err)
		}
		if msg := status.Convert(err).Message(); !strings.Contains(msg, id) || !strings.Contains(msg, "ATE_INGRESS_ALLOWED_SPIFFE_IDS") {
			t.Errorf("message %q should name SPIFFE ID and allow-list setting", msg)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Errorf("took %s; rejected certificate must fail at once without spending ProbeRunningBudget", elapsed)
		}
	})
}
