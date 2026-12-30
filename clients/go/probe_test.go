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

package env_test

import (
	"context"
	"encoding/hex"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gke-labs/env-rl/clients/go"
	"github.com/gke-labs/env-rl/guest"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type probeEnvStub struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	fn func(ctx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error)
}

func (s *probeEnvStub) ProbeEnvironment(ctx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
	if s.fn == nil {
		return s.UnimplementedEnvironmentServiceServer.ProbeEnvironment(ctx, req)
	}
	return s.fn(ctx, req)
}

func newStubClient(t *testing.T, svc ateenvv1alpha.EnvironmentServiceServer) *env.Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	gs := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(gs, svc)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	c, err := env.NewClient(env.ClientOptions{Endpoint: lis.Addr().String()})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestAE28Probe checks AE-28 for the Go client: Client.Probe and Env.Probe
// return status, crash_reason, guest, uid, and guest_boot_id of
// ProbeEnvironment, map errors, and surface Unimplemented from an older server.
func TestAE28Probe(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()

	e := f.create(t, "probe-ok")
	gotClient, err := f.client.Probe(ctx, e.Atespace(), e.ID())
	if err != nil {
		t.Fatalf("Client.Probe: %v", err)
	}
	gotEnv, err := e.Probe(ctx)
	if err != nil {
		t.Fatalf("Env.Probe: %v", err)
	}
	if !proto.Equal(gotClient, gotEnv) {
		t.Errorf("Env.Probe = %+v, Client.Probe = %+v", gotEnv, gotClient)
	}
	if gotEnv.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
		t.Errorf("status = %v, want RUNNING", gotEnv.GetStatus())
	}
	if gotEnv.GetCrashReason() != "" {
		t.Errorf("crash_reason = %q, want empty", gotEnv.GetCrashReason())
	}
	if gotEnv.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE {
		t.Errorf("guest = %v, want REACHABLE", gotEnv.GetGuest())
	}
	if gotEnv.GetUid() == "" {
		t.Errorf("uid is empty")
	}
	if raw, err := hex.DecodeString(gotEnv.GetGuestBootId()); err != nil || len(raw) != 16 {
		t.Errorf("guest_boot_id = %q, want 16 random bytes in hex", gotEnv.GetGuestBootId())
	}

	// Crashed environment returns crash_reason and GUEST_PROBE_NOT_PROBED.
	f.control.Crash("probe-ok", "oom killed")
	crashed, err := e.Probe(ctx)
	if err != nil {
		t.Fatalf("Env.Probe(crashed): %v", err)
	}
	if crashed.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED ||
		crashed.GetCrashReason() != "oom killed" ||
		crashed.GetGuest() != ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED ||
		crashed.GetUid() != gotEnv.GetUid() ||
		crashed.GetGuestBootId() != "" {
		t.Errorf("crashed probe = %+v", crashed)
	}

	// Missing environment wraps ErrNotFound; missing id wraps ErrInvalidArgument.
	if _, err := f.client.Probe(ctx, e.Atespace(), "missing"); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("Probe(missing) = %v, want ErrNotFound", err)
	}
	if _, err := f.client.Probe(ctx, e.Atespace(), ""); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("Probe(empty id) = %v, want ErrInvalidArgument", err)
	}

	// Older server without ProbeEnvironment returns Unimplemented.
	oldClient := newStubClient(t, &probeEnvStub{})
	if _, err := oldClient.Probe(ctx, "ate-env", "e1"); status.Code(err) != codes.Unimplemented {
		t.Errorf("Probe on older server = %v, want Unimplemented", err)
	}
	if _, err := oldClient.Env("ate-env", "e1").Probe(ctx); status.Code(err) != codes.Unimplemented {
		t.Errorf("Env.Probe on older server = %v, want Unimplemented", err)
	}
}

// TestAE29IsAlive checks AE-29 for the Go client: Env keeps the first non-empty
// uid and guest boot ID seen across Probe and IsAlive, answers false for
// CRASHED, DELETING, NotFound, GUEST_PROBE_UNREACHABLE, or changed identity,
// answers true for all other statuses/guest states (including SUSPENDED,
// PAUSED, RESUMING, SUSPENDING, UNSPECIFIED, GUEST_PROBE_UNSPECIFIED), ignores
// empty uid/boot ID on either side, and returns other probe errors.
func TestAE29IsAlive(t *testing.T) {
	ctx := t.Context()

	var (
		mu      sync.Mutex
		next    *ateenvv1alpha.ProbeEnvironmentResponse
		nextErr error
	)
	set := func(resp *ateenvv1alpha.ProbeEnvironmentResponse, err error) {
		mu.Lock()
		next, nextErr = resp, err
		mu.Unlock()
	}
	client := newStubClient(t, &probeEnvStub{
		fn: func(ctx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
			mu.Lock()
			r, err := next, nextErr
			mu.Unlock()
			if err != nil {
				return nil, err
			}
			return proto.Clone(r).(*ateenvv1alpha.ProbeEnvironmentResponse), nil
		},
	})

	// All alive states return true without changing identity.
	aliveCases := []struct {
		name  string
		st    ateenvv1alpha.EnvironmentStatus
		guest ateenvv1alpha.GuestProbe
	}{
		{"running_reachable", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE},
		{"resuming", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RESUMING, ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED},
		{"suspending", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDING, ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED},
		{"suspended", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED},
		{"paused", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSED, ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED},
		{"unspecified", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED, ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED},
		{"guest_unspecified", ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, ateenvv1alpha.GuestProbe_GUEST_PROBE_UNSPECIFIED},
	}
	for _, tc := range aliveCases {
		e := client.Env("ate-env", "alive-"+tc.name)
		set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: tc.st, Guest: tc.guest, Uid: "u1"}, nil)
		alive, err := e.IsAlive(ctx)
		if err != nil || !alive {
			t.Errorf("%s: IsAlive = (%v, %v), want (true, nil)", tc.name, alive, err)
		}
	}

	// Dead states return false, nil.
	deadCases := []struct {
		name string
		resp *ateenvv1alpha.ProbeEnvironmentResponse
		err  error
	}{
		{"crashed", &ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED, Uid: "u1"}, nil},
		{"deleting", &ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED, Uid: "u1"}, nil},
		{"unreachable", &ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE, Uid: "u1"}, nil},
		{"not_found", nil, status.Error(codes.NotFound, "missing")},
	}
	for _, tc := range deadCases {
		e := client.Env("ate-env", "dead-"+tc.name)
		set(tc.resp, tc.err)
		alive, err := e.IsAlive(ctx)
		if err != nil || alive {
			t.Errorf("%s: IsAlive = (%v, %v), want (false, nil)", tc.name, alive, err)
		}
	}

	// Other errors are returned and never answered as false.
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.PermissionDenied, codes.Unimplemented, codes.Internal} {
		e := client.Env("ate-env", "err-"+code.String())
		set(nil, status.Error(code, "boom"))
		alive, err := e.IsAlive(ctx)
		if alive || status.Code(err) != code {
			t.Errorf("error %v: IsAlive = (%v, %v), want (false, %v)", code, alive, err, code)
		}
	}

	// Identity tracking: Env.Probe records first uid (suspended, empty boot ID),
	// then first non-empty boot ID when running; empty on either side is not compared.
	e := client.Env("ate-env", "ident-env")
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED, Uid: "", GuestBootId: ""}, nil)
	if _, err := e.Probe(ctx); err != nil {
		t.Fatalf("Probe(empty): %v", err)
	}
	// First non-empty uid recorded via Probe while suspended (boot ID still empty).
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED, Uid: "uid-1", GuestBootId: ""}, nil)
	if _, err := e.Probe(ctx); err != nil {
		t.Fatalf("Probe(uid-1): %v", err)
	}
	// Empty uid on a later response is not compared against kept uid-1, and does
	// NOT latch guest_boot_id while uid-1 is kept (AE-29).
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "", GuestBootId: "boot-unknown"}, nil)
	if alive, err := e.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive(empty uid, unlatched boot-unknown) = (%v, %v), want (true, nil)", alive, err)
	}
	// Matching uid-1 now latches boot-1 (proving boot-unknown was not latched).
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "uid-1", GuestBootId: "boot-1"}, nil)
	if alive, err := e.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive(uid-1, first latched boot-1) = (%v, %v), want (true, nil)", alive, err)
	}
	// Empty boot ID (e.g. suspended) is not compared against kept boot-1.
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED, Uid: "uid-1", GuestBootId: ""}, nil)
	if alive, err := e.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive(suspended, empty boot) = (%v, %v), want (true, nil)", alive, err)
	}
	// Same uid and same boot ID -> alive.
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "uid-1", GuestBootId: "boot-1"}, nil)
	if alive, err := e.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive(same identity) = (%v, %v), want (true, nil)", alive, err)
	}
	// Different boot ID (including previously seen boot-unknown) -> false (restarted).
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "uid-1", GuestBootId: "boot-unknown"}, nil)
	if alive, err := e.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive(unlatched boot-unknown after boot-1) = (%v, %v), want (false, nil)", alive, err)
	}
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "uid-1", GuestBootId: "boot-2"}, nil)
	if alive, err := e.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive(changed boot) = (%v, %v), want (false, nil)", alive, err)
	}
	// When no uid is kept yet, a response with empty uid still latches guest_boot_id.
	eBootOnly := client.Env("ate-env", "ident-boot-only")
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "", GuestBootId: "boot-a"}, nil)
	if alive, err := eBootOnly.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive(no uid, boot-a) = (%v, %v), want (true, nil)", alive, err)
	}
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "", GuestBootId: "boot-b"}, nil)
	if alive, err := eBootOnly.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive(no uid, boot-b after boot-a) = (%v, %v), want (false, nil)", alive, err)
	}
	// Different uid -> false (replaced), and kept identity stays uid-1/boot-1.
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "uid-2", GuestBootId: "boot-1"}, nil)
	if alive, err := e.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive(changed uid) = (%v, %v), want (false, nil)", alive, err)
	}

	// Env.Probe records first non-empty uid and guest_boot_id, and later
	// Env.Probe calls with a different uid or guest_boot_id do not overwrite
	// the kept identity.
	eProbeBoot := client.Env("ate-env", "ident-probe-boot")
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "p-uid-1", GuestBootId: "p-boot-1"}, nil)
	if _, err := eProbeBoot.Probe(ctx); err != nil {
		t.Fatalf("Probe(first boot): %v", err)
	}
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "p-uid-1", GuestBootId: "p-boot-2"}, nil)
	if _, err := eProbeBoot.Probe(ctx); err != nil {
		t.Fatalf("Probe(second boot): %v", err)
	}
	if alive, err := eProbeBoot.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive after Probe saw changed boot ID = (%v, %v), want (false, nil)", alive, err)
	}
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "p-uid-1", GuestBootId: "p-boot-1"}, nil)
	if alive, err := eProbeBoot.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive with original boot ID = (%v, %v), want (true, nil)", alive, err)
	}

	eProbeUID := client.Env("ate-env", "ident-probe-uid")
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "p-uid-a", GuestBootId: "p-boot-a"}, nil)
	if _, err := eProbeUID.Probe(ctx); err != nil {
		t.Fatalf("Probe(first uid): %v", err)
	}
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "p-uid-b", GuestBootId: "p-boot-a"}, nil)
	if _, err := eProbeUID.Probe(ctx); err != nil {
		t.Fatalf("Probe(second uid): %v", err)
	}
	if alive, err := eProbeUID.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive after Probe saw changed uid = (%v, %v), want (false, nil)", alive, err)
	}
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "p-uid-a", GuestBootId: "p-boot-a"}, nil)
	if alive, err := eProbeUID.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive with original uid = (%v, %v), want (true, nil)", alive, err)
	}

	// Replacement after SUSPENDED (AE-29): initial SUSPENDED probe records uid
	// only (empty guest_boot_id). A subsequent RUNNING probe from a replaced
	// sandbox with a different uid returns false and does not record the
	// replacement's guest_boot_id.
	eReplAfterSuspend := client.Env("ate-env", "ident-repl-after-suspend")
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED, Uid: "orig-uid", GuestBootId: ""}, nil)
	if alive, err := eReplAfterSuspend.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive(initial suspended) = (%v, %v), want (true, nil)", alive, err)
	}
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "repl-uid", GuestBootId: "repl-boot"}, nil)
	if alive, err := eReplAfterSuspend.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive(replaced after suspended) = (%v, %v), want (false, nil)", alive, err)
	}
	// Original uid with its own boot ID still records orig-boot (proving repl-boot was not kept).
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "orig-uid", GuestBootId: "orig-boot"}, nil)
	if alive, err := eReplAfterSuspend.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("IsAlive(original uid after ignored repl-boot) = (%v, %v), want (true, nil)", alive, err)
	}
	// Now orig-boot is kept, so repl-boot under orig-uid mismatches.
	set(&ateenvv1alpha.ProbeEnvironmentResponse{Status: ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING, Guest: ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE, Uid: "orig-uid", GuestBootId: "repl-boot"}, nil)
	if alive, err := eReplAfterSuspend.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive(mismatched boot after orig-boot recorded) = (%v, %v), want (false, nil)", alive, err)
	}

	// End-to-end against real stack: delete+recreate changes UID, new guest changes boot ID.
	f := newFixture(t)
	eLive := f.create(t, "e2e-live")
	if alive, err := eLive.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("initial IsAlive = (%v, %v), want (true, nil)", alive, err)
	}
	// Swap guest server to simulate cold boot with same actor UID.
	newGuest, cleanup, err := guest.NewServer(guest.Config{Workspace: t.TempDir(), EnableProcess: true})
	if err != nil {
		t.Fatalf("guest.NewServer: %v", err)
	}
	t.Cleanup(cleanup)
	f.router.Register("e2e-live", newGuest)
	if alive, err := eLive.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive after guest restart = (%v, %v), want (false, nil)", alive, err)
	}

	// Delete and recreate under the same ID -> new UID -> IsAlive is false.
	eReplace := f.create(t, "e2e-replace")
	f.control.SetState("e2e-replace", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	if alive, err := eReplace.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("initial suspended IsAlive = (%v, %v), want (true, nil)", alive, err)
	}
	if err := eReplace.Delete(ctx); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e2e-replace", Atespace: eReplace.Atespace()}); err != nil {
		t.Fatalf("re-Create: %v", err)
	}
	f.control.SetState("e2e-replace", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	if alive, err := eReplace.IsAlive(ctx); err != nil || alive {
		t.Fatalf("IsAlive after delete+recreate = (%v, %v), want (false, nil)", alive, err)
	}
}

// TestAE29IsAliveConcurrent checks AE-29: concurrent Probe and IsAlive calls on
// one Env are race-free and keep a single first identity.
func TestAE29IsAliveConcurrent(t *testing.T) {
	ctx := t.Context()

	var seq atomic.Int32
	client := newStubClient(t, &probeEnvStub{
		fn: func(ctx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
			n := seq.Add(1)
			uid := "uid-1"
			boot := "boot-1"
			if n%5 == 0 {
				boot = "boot-2"
			}
			return &ateenvv1alpha.ProbeEnvironmentResponse{
				Status:      ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
				Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE,
				Uid:         uid,
				GuestBootId: boot,
			}, nil
		},
	})

	e := client.Env("ate-env", "concurrent-env")
	// Seed first identity so boot-1 is guaranteed first, then hammer concurrently.
	if alive, err := e.IsAlive(ctx); err != nil || !alive {
		t.Fatalf("seed IsAlive = (%v, %v), want (true, nil)", alive, err)
	}

	const workers = 16
	const iters = 10
	var (
		wg          sync.WaitGroup
		sawFalse    atomic.Int32
		sawTrue     atomic.Int32
		errRecorded atomic.Pointer[error]
	)
	for i := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := range iters {
				if (worker+j)%3 == 0 {
					if _, err := e.Probe(ctx); err != nil {
						errRecorded.CompareAndSwap(nil, &err)
					}
					continue
				}
				alive, err := e.IsAlive(ctx)
				if err != nil {
					errRecorded.CompareAndSwap(nil, &err)
					continue
				}
				if alive {
					sawTrue.Add(1)
				} else {
					sawFalse.Add(1)
				}
			}
		}(i)
	}
	wg.Wait()

	if ep := errRecorded.Load(); ep != nil {
		t.Fatalf("concurrent Probe/IsAlive error: %v", *ep)
	}
	if sawTrue.Load() == 0 || sawFalse.Load() == 0 {
		t.Errorf("sawTrue=%d, sawFalse=%d; expected both matching and mismatched answers", sawTrue.Load(), sawFalse.Load())
	}

	// Cold-start concurrent race: no prior Probe/IsAlive before goroutines run.
	coldClient := newStubClient(t, &probeEnvStub{
		fn: func(ctx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
			return &ateenvv1alpha.ProbeEnvironmentResponse{
				Status:      ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING,
				Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE,
				Uid:         "cold-uid",
				GuestBootId: "cold-boot",
			}, nil
		},
	})
	eCold := coldClient.Env("ate-env", "cold-concurrent")
	var coldWG sync.WaitGroup
	var coldErr atomic.Pointer[error]
	for i := range workers {
		coldWG.Add(1)
		go func(worker int) {
			defer coldWG.Done()
			if worker%2 == 0 {
				if _, err := eCold.Probe(ctx); err != nil {
					coldErr.CompareAndSwap(nil, &err)
				}
				return
			}
			alive, err := eCold.IsAlive(ctx)
			if err != nil {
				coldErr.CompareAndSwap(nil, &err)
			} else if !alive {
				e := errors.New("cold concurrent IsAlive returned false")
				coldErr.CompareAndSwap(nil, &e)
			}
		}(i)
	}
	coldWG.Wait()
	if ep := coldErr.Load(); ep != nil {
		t.Fatalf("cold concurrent Probe/IsAlive error: %v", *ep)
	}
}
