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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/guest"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/internaltest/testcerts"
	"github.com/agent-substrate/env/internal/routertls"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// registerGuest creates an environment and serves a real guest for it on the
// fake router, returning the metadata context that addresses it.
func registerGuest(t *testing.T, te *testEnv, id string) context.Context {
	t.Helper()
	ctx := context.Background()
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	srv, cleanup, err := guest.NewServer(guest.Config{Workspace: t.TempDir(), EnableProcess: true, EnableFileSystem: true})
	if err != nil {
		t.Fatalf("guest.NewServer: %v", err)
	}
	t.Cleanup(cleanup)
	te.router.Register(id, srv)
	return metadata.AppendToOutgoingContext(ctx, "x-env-id", id, "x-env-atespace", apiservice.DefaultAtespace)
}

// A guest call made while the environment is still suspended is held until
// the environment is running, instead of failing with the router's 503.
func TestGuestCallWaitsForWake(t *testing.T) {
	te := newFullTestEnv(t)
	envCtx := registerGuest(t, te, "wake-test")
	te.control.SetState("wake-test", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	// The fake router has no resume path of its own; stand in for it.
	go func() {
		time.Sleep(600 * time.Millisecond)
		te.control.SetState("wake-test", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	}()

	start := time.Now()
	proc, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "echo awake"}})
	if err != nil {
		t.Fatalf("StartProcess while suspended: %v", err)
	}
	if proc.GetProcessId() == "" {
		t.Fatal("StartProcess returned no process id")
	}
	if elapsed := time.Since(start); elapsed < 500*time.Millisecond {
		t.Errorf("call returned after %s, before the environment was running", elapsed)
	}
}

// A router whose allow-list lacks the API's SPIFFE ID rejects the client
// certificate after the handshake. That is a deployment error, not a sleeping
// environment: the call fails at once, naming the ID and the setting, instead
// of waiting out the wake budget as it would for any other Unavailable.
func TestGuestCallFailsFastOnRejectedCertificate(t *testing.T) {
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
	envCtx := registerGuest(t, te, "identity-test")
	te.control.SetState("identity-test", ateapipb.ActorState_ACTOR_STATE_RUNNING)

	start := time.Now()
	_, err = te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "true"}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code %v (%v), want FailedPrecondition", status.Code(err), err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, id) || !strings.Contains(msg, "ATE_INGRESS_ALLOWED_SPIFFE_IDS") {
		t.Errorf("message %q should name the API's SPIFFE ID and the allow-list setting", msg)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("took %s to report; the wake budget must not apply", elapsed)
	}
}

// A crashed environment fails the call at once rather than consuming the
// wake budget.
func TestGuestCallFailsFastOnCrash(t *testing.T) {
	te := newFullTestEnv(t)
	envCtx := registerGuest(t, te, "crash-test")
	te.control.SetState("crash-test", ateapipb.ActorState_ACTOR_STATE_CRASHED)

	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "true"}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("StartProcess on a crashed environment: code %v (%v), want FailedPrecondition", status.Code(err), err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("crash took %s to report; the wake budget must not apply", elapsed)
	}
}

// A deleting environment will not wake: the call fails at once with
// NotFound, as the port proxy answers 404 for it.
func TestGuestCallFailsFastOnDeleting(t *testing.T) {
	te := newFullTestEnv(t)
	envCtx := registerGuest(t, te, "deleting-test")
	te.control.SetState("deleting-test", ateapipb.ActorState_ACTOR_STATE_DELETING)

	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "true"}})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("StartProcess on a deleting environment: code %v (%v), want NotFound", status.Code(err), err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("took %s to report; the wake budget must not apply", elapsed)
	}
}

// Wake is the wait of a guest call without the call: it returns once a
// suspended environment's guest answers, fails at once for a crashed or
// deleting one, and ends with its context. The port proxy holds a request on
// it (X-Env-Wake-Wait).
func TestWake(t *testing.T) {
	te := newFullTestEnv(t)
	registerGuest(t, te, "wake-only")
	te.control.SetState("wake-only", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	go func() {
		time.Sleep(600 * time.Millisecond)
		te.control.SetState("wake-only", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	}()
	start := time.Now()
	if err := te.srv.Wake(context.Background(), apiservice.DefaultAtespace, "wake-only"); err != nil {
		t.Fatalf("Wake of a suspended environment: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 500*time.Millisecond {
		t.Errorf("Wake returned after %s, before the environment was running", elapsed)
	}

	for _, tc := range []struct {
		state ateapipb.ActorState
		code  codes.Code
	}{
		{ateapipb.ActorState_ACTOR_STATE_CRASHED, codes.FailedPrecondition},
		{ateapipb.ActorState_ACTOR_STATE_DELETING, codes.NotFound},
	} {
		te.control.SetState("wake-only", tc.state)
		start = time.Now()
		if err := te.srv.Wake(context.Background(), apiservice.DefaultAtespace, "wake-only"); status.Code(err) != tc.code {
			t.Errorf("Wake in %s: code %v (%v), want %v", tc.state, status.Code(err), err, tc.code)
		}
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Errorf("Wake in %s took %s to fail; the wake budget must not apply", tc.state, elapsed)
		}
	}

	te.control.SetState("wake-only", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start = time.Now()
	if err := te.srv.Wake(ctx, apiservice.DefaultAtespace, "wake-only"); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("Wake past its context: code %v (%v), want DeadlineExceeded", status.Code(err), err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("Wake ended %s after a 300 ms context", elapsed)
	}
}

// An environment that stays suspended past the wake budget fails with
// Unavailable, naming the state and the attempt count.
func TestGuestCallFailsWhenWakeBudgetExpires(t *testing.T) {
	te := newFullTestEnv(t)
	envCtx := registerGuest(t, te, "budget-test")
	te.control.SetState("budget-test", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	te.srv.WakeBudget = 1500 * time.Millisecond

	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "true"}})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code %v (%v), want Unavailable", status.Code(err), err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "did not answer within") || !strings.Contains(msg, "SUSPENDED") {
		t.Errorf("message %q should name the budget and the state", msg)
	}
	if elapsed := time.Since(start); elapsed < 1400*time.Millisecond || elapsed > 6*time.Second {
		t.Errorf("gave up after %s, want about the 1.5 s budget", elapsed)
	}
}

// An environment the control plane reports RUNNING, whose guest the router
// still cannot reach, fails after the shorter running budget rather than
// holding the call for the full wake budget.
func TestGuestCallCapsWaitWhenRunning(t *testing.T) {
	te := newFullTestEnv(t)
	envCtx := registerGuest(t, te, "running-test")
	te.control.SetState("running-test", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	te.router.Running = func(string) bool { return false } // path down: 503 regardless of state
	te.srv.WakeBudget = time.Minute
	te.srv.WakeRunningBudget = time.Second

	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "true"}})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code %v (%v), want Unavailable", status.Code(err), err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "RUNNING") {
		t.Errorf("message %q should name the RUNNING state", msg)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("waited %s; the running budget (1 s) must apply, not the wake budget (1 min)", elapsed)
	}
}

// A wake whose suspended phase outlasts the running budget must still get
// the running budget once the actor is RUNNING: the guest listens a moment
// after the state flips.
func TestGuestCallRunningBudgetStartsAtRunning(t *testing.T) {
	te := newFullTestEnv(t)
	envCtx := registerGuest(t, te, "late-running-test")
	te.control.SetState("late-running-test", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	te.srv.WakeBudget = time.Minute
	te.srv.WakeRunningBudget = 3 * time.Second

	start := time.Now()
	flip := start.Add(2500 * time.Millisecond)   // the control plane reports RUNNING; the next attempt is at ~3.0 s
	listen := start.Add(4500 * time.Millisecond) // the guest answers 2 s later, inside the 3 s running budget
	te.router.Running = func(string) bool { return time.Now().After(listen) }
	go func() {
		time.Sleep(time.Until(flip))
		te.control.SetState("late-running-test", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	}()

	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "true"}})
	if err != nil {
		t.Fatalf("StartProcess after a 2.5 s suspended phase and a 2 s listen lag: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 4400*time.Millisecond {
		t.Errorf("call returned after %s, before the guest was listening", elapsed)
	}
}

func assignWorkerRouterBody(id, state string) string {
	return "actor ate-env/" + id + " unavailable: AssignWorker prerequisite not met for Actor: ate-env/" + id +
		" (got: ACTOR_STATE_" + state + ", want ACTOR_STATE_SUSPENDED)"
}

// TestWF19StartProcessRetriesTransientAssignWorkerUnavailable checks WF-19:
// when ReactiveWake is off, StartProcess retries bounded pre-guest router
// "AssignWorker prerequisite not met" errors with backoff and delivers the
// command to the guest strictly once once the race clears.
func TestWF19StartProcessRetriesTransientAssignWorkerUnavailable(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.ReactiveWake = false
	envCtx := registerGuest(t, te, "assign-race")
	te.control.SetState("assign-race", ateapipb.ActorState_ACTOR_STATE_RUNNING)

	// guestSession probes once before each StartProcess attempt; fail the
	// StartProcess calls on attempts 1 and 2, succeed on attempt 3.
	var calls atomic.Int32
	te.router.NotRunningBody = func(string) string {
		return assignWorkerRouterBody("assign-race", "SUSPENDING")
	}
	te.router.Running = func(string) bool {
		n := calls.Add(1)
		// Probe calls are odd (1, 3, 5); StartProcess calls are even (2, 4, 6).
		return n%2 == 1 || n >= 6
	}

	start := time.Now()
	proc, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "echo ok"}})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("StartProcess should succeed after transient AssignWorker races: %v", err)
	}
	if proc.GetProcessId() == "" {
		t.Fatal("StartProcess returned empty process id")
	}
	if got := calls.Load(); got != 6 {
		t.Errorf("router checks = %d, want 6 (3 probe + 3 StartProcess attempts)", got)
	}
	if _, got := te.router.GuestRequests("/ateenv.v1alpha.ProcessService/StartProcess"); got != 1 {
		t.Errorf("guest StartProcess deliveries = %d, want 1", got)
	}
	// Two retries sleep at least 25ms + 50ms = 75ms (minimum of [0.5x, 1.5x) jitter).
	if elapsed < 70*time.Millisecond {
		t.Errorf("elapsed = %s, want >= 70ms (expected backoff between retries)", elapsed)
	}
}

// TestWF19StartProcessAssignWorkerRetryBoundsAndFilter checks WF-19 bounds,
// error filtering, guest-trailer safety check, and context cancellation.
func TestWF19StartProcessAssignWorkerRetryBoundsAndFilter(t *testing.T) {
	t.Run("stops after max retries", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.ReactiveWake = false
		envCtx := registerGuest(t, te, "assign-stuck")
		te.control.SetState("assign-stuck", ateapipb.ActorState_ACTOR_STATE_RUNNING)

		var calls atomic.Int32
		te.router.NotRunningBody = func(string) string {
			return assignWorkerRouterBody("assign-stuck", "SUSPENDING")
		}
		te.router.Running = func(string) bool {
			// Probes (odd calls) succeed; every StartProcess (even call) hits AssignWorker error.
			return calls.Add(1)%2 == 1
		}

		start := time.Now()
		_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
		elapsed := time.Since(start)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("code = %v (%v), want Unavailable", status.Code(err), err)
		}
		if !strings.Contains(err.Error(), "AssignWorker prerequisite not met") {
			t.Errorf("final err = %v, want original router AssignWorker text", err)
		}
		if got := calls.Load(); got != 8 {
			t.Errorf("router checks = %d, want 8 (4 probe + 4 StartProcess attempts)", got)
		}
		if _, got := te.router.GuestRequests("/ateenv.v1alpha.ProcessService/StartProcess"); got != 0 {
			t.Errorf("guest StartProcess deliveries = %d, want 0", got)
		}
		// Three retries sleep at least 25ms + 50ms + 100ms = 175ms.
		if elapsed < 170*time.Millisecond {
			t.Errorf("elapsed = %s, want >= 170ms (expected backoff across 3 retries)", elapsed)
		}
	})

	t.Run("does not retry other Unavailable errors", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			body string
		}{
			{name: "connection reset", body: "actor ate-env/other-unavail unavailable: backend connection reset"},
			{name: "different prerequisite", body: "actor ate-env/other-unavail unavailable: MarkSuspending prerequisite not met for Actor: ate-env/other-unavail (got: ACTOR_STATE_RESUMING, want ACTOR_STATE_RUNNING)"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				te := newFullTestEnv(t)
				te.srv.ReactiveWake = false
				envCtx := registerGuest(t, te, "other-unavail")
				te.control.SetState("other-unavail", ateapipb.ActorState_ACTOR_STATE_RUNNING)

				var calls atomic.Int32
				te.router.NotRunningBody = func(string) string { return tc.body }
				te.router.Running = func(string) bool { return calls.Add(1)%2 == 1 }

				_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("code = %v (%v), want Unavailable", status.Code(err), err)
				}
				if got := calls.Load(); got != 2 {
					t.Errorf("router checks = %d, want 2 (1 probe + 1 StartProcess attempt, no retry)", got)
				}
			})
		}
	})

	t.Run("does not retry when guest trailer is present or code is non-Unavailable", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			code codes.Code
			caps bool
		}{
			{name: "guest trailer present", code: codes.Unavailable, caps: true},
			{name: "non-Unavailable code", code: codes.FailedPrecondition, caps: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				te := newFullTestEnv(t)
				te.srv.ReactiveWake = false
				ctx := context.Background()
				envID := "guest-err"
				if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: envID}); err != nil {
					t.Fatalf("CreateEnvironment: %v", err)
				}
				var deliveries atomic.Int32
				stub := &inspectingGuestServer{
					onStart: func(gctx context.Context, _ *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
						deliveries.Add(1)
						if tc.caps {
							_ = grpc.SetTrailer(gctx, metadata.Pairs("x-ate-env-guest-caps", "start-request-id"))
						}
						return nil, status.Error(tc.code, assignWorkerRouterBody(envID, "SUSPENDING"))
					},
				}
				grpcSrv := grpc.NewServer()
				ateenvv1alpha.RegisterProcessServiceServer(grpcSrv, stub)
				t.Cleanup(grpcSrv.Stop)
				te.router.Register(envID, grpcSrv)

				envCtx := metadata.AppendToOutgoingContext(ctx, "x-env-id", envID, "x-env-atespace", "ate-env")
				_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
				if status.Code(err) != tc.code {
					t.Fatalf("code = %v (%v), want %v", status.Code(err), err, tc.code)
				}
				if got := deliveries.Load(); got != 1 {
					t.Errorf("guest StartProcess deliveries = %d, want 1 (must not retry)", got)
				}
			})
		}
	})

	t.Run("stops when caller context cancels during first attempt", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.ReactiveWake = false
		envCtx := registerGuest(t, te, "assign-cancel")
		te.control.SetState("assign-cancel", ateapipb.ActorState_ACTOR_STATE_RUNNING)

		cancelCtx, cancel := context.WithCancel(envCtx)
		defer cancel()

		var calls atomic.Int32
		te.router.NotRunningBody = func(string) string {
			return assignWorkerRouterBody("assign-cancel", "SUSPENDING")
		}
		te.router.Running = func(string) bool {
			n := calls.Add(1)
			if n == 2 {
				// Cancel caller context on the first StartProcess attempt so no retry runs.
				cancel()
				return false
			}
			return true
		}

		_, err := te.procClient.StartProcess(cancelCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
		if status.Code(err) != codes.Canceled {
			t.Fatalf("code = %v (%v), want Canceled", status.Code(err), err)
		}
		if got := calls.Load(); got != 2 {
			t.Errorf("router checks = %d, want 2 (1 probe + 1 StartProcess, no retry after cancel)", got)
		}
	})

	t.Run("stops when caller deadline expires during retry backoff", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.ReactiveWake = false
		te.srv.RouterPoolSize = 1
		envCtx := registerGuest(t, te, "assign-backoff-deadline")
		te.control.SetState("assign-backoff-deadline", ateapipb.ActorState_ACTOR_STATE_RUNNING)

		// Warm the pooled router connection so loopback RPC latency is tiny
		// relative to the 20ms deadline (strictly shorter than the 25ms
		// minimum first retry backoff).
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "warm"})

		var calls atomic.Int32
		te.router.NotRunningBody = func(string) string {
			return assignWorkerRouterBody("assign-backoff-deadline", "SUSPENDING")
		}
		te.router.Running = func(string) bool {
			// Probe (1) succeeds; first StartProcess (2) fails with AssignWorker
			// prerequisite error and enters backoff.
			return calls.Add(1) == 1
		}

		deadlineCtx, cancel := context.WithTimeout(envCtx, 20*time.Millisecond)
		defer cancel()

		_, err := te.procClient.StartProcess(deadlineCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("code = %v (%v), want DeadlineExceeded", status.Code(err), err)
		}
		if got := calls.Load(); got != 2 {
			t.Errorf("router checks = %d, want 2 (1 probe + 1 StartProcess, canceled during backoff)", got)
		}
		if _, got := te.router.GuestRequests("/ateenv.v1alpha.ProcessService/StartProcess"); got != 0 {
			t.Errorf("guest StartProcess deliveries = %d, want 0", got)
		}
	})
}

// TestWF19StartProcessReactiveWakeAssignWorkerRetry checks WF-19 under
// ReactiveWake=true for cold calls (fastPath == false), fast-path current
// guests (with start-request-id), and older guests without start-request-id.
func TestWF19StartProcessReactiveWakeAssignWorkerRetry(t *testing.T) {
	t.Run("cold call retries pre-guest AssignWorker error", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.RouterPoolSize = 2
		te.srv.ReactiveWake = true
		t.Cleanup(te.srv.Close)

		envCtx := registerGuest(t, te, "rw-cold-assign")
		te.control.SetState("rw-cold-assign", ateapipb.ActorState_ACTOR_STATE_RUNNING)

		var calls atomic.Int32
		te.router.NotRunningBody = func(string) string {
			return assignWorkerRouterBody("rw-cold-assign", "SUSPENDING")
		}
		te.router.Running = func(string) bool {
			n := calls.Add(1)
			// Cold probe (1) succeeds, first StartProcess (2) hits AssignWorker,
			// forced wake probe (3) and second StartProcess (4) succeed.
			return n != 2
		}

		proc, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sh", "-c", "echo ok"}})
		if err != nil {
			t.Fatalf("cold StartProcess under ReactiveWake should retry AssignWorker error: %v", err)
		}
		if proc.GetProcessId() == "" {
			t.Fatal("StartProcess returned empty process id")
		}
		if got := calls.Load(); got != 4 {
			t.Errorf("router checks = %d, want 4", got)
		}
		if _, got := te.router.GuestRequests("/ateenv.v1alpha.ProcessService/StartProcess"); got != 1 {
			t.Errorf("guest StartProcess deliveries = %d, want 1", got)
		}
	})

	t.Run("old guest without start-request-id retries pre-guest AssignWorker error", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.RouterPoolSize = 2
		te.srv.ReactiveWake = true
		t.Cleanup(te.srv.Close)

		ctx := context.Background()
		envID := "rw-old-assign"
		if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: envID}); err != nil {
			t.Fatalf("CreateEnvironment: %v", err)
		}
		te.control.SetState(envID, ateapipb.ActorState_ACTOR_STATE_RUNNING)

		var deliveries atomic.Int32
		oldGuest := &inspectingGuestServer{
			onStart: func(_ context.Context, _ *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
				deliveries.Add(1)
				return &ateenvv1alpha.Process{ProcessId: "p-old-ok"}, nil
			},
		}
		grpcSrv := grpc.NewServer()
		ateenvv1alpha.RegisterProcessServiceServer(grpcSrv, oldGuest)
		t.Cleanup(grpcSrv.Stop)
		te.router.Register(envID, grpcSrv)

		envCtx := metadata.AppendToOutgoingContext(ctx, "x-env-id", envID, "x-env-atespace", "ate-env")
		// Warm awake cache without advertising x-ate-env-guest-caps.
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "ate-env-wake-probe"})

		var calls atomic.Int32
		te.router.NotRunningBody = func(string) string {
			return assignWorkerRouterBody(envID, "SUSPENDING")
		}
		te.router.Running = func(string) bool {
			// Call 1 is the fast-path StartProcess (fails at router before guest);
			// Call 2 is forced wake probe, Call 3 is retried StartProcess.
			return calls.Add(1) != 1
		}

		proc, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
		if err != nil {
			t.Fatalf("old-guest StartProcess under ReactiveWake should retry pre-guest AssignWorker error: %v", err)
		}
		if proc.GetProcessId() != "p-old-ok" {
			t.Errorf("process id = %q, want p-old-ok", proc.GetProcessId())
		}
		if got := deliveries.Load(); got != 1 {
			t.Errorf("old guest StartProcess deliveries = %d, want 1", got)
		}
	})

	t.Run("fast-path current guest caps AssignWorker retries at 4 attempts", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.RouterPoolSize = 2
		te.srv.ReactiveWake = true
		t.Cleanup(te.srv.Close)

		envID := "rw-fast-current-cap"
		envCtx := registerGuest(t, te, envID)
		te.control.SetState(envID, ateapipb.ActorState_ACTOR_STATE_RUNNING)

		// Warm awake cache and record x-ate-env-guest-caps: start-request-id.
		if _, err := te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "warm"}); status.Code(err) != codes.NotFound {
			t.Fatalf("warmup GetProcess = %v, want NotFound", err)
		}
		getsBefore := te.control.Gets()

		var calls atomic.Int32
		te.router.NotRunningBody = func(string) string {
			return assignWorkerRouterBody(envID, "SUSPENDING")
		}
		te.router.Running = func(string) bool {
			// Odd calls (1, 3, 5, 7) are the 4 StartProcess attempts (refused);
			// even calls (2, 4, 6) are the 3 wake probes (succeed).
			return calls.Add(1)%2 == 0
		}

		_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("code = %v (%v), want Unavailable", status.Code(err), err)
		}
		if !strings.Contains(err.Error(), "AssignWorker prerequisite not met") {
			t.Errorf("final err = %v, want router AssignWorker text", err)
		}
		if got := calls.Load(); got != 7 {
			t.Errorf("router checks = %d, want 7 (4 StartProcess attempts + 3 wake probes)", got)
		}
		if _, got := te.router.GuestRequests("/ateenv.v1alpha.ProcessService/StartProcess"); got != 0 {
			t.Errorf("guest StartProcess deliveries = %d, want 0", got)
		}
		if got := te.control.Gets() - getsBefore; got != 1 {
			t.Errorf("control plane GetActor reads = %d, want 1 (initial fast-path check only)", got)
		}
	})

	t.Run("fast-path current guest stops when WF-11 replay carries guest trailer", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.RouterPoolSize = 2
		te.srv.ReactiveWake = true
		t.Cleanup(te.srv.Close)

		ctx := context.Background()
		envID := "rw-fast-replay-trailer"
		if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: envID}); err != nil {
			t.Fatalf("CreateEnvironment: %v", err)
		}
		te.control.SetState(envID, ateapipb.ActorState_ACTOR_STATE_RUNNING)

		var deliveries atomic.Int32
		stub := &inspectingGuestServer{
			onGet: func(gctx context.Context, _ *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
				_ = grpc.SetTrailer(gctx, metadata.Pairs("x-ate-env-guest-caps", "start-request-id"))
				return nil, status.Error(codes.NotFound, "not found")
			},
			onStart: func(gctx context.Context, _ *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
				deliveries.Add(1)
				_ = grpc.SetTrailer(gctx, metadata.Pairs("x-ate-env-guest-caps", "start-request-id"))
				return nil, status.Error(codes.Unavailable, assignWorkerRouterBody(envID, "SUSPENDING"))
			},
		}
		grpcSrv := grpc.NewServer()
		ateenvv1alpha.RegisterProcessServiceServer(grpcSrv, stub)
		t.Cleanup(grpcSrv.Stop)
		te.router.Register(envID, grpcSrv)

		envCtx := metadata.AppendToOutgoingContext(ctx, "x-env-id", envID, "x-env-atespace", "ate-env")
		if _, err := te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "warm"}); status.Code(err) != codes.NotFound {
			t.Fatalf("warmup GetProcess = %v, want NotFound", err)
		}

		var calls atomic.Int32
		te.router.NotRunningBody = func(string) string {
			return assignWorkerRouterBody(envID, "SUSPENDING")
		}
		te.router.Running = func(string) bool {
			// Call 1 is the fast-path StartProcess (refused pre-guest);
			// Call 2 is the WF-11 wake probe; Call 3 is the WF-11 replay StartProcess
			// which reaches the guest and returns Unavailable + guest-caps trailer.
			return calls.Add(1) != 1
		}

		_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("code = %v (%v), want Unavailable", status.Code(err), err)
		}
		if got := deliveries.Load(); got != 1 {
			t.Errorf("guest StartProcess deliveries = %d, want 1 (must not retry replay with guest trailer)", got)
		}
		if got := calls.Load(); got != 3 {
			t.Errorf("router checks = %d, want 3 (fast-path refusal + WF-11 probe + replay)", got)
		}
	})

	t.Run("fast-path old guest stops at 4 attempts with single fast-path actor read", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.RouterPoolSize = 2
		te.srv.ReactiveWake = true
		t.Cleanup(te.srv.Close)

		ctx := context.Background()
		envID := "rw-fast-old-cap"
		if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: envID}); err != nil {
			t.Fatalf("CreateEnvironment: %v", err)
		}
		te.control.SetState(envID, ateapipb.ActorState_ACTOR_STATE_RUNNING)

		var deliveries atomic.Int32
		oldGuest := &inspectingGuestServer{
			onStart: func(_ context.Context, _ *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
				deliveries.Add(1)
				return &ateenvv1alpha.Process{ProcessId: "p-old-ok"}, nil
			},
		}
		grpcSrv := grpc.NewServer()
		ateenvv1alpha.RegisterProcessServiceServer(grpcSrv, oldGuest)
		t.Cleanup(grpcSrv.Stop)
		te.router.Register(envID, grpcSrv)

		envCtx := metadata.AppendToOutgoingContext(ctx, "x-env-id", envID, "x-env-atespace", "ate-env")
		_, _ = te.procClient.GetProcess(envCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: "warm"})
		getsBefore := te.control.Gets()

		var calls atomic.Int32
		te.router.NotRunningBody = func(string) string {
			return assignWorkerRouterBody(envID, "SUSPENDING")
		}
		te.router.Running = func(string) bool {
			// Odd calls (1, 3, 5, 7) are StartProcess attempts (refused);
			// even calls (2, 4, 6) are forced wake probes (succeed).
			return calls.Add(1)%2 == 0
		}

		_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("code = %v (%v), want Unavailable", status.Code(err), err)
		}
		if got := calls.Load(); got != 7 {
			t.Errorf("router checks = %d, want 7 (4 StartProcess attempts + 3 wake probes)", got)
		}
		if got := deliveries.Load(); got != 0 {
			t.Errorf("old guest StartProcess deliveries = %d, want 0", got)
		}
		if got := te.control.Gets() - getsBefore; got != 1 {
			t.Errorf("control plane GetActor reads = %d, want 1 (fastPath cleared after first attempt)", got)
		}
	})
}
