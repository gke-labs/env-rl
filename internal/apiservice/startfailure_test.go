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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const noRoom = "actor ate-env/%s unavailable: no worker has room for the actor"

// doesNotFit is the router's answer for an actor that is larger than each
// eligible worker (Substrate v1.1.0 and newer).
const doesNotFit = "actor ate-env/%s unavailable: the actor is larger than every eligible worker"

// routerFull makes the fake router answer every gRPC request to an actor
// that is not running the way the real router does while the scheduler
// cannot place it.
func routerFull(te *testEnv) {
	te.router.NotRunningBody = func(id string) string {
		return strings.Replace(noRoom, "%s", id, 1)
	}
}

func startFailure(md metadata.MD) string {
	if v := md.Get(apiservice.StartFailureKey); len(v) > 0 {
		return v[0]
	}
	return ""
}

// A crash fails the call at once with the control plane's crash reason, not
// the probe's transport error, and marks the trailers so a client can retry
// on a fresh environment.
func TestCrashedWhileWakingCarriesTheCrashReason(t *testing.T) {
	te := newFullTestEnv(t)
	envCtx := registerGuest(t, te, "crash-reason")
	te.control.Crash("crash-reason", "assigned worker is draining")

	var trailer metadata.MD
	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code %v (%v), want FailedPrecondition", status.Code(err), err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "crashed while waking: assigned worker is draining") {
		t.Errorf("message %q should carry the crash reason", msg)
	}
	if got := startFailure(trailer); got != apiservice.StartFailureCrashed {
		t.Errorf("trailer %s = %q, want %q", apiservice.StartFailureKey, got, apiservice.StartFailureCrashed)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("took %s; a crash must not wait out the wake budget", elapsed)
	}
}

// A streaming call carries the same trailer.
func TestCrashedWhileWakingMarksStreamingTrailers(t *testing.T) {
	te := newFullTestEnv(t)
	envCtx := registerGuest(t, te, "crash-stream")
	te.control.Crash("crash-stream", "worker restarted while hosting the actor")

	stream, err := te.fsClient.ReadFile(envCtx, &ateenvv1alpha.ReadFileRequest{Path: "x"})
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if _, err = stream.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Recv: code %v (%v), want FailedPrecondition", status.Code(err), err)
	}
	if got := startFailure(stream.Trailer()); got != apiservice.StartFailureCrashed {
		t.Errorf("trailer = %q, want %q", got, apiservice.StartFailureCrashed)
	}
}

// With a no-capacity grace, a full fleet fails the call with
// ResourceExhausted once the router has said for that long that no worker
// has room, instead of waiting the whole wake budget.
func TestNoCapacityFailsAfterTheGrace(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.WakeNoCapacityGrace = 500 * time.Millisecond
	routerFull(te)
	envCtx := registerGuest(t, te, "full")
	te.control.SetState("full", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	var trailer metadata.MD
	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
	elapsed := time.Since(start)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("code %v (%v), want ResourceExhausted", status.Code(err), err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "no worker has room") {
		t.Errorf("message %q should say why", msg)
	}
	if got := startFailure(trailer); got != apiservice.StartFailureNoCapacity {
		t.Errorf("trailer = %q, want %q", got, apiservice.StartFailureNoCapacity)
	}
	if elapsed < 500*time.Millisecond || elapsed > 3*time.Second {
		t.Errorf("took %s, want about the 500ms grace", elapsed)
	}
}

// The router parks a probe for its parking budget before it answers no-room.
// That wait counts toward the grace, so a park longer than the grace fails
// the call after one probe instead of a second full park.
func TestNoCapacityGraceCountsTheRoutersPark(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.WakeNoCapacityGrace = 300 * time.Millisecond
	var probes atomic.Int32
	te.router.NotRunningBody = func(id string) string {
		probes.Add(1)
		time.Sleep(500 * time.Millisecond) // the router's parking budget
		return strings.Replace(noRoom, "%s", id, 1)
	}
	envCtx := registerGuest(t, te, "full-parked")
	te.control.SetState("full-parked", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("code %v (%v), want ResourceExhausted", status.Code(err), err)
	}
	if n := probes.Load(); n != 1 {
		t.Errorf("%d parked probes, want 1: the first park already exceeds the grace", n)
	}
}

// Without a grace (the default) a full fleet keeps waiting, as before, and
// times out with the wake budget's Unavailable.
func TestNoCapacityWaitsWithoutAGrace(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.WakeBudget = 1500 * time.Millisecond
	routerFull(te)
	envCtx := registerGuest(t, te, "full-default")
	te.control.SetState("full-default", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	var trailer metadata.MD
	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code %v (%v), want Unavailable after the wake budget", status.Code(err), err)
	}
	if elapsed := time.Since(start); elapsed < 1500*time.Millisecond {
		t.Errorf("returned after %s, before the wake budget", elapsed)
	}
	if got := startFailure(trailer); got != "" {
		t.Errorf("a timeout is not a start failure; trailer = %q", got)
	}
}

// Capacity that comes back within the grace lets the call through.
func TestNoCapacityThatClearsWithinTheGraceWakes(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.WakeNoCapacityGrace = 3 * time.Second
	routerFull(te)
	envCtx := registerGuest(t, te, "full-then-room")
	te.control.SetState("full-then-room", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	go func() {
		time.Sleep(700 * time.Millisecond)
		te.control.SetState("full-then-room", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	}()

	if _, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}); err != nil {
		t.Fatalf("StartProcess after room freed up: %v", err)
	}
}

// TestWF25ActorLargerThanEveryWorkerFailsAfterTheGrace checks WF-25: with a
// no-capacity grace, a router that says for that long that the actor is
// larger than every eligible worker fails the call with ResourceExhausted
// and the no-capacity trailer, as a full fleet does.
func TestWF25ActorLargerThanEveryWorkerFailsAfterTheGrace(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.WakeNoCapacityGrace = 500 * time.Millisecond
	te.srv.WakeBudget = 10 * time.Second // a text that does not count fails at this budget
	te.router.NotRunningBody = func(id string) string {
		return strings.Replace(doesNotFit, "%s", id, 1)
	}
	envCtx := registerGuest(t, te, "too-large")
	te.control.SetState("too-large", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	var trailer metadata.MD
	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
	elapsed := time.Since(start)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("code %v (%v), want ResourceExhausted", status.Code(err), err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "the actor is larger than every eligible worker") {
		t.Errorf("message %q should carry the router's reason", msg)
	}
	if got := startFailure(trailer); got != apiservice.StartFailureNoCapacity {
		t.Errorf("trailer = %q, want %q", got, apiservice.StartFailureNoCapacity)
	}
	if elapsed < 500*time.Millisecond || elapsed > 3*time.Second {
		t.Errorf("took %s, want about the 500ms grace", elapsed)
	}
}

// TestWF25BothNoCapacityTextsContinueOneRun checks WF-25: the two router
// texts count toward the same contiguous run, so a router that alternates
// between them still fails the call at the grace.
func TestWF25BothNoCapacityTextsContinueOneRun(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.WakeNoCapacityGrace = time.Second
	te.srv.WakeBudget = 10 * time.Second
	var probes atomic.Int32
	te.router.NotRunningBody = func(id string) string {
		body := noRoom
		if probes.Add(1)%2 == 0 {
			body = doesNotFit
		}
		return strings.Replace(body, "%s", id, 1)
	}
	envCtx := registerGuest(t, te, "mixed")
	te.control.SetState("mixed", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	var trailer metadata.MD
	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
	elapsed := time.Since(start)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("code %v (%v), want ResourceExhausted", status.Code(err), err)
	}
	if got := startFailure(trailer); got != apiservice.StartFailureNoCapacity {
		t.Errorf("trailer = %q, want %q", got, apiservice.StartFailureNoCapacity)
	}
	if n := probes.Load(); n < 2 {
		t.Fatalf("%d probes: the run must hold both texts for this test to mean something", n)
	}
	if elapsed < time.Second || elapsed > 5*time.Second {
		t.Errorf("took %s, want about the 1s grace: a change of text must not restart the run", elapsed)
	}
}

// TestWF25ActorLargerThanEveryWorkerWaitsWithoutAGrace checks WF-25: without
// a grace the answer ends the call like a full fleet, with the wake budget's
// Unavailable and no start-failure trailer.
func TestWF25ActorLargerThanEveryWorkerWaitsWithoutAGrace(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.WakeBudget = 1500 * time.Millisecond
	te.router.NotRunningBody = func(id string) string {
		return strings.Replace(doesNotFit, "%s", id, 1)
	}
	envCtx := registerGuest(t, te, "too-large-default")
	te.control.SetState("too-large-default", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	var trailer metadata.MD
	start := time.Now()
	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code %v (%v), want Unavailable after the wake budget", status.Code(err), err)
	}
	if elapsed := time.Since(start); elapsed < 1500*time.Millisecond {
		t.Errorf("returned after %s, before the wake budget", elapsed)
	}
	if got := startFailure(trailer); got != "" {
		t.Errorf("a timeout is not a start failure; trailer = %q", got)
	}
}

// Other Unavailable answers, such as a guest that is not yet listening, do
// not start the no-capacity clock.
func TestOtherUnavailableAnswersDoNotCountAsNoCapacity(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.WakeNoCapacityGrace = 300 * time.Millisecond
	te.srv.WakeBudget = 1500 * time.Millisecond
	te.router.NotRunningBody = func(id string) string { return "actor ate-env/" + id + " unavailable" }
	envCtx := registerGuest(t, te, "plain-unavailable")
	te.control.SetState("plain-unavailable", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code %v (%v), want the wake budget's Unavailable", status.Code(err), err)
	}
}

// TestWF17RouterCrashedTextFailsFastOnTransientReadError checks WF-17: when the
// router returns Substrate's ACTOR_STATE_CRASHED error text and the follow-up
// actor read fails transiently, unary and streaming calls fail at once with
// FailedPrecondition and the crashed trailer without backing off; non-matching
// router text backs off per WF-5, and non-transient NotFound returns NotFound.
func TestWF17RouterCrashedTextFailsFastOnTransientReadError(t *testing.T) {
	const crashedBody = "actor ate-env/%s unavailable: AssignWorker prerequisite not met for Actor: ate-env/%s (got: ACTOR_STATE_CRASHED, want ACTOR_STATE_SUSPENDED)"

	for _, readCode := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run("unary_"+readCode.String(), func(t *testing.T) {
			te := newFullTestEnv(t)
			te.srv.WakeBudget = 2 * time.Second
			var probes atomic.Int32
			te.router.NotRunningBody = func(id string) string {
				probes.Add(1)
				return strings.ReplaceAll(crashedBody, "%s", id)
			}
			envCtx := registerGuest(t, te, "wf17-unary")
			te.control.SetState("wf17-unary", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
			te.control.FailGets(1, readCode)

			getsBefore := te.control.Gets()
			var trailer metadata.MD
			start := time.Now()
			_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("StartProcess code = %v (%v), want FailedPrecondition", status.Code(err), err)
			}
			if !strings.Contains(status.Convert(err).Message(), "(got: ACTOR_STATE_CRASHED,") {
				t.Errorf("message %q does not carry router crashed text", err)
			}
			if got := startFailure(trailer); got != apiservice.StartFailureCrashed {
				t.Errorf("trailer %s = %q, want %q", apiservice.StartFailureKey, got, apiservice.StartFailureCrashed)
			}
			if probes.Load() != 1 {
				t.Errorf("probes = %d, want 1", probes.Load())
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Errorf("took %s, want fast fail without backoff", elapsed)
			}
		})

		t.Run("stream_"+readCode.String(), func(t *testing.T) {
			te := newFullTestEnv(t)
			te.srv.WakeBudget = 2 * time.Second
			var probes atomic.Int32
			te.router.NotRunningBody = func(id string) string {
				probes.Add(1)
				return strings.ReplaceAll(crashedBody, "%s", id)
			}
			envCtx := registerGuest(t, te, "wf17-stream")
			te.control.SetState("wf17-stream", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
			te.control.FailGets(1, readCode)

			getsBefore := te.control.Gets()
			start := time.Now()
			stream, err := te.fsClient.ReadFile(envCtx, &ateenvv1alpha.ReadFileRequest{Path: "x"})
			if err == nil {
				_, err = stream.Recv()
			}
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("ReadFile code = %v (%v), want FailedPrecondition", status.Code(err), err)
			}
			if !strings.Contains(status.Convert(err).Message(), "(got: ACTOR_STATE_CRASHED,") {
				t.Errorf("message %q does not carry router crashed text", err)
			}
			if got := startFailure(stream.Trailer()); got != apiservice.StartFailureCrashed {
				t.Errorf("trailer %s = %q, want %q", apiservice.StartFailureKey, got, apiservice.StartFailureCrashed)
			}
			if probes.Load() != 1 {
				t.Errorf("probes = %d, want 1", probes.Load())
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Errorf("took %s, want fast fail without backoff", elapsed)
			}
		})
	}

	t.Run("non_matching_router_text_retries_per_wf5", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.WakeBudget = 2 * time.Second
		var probes atomic.Int32
		te.router.NotRunningBody = func(id string) string {
			if probes.Add(1) == 1 {
				te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_RUNNING)
			}
			return "actor ate-env/" + id + " unavailable: upstream connect error"
		}
		envCtx := registerGuest(t, te, "wf17-retry")
		te.control.SetState("wf17-retry", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
		te.control.FailGets(1, codes.Unavailable)

		getsBefore := te.control.Gets()
		var trailer metadata.MD
		_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
		if err != nil {
			t.Fatalf("StartProcess after transient read error: %v", err)
		}
		if got := startFailure(trailer); got != "" {
			t.Errorf("trailer %s = %q, want empty", apiservice.StartFailureKey, got)
		}
		if probes.Load() != 1 {
			t.Errorf("not-running probes = %d, want 1 before RUNNING", probes.Load())
		}
		if got := te.control.Gets() - getsBefore; got != 1 {
			t.Errorf("GetActor calls = %d, want 1", got)
		}
	})

	t.Run("near_miss_router_text_retries_per_wf5", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.WakeBudget = 2 * time.Second
		var probes atomic.Int32
		te.router.NotRunningBody = func(id string) string {
			if probes.Add(1) == 1 {
				te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_RUNNING)
			}
			return "actor ate-env/" + id + " unavailable: ACTOR_STATE_CRASHED"
		}
		envCtx := registerGuest(t, te, "wf17-near-miss")
		te.control.SetState("wf17-near-miss", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
		te.control.FailGets(1, codes.Unavailable)

		getsBefore := te.control.Gets()
		var trailer metadata.MD
		_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
		if err != nil {
			t.Fatalf("StartProcess after near-miss router text: %v", err)
		}
		if got := startFailure(trailer); got != "" {
			t.Errorf("trailer %s = %q, want empty", apiservice.StartFailureKey, got)
		}
		if probes.Load() != 1 {
			t.Errorf("not-running probes = %d, want 1 before RUNNING", probes.Load())
		}
		if got := te.control.Gets() - getsBefore; got != 1 {
			t.Errorf("GetActor calls = %d, want 1", got)
		}
	})

	t.Run("permission_denied_read_propagates", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.WakeBudget = 2 * time.Second
		var probes atomic.Int32
		te.router.NotRunningBody = func(id string) string {
			probes.Add(1)
			return strings.ReplaceAll(crashedBody, "%s", id)
		}
		envCtx := registerGuest(t, te, "wf17-perm")
		te.control.SetState("wf17-perm", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
		te.control.FailGets(1, codes.PermissionDenied)

		getsBefore := te.control.Gets()
		var trailer metadata.MD
		_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("StartProcess code = %v (%v), want PermissionDenied", status.Code(err), err)
		}
		if got := startFailure(trailer); got != "" {
			t.Errorf("trailer %s = %q, want empty", apiservice.StartFailureKey, got)
		}
		if probes.Load() != 1 {
			t.Errorf("probes = %d, want 1", probes.Load())
		}
		if got := te.control.Gets() - getsBefore; got != 1 {
			t.Errorf("GetActor calls = %d, want 1", got)
		}
	})

	t.Run("not_found_read_returns_not_found", func(t *testing.T) {
		te := newFullTestEnv(t)
		te.srv.WakeBudget = 2 * time.Second
		var probes atomic.Int32
		te.router.NotRunningBody = func(id string) string {
			probes.Add(1)
			return strings.ReplaceAll(crashedBody, "%s", id)
		}
		envCtx := registerGuest(t, te, "wf17-notfound")
		if _, err := te.control.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{
			Actor: &ateapipb.ObjectRef{Atespace: apiservice.DefaultAtespace, Name: "wf17-notfound"},
		}); err != nil {
			t.Fatalf("DeleteActor: %v", err)
		}

		var trailer metadata.MD
		_, err := te.procClient.StartProcess(envCtx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}}, grpc.Trailer(&trailer))
		if status.Code(err) != codes.NotFound {
			t.Fatalf("StartProcess code = %v (%v), want NotFound", status.Code(err), err)
		}
		if got := startFailure(trailer); got != "" {
			t.Errorf("trailer %s = %q, want empty", apiservice.StartFailureKey, got)
		}
		if probes.Load() != 1 {
			t.Errorf("probes = %d, want 1", probes.Load())
		}
	})
}
