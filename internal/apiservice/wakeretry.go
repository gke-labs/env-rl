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
	"log"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/agent-substrate/env/internal/routertls"
	"github.com/agent-substrate/env/internal/telemetry"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// DefaultWakeBudget bounds how long a guest call waits for an environment
// that the control plane reports as suspended or in transition (resuming,
// pausing, suspending) to wake before the error reaches the caller. The first
// request that reaches the router is what resumes a suspended actor, and the
// router holds that request only for its own parking budget, a few seconds. A
// wake that has to pull the environment's image onto the node or read its
// snapshot across a region takes longer than that: 18 s for a cold image pull
// and 7 s for a 1 GiB snapshot read across regions, measured on GKE. The
// control plane reports RUNNING only after the template's wakeup probe
// passes, so the budget must also cover that probe's timeout: 120 s for a
// template with a sidecar readiness URL (ate-env manifest template
// --wakeup-timeout). A cold restore of a 9 GB image on a node that is
// unpacking other images takes more than two minutes while still making
// progress, so the budget is five minutes: that restore, or the probe
// timeout plus the pull. A crashed or deleted environment still fails at
// once, not after the budget. With reads slower than the cap the state stays
// unknown and the wait ends at WakeBudget; the control-plane crash and running
// fail-fasts do not fire then, unless the router error itself reports
// ACTOR_STATE_CRASHED (WF-17).
const DefaultWakeBudget = 5 * time.Minute

// DefaultWakeRunningBudget bounds the wait when the control plane already
// reports the environment RUNNING but the router still answers Unavailable.
// That has two causes: the guest is not yet listening after a restore, which
// resolves in seconds, or the path to the worker is down, which does not.
// A short budget covers the first without turning the second into a
// two-minute hang per call.
const DefaultWakeRunningBudget = 20 * time.Second

const (
	wakeRetryInitialBackoff = 200 * time.Millisecond
	wakeRetryMaxBackoff     = 2 * time.Second
)

// DefaultWakeStateReadCap bounds one control-plane state read of a wake
// (Server.WakeStateReadCap, which the -wake-state-read-cap flag sets,
// overrides it). The control dial sets
// no keepalive and no per-call timeout, so without the cap a read that hangs
// without an error would hold the wait, with no probe, until the wake
// budget. A read cut at the cap leaves the state unknown, and the wait
// probes again.
const DefaultWakeStateReadCap = 5 * time.Second

// StartFailureKey is the trailing metadata key on a guest call that failed
// because the environment cannot start, so clients can tell that failure
// from any other without parsing the message: retry the work on a fresh
// environment rather than score it. Its value is StartFailureCrashed or
// StartFailureNoCapacity.
const StartFailureKey = "ate-env-start-failure"

const (
	// StartFailureCrashed: the environment is CRASHED (or the router reported
	// ACTOR_STATE_CRASHED while state reads failed transiently) during a wake
	// or fast-path check (FailedPrecondition; the message carries the control
	// plane's crash reason or router error).
	StartFailureCrashed = "crashed"
	// StartFailureNoCapacity: for the whole WakeNoCapacityGrace, no worker
	// had room to run the environment, or the environment was larger than
	// every eligible worker (ResourceExhausted).
	StartFailureNoCapacity = "no-capacity"
)

// routerNoCapacityText is how the atenet router describes a resume that the
// scheduler could not place: it keeps the ResourceExhausted description,
// "no worker has room for the actor", in the 503 body that reaches a gRPC
// caller as an Unavailable message.
const routerNoCapacityText = "no worker has room for the actor"

// routerActorDoesNotFitText is how Substrate v1.1.0 and newer describe a
// resume of an actor that is larger than each eligible worker
// (errActorDoesNotFit in cmd/ateapi/internal/controlapi/workflow_resume.go).
// The control plane returns it as FailedPrecondition, and the router keeps
// the description in its 503 body, as it does for routerNoCapacityText.
// Substrate v1.0.0 answered routerNoCapacityText for that actor.
const routerActorDoesNotFitText = "the actor is larger than every eligible worker"

// routerAssignWorkerPrereqText is the substring emitted by Substrate v1.0.0's
// control plane (cmd/ateapi/internal/controlapi/workflow_resume.go:251) and
// translated into an immediate 503/Unavailable response by the atenet router
// (cmd/atenet/internal/router/ingress/errors.go:114) before forwarding to a
// worker when ResumeActor's AssignWorker step sees an actor state other than
// RUNNING, RESUMING, or SUSPENDED (SUSPENDING, REVERTING, CRASHED, DELETING,
// or UNSPECIFIED).
const routerAssignWorkerPrereqText = "AssignWorker prerequisite not met"

const (
	assignWorkerRetryBaseBackoff = 50 * time.Millisecond
	assignWorkerRetryMaxBackoff  = 400 * time.Millisecond
)

// assignWorkerRetryDelay returns a short exponential backoff with [0.5x, 1.5x)
// jitter for 0-indexed retry attempt so retries do not burn all attempts in a
// few milliseconds when guestSession's probe passes immediately.
func assignWorkerRetryDelay(attempt int) time.Duration {
	base := min(assignWorkerRetryBaseBackoff<<attempt, assignWorkerRetryMaxBackoff)
	return base/2 + rand.N(base)
}

func waitWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return status.FromContextError(ctx.Err()).Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		return nil
	}
}

// routerNoCapacity reports whether err is the router saying that no worker
// has room for the actor: the fleet is full (routerNoCapacityText), or the
// actor is larger than each eligible worker (routerActorDoesNotFitText).
func routerNoCapacity(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, routerNoCapacityText) || strings.Contains(msg, routerActorDoesNotFitText)
}

// routerActorCrashedText is the substring in Substrate's atenet router 503
// message when resuming an actor that is already in ACTOR_STATE_CRASHED.
const routerActorCrashedText = "(got: ACTOR_STATE_CRASHED,"

// routerActorCrashed reports whether err carries routerActorCrashedText.
// Matching this text is not proof of router origin: a guest that returns
// Unavailable with the same substring while the follow-up actor state read
// fails transiently also matches (the shipped guest never emits it; only that
// call fails and nothing is deleted).
func routerActorCrashed(err error) bool {
	return err != nil && strings.Contains(err.Error(), routerActorCrashedText)
}

// crashedError records a crashed create_to_ready observation when pending,
// attaches StartFailureCrashed to the call's trailers, and returns
// FailedPrecondition carrying the control plane's crash reason when set or
// fallbackErr otherwise.
func (s *Server) crashedError(ctx context.Context, atespace, id, detail string, st *ateapipb.ActorStatus, fallbackErr error) error {
	s.finishCreate(atespace, id, telemetry.ReadyStatusCrashed)
	setStartFailure(ctx, StartFailureCrashed)
	if reason := st.GetCrash().GetMessage(); reason != "" {
		return status.Errorf(codes.FailedPrecondition, "environment %s/%s %s: %s", atespace, id, detail, reason)
	}
	if fallbackErr != nil {
		return status.Errorf(codes.FailedPrecondition, "environment %s/%s %s: %v", atespace, id, detail, fallbackErr)
	}
	return status.Errorf(codes.FailedPrecondition, "environment %s/%s %s", atespace, id, detail)
}

// fastPathUnavailableStateErr runs the bounded read-only actor-state check
// after a fast-path Unavailable under ReactiveWake (WF-15). The read timeout
// is capped at WakeStateReadCap (DefaultWakeStateReadCap) and WakeBudget when
// positive. When the actor is CRASHED, it fails at once with
// FailedPrecondition (with the StartFailureCrashed trailer and crash reason
// or routerErr fallback). When the actor is DELETING or GetActor returns
// NotFound, it fails at once with NotFound. If ctx ends during the read, it
// returns ctx's status error. In any other state, or on a transient or other
// control-plane read error while ctx is live, it returns nil so idempotent
// calls wake and retry per WF-11 and non-idempotent calls return routerErr
// without replaying.
func (s *Server) fastPathUnavailableStateErr(ctx context.Context, atespace, id string, routerErr error) error {
	readCap := s.WakeStateReadCap
	if readCap <= 0 {
		readCap = DefaultWakeStateReadCap
	}
	if s.WakeBudget > 0 && s.WakeBudget < readCap {
		readCap = s.WakeBudget
	}
	readCtx, cancel := context.WithTimeout(ctx, readCap)
	st, serr := s.actorStatus(readCtx, atespace, id)
	cancel()
	if serr != nil {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if status.Code(serr) == codes.NotFound {
			return serr
		}
		return nil
	}
	switch st.GetState() {
	case ateapipb.ActorState_ACTOR_STATE_CRASHED:
		return s.crashedError(ctx, atespace, id, "crashed", st, routerErr)
	case ateapipb.ActorState_ACTOR_STATE_DELETING:
		return status.Errorf(codes.NotFound, "environment %s/%s is being deleted", atespace, id)
	default:
		return nil
	}
}

// setStartFailure marks the call's trailers with why the environment cannot
// start. Outside a gRPC handler (no server transport in ctx) it does nothing.
func setStartFailure(ctx context.Context, reason string) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs(StartFailureKey, reason))
}

const wakeProbeProcessID = "ate-env-wake-probe"

// ensureAwake sends a trivial request to the environment's guest over conn
// and repeats it while the router answers Unavailable, which is what an
// expired parking budget and a guest that is not yet listening both look
// like. A Canceled or DeadlineExceeded probe answer also ends the wait,
// returning ctx's status when ctx has ended or the probe error directly. It
// returns when the guest answers any other status, when the actor has
// crashed, when ctx ends, or when a budget is spent: WakeBudget bounds the
// whole wait, and WakeRunningBudget bounds the part of it that starts with
// the first attempt that sees the actor RUNNING, so a long suspended phase
// does not eat the time the guest needs to start listening after the state
// flips. Because the probe is the first request through the router, it is
// also what wakes the actor; the calls that follow on conn find it up. The
// state is read once per attempt, and the backoff caps attempts at roughly
// one per two seconds, so a full four-minute wait costs about 120
// control-plane reads.
//
// Each state read gets at most WakeStateReadCap (DefaultWakeStateReadCap), what is left
// of WakeBudget and, while a run of no-room answers has not yet lasted
// WakeNoCapacityGrace, what is left of the grace, whichever ends first. So a
// slow state read no longer holds the wait past WakeBudget, and no longer
// delays the probe that ends a no-capacity run past the grace; the read after
// that last probe may still take up to the cap. A read that hangs without
// an error is cut at the cap, so the wait probes again instead of sitting
// with no probe until WakeBudget. With reads slower than the cap the state
// stays unknown and the wait ends at WakeBudget; the control-plane crash and
// running fail-fasts do not fire then, unless the router error carries
// ACTOR_STATE_CRASHED (WF-17). A read that runs out of its time, or that
// the control plane answers with a transient error (Unavailable,
// DeadlineExceeded, or ResourceExhausted such as a quota), leaves the state
// unknown, and the wait backs off and probes again within the budget. An
// unknown state keeps a RUNNING run, so the running budget still counts from
// that run's first attempt; otherwise the attempt counts as one outside
// RUNNING, CRASHED and DELETING. The first such read error of a wait is
// logged once. Any other read error, NotFound
// for a deleted environment included, ends the wait with that error.
//
// Two failures end the wait early, because waiting cannot fix them, and mark
// the call's trailers with StartFailureKey: an actor the control plane moved
// to CRASHED (or a router Unavailable carrying ACTOR_STATE_CRASHED when the
// state read fails transiently; FailedPrecondition with the crash reason or
// router error), and, when WakeNoCapacityGrace is set, a router that has
// said for that long that no worker has room for the actor, or that the
// actor is larger than each eligible worker (routerNoCapacity;
// ResourceExhausted). Without the grace both wait the whole WakeBudget, as
// room, or a larger worker, can come.
//
// With Metrics set, a wait (a first probe that found the guest unreachable)
// is observed in ate_env_api_wake_wait_seconds with its outcome, and the
// guest's first answer after CreateEnvironment ends create_to_ready.
func (s *Server) ensureAwake(ctx context.Context, conn *grpc.ClientConn, atespace, id string) error {
	client := ateenvv1alpha.NewProcessServiceClient(conn)
	probe := func(ctx context.Context) error {
		_, err := client.GetProcess(ctx, &ateenvv1alpha.GetProcessRequest{ProcessId: wakeProbeProcessID})
		return err
	}
	readStatus := func(ctx context.Context) (*ateapipb.ActorStatus, error) {
		return s.actorStatus(ctx, atespace, id)
	}
	return s.awaitWake(ctx, atespace, id, probe, readStatus)
}

// awaitWake is ensureAwake with its two reads passed in: probe sends the
// trivial guest request through the router, and readStatus reads the actor's
// status from the control plane. The property test in
// wakeretry_property_test.go drives it with scripted answers on a fake clock.
func (s *Server) awaitWake(ctx context.Context, atespace, id string,
	probe func(context.Context) error,
	readStatus func(context.Context) (*ateapipb.ActorStatus, error),
) (retErr error) {
	start := time.Now()
	waited, outcome := false, telemetry.WakeOutcomeError
	defer func() {
		if s.Metrics == nil {
			return
		}
		if retErr == nil {
			s.finishCreate(atespace, id, telemetry.ReadyStatusOK)
			outcome = telemetry.WakeOutcomeWoke
		}
		if waited {
			s.Metrics.ObserveWakeWait(outcome, time.Since(start))
		}
	}()
	budget := s.WakeBudget
	if budget <= 0 {
		budget = DefaultWakeBudget
	}
	runningBudget := s.WakeRunningBudget
	if runningBudget <= 0 {
		runningBudget = DefaultWakeRunningBudget
	}
	var runningSince time.Time // first attempt that saw the actor RUNNING
	// When the first probe of the current run of no-capacity answers
	// started: the router parks a probe for its parking budget before it
	// answers no-room, so that wait counts toward the grace. The router
	// does not park an actor that is larger than each eligible worker.
	var noCapacitySince time.Time
	lastStateText := ""    // the last state the control plane reported, for errors
	loggedReadErr := false // a transient state-read error was logged
	backoff := wakeRetryInitialBackoff
	for attempt := 1; ; attempt++ {
		probeStart := time.Now()
		err := probe(ctx)
		probeDone := time.Now()
		switch status.Code(err) {
		case codes.Unavailable:
		case codes.Canceled, codes.DeadlineExceeded:
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			return err
		default:
			// Anything else, NotFound for the probe id included, came from
			// the guest itself.
			return nil
		}
		if routertls.RejectedCertificate(err) {
			// The router turned the API's certificate away: no wait fixes
			// that, and every environment fails the same way.
			return status.Errorf(codes.FailedPrecondition, "the atenet router rejected ate-env-api's client certificate%s: %v; %s",
				identityNote(s.RouterIdentity), err, routertls.RejectionAdvice)
		}
		waited = true
		// The read gets what is left of the wake budget and, when this
		// answer starts or continues a run of no-room answers that has not
		// yet lasted the grace, what is left of the grace, so a slow control
		// plane cannot hold the wait past the budget or delay the probe that
		// ends the run past the grace. It never gets more than the per-read
		// cap, so a read that hangs without an error does not hold the wait
		// with no probe.
		// readBound names the bound that set readBy, for the log line.
		readBy, readBound := start.Add(budget), "wake budget"
		if grace := s.WakeNoCapacityGrace; grace > 0 && routerNoCapacity(err) {
			runStart := noCapacitySince
			if runStart.IsZero() {
				runStart = probeStart
			}
			if graceEnd := runStart.Add(grace); graceEnd.After(probeDone) && graceEnd.Before(readBy) {
				readBy, readBound = graceEnd, "no-capacity grace"
			}
		}
		readCap := s.WakeStateReadCap
		if readCap <= 0 {
			readCap = DefaultWakeStateReadCap
		}
		readStart := time.Now()
		if capEnd := readStart.Add(readCap); capEnd.Before(readBy) {
			readBy, readBound = capEnd, "per-read cap"
		}
		readCtx, cancelRead := context.WithDeadline(ctx, readBy)
		st, serr := readStatus(readCtx)
		cancelRead()
		if serr != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			// A read cut short by readBy (the budget, the grace, or the
			// per-read cap) fails with DeadlineExceeded.
			if !transientControlPlaneError(serr) {
				return serr
			}
			if routerActorCrashed(err) {
				return s.crashedError(ctx, atespace, id, "crashed while waking", nil, err)
			}
			if !loggedReadErr {
				loggedReadErr = true
				if readCtx.Err() != nil {
					log.Printf("waking environment %s/%s: state read failed with %s at attempt %d; retrying with the state unknown (logged once per wait): cut at its read deadline of %s, set by the %s (per-read cap %s)",
						atespace, id, status.Code(serr), attempt, readBy.Sub(readStart), readBound, readCap)
				} else {
					log.Printf("waking environment %s/%s: state read failed with %s at attempt %d; retrying with the state unknown (logged once per wait): %v",
						atespace, id, status.Code(serr), attempt, serr)
				}
			}
			// The state is unknown: a RUNNING run goes on, with its
			// running budget; otherwise go on as for a state outside
			// RUNNING, CRASHED and DELETING, so only the wake budget and the
			// router's no-room answers bound this attempt.
			st = nil
		}
		state := st.GetState()
		stateText := shortState(state)
		switch {
		case st != nil:
			lastStateText = stateText
		case lastStateText != "":
			stateText = "last seen " + lastStateText
		default:
			stateText = "UNKNOWN"
		}
		if state == ateapipb.ActorState_ACTOR_STATE_CRASHED {
			return s.crashedError(ctx, atespace, id, "crashed while waking", st, err)
		}
		if state == ateapipb.ActorState_ACTOR_STATE_DELETING {
			// It will not wake; the port proxy answers 404 for it too.
			return status.Errorf(codes.NotFound, "environment %s/%s is being deleted", atespace, id)
		}
		switch {
		case state == ateapipb.ActorState_ACTOR_STATE_RUNNING:
			if runningSince.IsZero() {
				runningSince = time.Now()
			}
		case st != nil:
			runningSince = time.Time{}
		}
		allowed, since, which := budget, start, "wake budget"
		if !runningSince.IsZero() {
			allowed, since, which = runningBudget, runningSince, "running budget"
		}
		if routerNoCapacity(err) && state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
			if noCapacitySince.IsZero() {
				noCapacitySince = probeStart
			}
		} else {
			noCapacitySince = time.Time{}
		}
		// Measured to the probe's answer, so the state read above does not
		// count toward the grace.
		if grace := s.WakeNoCapacityGrace; grace > 0 && !noCapacitySince.IsZero() && probeDone.Sub(noCapacitySince) >= grace {
			setStartFailure(ctx, StartFailureNoCapacity)
			return status.Errorf(codes.ResourceExhausted, "environment %s/%s cannot start: no worker has had room for it for the no-capacity grace of %s (%d attempts): %v",
				atespace, id, grace, attempt, err)
		}
		remaining := allowed - time.Since(since)
		if overall := budget - time.Since(start); overall < remaining {
			remaining, allowed, which = overall, budget, "wake budget"
		}
		if remaining <= 0 {
			outcome = telemetry.WakeOutcomeTimeout
			return status.Errorf(codes.Unavailable, "environment %s/%s did not answer within the %s of %s while %s (%d attempts): %v",
				atespace, id, which, allowed, stateText, attempt, err)
		}
		if attempt == 1 {
			log.Printf("waiting for environment %s/%s to wake (state %s, %s %s)", atespace, id, stateText, which, allowed)
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-time.After(min(backoff, remaining, s.noCapacityLeft(noCapacitySince))):
		}
		backoff = min(backoff*2, wakeRetryMaxBackoff)
	}
}

// transientControlPlaneError reports whether a control-plane read failed in a
// way that a later read can fix: the control plane was unreachable, slow, or
// rate-limited the read.
func transientControlPlaneError(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}

func identityNote(id string) string {
	if id == "" {
		return ""
	}
	return " (" + id + ")"
}

// Wake wakes the environment and returns nil once its guest answers: the
// wait of a guest call (see ensureAwake), with its budgets, its fail-fasts
// for a crashed or deleting environment and its wake_wait observation, but
// with no call after it. The port proxy holds a request on it when the caller
// asks (portproxy.Options.Wake).
func (s *Server) Wake(ctx context.Context, atespace, id string) error {
	_, _, closeFn, _, err := s.guestSession(ctx, atespace, id, true)
	if err != nil {
		return err
	}
	closeFn()
	return nil
}

// ActorState is the state read ensureAwake uses, for the port proxy
// (portproxy.Options.ActorState): a deleted environment is NotFound.
func (s *Server) ActorState(ctx context.Context, atespace, id string) (ateapipb.ActorState, error) {
	return s.actorState(ctx, atespace, id)
}

// actorState reads the actor's state from the control plane. A deleted
// environment surfaces here as NotFound (through toGRPCError), which is the
// right answer to a caller still holding its handle.
func (s *Server) actorState(ctx context.Context, atespace, id string) (ateapipb.ActorState, error) {
	st, err := s.actorStatus(ctx, atespace, id)
	return st.GetState(), err
}

// actorStatus is actorState with the rest of the status, such as the crash
// reason.
func (s *Server) actorStatus(ctx context.Context, atespace, id string) (*ateapipb.ActorStatus, error) {
	actor, err := s.client.Get(ctx, atespace, id)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return actor.GetStatus(), nil
}

// noCapacityLeft is how long the current run of no-room answers may go on
// before ensureAwake fails it, so the backoff does not sleep past the grace.
// It is unbounded when there is no grace or no such run.
func (s *Server) noCapacityLeft(since time.Time) time.Duration {
	if s.WakeNoCapacityGrace <= 0 || since.IsZero() {
		return wakeRetryMaxBackoff
	}
	return max(s.WakeNoCapacityGrace-time.Since(since), time.Millisecond)
}

// isTransientAssignWorkerUnavailable reports whether err is a pre-guest
// router/control-plane AssignWorker prerequisite 503/Unavailable response
// (actor in SUSPENDING, REVERTING, CRASHED, DELETING, or UNSPECIFIED).
// Current ate-env-guest builds attach guestCapsHeader (x-ate-env-guest-caps) on
// every StartProcess response (guest/process/service.go); if that trailer is
// present, the request reached the guest and must not be retried.
// Limitation: the trailer check does not protect an older guest that sends no
// x-ate-env-guest-caps trailer if that guest itself ever returned Unavailable
// with routerAssignWorkerPrereqText (current repository guest builds do not
// return this error).
func isTransientAssignWorkerUnavailable(err error, trailer metadata.MD) bool {
	if status.Code(err) != codes.Unavailable {
		return false
	}
	if len(trailer.Get(guestCapsHeader)) > 0 {
		return false
	}
	return strings.Contains(err.Error(), routerAssignWorkerPrereqText)
}

func shortState(st ateapipb.ActorState) string {
	return strings.TrimPrefix(st.String(), "ACTOR_STATE_")
}
