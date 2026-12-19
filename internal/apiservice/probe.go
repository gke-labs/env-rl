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
	"errors"
	"time"

	"github.com/agent-substrate/env/internal/routertls"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// DefaultProbeRunningBudget bounds how long ProbeEnvironment retries
// Unavailable answers from the router while the actor is RUNNING (AE-26).
const DefaultProbeRunningBudget = 3 * time.Second

const (
	// guestBootIDHeader is the response trailer key carrying the guest
	// process's random boot ID on GetProcess responses (AE-27).
	guestBootIDHeader = "x-ate-env-guest-boot-id"

	probeRetryInitialBackoff = 200 * time.Millisecond
	probeRetryMaxBackoff     = 500 * time.Millisecond

	guestBootIDHexLen = 32
)

// validGuestBootID reports whether s matches the AE-27 format (16 bytes in
// hex, 32 ASCII hexadecimal characters). Because the guest port is
// unauthenticated, ProbeEnvironment drops any trailer value that does not
// satisfy this format rather than failing marshaling on invalid UTF-8 or
// reflecting unbounded guest bytes to callers (AE-25).
func validGuestBootID(s string) bool {
	if len(s) != guestBootIDHexLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func probeActorInfo(actor *ateapipb.Actor) (ateenvv1alpha.EnvironmentStatus, string, string) {
	st := actor.GetStatus()
	return ActorStatusToEnvStatus(st), actorCrashReason(st), actor.GetMetadata().GetUid()
}

// callerContextErr returns a gRPC status error when ctx has been canceled or
// its deadline has passed, and nil while ctx is live. Checking ctx.Deadline
// handles the case where a downstream RPC observed the deadline slightly before
// Go's context timer set ctx.Err().
func callerContextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if dl, ok := ctx.Deadline(); ok && !time.Now().Before(dl) {
		return status.FromContextError(context.DeadlineExceeded).Err()
	}
	return nil
}

// ProbeEnvironment checks whether an environment is usable and returns its
// identity (actor UID and guest boot ID), without waking a suspended or paused
// environment (AE-23 to AE-26, AE-31, AE-32).
func (s *Server) ProbeEnvironment(ctx context.Context, req *ateenvv1alpha.ProbeEnvironmentRequest) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
	id := req.GetId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	atespace := req.GetAtespace()
	if atespace == "" {
		atespace = DefaultAtespace
	}
	setSpanEnvAttributes(ctx, atespace, id)

	actor, err := s.client.Get(ctx, atespace, id)
	if err != nil {
		return nil, toGRPCError(err)
	}
	setSpanActorAttributes(ctx, actor)

	envStatus, crashReason, uid := probeActorInfo(actor)
	if envStatus != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
		return &ateenvv1alpha.ProbeEnvironmentResponse{
			Status:      envStatus,
			CrashReason: crashReason,
			Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED,
			Uid:         uid,
		}, nil
	}

	conn, outCtx, closeFn, err := s.routerConn(ctx, atespace, id)
	if err != nil {
		return nil, err
	}
	defer closeFn()

	budget := s.ProbeRunningBudget
	if budget <= 0 {
		budget = DefaultProbeRunningBudget
	}
	deadline := time.Now().Add(budget)
	procClient := ateenvv1alpha.NewProcessServiceClient(conn)
	backoff := probeRetryInitialBackoff

	for attempt := 1; ; attempt++ {
		if attempt > 1 {
			if cerr := callerContextErr(ctx); cerr != nil {
				return nil, cerr
			}
			if !time.Now().Before(deadline) {
				return &ateenvv1alpha.ProbeEnvironmentResponse{
					Status:      envStatus,
					CrashReason: crashReason,
					Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE,
					Uid:         uid,
				}, nil
			}
			readCtx, cancelRead := context.WithDeadline(ctx, deadline)
			rereadActor, rerr := s.client.Get(readCtx, atespace, id)
			readCtxErr := readCtx.Err()
			cancelRead()
			if rerr != nil {
				if cerr := callerContextErr(ctx); cerr != nil {
					return nil, cerr
				}
				gerr := toGRPCError(rerr)
				readTimedOut := (readCtxErr != nil || !time.Now().Before(deadline)) &&
					(errors.Is(rerr, context.DeadlineExceeded) || errors.Is(rerr, context.Canceled) ||
						status.Code(gerr) == codes.DeadlineExceeded || status.Code(gerr) == codes.Canceled)
				if !readTimedOut && !transientControlPlaneError(gerr) {
					return nil, gerr
				}
				// Transient read error or budget-capped read: keep the values
				// of the read before it and continue within the budget (AE-31).
			} else {
				setSpanActorAttributes(ctx, rereadActor)
				envStatus, crashReason, uid = probeActorInfo(rereadActor)
				if envStatus != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
					return &ateenvv1alpha.ProbeEnvironmentResponse{
						Status:      envStatus,
						CrashReason: crashReason,
						Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_NOT_PROBED,
						Uid:         uid,
					}, nil
				}
			}
			if cerr := callerContextErr(ctx); cerr != nil {
				return nil, cerr
			}
			if !time.Now().Before(deadline) {
				return &ateenvv1alpha.ProbeEnvironmentResponse{
					Status:      envStatus,
					CrashReason: crashReason,
					Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE,
					Uid:         uid,
				}, nil
			}
		}

		var trailer metadata.MD
		tryCtx, cancelTry := context.WithDeadline(outCtx, deadline)
		_, err := procClient.GetProcess(tryCtx, &ateenvv1alpha.GetProcessRequest{ProcessId: wakeProbeProcessID}, grpc.Trailer(&trailer))
		tryCtxErr := tryCtx.Err()
		cancelTry()

		switch status.Code(err) {
		case codes.Unavailable:
			if routertls.RejectedCertificate(err) {
				return nil, status.Errorf(codes.FailedPrecondition, "the atenet router rejected ate-env-api's client certificate%s: %v; %s",
					identityNote(s.RouterIdentity), err, routertls.RejectionAdvice)
			}
		case codes.Canceled, codes.DeadlineExceeded:
			if cerr := callerContextErr(ctx); cerr != nil {
				return nil, cerr
			}
			budgetEndedTry := errors.Is(tryCtxErr, context.DeadlineExceeded) || !time.Now().Before(deadline)
			if !budgetEndedTry {
				return nil, err
			}
			return &ateenvv1alpha.ProbeEnvironmentResponse{
				Status:      envStatus,
				CrashReason: crashReason,
				Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE,
				Uid:         uid,
			}, nil
		default:
			var bootID string
			if vals := trailer.Get(guestBootIDHeader); len(vals) == 1 && validGuestBootID(vals[0]) {
				bootID = vals[0]
			}
			return &ateenvv1alpha.ProbeEnvironmentResponse{
				Status:      envStatus,
				CrashReason: crashReason,
				Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_REACHABLE,
				Uid:         uid,
				GuestBootId: bootID,
			}, nil
		}

		if cerr := callerContextErr(ctx); cerr != nil {
			return nil, cerr
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return &ateenvv1alpha.ProbeEnvironmentResponse{
				Status:      envStatus,
				CrashReason: crashReason,
				Guest:       ateenvv1alpha.GuestProbe_GUEST_PROBE_UNREACHABLE,
				Uid:         uid,
			}, nil
		}
		if err := waitWithContext(ctx, min(backoff, remaining)); err != nil {
			return nil, err
		}
		backoff = min(backoff*2, probeRetryMaxBackoff)
	}
}
