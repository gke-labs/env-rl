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
	"fmt"
	"strings"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// DefaultEgressPolicyCacheTTL is Substrate v1.0.0's DefaultPolicyCacheTTL,
// the TTL of the egress gateway's policy cache
// (cmd/atenet/internal/router/egress/policycache.go).
const DefaultEgressPolicyCacheTTL = 10 * time.Second

// The timings of the wait of SetEnvironmentEgressPolicy
// (docs/plans/egress-policy/enforcement.md).
const (
	// egressWaitSlack covers the gateway's 4 second policy fetch timeout.
	egressWaitSlack = 5 * time.Second
	// egressWaitDNSFloor covers the DNS relay's policy cache: a 5 second TTL
	// after a fetch of up to 2 seconds.
	egressWaitDNSFloor = 7 * time.Second
	// egressWaitBound is the longest wait. The server also ends it
	// egressWaitDeadlineMargin before the caller's deadline, so that the
	// caller gets the server's error.
	egressWaitBound          = 60 * time.Second
	egressWaitDeadlineMargin = time.Second
	// egressWaitPollInterval is the time between two DNS polls.
	egressWaitPollInterval = time.Second
	// egressWaitNamesShown bounds the hostnames a DeadlineExceeded error
	// names.
	egressWaitNamesShown = 8
)

// egressWaitSpan is how long after a write the egress gateway and the DNS
// relay can still decide with the policy the write replaced:
// max(TTL + slack, DNS floor) (EG-37).
func (s *Server) egressWaitSpan() time.Duration {
	return max(s.EgressPolicyCacheTTL+egressWaitSlack, egressWaitDNSFloor)
}

// egressPair is one (protocol, hostname, port) a policy allows, after the
// port defaults.
type egressPair struct {
	member   string
	hostname string
	port     egressPortKey
}

func egressPairs(p *ateenvv1alpha.EgressPolicy) map[egressPair]bool {
	out := map[egressPair]bool{}
	for _, r := range p.GetRules() {
		member, hostnames, ports, err := egressRuleFields(r)
		if err != nil {
			continue
		}
		keys, err := egressPortKeys(member, ports)
		if err != nil {
			continue
		}
		for _, h := range hostnames {
			for _, k := range keys {
				out[egressPair{member, h, k}] = true
			}
		}
	}
	return out
}

// removesEgressPair reports whether old allows a (protocol, hostname, port)
// that next does not hold. The comparison is literal: a pair that a broader
// rule of next still allows counts as removed, which only makes the wait
// longer.
func removesEgressPair(old, next *ateenvv1alpha.EgressPolicy) bool {
	for _, r := range old.GetRules() {
		member, _, ports, err := egressRuleFields(r)
		if err != nil {
			return true
		}
		if _, err := egressPortKeys(member, ports); err != nil {
			// A stored rule this server cannot read: count it as removed,
			// which only makes the wait longer.
			return true
		}
	}
	kept := egressPairs(next)
	for p := range egressPairs(old) {
		if !kept[p] {
			return true
		}
	}
	return false
}

// removedEgressHostnames returns the hostnames of old, without a wildcard,
// that no hostname of next matches, in the order of old: the names whose DNS
// answer becomes NXDOMAIN (EG-36).
func removedEgressHostnames(old, next *ateenvv1alpha.EgressPolicy) []string {
	var patterns []string
	for _, r := range next.GetRules() {
		_, hostnames, _, err := egressRuleFields(r)
		if err == nil {
			patterns = append(patterns, hostnames...)
		}
	}
	var out []string
	seen := map[string]bool{}
	for _, r := range old.GetRules() {
		_, hostnames, _, err := egressRuleFields(r)
		if err != nil {
			continue
		}
		for _, h := range hostnames {
			if seen[h] || strings.HasPrefix(h, "*") {
				continue
			}
			seen[h] = true
			matched := false
			for _, p := range patterns {
				if egressHostnameMatches(p, h) {
					matched = true
					break
				}
			}
			if !matched {
				out = append(out, h)
			}
		}
	}
	return out
}

// egressHostnameMatches mirrors Substrate's HostnamePattern.Matches
// (internal/egresspolicy): "*" matches every name, "*.<name>" one non-empty
// leftmost label under name, and any other pattern only itself.
func egressHostnameMatches(pattern, hostname string) bool {
	if pattern == "*" {
		return true
	}
	suffix, wildcard := strings.CutPrefix(pattern, "*.")
	if !wildcard {
		return hostname == pattern
	}
	label, found := strings.CutSuffix(hostname, "."+suffix)
	return found && label != "" && !strings.Contains(label, ".")
}

// egressWaitNotBefore is the time condition of the wait (EG-37): the span
// after the write when the change removes a pair, and the span after the old
// policy's last update when it was updated after its create (version above
// 1), with that update_time clamped at written. The zero time sets no
// condition.
func (s *Server) egressWaitNotBefore(prev *ateapipb.EgressPolicy, next *ateenvv1alpha.EgressPolicy, written time.Time) time.Time {
	if prev == nil {
		return time.Time{}
	}
	span := s.egressWaitSpan()
	var notBefore time.Time
	if removesEgressPair(envEgressPolicy(prev), next) {
		notBefore = written.Add(span)
	}
	if md := prev.GetMetadata(); md.GetVersion() > 1 {
		updated := md.GetUpdateTime().AsTime()
		if updated.After(written) {
			// ateapi's clock is ahead of this server's.
			updated = written
		}
		if t := updated.Add(span); t.After(notBefore) {
			notBefore = t
		}
	}
	return notBefore
}

// waitEgressEnforced is the wait of SetEnvironmentEgressPolicy with
// wait_for_enforcement, after the write at written that replaced prev (nil
// for none) with next. It polls the removed hostnames once a second with
// the guest's ResolveHosts until each answers NXDOMAIN, and waits for the
// time condition of egressWaitNotBefore. The probes never wake the
// environment (EG-40, EG-41). The wait ends egressWaitBound after received,
// the arrival of the call, or egressWaitDeadlineMargin before the caller's
// deadline (EG-39). Its errors say that the policy is written.
func (s *Server) waitEgressEnforced(ctx context.Context, atespace, id string, prev *ateapipb.EgressPolicy, next *ateenvv1alpha.EgressPolicy, received, written time.Time) (*ateenvv1alpha.EgressEnforcement, error) {
	notBefore := s.egressWaitNotBefore(prev, next, written)
	var pending []string
	if prev != nil {
		pending = removedEgressHostnames(envEgressPolicy(prev), next)
	}
	bound := received.Add(egressWaitBound)
	if dl, ok := ctx.Deadline(); ok && dl.Add(-egressWaitDeadlineMargin).Before(bound) {
		bound = dl.Add(-egressWaitDeadlineMargin)
	}
	waitCtx, cancel := context.WithDeadline(ctx, bound)
	defer cancel()

	w := &egressWait{s: s, atespace: atespace, id: id, pending: pending, probing: len(pending) > 0, probed: map[string]bool{}}
	order := pending
	for {
		if w.probing && len(w.pending) > 0 && waitCtx.Err() == nil {
			// An error from a poll that the bound cut is the bound's.
			if err := w.poll(waitCtx); err != nil && waitCtx.Err() == nil {
				return nil, err
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		now := time.Now()
		dnsDone := !w.probing || len(w.pending) == 0
		if dnsDone && !now.Before(notBefore) {
			out := &ateenvv1alpha.EgressEnforcement{Waited: durationpb.New(now.Sub(written))}
			for _, h := range order {
				if w.probed[h] {
					out.ProbedHostnames = append(out.ProbedHostnames, h)
				}
			}
			return out, nil
		}
		if !now.Before(bound) {
			return nil, w.deadlineError(dnsDone, notBefore, now.Sub(received))
		}
		next := notBefore
		if !dnsDone {
			next = now.Add(egressWaitPollInterval)
		}
		if next.After(bound) {
			next = bound
		}
		t := time.NewTimer(next.Sub(now))
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-t.C:
		}
	}
}

// egressWait is the state of one wait's DNS condition.
type egressWait struct {
	s            *Server
	atespace, id string
	// pending are the removed hostnames that did not answer NXDOMAIN yet.
	pending []string
	// probing is false once the environment was seen suspending, suspended
	// or crashed: the wait then rests on the time condition.
	probing bool
	// probed are the hostnames sent in a ResolveHosts call.
	probed map[string]bool
	// unanswered is the error of the last poll whose ResolveHosts got no
	// answer (Unavailable), nil once a poll gets one.
	unanswered error
}

// poll reads the actor's state and, when it is RUNNING, resolves the pending
// hostnames inside the environment over a router connection without a wake,
// in batches of maxCheckHostnames (EG-36, EG-41).
func (w *egressWait) poll(ctx context.Context) error {
	actor, err := w.s.client.Get(ctx, w.atespace, w.id)
	if errors.Is(err, ate.ErrNotFound) {
		return status.Errorf(codes.NotFound, "environment %q was deleted during the wait for its egress policy", w.id)
	}
	if err != nil {
		return w.written(toGRPCError(err))
	}
	switch actor.GetStatus().GetState() {
	case ateapipb.ActorState_ACTOR_STATE_RUNNING:
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDING, ateapipb.ActorState_ACTOR_STATE_SUSPENDED, ateapipb.ActorState_ACTOR_STATE_CRASHED:
		// A probe through the router would resume the environment.
		w.probing = false
		return nil
	case ateapipb.ActorState_ACTOR_STATE_DELETING:
		return status.Errorf(codes.NotFound, "environment %q is being deleted", w.id)
	case ateapipb.ActorState_ACTOR_STATE_RESUMING, ateapipb.ActorState_ACTOR_STATE_REVERTING:
		// Read the state again at the next poll.
		return nil
	default:
		return w.written(status.Errorf(codes.Internal, "the control plane reports environment %q in state %v", w.id, actor.GetStatus().GetState()))
	}
	conn, outCtx, closeFn, err := w.s.routerConn(ctx, w.atespace, w.id)
	if err != nil {
		return w.written(err)
	}
	defer closeFn()
	client := ateenvv1alpha.NewNetworkServiceClient(conn)
	var still []string
	answered := map[string]bool{}
	defer func() {
		// Keep the names of the batches that got no answer.
		for _, h := range w.pending {
			if !answered[h] {
				still = append(still, h)
			}
		}
		w.pending = still
	}()
	for start := 0; start < len(w.pending); start += maxCheckHostnames {
		batch := w.pending[start:min(start+maxCheckHostnames, len(w.pending))]
		resp, err := client.ResolveHosts(outCtx, &ateenvv1alpha.ResolveHostsRequest{Hostnames: batch})
		switch status.Code(err) {
		case codes.OK:
		case codes.Unimplemented:
			// The guest's gRPC server answers Unimplemented for a service it
			// does not register (EG-49).
			return status.Errorf(codes.FailedPrecondition, "the egress policy of environment %q is written, but its guest predates NetworkService and cannot resolve names, thus the server cannot wait for its enforcement: %v", w.id, err)
		case codes.Unavailable:
			// The environment can be suspending: read its state again at
			// the next poll. A wait that ends on the bound reports it.
			w.unanswered = err
			return nil
		default:
			return w.written(err)
		}
		results := resp.GetResults()
		if len(results) != len(batch) {
			return w.written(status.Errorf(codes.Internal, "the guest returned %d results for %d hostnames", len(results), len(batch)))
		}
		w.unanswered = nil
		for i, h := range batch {
			w.probed[h] = true
			answered[h] = true
			if results[i].GetNxdomain() == nil {
				still = append(still, h)
			}
		}
	}
	return nil
}

// written adds to err that the policy is written, keeping its code.
func (w *egressWait) written(err error) error {
	st := status.Convert(err)
	return status.Errorf(st.Code(), "the egress policy of environment %q is written, but the wait for its enforcement failed: %s", w.id, st.Message())
}

// deadlineError is the DeadlineExceeded of a wait that did not finish within
// its bound (EG-39). It names the hostnames that still resolve, or the time
// condition.
func (w *egressWait) deadlineError(dnsDone bool, notBefore time.Time, waited time.Duration) error {
	var reasons []string
	if !dnsDone {
		names := w.pending[:min(len(w.pending), egressWaitNamesShown)]
		reason := "these hostnames did not answer NXDOMAIN inside the environment: " + strings.Join(names, ", ")
		if more := len(w.pending) - len(names); more > 0 {
			reason += fmt.Sprintf(" and %d more", more)
		}
		if w.unanswered != nil {
			reason += fmt.Sprintf(" (the last poll got no answer from the guest: %v)", w.unanswered)
		}
		reasons = append(reasons, reason)
	}
	if left := time.Until(notBefore); left > 0 {
		reasons = append(reasons, fmt.Sprintf("the time condition, max(TTL + 5s, 7s) after the write or the old policy's last update, needs %s more", left.Round(time.Millisecond)))
	}
	return status.Errorf(codes.DeadlineExceeded, "the egress policy of environment %q is written, but its enforcement was not confirmed after %s (the wait ends at %s or 1s before the caller's deadline): %s", w.id, waited.Round(time.Millisecond), egressWaitBound, strings.Join(reasons, "; "))
}
