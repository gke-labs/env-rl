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
	"slices"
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
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// The tests of the wait run in a synctest bubble, so the span and the poll
// interval pass on the fake clock. The guest is a gRPC client interceptor on
// the server's one pooled router connection: it answers ResolveHosts without
// a network and records every guest call.

const resolveHostsMethod = "/ateenv.v1alpha.NetworkService/ResolveHosts"

// waitGuest answers the guest calls of a wait.
type waitGuest struct {
	mu sync.Mutex
	// methods are the guest methods called, in order.
	methods []string
	// calls are the hostnames of each ResolveHosts call, and at the time
	// of each call.
	calls [][]string
	at    []time.Time
	// nxdomainAt, when set, is when a hostname starts to answer NXDOMAIN;
	// before it, and for a hostname it does not name, the guest answers
	// with addresses. nil answers NXDOMAIN for every hostname.
	nxdomainAt map[string]time.Time
	// err, when set, is the answer to every ResolveHosts call.
	err error
	// after, when set, runs after each ResolveHosts call.
	after func(call int)
	// short answers with no results, a malformed response.
	short bool
}

func (g *waitGuest) intercept(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
	g.mu.Lock()
	g.methods = append(g.methods, method)
	if method != resolveHostsMethod {
		g.mu.Unlock()
		return status.Errorf(codes.Unimplemented, "unknown method %s", method)
	}
	hosts := slices.Clone(req.(*ateenvv1alpha.ResolveHostsRequest).GetHostnames())
	g.calls = append(g.calls, hosts)
	g.at = append(g.at, time.Now())
	call, err, after := len(g.calls), g.err, g.after
	var results []*ateenvv1alpha.HostResolution
	for _, h := range hosts {
		r := &ateenvv1alpha.HostResolution{Hostname: h, Result: &ateenvv1alpha.HostResolution_Addresses{Addresses: &ateenvv1alpha.Addresses{Ips: []string{"192.0.2.1"}}}}
		if t, ok := g.nxdomainAt[h]; g.nxdomainAt == nil || ok && !time.Now().Before(t) {
			r.Result = &ateenvv1alpha.HostResolution_Nxdomain{Nxdomain: &emptypb.Empty{}}
		}
		results = append(results, r)
	}
	g.mu.Unlock()
	if after != nil {
		defer after(call)
	}
	if err != nil {
		return err
	}
	if !g.short {
		reply.(*ateenvv1alpha.ResolveHostsResponse).Results = results
	}
	return nil
}

func (g *waitGuest) resolveCalls() [][]string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.calls)
}

func (g *waitGuest) guestMethods() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.methods)
}

// newWaitServer returns a Server on an in-process fakecontrol whose router
// connection is guest's, and that fakecontrol. Call it inside the bubble.
func newWaitServer(t *testing.T, guest *waitGuest) (*Server, *fakecontrol.Server) {
	t.Helper()
	ctrl := fakecontrol.New()
	srv := New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
	conn, err := grpc.NewClient("passthrough:///wait-guest",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(guest.intercept))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	srv.RouterPoolSize = 1
	srv.routerConns = []*grpc.ClientConn{conn}
	t.Cleanup(srv.Close)
	return srv, ctrl
}

// createWaitEnv creates the environment id in state with policy (nil for
// none) as a version 1 policy.
func createWaitEnv(t *testing.T, srv *Server, ctrl *fakecontrol.Server, id string, state ateapipb.ActorState, policy *ateenvv1alpha.EgressPolicy) {
	t.Helper()
	if _, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: DefaultAtespace, Name: id}}}); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	ctrl.SetState(id, state)
	if policy != nil {
		setPolicy(t, srv, id, policy)
	}
}

func setPolicy(t *testing.T, srv *Server, id string, policy *ateenvv1alpha.EgressPolicy) {
	t.Helper()
	if _, err := srv.SetEnvironmentEgressPolicy(context.Background(), &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Id: id, EgressPolicy: policy}); err != nil {
		t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
	}
}

// setAndWait calls SetEnvironmentEgressPolicy with wait_for_enforcement and
// returns the response, the error and how long the call took.
func setAndWait(ctx context.Context, srv *Server, id string, policy *ateenvv1alpha.EgressPolicy) (*ateenvv1alpha.SetEnvironmentEgressPolicyResponse, error, time.Duration) {
	start := time.Now()
	resp, err := srv.SetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Id: id, EgressPolicy: policy, WaitForEnforcement: true})
	return resp, err, time.Since(start)
}

// tlsPolicy allows tls_passthrough on 443 to hosts, in one rule.
func tlsPolicy(hosts ...string) *ateenvv1alpha.EgressPolicy {
	return &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{tlsRule(hosts...)}}
}

func tlsRule(hosts ...string) *ateenvv1alpha.EgressRule {
	return &ateenvv1alpha.EgressRule{Protocol: &ateenvv1alpha.EgressRule_TlsPassthrough{TlsPassthrough: &ateenvv1alpha.TlsPassthroughRule{
		Hostnames: hosts,
		Ports:     &ateenvv1alpha.Ports{Numbers: []int32{443}},
	}}}
}

// TestEG35SetEgressPolicyWithoutWait checks EG-35: without
// wait_for_enforcement, SetEnvironmentEgressPolicy returns after the write,
// with no enforcement, and calls ResolveHosts zero times, also for a change
// that removes hosts.
func TestEG35SetEgressPolicyWithoutWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guest := &waitGuest{}
		srv, ctrl := newWaitServer(t, guest)
		createWaitEnv(t, srv, ctrl, "eg-35", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
		start := time.Now()
		resp, err := srv.SetEnvironmentEgressPolicy(context.Background(), &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Id: "eg-35", EgressPolicy: &ateenvv1alpha.EgressPolicy{}})
		if err != nil {
			t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("returned after %s, want right after the write", elapsed)
		}
		if resp.GetEnforcement() != nil {
			t.Errorf("enforcement = %v, want none without wait_for_enforcement", resp.GetEnforcement())
		}
		if m := guest.guestMethods(); len(m) != 0 {
			t.Errorf("guest calls = %v, want none", m)
		}
	})
}

// TestEG36WaitUntilRemovedHostsNXDOMAIN checks EG-36: the wait returns only
// after each removed hostname answers NXDOMAIN; a removed hostname has no
// wildcard, is in the old policy and matches no hostname of the new one; and
// more than 256 are polled in batches of 256, each poll only with the names
// that still resolve.
func TestEG36WaitUntilRemovedHostsNXDOMAIN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var removed []string
		for i := range 298 {
			removed = append(removed, fmt.Sprintf("h%d.example.com", i))
		}
		// "*.keep.example.com" covers one label only: neither the apex nor
		// a name two labels below it.
		removed = append(removed, "keep.example.com", "a.b.keep.example.com")
		nx := map[string]time.Time{}
		for _, h := range removed {
			nx[h] = start.Add(10 * time.Second)
		}
		nx["h0.example.com"] = start.Add(12 * time.Second)
		guest := &waitGuest{nxdomainAt: nx}
		srv, ctrl := newWaitServer(t, guest)
		srv.EgressPolicyCacheTTL = 0
		old := &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{
			tlsRule(append(slices.Clone(removed[:200]), "kept.example.com", "*.wild.example.com")...),
			tlsRule(append(slices.Clone(removed[200:]), "api.keep.example.com")...),
		}}
		createWaitEnv(t, srv, ctrl, "eg-36", ateapipb.ActorState_ACTOR_STATE_RUNNING, old)

		resp, err, elapsed := setAndWait(context.Background(), srv, "eg-36", tlsPolicy("kept.example.com", "*.keep.example.com"))
		if err != nil {
			t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
		}
		if elapsed < 12*time.Second || elapsed >= 13*time.Second {
			t.Errorf("returned after %s, want within a poll after the last name answered NXDOMAIN at 12s", elapsed)
		}
		calls := guest.resolveCalls()
		if len(calls) < 2 || len(calls[0]) != 256 || !slices.Equal(append(slices.Clone(calls[0]), calls[1]...), removed) {
			t.Fatalf("first poll = %d calls (%d names first), want two batches of 256 and 44 with the removed names", len(calls), len(calls[0]))
		}
		last := calls[len(calls)-1]
		if !slices.Equal(last, []string{"h0.example.com"}) {
			t.Errorf("last poll = %v, want only the name that still resolved", last)
		}
		for _, c := range calls {
			if len(c) > 256 {
				t.Errorf("a ResolveHosts call has %d names, more than 256", len(c))
			}
		}
		if got := resp.GetEnforcement().GetProbedHostnames(); !slices.Equal(got, removed) {
			t.Errorf("probed %d hostnames, want the %d removed ones in order", len(got), len(removed))
		}
	})
}

// TestEG37WaitCoversGatewayCache checks EG-37 with the default TTL: a change
// that removes a pair returns no earlier than 15 seconds after the write,
// also when it removes no hostname (a port change), which it does not
// probe.
func TestEG37WaitCoversGatewayCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guest := &waitGuest{}
		srv, ctrl := newWaitServer(t, guest)
		createWaitEnv(t, srv, ctrl, "eg-37", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
		_, err, elapsed := setAndWait(context.Background(), srv, "eg-37", tlsPolicy("a.example.com"))
		if err != nil {
			t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
		}
		if elapsed != 15*time.Second {
			t.Errorf("removing b.example.com returned after %s, want 15s (TTL 10s + 5s)", elapsed)
		}

		guest2 := &waitGuest{}
		srv2, ctrl2 := newWaitServer(t, guest2)
		createWaitEnv(t, srv2, ctrl2, "eg-37-port", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com"))
		ports := &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{{Protocol: &ateenvv1alpha.EgressRule_TlsPassthrough{TlsPassthrough: &ateenvv1alpha.TlsPassthroughRule{
			Hostnames: []string{"a.example.com"},
			Ports:     &ateenvv1alpha.Ports{Numbers: []int32{8443}},
		}}}}}
		_, err, elapsed = setAndWait(context.Background(), srv2, "eg-37-port", ports)
		if err != nil {
			t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
		}
		if elapsed != 15*time.Second {
			t.Errorf("a port change returned after %s, want 15s", elapsed)
		}
		if c := guest2.resolveCalls(); len(c) != 0 {
			t.Errorf("a port change probed %v, want no ResolveHosts call", c)
		}
	})
}

// TestEG37WaitDNSFloorWithShortTTL checks EG-37's span with a short TTL:
// max(TTL + 5s, 7s).
func TestEG37WaitDNSFloorWithShortTTL(t *testing.T) {
	for _, tc := range []struct {
		ttl, want time.Duration
	}{{0, 7 * time.Second}, {time.Second, 7 * time.Second}, {3 * time.Second, 8 * time.Second}} {
		t.Run(tc.ttl.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, ctrl := newWaitServer(t, &waitGuest{})
				srv.EgressPolicyCacheTTL = tc.ttl
				createWaitEnv(t, srv, ctrl, "eg-37", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
				_, err, elapsed := setAndWait(context.Background(), srv, "eg-37", tlsPolicy("a.example.com"))
				if err != nil {
					t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
				}
				if elapsed != tc.want {
					t.Errorf("returned after %s, want %s", elapsed, tc.want)
				}
			})
		})
	}
}

// TestEG37WaitVersionOneNoFloor checks EG-37's cases without a wait: a change
// that removes nothing on a version 1 policy, on an environment with no
// policy, or on a policy last updated longer ago than the span; and the floor
// of a recent update, which applies when nothing is removed.
func TestEG37WaitVersionOneNoFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guest := &waitGuest{}
		srv, ctrl := newWaitServer(t, guest)

		createWaitEnv(t, srv, ctrl, "v1", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com"))
		if _, err, elapsed := setAndWait(context.Background(), srv, "v1", tlsPolicy("a.example.com", "b.example.com")); err != nil || elapsed != 0 {
			t.Errorf("adding a host to a version 1 policy: err %v after %s, want a return right after the write", err, elapsed)
		}

		createWaitEnv(t, srv, ctrl, "none", ateapipb.ActorState_ACTOR_STATE_RUNNING, nil)
		if _, err, elapsed := setAndWait(context.Background(), srv, "none", &ateenvv1alpha.EgressPolicy{}); err != nil || elapsed != 0 {
			t.Errorf("an environment with no policy: err %v after %s, want a return right after the write", err, elapsed)
		}

		createWaitEnv(t, srv, ctrl, "old", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com"))
		setPolicy(t, srv, "old", tlsPolicy("a.example.com", "b.example.com")) // version 2
		time.Sleep(16 * time.Second)
		if _, err, elapsed := setAndWait(context.Background(), srv, "old", tlsPolicy("a.example.com", "b.example.com", "c.example.com")); err != nil || elapsed != 0 {
			t.Errorf("adding a host to a policy updated 16s ago: err %v after %s, want a return right after the write", err, elapsed)
		}

		createWaitEnv(t, srv, ctrl, "recent", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
		setPolicy(t, srv, "recent", tlsPolicy("a.example.com")) // version 2, without the wait
		time.Sleep(3 * time.Second)
		if _, err, elapsed := setAndWait(context.Background(), srv, "recent", tlsPolicy("a.example.com", "c.example.com")); err != nil || elapsed != 12*time.Second {
			t.Errorf("adding a host 3s after an update: err %v after %s, want 12s, the span after that update", err, elapsed)
		}
		if c := guest.resolveCalls(); len(c) != 0 {
			t.Errorf("ResolveHosts calls = %v, want none: no change removed a hostname", c)
		}
	})
}

// TestEG37WaitClampsUpdateTime checks EG-37's clamp: an update_time ahead of
// the server's clock does not make the wait longer than the span.
func TestEG37WaitClampsUpdateTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl := newWaitServer(t, &waitGuest{})
		createWaitEnv(t, srv, ctrl, "eg-37", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com"))
		setPolicy(t, srv, "eg-37", tlsPolicy("a.example.com", "b.example.com")) // version 2
		ctrl.SetEgressPolicyUpdateTime(DefaultAtespace, "eg-37", time.Now().Add(time.Hour))
		_, err, elapsed := setAndWait(context.Background(), srv, "eg-37", tlsPolicy("a.example.com", "b.example.com", "c.example.com"))
		if err != nil {
			t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
		}
		if elapsed != 15*time.Second {
			t.Errorf("returned after %s, want the span, 15s", elapsed)
		}
	})
}

// TestEG38WaitWildcardOnlyRemoval checks EG-38: a change that removes only
// wildcard hostnames probes none and waits for the time condition, 7 seconds
// with a TTL of 0.
func TestEG38WaitWildcardOnlyRemoval(t *testing.T) {
	for name, tc := range map[string]struct {
		old, next *ateenvv1alpha.EgressPolicy
	}{
		"* to no rules":       {tlsPolicy("*"), &ateenvv1alpha.EgressPolicy{}},
		"*.<name> removed":    {tlsPolicy("*.example.com", "kept.org"), tlsPolicy("kept.org")},
		"name covered by new": {tlsPolicy("a.example.com"), tlsPolicy("*.example.com")},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				guest := &waitGuest{}
				srv, ctrl := newWaitServer(t, guest)
				srv.EgressPolicyCacheTTL = 0
				createWaitEnv(t, srv, ctrl, "eg-38", ateapipb.ActorState_ACTOR_STATE_RUNNING, tc.old)
				resp, err, elapsed := setAndWait(context.Background(), srv, "eg-38", tc.next)
				if err != nil {
					t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
				}
				if elapsed != 7*time.Second {
					t.Errorf("returned after %s, want 7s", elapsed)
				}
				if c := guest.resolveCalls(); len(c) != 0 || len(resp.GetEnforcement().GetProbedHostnames()) != 0 {
					t.Errorf("ResolveHosts calls = %v, probed %v; want none", c, resp.GetEnforcement().GetProbedHostnames())
				}
			})
		})
	}
}

// TestEG39WaitBoundKeepsPolicy checks EG-39: a condition that does not hold
// by 60 seconds, or by 1 second before the caller's deadline, ends the call
// with DeadlineExceeded naming the hostnames that still resolve or the time
// condition, and the new policy stays written.
func TestEG39WaitBoundKeepsPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guest := &waitGuest{nxdomainAt: map[string]time.Time{}} // never NXDOMAIN
		srv, ctrl := newWaitServer(t, guest)
		createWaitEnv(t, srv, ctrl, "eg-39", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "stuck.example.com"))
		next := tlsPolicy("a.example.com")

		_, err, elapsed := setAndWait(context.Background(), srv, "eg-39", next)
		if status.Code(err) != codes.DeadlineExceeded || !strings.Contains(err.Error(), "stuck.example.com") || !strings.Contains(err.Error(), "written") {
			t.Errorf("err = %v, want DeadlineExceeded that names stuck.example.com and says the policy is written", err)
		}
		if elapsed != 60*time.Second {
			t.Errorf("returned after %s, want 60s", elapsed)
		}
		got, err := srv.GetEnvironmentEgressPolicy(context.Background(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-39"})
		if err != nil || !proto.Equal(got.GetEgressPolicy(), next) {
			t.Errorf("GetEnvironmentEgressPolicy = %v, %v; want the new rules", got.GetEgressPolicy(), err)
		}

		createWaitEnv(t, srv, ctrl, "eg-39-deadline", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "stuck.example.com"))
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, err, elapsed = setAndWait(ctx, srv, "eg-39-deadline", next)
		if status.Code(err) != codes.DeadlineExceeded || !strings.Contains(err.Error(), "stuck.example.com") || elapsed != 19*time.Second {
			t.Errorf("caller deadline 20s: err %v after %s, want DeadlineExceeded at 19s naming stuck.example.com", err, elapsed)
		}

		srv.EgressPolicyCacheTTL = 100 * time.Second
		createWaitEnv(t, srv, ctrl, "eg-39-time", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com"))
		_, err, elapsed = setAndWait(context.Background(), srv, "eg-39-time", &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{{Protocol: &ateenvv1alpha.EgressRule_TlsPassthrough{TlsPassthrough: &ateenvv1alpha.TlsPassthroughRule{
			Hostnames: []string{"a.example.com"},
			Ports:     &ateenvv1alpha.Ports{Numbers: []int32{8443}},
		}}}}})
		if status.Code(err) != codes.DeadlineExceeded || !strings.Contains(err.Error(), "time condition") || elapsed != 60*time.Second {
			t.Errorf("a span of 105s: err %v after %s, want DeadlineExceeded at 60s naming the time condition", err, elapsed)
		}

		// A guest that never answers: the error says so.
		srv.EgressPolicyCacheTTL = DefaultEgressPolicyCacheTTL
		guest.mu.Lock()
		guest.err = status.Error(codes.Unavailable, "connection refused")
		guest.mu.Unlock()
		createWaitEnv(t, srv, ctrl, "eg-39-unanswered", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "stuck.example.com"))
		_, err, _ = setAndWait(context.Background(), srv, "eg-39-unanswered", next)
		if status.Code(err) != codes.DeadlineExceeded || !strings.Contains(err.Error(), "no answer") || !strings.Contains(err.Error(), "connection refused") {
			t.Errorf("a guest that answers Unavailable: err %v, want DeadlineExceeded saying the guest did not answer", err)
		}
	})
}

// TestEG40WaitSuspendedNoWake checks EG-40: on an environment that is
// SUSPENDING, SUSPENDED or CRASHED at the start, the wait makes no guest
// call, does not resume it, and still waits for the time condition.
func TestEG40WaitSuspendedNoWake(t *testing.T) {
	for _, state := range []ateapipb.ActorState{ateapipb.ActorState_ACTOR_STATE_SUSPENDING, ateapipb.ActorState_ACTOR_STATE_SUSPENDED, ateapipb.ActorState_ACTOR_STATE_CRASHED} {
		t.Run(state.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				guest := &waitGuest{}
				srv, ctrl := newWaitServer(t, guest)
				createWaitEnv(t, srv, ctrl, "eg-40", state, tlsPolicy("a.example.com", "b.example.com"))
				resp, err, elapsed := setAndWait(context.Background(), srv, "eg-40", tlsPolicy("a.example.com"))
				if err != nil {
					t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
				}
				if elapsed != 15*time.Second {
					t.Errorf("returned after %s, want 15s", elapsed)
				}
				if m := guest.guestMethods(); len(m) != 0 {
					t.Errorf("guest calls = %v, want none", m)
				}
				if ctrl.Resumes() != 0 || ctrl.Status("eg-40") != state {
					t.Errorf("resumes = %d, state %v; want no resume and %v", ctrl.Resumes(), ctrl.Status("eg-40"), state)
				}
				if p := resp.GetEnforcement().GetProbedHostnames(); len(p) != 0 {
					t.Errorf("probed = %v, want none", p)
				}
			})
		})
	}
}

// TestEG41WaitStopsProbingOnSuspend checks EG-41: once the wait reads
// SUSPENDING it makes no further ResolveHosts call and waits for the time
// condition, and its probes never enter the wake loop (only ResolveHosts
// reaches the guest, and nothing resumes the actor).
func TestEG41WaitStopsProbingOnSuspend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ctrl *fakecontrol.Server
		guest := &waitGuest{nxdomainAt: map[string]time.Time{}}
		guest.after = func(call int) {
			if call == 2 {
				ctrl.SetState("eg-41", ateapipb.ActorState_ACTOR_STATE_SUSPENDING)
			}
		}
		var srv *Server
		srv, ctrl = newWaitServer(t, guest)
		createWaitEnv(t, srv, ctrl, "eg-41", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
		resp, err, elapsed := setAndWait(context.Background(), srv, "eg-41", tlsPolicy("a.example.com"))
		if err != nil {
			t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
		}
		if elapsed != 15*time.Second {
			t.Errorf("returned after %s, want 15s", elapsed)
		}
		if c := guest.resolveCalls(); len(c) != 2 {
			t.Errorf("ResolveHosts calls = %v, want 2: none after SUSPENDING", c)
		}
		for _, m := range guest.guestMethods() {
			if m != resolveHostsMethod {
				t.Errorf("guest call %s, want only ResolveHosts (no wake probe)", m)
			}
		}
		if ctrl.Resumes() != 0 {
			t.Errorf("resumes = %d, want 0", ctrl.Resumes())
		}
		if p := resp.GetEnforcement().GetProbedHostnames(); !slices.Equal(p, []string{"b.example.com"}) {
			t.Errorf("probed = %v, want [b.example.com]", p)
		}
	})
}

// TestEG41WaitActorStates checks EG-41's other states: RESUMING and REVERTING
// skip the poll until RUNNING; DELETING, or an actor deleted during the
// wait, is NotFound.
func TestEG41WaitActorStates(t *testing.T) {
	for _, state := range []ateapipb.ActorState{ateapipb.ActorState_ACTOR_STATE_RESUMING, ateapipb.ActorState_ACTOR_STATE_REVERTING} {
		t.Run(state.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				guest := &waitGuest{nxdomainAt: map[string]time.Time{}}
				srv, ctrl := newWaitServer(t, guest)
				srv.EgressPolicyCacheTTL = 0
				createWaitEnv(t, srv, ctrl, "eg-41", state, tlsPolicy("a.example.com", "b.example.com"))
				start := time.Now()
				go func() {
					time.Sleep(3500 * time.Millisecond)
					ctrl.SetState("eg-41", ateapipb.ActorState_ACTOR_STATE_RUNNING)
				}()
				ctx, cancel := context.WithTimeout(context.Background(), 11*time.Second)
				defer cancel()
				_, err, _ := setAndWait(ctx, srv, "eg-41", tlsPolicy("a.example.com"))
				if status.Code(err) != codes.DeadlineExceeded {
					t.Errorf("err = %v, want DeadlineExceeded: b.example.com never answers NXDOMAIN", err)
				}
				guest.mu.Lock()
				at := slices.Clone(guest.at)
				guest.mu.Unlock()
				if len(at) == 0 || at[0].Sub(start) < 3500*time.Millisecond {
					t.Errorf("ResolveHosts call times %v after the start, want the first after the actor became RUNNING at 3.5s", at)
				}
			})
		})
	}

	t.Run("Unavailable then SUSPENDING", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var ctrl *fakecontrol.Server
			guest := &waitGuest{err: status.Error(codes.Unavailable, "suspending")}
			guest.after = func(int) { ctrl.SetState("eg-41", ateapipb.ActorState_ACTOR_STATE_SUSPENDING) }
			var srv *Server
			srv, ctrl = newWaitServer(t, guest)
			createWaitEnv(t, srv, ctrl, "eg-41", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
			_, err, elapsed := setAndWait(context.Background(), srv, "eg-41", tlsPolicy("a.example.com"))
			if err != nil || elapsed != 15*time.Second {
				t.Errorf("err %v after %s, want success at the span, 15s", err, elapsed)
			}
			if c := guest.resolveCalls(); len(c) != 1 {
				t.Errorf("ResolveHosts calls = %v, want 1: none after SUSPENDING", c)
			}
		})
	})

	t.Run("UNSPECIFIED", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &waitGuest{}
			srv, ctrl := newWaitServer(t, guest)
			createWaitEnv(t, srv, ctrl, "eg-41", ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED, tlsPolicy("a.example.com", "b.example.com"))
			_, err, _ := setAndWait(context.Background(), srv, "eg-41", tlsPolicy("a.example.com"))
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "written") {
				t.Errorf("err = %v, want Internal saying the policy is written", err)
			}
		})
	})

	t.Run("DELETING", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			guest := &waitGuest{}
			srv, ctrl := newWaitServer(t, guest)
			createWaitEnv(t, srv, ctrl, "eg-41", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
			ctrl.SetState("eg-41", ateapipb.ActorState_ACTOR_STATE_DELETING)
			_, err, _ := setAndWait(context.Background(), srv, "eg-41", tlsPolicy("a.example.com"))
			if status.Code(err) != codes.NotFound {
				t.Errorf("err = %v, want NotFound", err)
			}
			if c := guest.resolveCalls(); len(c) != 0 {
				t.Errorf("ResolveHosts calls = %v, want none", c)
			}
		})
	})

	t.Run("deleted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var ctrl *fakecontrol.Server
			guest := &waitGuest{nxdomainAt: map[string]time.Time{}}
			guest.after = func(int) {
				_, _ = ctrl.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: "eg-41"}})
			}
			var srv *Server
			srv, ctrl = newWaitServer(t, guest)
			createWaitEnv(t, srv, ctrl, "eg-41", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
			_, err, elapsed := setAndWait(context.Background(), srv, "eg-41", tlsPolicy("a.example.com"))
			if status.Code(err) != codes.NotFound || elapsed != time.Second {
				t.Errorf("err %v after %s, want NotFound at the next poll, 1s", err, elapsed)
			}
		})
	})
}

// TestEG42WaitReportsProbesAndDuration checks EG-42: the response lists the
// hostnames the server probed and the time it waited, also when it waited
// for nothing.
func TestEG42WaitReportsProbesAndDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl := newWaitServer(t, &waitGuest{})
		createWaitEnv(t, srv, ctrl, "eg-42", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com", "c.example.com"))
		resp, err, _ := setAndWait(context.Background(), srv, "eg-42", tlsPolicy("b.example.com"))
		if err != nil {
			t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
		}
		e := resp.GetEnforcement()
		if !slices.Equal(e.GetProbedHostnames(), []string{"a.example.com", "c.example.com"}) || e.GetWaited().AsDuration() != 15*time.Second {
			t.Errorf("enforcement = %v, want probes of a and c.example.com and 15s waited", e)
		}

		resp, err, _ = setAndWait(context.Background(), srv, "eg-42", tlsPolicy("b.example.com", "d.example.com"))
		if err != nil {
			t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
		}
		if e := resp.GetEnforcement(); e == nil || len(e.GetProbedHostnames()) != 0 || e.GetWaited().AsDuration() != 0 {
			t.Errorf("enforcement after a change 15s later that removes nothing = %v, want one with no probes and 0s waited", e)
		}
	})
}

// TestEG49WaitOlderGuestFailsFast checks EG-49: a guest that answers
// ResolveHosts with Unimplemented ends the wait at once with
// FailedPrecondition, and the new policy stays written.
func TestEG49WaitOlderGuestFailsFast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		guest := &waitGuest{err: status.Error(codes.Unimplemented, "unknown service ateenv.v1alpha.NetworkService")}
		srv, ctrl := newWaitServer(t, guest)
		createWaitEnv(t, srv, ctrl, "eg-49", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
		next := tlsPolicy("a.example.com")
		_, err, elapsed := setAndWait(context.Background(), srv, "eg-49", next)
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "NetworkService") || !strings.Contains(err.Error(), "written") {
			t.Errorf("err = %v, want FailedPrecondition naming NetworkService and saying the policy is written", err)
		}
		if elapsed != 0 {
			t.Errorf("returned after %s, want at once", elapsed)
		}
		got, err := srv.GetEnvironmentEgressPolicy(context.Background(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-49"})
		if err != nil || !proto.Equal(got.GetEgressPolicy(), next) {
			t.Errorf("GetEnvironmentEgressPolicy = %v, %v; want the new rules", got.GetEgressPolicy(), err)
		}
	})
}

// TestEG36WaitMalformedGuestResponse checks that the wait fails loudly, with
// Internal, when the guest returns fewer results than hostnames.
func TestEG36WaitMalformedGuestResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl := newWaitServer(t, &waitGuest{short: true})
		createWaitEnv(t, srv, ctrl, "eg-36", ateapipb.ActorState_ACTOR_STATE_RUNNING, tlsPolicy("a.example.com", "b.example.com"))
		_, err, _ := setAndWait(context.Background(), srv, "eg-36", tlsPolicy("a.example.com"))
		if status.Code(err) != codes.Internal {
			t.Errorf("err = %v, want Internal", err)
		}
	})
}
