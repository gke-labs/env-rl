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
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/guest/network"
	"github.com/agent-substrate/env/internal/apiservice"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// fakeNetwork is a guest NetworkService that answers each hostname by its
// first label and records the requests.
type fakeNetwork struct {
	ateenvv1alpha.UnimplementedNetworkServiceServer
	mu       sync.Mutex
	requests [][]string
	// unavailable is how many calls answer Unavailable first, as a guest
	// that went to sleep after its last call does.
	unavailable int
}

func (f *fakeNetwork) ResolveHosts(_ context.Context, req *ateenvv1alpha.ResolveHostsRequest) (*ateenvv1alpha.ResolveHostsResponse, error) {
	f.mu.Lock()
	f.requests = append(f.requests, slices.Clone(req.GetHostnames()))
	unavailable := f.unavailable > 0
	if unavailable {
		f.unavailable--
	}
	f.mu.Unlock()
	if unavailable {
		return nil, status.Error(codes.Unavailable, "asleep")
	}
	resp := &ateenvv1alpha.ResolveHostsResponse{}
	for _, h := range req.GetHostnames() {
		r := &ateenvv1alpha.HostResolution{Hostname: h}
		switch strings.ToLower(strings.SplitN(h, ".", 2)[0]) {
		case "blocked":
			r.Result = &ateenvv1alpha.HostResolution_Nxdomain{Nxdomain: &emptypb.Empty{}}
		case "empty":
			r.Result = &ateenvv1alpha.HostResolution_NoRecords{NoRecords: &emptypb.Empty{}}
		case "slow":
			r.Result = &ateenvv1alpha.HostResolution_Error{Error: "timeout"}
		default:
			r.Result = &ateenvv1alpha.HostResolution_Addresses{Addresses: &ateenvv1alpha.Addresses{Ips: []string{"192.0.2.1", "2001:db8::1"}}}
		}
		resp.Results = append(resp.Results, r)
	}
	return resp, nil
}

func (f *fakeNetwork) calls() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests)
}

// malformedNetwork is a guest NetworkService that answers with a fixed,
// broken response.
type malformedNetwork struct {
	ateenvv1alpha.UnimplementedNetworkServiceServer
	resp *ateenvv1alpha.ResolveHostsResponse
}

func (m *malformedNetwork) ResolveHosts(context.Context, *ateenvv1alpha.ResolveHostsRequest) (*ateenvv1alpha.ResolveHostsResponse, error) {
	return m.resp, nil
}

// TestEG33CheckEnvironmentEgressMalformedGuestResponse checks that
// CheckEnvironmentEgress fails loudly, with Internal, on a guest response it
// cannot map: a result count other than the hostname count, or a result
// whose oneof is unset.
func TestEG33CheckEnvironmentEgressMalformedGuestResponse(t *testing.T) {
	te := newFullTestEnv(t)
	for name, resp := range map[string]*ateenvv1alpha.ResolveHostsResponse{
		"fewer results": {Results: []*ateenvv1alpha.HostResolution{
			{Hostname: "a.example.com", Result: &ateenvv1alpha.HostResolution_Nxdomain{Nxdomain: &emptypb.Empty{}}},
		}},
		"unset result": {Results: []*ateenvv1alpha.HostResolution{
			{Hostname: "a.example.com", Result: &ateenvv1alpha.HostResolution_Nxdomain{Nxdomain: &emptypb.Empty{}}},
			{Hostname: "b.example.com"},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			id := "eg-33-" + strings.ReplaceAll(name, " ", "-")
			registerNetworkGuest(t, te, id, &malformedNetwork{resp: resp})
			_, err := check(te, id, "a.example.com", "b.example.com")
			if status.Code(err) != codes.Internal {
				t.Errorf("code %v (%v), want Internal", status.Code(err), err)
			}
		})
	}
}

// registerNetworkGuest creates an environment and serves a guest with only
// net on the fake router (nil serves no NetworkService). The wake probe gets
// Unimplemented from such a guest, which counts as awake.
func registerNetworkGuest(t *testing.T, te *testEnv, id string, net ateenvv1alpha.NetworkServiceServer) {
	t.Helper()
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	srv := grpc.NewServer()
	if net != nil {
		ateenvv1alpha.RegisterNetworkServiceServer(srv, net)
	}
	t.Cleanup(srv.Stop)
	te.router.Register(id, srv)
}

func check(te *testEnv, id string, hosts ...string) (*ateenvv1alpha.CheckEnvironmentEgressResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return te.envClient.CheckEnvironmentEgress(ctx, &ateenvv1alpha.CheckEnvironmentEgressRequest{Id: id, Hostnames: hosts})
}

// TestEG33CheckEnvironmentEgress checks EG-33: CheckEnvironmentEgress wakes
// a suspended environment, forwards to the guest's ResolveHosts through
// guestSession, and returns its results; NotFound for an unknown
// environment, and FailedPrecondition for a guest without NetworkService.
func TestEG33CheckEnvironmentEgress(t *testing.T) {
	te := newFullTestEnv(t)
	fake := &fakeNetwork{}
	registerNetworkGuest(t, te, "eg-33", fake)
	te.control.SetState("eg-33", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	// The fake router has no resume path of its own; stand in for it.
	go func() {
		time.Sleep(500 * time.Millisecond)
		te.control.SetState("eg-33", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	}()

	hosts := []string{"PyPI.org.", "blocked.example.com", "empty.example.com", "slow.example.com"}
	start := time.Now()
	got, err := check(te, "eg-33", hosts...)
	if err != nil {
		t.Fatalf("CheckEnvironmentEgress: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 400*time.Millisecond {
		t.Errorf("returned after %s, before the environment was running", elapsed)
	}
	want := &ateenvv1alpha.CheckEnvironmentEgressResponse{Results: []*ateenvv1alpha.EgressHostCheck{
		{Hostname: "PyPI.org.", Result: &ateenvv1alpha.EgressHostCheck_Addresses{Addresses: &ateenvv1alpha.EgressHostAddresses{Ips: []string{"192.0.2.1", "2001:db8::1"}}}},
		{Hostname: "blocked.example.com", Result: &ateenvv1alpha.EgressHostCheck_Nxdomain{Nxdomain: &emptypb.Empty{}}},
		{Hostname: "empty.example.com", Result: &ateenvv1alpha.EgressHostCheck_NoRecords{NoRecords: &emptypb.Empty{}}},
		{Hostname: "slow.example.com", Result: &ateenvv1alpha.EgressHostCheck_Error{Error: "timeout"}},
	}}
	if !proto.Equal(got, want) {
		t.Errorf("response = %v, want %v", got, want)
	}
	if calls := fake.calls(); len(calls) != 1 || !slices.Equal(calls[0], hosts) {
		t.Errorf("ResolveHosts requests = %v, want one with %v", calls, hosts)
	}
	if _, total := te.router.GuestRequests("/ateenv.v1alpha.NetworkService/ResolveHosts"); total != 1 {
		t.Errorf("router forwarded %d ResolveHosts calls, want 1", total)
	}

	for _, hosts := range [][]string{{"pypi.org"}, nil} {
		if _, err := check(te, "missing", hosts...); status.Code(err) != codes.NotFound {
			t.Errorf("unknown environment with hostnames %v: code %v (%v), want NotFound", hosts, status.Code(err), err)
		}
	}
	if _, err := check(te, "", "pypi.org"); status.Code(err) != codes.InvalidArgument {
		t.Errorf("empty id: code %v (%v), want InvalidArgument", status.Code(err), err)
	}

	registerNetworkGuest(t, te, "eg-33-old", nil)
	_, err = check(te, "eg-33-old", "pypi.org")
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "NetworkService") {
		t.Errorf("guest without NetworkService: %v, want FailedPrecondition naming NetworkService", err)
	}
}

// TestEG34CheckEnvironmentEgressInvalidNoWake checks EG-34: an invalid
// hostname, a wildcard, an IP literal, or more than 256 hostnames is
// InvalidArgument and does not wake a suspended environment, and an empty
// list returns an empty response with no ResolveHosts call and no wake. The
// server refuses exactly what the guest's ResolveHosts refuses.
func TestEG34CheckEnvironmentEgressInvalidNoWake(t *testing.T) {
	te := newFullTestEnv(t)
	fake := &fakeNetwork{}
	registerNetworkGuest(t, te, "eg-34", fake)
	te.control.SetState("eg-34", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	var routed atomic.Int32
	te.router.Running = func(id string) bool {
		routed.Add(1)
		return te.control.Status(id) == ateapipb.ActorState_ACTOR_STATE_RUNNING
	}
	te.srv.WakeBudget = 2 * time.Second // a wake attempt fails here with Unavailable

	tooMany := make([]string, 257)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("h%d.example.com", i)
	}
	invalid := [][]string{
		{"not a name"}, {"*.example.com"}, {"*"}, {"10.0.0.1"}, {"::1"}, {""}, {"."},
		{"-bad.example.com"}, {"example.123"}, {"under_score.example.com"},
		{strings.Repeat("a", 64) + ".com"}, {"pypi.org", "ok.example.com", "bad..example.com"},
		tooMany,
	}
	guest := network.NewService(network.Config{ResolvConf: filepath.Join(t.TempDir(), "absent")})
	for _, hosts := range invalid {
		name := strings.Join(hosts, ",")
		if len(name) > 40 {
			name = name[:40]
		}
		_, gerr := guest.ResolveHosts(t.Context(), &ateenvv1alpha.ResolveHostsRequest{Hostnames: hosts})
		if status.Code(gerr) != codes.InvalidArgument {
			t.Errorf("%s: the guest answers %v, want InvalidArgument: the case is not invalid", name, gerr)
		}
		if _, err := check(te, "eg-34", hosts...); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: code %v (%v), want InvalidArgument", name, status.Code(err), err)
		}
	}

	got, err := check(te, "eg-34")
	if err != nil || len(got.GetResults()) != 0 {
		t.Errorf("empty list = %v, %v, want an empty response", got, err)
	}

	if n := routed.Load(); n != 0 {
		t.Errorf("the router got %d requests, want 0: the API tried to wake the environment", n)
	}
	if calls := fake.calls(); len(calls) != 0 {
		t.Errorf("ResolveHosts requests = %v, want none", calls)
	}
	if st := te.control.Status("eg-34"); st != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("actor state = %v, want SUSPENDED", st)
	}
	if n := te.control.Resumes(); n != 0 {
		t.Errorf("ResumeActor calls = %d, want 0", n)
	}

	// Names the guest accepts pass the server's check too. The guest answers
	// FailedPrecondition for them here: its resolv.conf is absent.
	valid := []string{
		strings.Repeat("a", 63) + ".com", strings.Repeat("a.", 125) + "com", "xn--p1ai.example",
		"1.example.com", "a-b.c.", "PyPI.org", "localhost",
	}
	for _, h := range valid {
		if _, gerr := guest.ResolveHosts(t.Context(), &ateenvv1alpha.ResolveHostsRequest{Hostnames: []string{h}}); status.Code(gerr) != codes.FailedPrecondition {
			t.Errorf("%s: the guest answers %v, want FailedPrecondition: the case is not valid", h, gerr)
		}
	}
	te.control.SetState("eg-34", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	if _, err := check(te, "eg-34", valid...); err != nil {
		t.Errorf("valid hostnames %v: %v", valid, err)
	}
	if calls := fake.calls(); len(calls) != 1 || !slices.Equal(calls[0], valid) {
		t.Errorf("ResolveHosts requests = %v, want one with the valid hostnames", calls)
	}
}

// TestEG33CheckEnvironmentEgressReplaysAfterStaleWake checks EG-33 under
// -reactive-wake: when the awake cache says the environment runs but the
// guest answers Unavailable, the server wakes it and asks again once.
func TestEG33CheckEnvironmentEgressReplaysAfterStaleWake(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.ReactiveWake = true
	fake := &fakeNetwork{}
	registerNetworkGuest(t, te, "eg-33-stale", fake)
	if _, err := check(te, "eg-33-stale", "pypi.org"); err != nil {
		t.Fatalf("first CheckEnvironmentEgress: %v", err)
	}
	if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/eg-33-stale") {
		t.Fatal("the first call did not cache the environment as awake")
	}
	fake.mu.Lock()
	fake.unavailable = 1
	fake.mu.Unlock()
	got, err := check(te, "eg-33-stale", "blocked.example.com")
	if err != nil {
		t.Fatalf("CheckEnvironmentEgress after a stale wake: %v", err)
	}
	if len(got.GetResults()) != 1 || got.GetResults()[0].GetNxdomain() == nil {
		t.Errorf("results = %v, want nxdomain for blocked.example.com", got.GetResults())
	}
	if calls := fake.calls(); len(calls) != 3 {
		t.Errorf("ResolveHosts calls = %d (%v), want 3: the first call, the Unavailable one and its replay", len(calls), calls)
	}
}

// TestEG49WaitOlderGuestFailsFastThroughRouter checks EG-49 over the router:
// the wait's probe reaches a guest without NetworkService through the fake
// router, and the call returns FailedPrecondition at once with the new
// policy written. The guest gets no wake probe.
func TestEG49WaitOlderGuestFailsFastThroughRouter(t *testing.T) {
	te := newFullTestEnv(t)
	registerNetworkGuest(t, te, "eg-49", nil)
	tls := func(hosts ...string) *ateenvv1alpha.EgressPolicy {
		return &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{{Protocol: &ateenvv1alpha.EgressRule_TlsPassthrough{TlsPassthrough: &ateenvv1alpha.TlsPassthroughRule{
			Hostnames: hosts,
			Ports:     &ateenvv1alpha.Ports{Numbers: []int32{443}},
		}}}}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := te.envClient.SetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Id: "eg-49", EgressPolicy: tls("pypi.org", "blocked.example.com")}); err != nil {
		t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
	}
	start := time.Now()
	_, err := te.envClient.SetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Id: "eg-49", EgressPolicy: tls("pypi.org"), WaitForEnforcement: true})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "NetworkService") {
		t.Errorf("err = %v, want FailedPrecondition naming NetworkService", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("returned after %s, want at once", elapsed)
	}
	if _, total := te.router.GuestRequests("/ateenv.v1alpha.NetworkService/ResolveHosts"); total != 1 {
		t.Errorf("router forwarded %d ResolveHosts calls, want 1", total)
	}
	if _, total := te.router.GuestRequests("/ateenv.v1alpha.ProcessService/GetProcess"); total != 0 {
		t.Errorf("router forwarded %d wake probes, want 0", total)
	}
	got, err := te.envClient.GetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-49"})
	if err != nil || !slices.Equal(got.GetEgressPolicy().GetRules()[0].GetTlsPassthrough().GetHostnames(), []string{"pypi.org"}) {
		t.Errorf("GetEnvironmentEgressPolicy = %v, %v; want the new rules", got, err)
	}
}

// TestWF16CheckEnvironmentEgressCrashedSkipsRouter checks WF-16: with non-empty
// hostnames on a CRASHED actor, CheckEnvironmentEgress fails at once with
// FailedPrecondition, the crashed trailer, and the crash reason when set,
// sending zero router probes and no second actor read (and evicting the awake
// cache when ReactiveWake is enabled).
func TestWF16CheckEnvironmentEgressCrashedSkipsRouter(t *testing.T) {
	for _, reactive := range []bool{false, true} {
		for _, reason := range []string{"worker node preempted", ""} {
			name := fmt.Sprintf("reactive=%t/reason=%t", reactive, reason != "")
			t.Run(name, func(t *testing.T) {
				te := newFullTestEnv(t)
				te.srv.ReactiveWake = reactive
				te.srv.WakeBudget = 5 * time.Second
				fake := &fakeNetwork{}
				id := fmt.Sprintf("wf16-%t-%t", reactive, reason != "")
				registerNetworkGuest(t, te, id, fake)

				var routed atomic.Int32
				te.router.Running = func(actorID string) bool {
					routed.Add(1)
					return te.control.Status(actorID) == ateapipb.ActorState_ACTOR_STATE_RUNNING
				}

				if reactive {
					if _, err := check(te, id, "pypi.org"); err != nil {
						t.Fatalf("warm CheckEnvironmentEgress: %v", err)
					}
					if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
						t.Fatal("expected environment to be cached awake before crash")
					}
				}

				if reason != "" {
					te.control.Crash(id, reason)
				} else {
					te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_CRASHED)
				}

				routedBefore := routed.Load()
				getsBefore := te.control.Gets()
				resolveBefore := len(fake.calls())

				var trailer metadata.MD
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				_, err := te.envClient.CheckEnvironmentEgress(ctx, &ateenvv1alpha.CheckEnvironmentEgressRequest{
					Id:        id,
					Hostnames: []string{"pypi.org"},
				}, grpc.Trailer(&trailer))

				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("code = %v (%v), want FailedPrecondition", status.Code(err), err)
				}
				if got := trailer.Get(apiservice.StartFailureKey); len(got) != 1 || got[0] != apiservice.StartFailureCrashed {
					t.Errorf("trailer %s = %v, want [%q]", apiservice.StartFailureKey, got, apiservice.StartFailureCrashed)
				}
				if reason != "" && !strings.Contains(status.Convert(err).Message(), reason) {
					t.Errorf("message %q does not contain crash reason %q", err, reason)
				}
				if got := routed.Load() - routedBefore; got != 0 {
					t.Errorf("router saw %d calls, want 0", got)
				}
				if got := te.control.Gets() - getsBefore; got != 1 {
					t.Errorf("GetActor calls = %d, want 1", got)
				}
				if got := len(fake.calls()) - resolveBefore; got != 0 {
					t.Errorf("ResolveHosts calls = %d, want 0", got)
				}
				if reactive && te.srv.IsAwakeCached(apiservice.DefaultAtespace+"/"+id) {
					t.Error("expected crashed environment to be evicted from awake cache")
				}
			})
		}
	}

	for _, tc := range []struct {
		name        string
		transition  func(te *testEnv, id string)
		wantCode    codes.Code
		wantTrailer string
		wantSubstr  string
	}{
		{
			name: "mid_call_crashed",
			transition: func(te *testEnv, id string) {
				te.control.Crash(id, "crashed mid-call")
			},
			wantCode:    codes.FailedPrecondition,
			wantTrailer: apiservice.StartFailureCrashed,
			wantSubstr:  "crashed mid-call",
		},
		{
			name: "mid_call_deleting",
			transition: func(te *testEnv, id string) {
				te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_DELETING)
			},
			wantCode: codes.NotFound,
		},
		{
			name: "mid_call_deleted",
			transition: func(te *testEnv, id string) {
				_, _ = te.control.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{
					Actor: &ateapipb.ObjectRef{Atespace: apiservice.DefaultAtespace, Name: id},
				})
			},
			wantCode: codes.NotFound,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := newFullTestEnv(t)
			te.srv.ReactiveWake = true
			te.srv.WakeBudget = 5 * time.Second
			fake := &fakeNetwork{}
			id := "wf16-" + strings.ReplaceAll(tc.name, "_", "-")
			registerNetworkGuest(t, te, id, fake)
			if _, err := check(te, id, "pypi.org"); err != nil {
				t.Fatalf("warm CheckEnvironmentEgress: %v", err)
			}
			if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Fatal("expected environment to be cached awake")
			}

			var routed atomic.Int32
			te.router.Running = func(actorID string) bool {
				if routed.Add(1) == 1 {
					tc.transition(te, actorID)
				}
				return te.control.Status(actorID) == ateapipb.ActorState_ACTOR_STATE_RUNNING
			}

			getsBefore := te.control.Gets()
			var trailer metadata.MD
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := te.envClient.CheckEnvironmentEgress(ctx, &ateenvv1alpha.CheckEnvironmentEgressRequest{
				Id:        id,
				Hostnames: []string{"pypi.org"},
			}, grpc.Trailer(&trailer))

			if status.Code(err) != tc.wantCode {
				t.Fatalf("code = %v (%v), want %v", status.Code(err), err, tc.wantCode)
			}
			gotTrailer := ""
			if v := trailer.Get(apiservice.StartFailureKey); len(v) > 0 {
				gotTrailer = v[0]
			}
			if gotTrailer != tc.wantTrailer {
				t.Errorf("trailer %s = %q, want %q", apiservice.StartFailureKey, gotTrailer, tc.wantTrailer)
			}
			if tc.wantSubstr != "" && !strings.Contains(status.Convert(err).Message(), tc.wantSubstr) {
				t.Errorf("message %q does not contain %q", err, tc.wantSubstr)
			}
			if got := routed.Load(); got != 1 {
				t.Errorf("router hits = %d, want 1", got)
			}
			if got := te.control.Gets() - getsBefore; got != 2 {
				t.Errorf("GetActor calls = %d, want 2 (initial read + fast-path check)", got)
			}
			if te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
				t.Error("expected awake cache to be evicted")
			}
		})
	}
}

// TestWF16CheckEnvironmentEgressDeletingSkipsRouter checks that
// CheckEnvironmentEgress with non-empty hostnames on a DELETING actor fails at
// once with NotFound and no StartFailure trailer, sending zero router probes
// and no second actor read (and evicting the awake cache when ReactiveWake is
// enabled).
func TestWF16CheckEnvironmentEgressDeletingSkipsRouter(t *testing.T) {
	for _, reactive := range []bool{false, true} {
		t.Run(fmt.Sprintf("reactive=%t", reactive), func(t *testing.T) {
			te := newFullTestEnv(t)
			te.srv.ReactiveWake = reactive
			te.srv.WakeBudget = 5 * time.Second
			fake := &fakeNetwork{}
			id := fmt.Sprintf("wf16-del-%t", reactive)
			registerNetworkGuest(t, te, id, fake)

			var routed atomic.Int32
			te.router.Running = func(actorID string) bool {
				routed.Add(1)
				return te.control.Status(actorID) == ateapipb.ActorState_ACTOR_STATE_RUNNING
			}

			if reactive {
				if _, err := check(te, id, "pypi.org"); err != nil {
					t.Fatalf("warm CheckEnvironmentEgress: %v", err)
				}
				if !te.srv.IsAwakeCached(apiservice.DefaultAtespace + "/" + id) {
					t.Fatal("expected environment to be cached awake before deleting")
				}
			}

			te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_DELETING)

			routedBefore := routed.Load()
			getsBefore := te.control.Gets()
			resolveBefore := len(fake.calls())

			var trailer metadata.MD
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := te.envClient.CheckEnvironmentEgress(ctx, &ateenvv1alpha.CheckEnvironmentEgressRequest{
				Id:        id,
				Hostnames: []string{"pypi.org"},
			}, grpc.Trailer(&trailer))

			if status.Code(err) != codes.NotFound {
				t.Fatalf("code = %v (%v), want NotFound", status.Code(err), err)
			}
			if got := trailer.Get(apiservice.StartFailureKey); len(got) != 0 {
				t.Errorf("trailer %s = %v, want empty", apiservice.StartFailureKey, got)
			}
			if got := routed.Load() - routedBefore; got != 0 {
				t.Errorf("router saw %d calls, want 0", got)
			}
			if got := te.control.Gets() - getsBefore; got != 1 {
				t.Errorf("GetActor calls = %d, want 1", got)
			}
			if got := len(fake.calls()) - resolveBefore; got != 0 {
				t.Errorf("ResolveHosts calls = %d, want 0", got)
			}
			if reactive && te.srv.IsAwakeCached(apiservice.DefaultAtespace+"/"+id) {
				t.Error("expected deleting environment to be evicted from awake cache")
			}
		})
	}
}

// TestWF16CheckEnvironmentEgressEmptyHostnamesKeepsEG34 checks WF-16 and
// EG-34: an empty hostnames list on a CRASHED or DELETING environment still
// returns {} with no error, no crashed trailer, and zero router calls.
func TestWF16CheckEnvironmentEgressEmptyHostnamesKeepsEG34(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(te *testEnv, id string)
	}{
		{
			name: "crashed",
			setup: func(te *testEnv, id string) {
				te.control.Crash(id, "oom")
			},
		},
		{
			name: "deleting",
			setup: func(te *testEnv, id string) {
				te.control.SetState(id, ateapipb.ActorState_ACTOR_STATE_DELETING)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := newFullTestEnv(t)
			fake := &fakeNetwork{}
			id := "wf16-empty-" + tc.name
			registerNetworkGuest(t, te, id, fake)
			var routed atomic.Int32
			te.router.Running = func(actorID string) bool {
				routed.Add(1)
				return te.control.Status(actorID) == ateapipb.ActorState_ACTOR_STATE_RUNNING
			}
			tc.setup(te, id)

			for _, hosts := range [][]string{nil, {}} {
				getsBefore := te.control.Gets()
				var trailer metadata.MD
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				got, err := te.envClient.CheckEnvironmentEgress(ctx, &ateenvv1alpha.CheckEnvironmentEgressRequest{
					Id:        id,
					Hostnames: hosts,
				}, grpc.Trailer(&trailer))
				cancel()
				if err != nil || len(got.GetResults()) != 0 {
					t.Fatalf("hosts=%v: got (%v, %v), want empty response with nil error", hosts, got, err)
				}
				if v := trailer.Get(apiservice.StartFailureKey); len(v) != 0 {
					t.Errorf("hosts=%v: trailer %s = %v, want empty", hosts, apiservice.StartFailureKey, v)
				}
				if got := te.control.Gets() - getsBefore; got != 1 {
					t.Errorf("hosts=%v: GetActor calls = %d, want 1", hosts, got)
				}
			}
			if routed.Load() != 0 {
				t.Errorf("router saw %d calls, want 0", routed.Load())
			}
			if len(fake.calls()) != 0 {
				t.Errorf("ResolveHosts calls = %v, want 0", fake.calls())
			}
		})
	}
}
