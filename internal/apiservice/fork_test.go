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
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestForkEnvironment checks AE-12: the copies are created from one tag of
// the source's snapshot, under the source's template and selector, after a
// local suspend of a running source; the tag stays.
func TestForkEnvironment(t *testing.T) {
	client, control := newTestEnv(t)
	control.RequireSourceTag = true
	ctx := context.Background()
	selector := map[string]string{"pool": "a"}
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "src", Atespace: "fork-space", Template: &ateenvv1alpha.Template{Name: "tmpl"}, WorkerSelector: selector,
	}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}

	resp, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Atespace: "fork-space", Count: 3, IdPrefix: "branch",
	})
	if err != nil {
		t.Fatalf("ForkEnvironment: %v", err)
	}
	var got []string
	for _, e := range resp.GetEnvironments() {
		got = append(got, e.GetId())
		if e.GetAtespace() != "fork-space" || e.GetTemplate().GetName() != "tmpl" || !maps.Equal(e.GetWorkerSelector(), selector) {
			t.Errorf("copy %s = %v, want atespace fork-space, template tmpl, selector %v", e.GetId(), e, selector)
		}
	}
	if want := []string{"branch-0", "branch-1", "branch-2"}; !slices.Equal(got, want) {
		t.Errorf("copies = %v, want %v", got, want)
	}
	if got := control.SuspendModes; len(got) != 1 || got[0] != ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
		t.Errorf("suspend modes = %v, want one ASYNCHRONOUS (local)", got)
	}
	if got := control.TagNames(); len(got) != 1 || got[0] != resp.GetSourceTag() {
		t.Errorf("tags = %v, want only %q", got, resp.GetSourceTag())
	}
	for _, a := range control.Created() {
		if !strings.HasPrefix(a.GetMetadata().GetName(), "branch-") {
			continue
		}
		if ref := a.GetSourceTag(); ref.GetName() != resp.GetSourceTag() || ref.GetAtespace() != "fork-space" {
			t.Errorf("copy %s source_tag = %v, want fork-space/%s", a.GetMetadata().GetName(), ref, resp.GetSourceTag())
		}
	}

	// A second fork of the now suspended source suspends nothing new and
	// gets its own tag and default ids.
	resp2, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Atespace: "fork-space", Count: 2, WorkerSelector: map[string]string{"pool": "b"},
	})
	if err != nil {
		t.Fatalf("second ForkEnvironment: %v", err)
	}
	if resp2.GetSourceTag() == resp.GetSourceTag() {
		t.Errorf("second fork reused tag %q", resp.GetSourceTag())
	}
	for _, e := range resp2.GetEnvironments() {
		if !strings.HasPrefix(e.GetId(), "src-") || e.GetWorkerSelector()["pool"] != "b" {
			t.Errorf("copy %s selector %v, want id src-<hex>-<i> and pool b", e.GetId(), e.GetWorkerSelector())
		}
	}
}

// TestForkEnvironmentPartialFailure checks AE-13: one copy that fails
// deletes the copies created and the tag, and returns the error.
func TestForkEnvironmentPartialFailure(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := context.Background()
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	control.FailCreates(1, codes.ResourceExhausted, "quota")

	_, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 4, IdPrefix: "b"})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("ForkEnvironment = %v, want ResourceExhausted", err)
	}
	if got := control.ActorNames(); !slices.Equal(got, []string{"src"}) {
		t.Errorf("actors after a failed fork = %v, want only src", got)
	}
	if got := control.Deletes(); got != 3 {
		t.Errorf("deletes = %d, want the 3 copies created", got)
	}
	if got := control.TagNames(); len(got) != 0 || control.TagDeletes() != 1 {
		t.Errorf("tags = %v after %d deletes, want none after 1", got, control.TagDeletes())
	}
}

// TestForkEnvironmentCleansUpLostReply checks AE-13 for a create that
// landed while its reply was lost: the cleanup deletes that copy too, and
// leaves an id another environment holds alone.
func TestForkEnvironmentCleansUpLostReply(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := context.Background()
	for _, id := range []string{"src", "taken"} {
		if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
			t.Fatalf("CreateEnvironment %s: %v", id, err)
		}
	}
	control.PlanCreates("lost", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "reply lost", Stored: true})

	_, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"ok", "lost", "taken"}})
	if err == nil {
		t.Fatal("ForkEnvironment succeeded, want an error")
	}
	got := control.ActorNames()
	slices.Sort(got)
	if want := []string{"src", "taken"}; !slices.Equal(got, want) {
		t.Errorf("actors after a failed fork = %v, want %v", got, want)
	}
	if got := control.TagNames(); len(got) != 0 {
		t.Errorf("tags = %v, want none", got)
	}
}

// TestForkEnvironmentKeepsHolderOfID checks AE-13 for a create that was cut
// off on an id another environment holds: the cleanup leaves that
// environment, which the fork's tag did not seed.
func TestForkEnvironmentKeepsHolderOfID(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := context.Background()
	for _, id := range []string{"src", "taken"} {
		if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
			t.Fatalf("CreateEnvironment %s: %v", id, err)
		}
	}
	control.PlanCreates("taken", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "cut off"})

	_, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"ok", "taken"}})
	if err == nil {
		t.Fatal("ForkEnvironment succeeded, want an error")
	}
	got := control.ActorNames()
	slices.Sort(got)
	if want := []string{"src", "taken"}; !slices.Equal(got, want) {
		t.Errorf("actors after a failed fork = %v, want %v", got, want)
	}
	if got := control.TagNames(); len(got) != 0 {
		t.Errorf("tags = %v, want none", got)
	}
}

// TestForkEnvironmentRejects checks AE-12's refusals: bad counts and ids,
// given or generated, are InvalidArgument before any suspend or tag, a
// missing source is NotFound, and a source with no snapshot to tag fails
// without a copy.
func TestForkEnvironmentRejects(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := context.Background()
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	for _, tc := range []struct {
		name string
		req  *ateenvv1alpha.ForkEnvironmentRequest
		want codes.Code
	}{
		{"no id", &ateenvv1alpha.ForkEnvironmentRequest{Count: 1}, codes.InvalidArgument},
		{"zero count", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src"}, codes.InvalidArgument},
		{"count above max", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: apiservice.MaxForkCount + 1}, codes.InvalidArgument},
		{"ids do not match count", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2, Ids: []string{"a"}}, codes.InvalidArgument},
		{"repeated id", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"a", "a"}}, codes.InvalidArgument},
		{"ids and prefix", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"a"}, IdPrefix: "p"}, codes.InvalidArgument},
		{"prefix too long", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 1, IdPrefix: strings.Repeat("p", 62)}, codes.InvalidArgument},
		{"id not a short name", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"ok", "BAD_ID"}}, codes.InvalidArgument},
		{"empty id", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{""}}, codes.InvalidArgument},
		{"prefix not a short name", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2, IdPrefix: "Branch"}, codes.InvalidArgument},
		{"prefix with a leading dash", &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 1, IdPrefix: "-b"}, codes.InvalidArgument},
		{"missing source", &ateenvv1alpha.ForkEnvironmentRequest{Id: "nope", Count: 1}, codes.NotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := client.ForkEnvironment(ctx, tc.req); status.Code(err) != tc.want {
				t.Errorf("ForkEnvironment = %v, want %v", err, tc.want)
			}
		})
	}
	if control.Creates() != 1 || len(control.SuspendModes) != 0 || len(control.TagNames()) != 0 || control.TagDeletes() != 0 {
		t.Errorf("creates = %d, suspends = %v, tags = %v, tag deletes = %d, want only the source's create",
			control.Creates(), control.SuspendModes, control.TagNames(), control.TagDeletes())
	}
	// The count in the error is the one checked: the number of ids.
	ids := make([]string, apiservice.MaxForkCount+1)
	for i := range ids {
		ids[i] = fmt.Sprintf("c-%d", i)
	}
	if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: ids}); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), fmt.Sprintf("count %d ", len(ids))) {
		t.Errorf("fork of %d ids = %v, want InvalidArgument naming count %d", len(ids), err, len(ids))
	}

	// A crashed source cannot be suspended: no tag, no copy.
	control.SetState("src", ateapipb.ActorState_ACTOR_STATE_CRASHED)
	if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 1}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("fork of a crashed source = %v, want FailedPrecondition", err)
	}
	// A tag that fails leaves no copy.
	control.SetState("src", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	control.FailCreateTags(1, codes.Unavailable, false)
	if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"x"}}); status.Code(err) != codes.Unavailable {
		t.Errorf("fork with a failing tag = %v, want Unavailable", err)
	}
	if control.Creates() != 1 || len(control.TagNames()) != 0 {
		t.Errorf("creates = %d, tags = %v, want no copy and no tag", control.Creates(), control.TagNames())
	}
}

// TestForkEnvironmentDeletesCutOffTag checks AE-13 for a CreateTag that
// stored the tag while its reply was lost: the fork deletes the tag and
// makes no copy.
func TestForkEnvironmentDeletesCutOffTag(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := context.Background()
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	control.FailCreateTags(1, codes.Unavailable, true)

	if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2}); status.Code(err) != codes.Unavailable {
		t.Fatalf("ForkEnvironment = %v, want Unavailable", err)
	}
	if got := control.TagNames(); len(got) != 0 || control.TagDeletes() != 1 {
		t.Errorf("tags = %v after %d deletes, want none after 1", got, control.TagDeletes())
	}
	if got := control.Creates(); got != 1 {
		t.Errorf("creates = %d, want only the source's", got)
	}
}

// TestForkEnvironmentKeepsTagOfUndeletedCopy checks AE-13 for a delete that
// fails during the cleanup: that copy stays, and so does the tag it was
// seeded from.
func TestForkEnvironmentKeepsTagOfUndeletedCopy(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := context.Background()
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	control.PlanCreates("refused", fakecontrol.CreateOutcome{Code: codes.ResourceExhausted, Msg: "quota"})
	control.FailDeletes(1, codes.Unavailable)

	if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"kept", "refused"}}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("ForkEnvironment = %v, want ResourceExhausted", err)
	}
	got := control.ActorNames()
	slices.Sort(got)
	if want := []string{"kept", "src"}; !slices.Equal(got, want) {
		t.Errorf("actors after a failed fork = %v, want %v", got, want)
	}
	if got := control.TagNames(); len(got) != 1 || control.TagDeletes() != 0 {
		t.Errorf("tags = %v after %d deletes, want the fork's tag kept", got, control.TagDeletes())
	}
}

// TestForkEnvironmentNotFoundIsARefusal checks AE-13 for a NotFound, which
// the ate client wraps in ate.ErrNotFound without its gRPC status: a
// CreateTag refused NotFound sends no DeleteTag, and a CreateActor refused
// NotFound deletes the tag without reading the copy's id.
func TestForkEnvironmentNotFoundIsARefusal(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := context.Background()
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}

	control.FailCreateTags(1, codes.NotFound, false)
	if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"x"}}); status.Code(err) != codes.NotFound {
		t.Fatalf("fork with a tag refused NotFound = %v, want NotFound", err)
	}
	if n := control.TagDeletes(); n != 0 {
		t.Errorf("tag deletes after a tag refused NotFound = %d, want 0", n)
	}

	control.PlanCreates("refused", fakecontrol.CreateOutcome{Code: codes.NotFound, Msg: "template not found"})
	gets := control.Gets()
	if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"refused"}}); status.Code(err) != codes.NotFound {
		t.Fatalf("fork with a copy refused NotFound = %v, want NotFound", err)
	}
	if n := control.Gets() - gets; n != 1 {
		t.Errorf("GetActor calls during the fork = %d, want 1 (the source's)", n)
	}
	if got := control.TagNames(); len(got) != 0 || control.TagDeletes() != 1 {
		t.Errorf("tags = %v after %d deletes, want none after 1", got, control.TagDeletes())
	}
}

// forkPolicySource creates the environment "src" with policy on te, and then
// makes the fake control plane leave new actors suspended, as Substrate
// does, so that a test sees a copy that something woke.
func forkPolicySource(t *testing.T, te *testEnv, policy *ateenvv1alpha.EgressPolicy) {
	t.Helper()
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src", EgressPolicy: policy}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	te.control.BornSuspended = true
}

// TestAE18ForkEnvironmentCopiesEgressPolicy checks AE-18: each copy gets the
// rules of the source's egress policy, written while the copy is suspended,
// and the source keeps its own.
func TestAE18ForkEnvironmentCopiesEgressPolicy(t *testing.T) {
	te := newFullTestEnv(t)
	forkPolicySource(t, te, egPolicy(egHTTPS(nil, "pypi.org"), egTLS(egPorts(443), "github.com")))
	want, err := storedPolicy(t, te, "src")
	if err != nil {
		t.Fatalf("stored policy of the source: %v", err)
	}

	before := te.control.EgressPolicyCalls()
	resp, err := te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 3, IdPrefix: "b"})
	if err != nil {
		t.Fatalf("ForkEnvironment: %v", err)
	}
	if got := te.control.EgressPolicyCalls() - before; got != 4 {
		t.Errorf("egress policy calls of the fork = %d, want 4: one read of the source and one write for each of 3 copies", got)
	}
	if n := len(resp.GetEnvironments()); n != 3 {
		t.Fatalf("copies = %d, want 3", n)
	}
	for _, e := range resp.GetEnvironments() {
		got, err := storedPolicy(t, te, e.GetId())
		if err != nil {
			t.Errorf("stored policy of copy %s: %v, want the rules of the source", e.GetId(), err)
			continue
		}
		if len(got.GetRules()) != len(want.GetRules()) {
			t.Errorf("copy %s rules = %v, want %v", e.GetId(), got.GetRules(), want.GetRules())
			continue
		}
		for i, rule := range want.GetRules() {
			if !proto.Equal(got.GetRules()[i], rule) {
				t.Errorf("copy %s rules[%d] = %v, want %v", e.GetId(), i, got.GetRules()[i], rule)
			}
		}
		if got.GetMetadata().GetUid() == want.GetMetadata().GetUid() {
			t.Errorf("copy %s shares the policy object of the source (uid %s), want its own", e.GetId(), got.GetMetadata().GetUid())
		}
		if st := te.control.Status(e.GetId()); st != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
			t.Errorf("copy %s state = %v, want SUSPENDED: the policy must be written before a wake", e.GetId(), st)
		}
	}
	after, err := storedPolicy(t, te, "src")
	if err != nil || !proto.Equal(after, want) {
		t.Errorf("policy of the source after the fork = %v, %v, want it unchanged: %v", after, err, want)
	}
}

// TestAE18ForkEnvironmentCopiesDenyAllPolicy checks AE-18 for a source whose
// policy has no rules (even when explicitly stored as a 0-rule row via Set):
// the fork skips CreateActorEgressPolicy for each copy, and
// GetEnvironmentEgressPolicy returns an empty deny-all policy for every copy.
func TestAE18ForkEnvironmentCopiesDenyAllPolicy(t *testing.T) {
	te := newFullTestEnv(t)
	forkPolicySource(t, te, &ateenvv1alpha.EgressPolicy{})
	// Also test the case where the source has an explicit 0-rule row in Substrate.
	if _, err := setPolicy(t, te, "src", &ateenvv1alpha.EgressPolicy{}); err != nil {
		t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
	}
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		t.Error("ForkEnvironment must not call CreateActorEgressPolicy when source policy has no rules")
		return nil
	}

	resp, err := te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2, IdPrefix: "b"})
	if err != nil {
		t.Fatalf("ForkEnvironment: %v", err)
	}
	for _, e := range resp.GetEnvironments() {
		if _, err := storedPolicy(t, te, e.GetId()); status.Code(err) != codes.NotFound {
			t.Errorf("stored policy of copy %s: %v, want NotFound (empty policy write skipped)", e.GetId(), err)
		}
		got, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: e.GetId()})
		if err != nil {
			t.Errorf("GetEnvironmentEgressPolicy(%s): %v", e.GetId(), err)
			continue
		}
		if n := len(got.GetEgressPolicy().GetRules()); n != 0 {
			t.Errorf("copy %s rules = %d, want 0", e.GetId(), n)
		}
	}
}

// TestAE18ForkEnvironmentCopiesStoredRules checks AE-18 for rules that this
// API cannot write or show: the fork copies the rules as Substrate stores
// them, so a credential effect of the source's policy reaches each copy.
func TestAE18ForkEnvironmentCopiesStoredRules(t *testing.T) {
	te := newFullTestEnv(t)
	forkPolicySource(t, te, nil)
	rule := &ateapipb.EgressRule{Https: &ateapipb.HttpsRule{
		Hostnames: []string{"api.example.com"},
		Ports:     &ateapipb.Ports{Numbers: []int32{443}},
		Effects: &ateapipb.HttpRuleEffects{ReplaceHeaders: []*ateapipb.CredentialHeader{{
			Header: "Authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://k8s/default/tok",
		}}},
	}}
	if _, err := te.control.CreateActorEgressPolicy(t.Context(), &ateapipb.CreateActorEgressPolicyRequest{
		Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: "src"},
		EgressPolicy: &ateapipb.EgressPolicy{
			Metadata: &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default"},
			Rules:    []*ateapipb.EgressRule{rule},
		},
	}); err != nil {
		t.Fatalf("writing the policy of the source: %v", err)
	}

	resp, err := te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2, IdPrefix: "b"})
	if err != nil {
		t.Fatalf("ForkEnvironment: %v", err)
	}
	for _, e := range resp.GetEnvironments() {
		got, err := storedPolicy(t, te, e.GetId())
		if err != nil {
			t.Errorf("stored policy of copy %s: %v", e.GetId(), err)
			continue
		}
		if len(got.GetRules()) != 1 || !proto.Equal(got.GetRules()[0], rule) {
			t.Errorf("copy %s rules = %v, want the stored rule with its effect: %v", e.GetId(), got.GetRules(), rule)
		}
	}
}

// TestAE18ForkEnvironmentCopiesTheDefaultOfItsSource checks AE-18 on a server
// with a default egress policy: a source created without egress_policy holds
// the default's rules as its own policy, and each copy gets those rules.
func TestAE18ForkEnvironmentCopiesTheDefaultOfItsSource(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.DefaultEgressPolicy = defaultPolicy()
	forkPolicySource(t, te, nil)
	want, err := storedPolicy(t, te, "src")
	if err != nil || len(want.GetRules()) == 0 {
		t.Fatalf("stored policy of the source = %v, %v, want the default's rules", want, err)
	}

	resp, err := te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2, IdPrefix: "b"})
	if err != nil {
		t.Fatalf("ForkEnvironment: %v", err)
	}
	for _, e := range resp.GetEnvironments() {
		got, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: e.GetId()})
		if err != nil {
			t.Errorf("GetEnvironmentEgressPolicy of copy %s: %v", e.GetId(), err)
			continue
		}
		if !proto.Equal(got.GetEgressPolicy(), defaultPolicy()) {
			t.Errorf("copy %s policy = %v, want the default's rules %v", e.GetId(), got.GetEgressPolicy(), defaultPolicy())
		}
	}
}

// TestAE18ForkEnvironmentSourceWithoutPolicy checks AE-18 for a source with
// no egress policy: the copies get none, and the fork writes none, also on a
// server that got a default egress policy after the source's create.
func TestAE18ForkEnvironmentSourceWithoutPolicy(t *testing.T) {
	te := newFullTestEnv(t)
	forkPolicySource(t, te, nil)
	te.srv.DefaultEgressPolicy = defaultPolicy()
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		t.Error("the fork wrote an egress policy for a copy of a source that has none")
		return nil
	}

	resp, err := te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2, IdPrefix: "b"})
	if err != nil {
		t.Fatalf("ForkEnvironment: %v", err)
	}
	for _, e := range resp.GetEnvironments() {
		if _, err := storedPolicy(t, te, e.GetId()); status.Code(err) != codes.NotFound {
			t.Errorf("stored policy of copy %s: %v, want NotFound", e.GetId(), err)
		}
	}
}

// TestAE18ForkEnvironmentPolicyReadFailure checks AE-18: when the read of the
// source's policy fails for another reason than a missing policy, the fork
// returns that error before it suspends or tags the source.
func TestAE18ForkEnvironmentPolicyReadFailure(t *testing.T) {
	te := newFullTestEnv(t)
	forkPolicySource(t, te, egPolicy(egHTTPS(nil, "pypi.org")))
	te.control.OnGetEgressPolicy = func(context.Context) error {
		return status.Error(codes.Unavailable, "policy store is down")
	}

	_, err := te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2, IdPrefix: "b"})
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "policy store is down") {
		t.Fatalf("ForkEnvironment = %v, want Unavailable with the reason", err)
	}
	if got := te.control.SuspendModes; len(got) != 0 {
		t.Errorf("suspend calls = %v, want none", got)
	}
	if got := te.control.TagNames(); len(got) != 0 || te.control.TagDeletes() != 0 {
		t.Errorf("tags = %v after %d deletes, want none created", got, te.control.TagDeletes())
	}
	if got := te.control.ActorNames(); !slices.Equal(got, []string{"src"}) {
		t.Errorf("actors = %v, want only src", got)
	}
}

// TestAE19ForkEnvironmentPolicyWriteFailureUndoesFork checks AE-19: a policy
// write that fails for one copy deletes every copy, the one left without its
// policy included, then the tag, and returns the error of the write, which
// names the copy and says that the fork was undone.
func TestAE19ForkEnvironmentPolicyWriteFailureUndoesFork(t *testing.T) {
	te := newFullTestEnv(t)
	forkPolicySource(t, te, egPolicy(egHTTPS(nil, "pypi.org")))
	want, err := storedPolicy(t, te, "src")
	if err != nil {
		t.Fatalf("stored policy of the source: %v", err)
	}
	var writes atomic.Int32
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		if writes.Add(1) == 2 {
			return status.Error(codes.ResourceExhausted, "policy store is full")
		}
		return nil
	}

	_, err = te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 4, IdPrefix: "b"})
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "policy store is full") {
		t.Fatalf("ForkEnvironment = %v, want ResourceExhausted with the reason", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, `the egress policy of copy "b-`) || !strings.Contains(msg, "was not written, and the fork was undone: ") {
		t.Errorf("ForkEnvironment error = %q, want it to name the copy and say that the fork was undone", msg)
	}
	if got := te.control.ActorNames(); !slices.Equal(got, []string{"src"}) {
		t.Errorf("actors after a failed fork = %v, want only src", got)
	}
	if got := te.control.Deletes(); got != 4 {
		t.Errorf("deletes = %d, want the 4 copies created", got)
	}
	if got := te.control.TagNames(); len(got) != 0 || te.control.TagDeletes() != 1 {
		t.Errorf("tags = %v after %d deletes, want none after 1", got, te.control.TagDeletes())
	}
	for i := range 4 {
		id := fmt.Sprintf("b-%d", i)
		if _, err := storedPolicy(t, te, id); status.Code(err) != codes.NotFound {
			t.Errorf("stored policy of deleted copy %s: %v, want NotFound", id, err)
		}
	}
	after, err := storedPolicy(t, te, "src")
	if err != nil || !proto.Equal(after, want) {
		t.Errorf("policy of the source after the failed fork = %v, %v, want it unchanged: %v", after, err, want)
	}
}

// TestAE19ForkEnvironmentPolicyAlreadyExistsKeepsTheCode checks AE-19 for a
// copy that has a policy by the time the fork writes one, as when another
// caller set it by the copy's id: the fork is undone and returns
// AlreadyExists.
func TestAE19ForkEnvironmentPolicyAlreadyExistsKeepsTheCode(t *testing.T) {
	te := newFullTestEnv(t)
	forkPolicySource(t, te, egPolicy(egHTTPS(nil, "pypi.org")))
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		return status.Error(codes.AlreadyExists, "EgressPolicy already exists")
	}

	_, err := te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 2, IdPrefix: "b"})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("ForkEnvironment = %v, want AlreadyExists", err)
	}
	if got := te.control.ActorNames(); !slices.Equal(got, []string{"src"}) {
		t.Errorf("actors after a failed fork = %v, want only src", got)
	}
	if got := te.control.TagNames(); len(got) != 0 || te.control.TagDeletes() != 1 {
		t.Errorf("tags = %v after %d deletes, want none after 1", got, te.control.TagDeletes())
	}
}

// TestAE19ForkEnvironmentPolicyWriteFailureReportsAFailedUndo checks AE-19
// for an undo that does not finish: when the delete of the copy fails after
// its policy write failed, the error keeps the write's code and says that a
// copy or the tag is left.
func TestAE19ForkEnvironmentPolicyWriteFailureReportsAFailedUndo(t *testing.T) {
	te := newFullTestEnv(t)
	forkPolicySource(t, te, egPolicy(egHTTPS(nil, "pypi.org")))
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		return status.Error(codes.ResourceExhausted, "policy store is full")
	}
	te.control.FailDeletes(1, codes.Unavailable)

	_, err := te.envClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 1, IdPrefix: "b"})
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "policy store is full") {
		t.Fatalf("ForkEnvironment = %v, want ResourceExhausted with the reason", err)
	}
	msg := status.Convert(err).Message()
	if !strings.HasPrefix(msg, `the egress policy of copy "b-0" was not written`) || !strings.Contains(msg, "a copy or the tag is left") {
		t.Errorf("ForkEnvironment error = %q, want it to name b-0 and say that a copy or the tag is left", msg)
	}
	if strings.Contains(msg, "the fork was undone") {
		t.Errorf("ForkEnvironment error = %q, which says the fork was undone while copy b-0 is left", msg)
	}
	got := te.control.ActorNames()
	slices.Sort(got)
	if !slices.Equal(got, []string{"b-0", "src"}) {
		t.Errorf("actors after the failed undo = %v, want b-0 and src", got)
	}
	if got := te.control.TagNames(); len(got) != 1 || te.control.TagDeletes() != 0 {
		t.Errorf("tags = %v after %d deletes, want the tag kept for the copy that is left", got, te.control.TagDeletes())
	}
}
