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
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func egHTTP(ports *ateenvv1alpha.Ports, hosts ...string) *ateenvv1alpha.EgressRule {
	return &ateenvv1alpha.EgressRule{Protocol: &ateenvv1alpha.EgressRule_Http{Http: &ateenvv1alpha.HttpRule{Hostnames: hosts, Ports: ports}}}
}

func egHTTPS(ports *ateenvv1alpha.Ports, hosts ...string) *ateenvv1alpha.EgressRule {
	return &ateenvv1alpha.EgressRule{Protocol: &ateenvv1alpha.EgressRule_Https{Https: &ateenvv1alpha.HttpsRule{Hostnames: hosts, Ports: ports}}}
}

func egTLS(ports *ateenvv1alpha.Ports, hosts ...string) *ateenvv1alpha.EgressRule {
	return &ateenvv1alpha.EgressRule{Protocol: &ateenvv1alpha.EgressRule_TlsPassthrough{TlsPassthrough: &ateenvv1alpha.TlsPassthroughRule{Hostnames: hosts, Ports: ports}}}
}

func egPorts(n ...int32) *ateenvv1alpha.Ports { return &ateenvv1alpha.Ports{Numbers: n} }

func egAllPorts() *ateenvv1alpha.Ports { return &ateenvv1alpha.Ports{All: &ateenvv1alpha.AllPorts{}} }

func egPolicy(rules ...*ateenvv1alpha.EgressRule) *ateenvv1alpha.EgressPolicy {
	return &ateenvv1alpha.EgressPolicy{Rules: rules}
}

// storedPolicy reads the actor's Substrate egress policy from the fake
// control plane, or returns its error.
func storedPolicy(t *testing.T, te *testEnv, id string) (*ateapipb.EgressPolicy, error) {
	t.Helper()
	return te.control.GetActorEgressPolicy(t.Context(), &ateapipb.GetActorEgressPolicyRequest{
		Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: id},
		Name:  "default",
	})
}

// TestEG1CreateEnvironmentWritesEgressPolicyBeforeWake checks EG-1: a create
// with egress_policy stores the actor's Substrate policy with the same rules
// before it responds, and the actor is still suspended then. The fake
// control plane leaves a new actor suspended until a resume, as Substrate
// does, and nothing resumes it here.
func TestEG1CreateEnvironmentWritesEgressPolicyBeforeWake(t *testing.T) {
	te := newFullTestEnv(t)
	te.control.BornSuspended = true
	_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "eg-1",
		EgressPolicy: egPolicy(
			egHTTPS(nil, "pypi.org", "files.pythonhosted.org"),
			egTLS(egPorts(443), "github.com"),
			egHTTP(egAllPorts(), "*.example.com"),
		),
	})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	if st := te.control.Status("eg-1"); st != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("actor state = %v, want SUSPENDED: the policy must be written before a wake", st)
	}
	got, err := storedPolicy(t, te, "eg-1")
	if err != nil {
		t.Fatalf("stored policy: %v", err)
	}
	want := []*ateapipb.EgressRule{
		{Https: &ateapipb.HttpsRule{Hostnames: []string{"pypi.org", "files.pythonhosted.org"}, Ports: &ateapipb.Ports{Numbers: []int32{443}}}},
		{TlsPassthrough: &ateapipb.TlsPassthroughRule{Hostnames: []string{"github.com"}, Ports: &ateapipb.Ports{Numbers: []int32{443}}}},
		{Http: &ateapipb.HttpRule{Hostnames: []string{"*.example.com"}, Ports: &ateapipb.Ports{All: &ateapipb.AllPorts{}}}},
	}
	if len(got.GetRules()) != len(want) {
		t.Fatalf("stored rules = %v, want %v", got.GetRules(), want)
	}
	for i := range want {
		if !proto.Equal(got.GetRules()[i], want[i]) {
			t.Errorf("stored rules[%d] = %v, want %v", i, got.GetRules()[i], want[i])
		}
	}
}

// TestEG2CreateEnvironmentEmptyRulesSkipsPolicyRow checks EG-2: a policy with
// no rules skips CreateActorEgressPolicy (Substrate denies all egress when an
// actor has no policy row) while GetEnvironmentEgressPolicy returns an empty
// deny-all policy.
func TestEG2CreateEnvironmentEmptyRulesSkipsPolicyRow(t *testing.T) {
	te := newFullTestEnv(t)
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		t.Error("CreateEnvironment with empty egress_policy must not call CreateActorEgressPolicy")
		return nil
	}
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "eg-2", EgressPolicy: &ateenvv1alpha.EgressPolicy{},
	}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	if _, err := storedPolicy(t, te, "eg-2"); status.Code(err) != codes.NotFound {
		t.Errorf("stored policy = %v, want NotFound (empty policy write skipped)", err)
	}
	resp, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-2"})
	if err != nil {
		t.Fatalf("GetEnvironmentEgressPolicy: %v", err)
	}
	if n := len(resp.GetEgressPolicy().GetRules()); n != 0 {
		t.Errorf("GetEnvironmentEgressPolicy rules = %d, want 0", n)
	}
	if resp.GetMatchesServerDefault() {
		t.Errorf("MatchesServerDefault = true, want false when server has no default")
	}
}

// TestEG3CreateEnvironmentInvalidEgressRule checks EG-3: each rule that
// Substrate v1.0.0 refuses is InvalidArgument, and no actor is created.
func TestEG3CreateEnvironmentInvalidEgressRule(t *testing.T) {
	manyHosts := make([]string, 257)
	for i := range manyHosts {
		manyHosts[i] = fmt.Sprintf("h%d.example.com", i)
	}
	manyRules := make([]*ateenvv1alpha.EgressRule, 257)
	for i := range manyRules {
		manyRules[i] = egHTTPS(nil, fmt.Sprintf("h%d.example.com", i))
	}
	manyPorts := make([]int32, 17)
	for i := range manyPorts {
		manyPorts[i] = int32(1000 + i)
	}
	cases := map[string]*ateenvv1alpha.EgressPolicy{
		"no protocol":                   egPolicy(&ateenvv1alpha.EgressRule{}),
		"no hostnames":                  egPolicy(egHTTPS(nil)),
		"more than 256 hostnames":       egPolicy(egHTTPS(nil, manyHosts...)),
		"repeated hostname":             egPolicy(egHTTPS(nil, "a.example.com", "a.example.com")),
		"uppercase":                     egPolicy(egHTTPS(nil, "PyPI.org")),
		"trailing dot":                  egPolicy(egHTTPS(nil, "pypi.org.")),
		"empty label":                   egPolicy(egHTTPS(nil, "pypi..org")),
		"empty hostname":                egPolicy(egHTTPS(nil, "")),
		"wildcard inside a label":       egPolicy(egHTTPS(nil, "a*.example.com")),
		"wildcard not leftmost":         egPolicy(egHTTPS(nil, "api.*.example.com")),
		"two wildcard labels":           egPolicy(egHTTPS(nil, "*.*.example.com")),
		"wildcard with no name":         egPolicy(egHTTPS(nil, "*.")),
		"IPv4 address":                  egPolicy(egHTTPS(nil, "10.0.0.1")),
		"IPv6 address":                  egPolicy(egHTTPS(nil, "::1")),
		"URL":                           egPolicy(egHTTPS(nil, "https://pypi.org")),
		"hostname with a port":          egPolicy(egHTTPS(nil, "pypi.org:443")),
		"all-digit last label":          egPolicy(egHTTPS(nil, "foo.123")),
		"name over 253 characters":      egPolicy(egHTTPS(nil, strings.Repeat("a.", 127)+"a")),
		"ports with all and numbers":    egPolicy(egHTTPS(&ateenvv1alpha.Ports{All: &ateenvv1alpha.AllPorts{}, Numbers: []int32{443}}, "pypi.org")),
		"ports with neither":            egPolicy(egHTTPS(&ateenvv1alpha.Ports{}, "pypi.org")),
		"more than 16 port numbers":     egPolicy(egHTTPS(egPorts(manyPorts...), "pypi.org")),
		"repeated port number":          egPolicy(egHTTPS(egPorts(443, 443), "pypi.org")),
		"port 0":                        egPolicy(egHTTPS(egPorts(0), "pypi.org")),
		"port 65536":                    egPolicy(egHTTPS(egPorts(65536), "pypi.org")),
		"negative port":                 egPolicy(egHTTPS(egPorts(-1), "pypi.org")),
		"tls_passthrough without ports": egPolicy(egTLS(nil, "github.com")),
		"more than 256 rules":           egPolicy(manyRules...),
		"tie across protocols":          egPolicy(egHTTPS(nil, "pypi.org"), egTLS(egPorts(443), "pypi.org")),
		"tie after the http default":    egPolicy(egHTTP(nil, "pypi.org"), egTLS(egPorts(80), "pypi.org")),
		"tie on all ports":              egPolicy(egHTTP(egAllPorts(), "pypi.org"), egTLS(egAllPorts(), "pypi.org")),
	}
	te := newFullTestEnv(t)
	for name, p := range cases {
		_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-3", EgressPolicy: p})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: CreateEnvironment = %v, want InvalidArgument", name, err)
		}
	}
	if n := te.control.Creates(); n != 0 {
		t.Errorf("CreateActor calls = %d, want 0", n)
	}
}

// TestEG3CreateEnvironmentValidEgressRules checks the other side of EG-3:
// the shapes Substrate accepts pass the local check, including the limits
// and ports that overlap without a tie.
func TestEG3CreateEnvironmentValidEgressRules(t *testing.T) {
	hosts := make([]string, 256)
	for i := range hosts {
		hosts[i] = fmt.Sprintf("h%d.example.com", i)
	}
	ports := make([]int32, 16)
	for i := range ports {
		ports[i] = int32(1000 + i)
	}
	manyRules256 := make([]*ateenvv1alpha.EgressRule, 256)
	for i := range manyRules256 {
		manyRules256[i] = egHTTPS(nil, fmt.Sprintf("r%d.example.com", i))
	}
	cases := map[string]*ateenvv1alpha.EgressPolicy{
		"wildcard and any":               egPolicy(egHTTPS(nil, "*.example.com", "*")),
		"256 hostnames and 16 ports":     egPolicy(egTLS(egPorts(ports...), hosts...)),
		"same hostname on other ports":   egPolicy(egHTTP(nil, "pypi.org"), egHTTPS(nil, "pypi.org"), egTLS(egPorts(8443), "pypi.org")),
		"all ports next to a number":     egPolicy(egHTTP(egAllPorts(), "pypi.org"), egTLS(egPorts(443), "pypi.org")),
		"digits in a non-final label":    egPolicy(egHTTPS(nil, "1.example.com")),
		"ports 1 and 65535":              egPolicy(egTLS(egPorts(1, 65535), "github.com")),
		"hyphen inside a label":          egPolicy(egHTTPS(nil, "files-1.pythonhosted.org")),
		"single-label name":              egPolicy(egHTTPS(nil, "localhost")),
		"wildcard over a 2-label suffix": egPolicy(egHTTPS(nil, "*.co.uk")),
		"256 rules":                      egPolicy(manyRules256...),
	}
	te := newFullTestEnv(t)
	i := 0
	for name, p := range cases {
		i++
		id := fmt.Sprintf("eg-3-ok-%d", i)
		if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: id, EgressPolicy: p}); err != nil {
			t.Errorf("%s: CreateEnvironment = %v, want success", name, err)
		}
	}
}

// TestEG4CreateEnvironmentPolicyFailureDeletesActor checks EG-4 for the
// policy write: a failed write deletes the actor, and the create returns the
// write's error code.
func TestEG4CreateEnvironmentPolicyFailureDeletesActor(t *testing.T) {
	te := newFullTestEnv(t)
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		return status.Error(codes.ResourceExhausted, "policy store is full")
	}
	_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-4", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))})
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "policy store is full") {
		t.Errorf("CreateEnvironment = %v, want ResourceExhausted with the reason", err)
	}
	if te.control.Creates() != 1 || te.control.ActorCount() != 0 {
		t.Errorf("after the failed create: %d CreateActor calls, %d actors; want the one actor created and deleted again", te.control.Creates(), te.control.ActorCount())
	}
}

// TestEG4CreateEnvironmentStoreFailureDeletesActorAndPolicy checks EG-4 for
// the environment store's object of a create with time_to_live: its failed
// write deletes the actor, and the policy written before goes with it.
func TestEG4CreateEnvironmentStoreFailureDeletesActorAndPolicy(t *testing.T) {
	te, _, kube := ttlEnv(t)
	kube.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the Kubernetes API is down")
	})
	_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id:           "eg-4s",
		TimeToLive:   durationpb.New(time.Minute),
		EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org")),
	})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("CreateEnvironment = %v, want Unavailable, the code of EM-6's rollback", err)
	}
	if te.control.ActorCount() != 0 {
		t.Errorf("actors = %d, want 0", te.control.ActorCount())
	}
	if _, err := storedPolicy(t, te, "eg-4s"); status.Code(err) != codes.NotFound {
		t.Errorf("stored policy after the rollback: err = %v, want NotFound", err)
	}
}

// TestEG4RollbackSurvivesCallerCancel checks the bounded context of EG-4:
// the caller cancels while the policy is written, and the delete of the
// actor still runs.
func TestEG4RollbackSurvivesCallerCancel(t *testing.T) {
	te := newFullTestEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	te.control.OnCreateEgressPolicy = func(callCtx context.Context) error {
		cancel()
		// The write ends only once the cancel reached the API server's
		// call, thus its rollback starts with the caller's context done.
		<-callCtx.Done()
		return status.FromContextError(callCtx.Err()).Err()
	}
	_, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-4c", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))})
	if status.Code(err) != codes.Canceled {
		t.Errorf("CreateEnvironment = %v, want Canceled", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for te.control.ActorCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := te.control.ActorCount(); n != 0 {
		t.Errorf("actors = %d, want 0: the rollback must outlive the caller's cancel", n)
	}
}

// TestEG4RollbackDeletesOnlyTheActorItCreated checks the uid precondition
// of EG-4's rollback: an environment deleted and created again with the same
// id while the policy write failed is another actor, and stays.
func TestEG4RollbackDeletesOnlyTheActorItCreated(t *testing.T) {
	te := newFullTestEnv(t)
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		recreateBehind(t, te, "eg-4u")
		return status.Error(codes.Unavailable, "policy store is down")
	}
	_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-4u", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("CreateEnvironment = %v, want Unavailable", err)
	}
	if !exists(t, te, "eg-4u") {
		t.Error("the rollback deleted the environment that was created again with the same id")
	}
}

// TestEG4PolicyAlreadyExistsKeepsTheCode checks that an AlreadyExists from
// the policy write keeps its code, which ate.Client wraps in its own error.
func TestEG4PolicyAlreadyExistsKeepsTheCode(t *testing.T) {
	te := newFullTestEnv(t)
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		return status.Error(codes.AlreadyExists, "EgressPolicy already exists")
	}
	_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-4a", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))})
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreateEnvironment = %v, want AlreadyExists", err)
	}
	if te.control.ActorCount() != 0 {
		t.Errorf("actors = %d, want 0", te.control.ActorCount())
	}
}

// TestEG5CreateEnvironmentPolicyAndDeleteFailure checks EG-5: when the
// policy write and the delete both fail, the error names both.
func TestEG5CreateEnvironmentPolicyAndDeleteFailure(t *testing.T) {
	te := newFullTestEnv(t)
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		return status.Error(codes.ResourceExhausted, "policy store is full")
	}
	te.control.FailDeletes(1, codes.Internal)
	_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-5", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))})
	if err == nil {
		t.Fatal("CreateEnvironment = nil, want an error")
	}
	if status.Code(err) != codes.Internal {
		t.Errorf("CreateEnvironment code = %v, want Internal", status.Code(err))
	}
	msg := status.Convert(err).Message()
	if !strings.Contains(msg, "policy store is full") || !strings.Contains(msg, "delete failed") {
		t.Errorf("CreateEnvironment error %q, want it to name the policy write and the delete failure", msg)
	}
	if te.control.ActorCount() != 1 {
		t.Errorf("actors = %d, want 1: the delete failed", te.control.ActorCount())
	}
}

// TestEG6CreateEnvironmentWithoutEgressPolicy checks EG-6: a create without
// egress_policy makes no egress policy call and succeeds as before.
func TestEG6CreateEnvironmentWithoutEgressPolicy(t *testing.T) {
	te := newFullTestEnv(t)
	resp, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-6"})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	if resp.GetEnvironment().GetId() != "eg-6" {
		t.Errorf("environment id = %q, want eg-6", resp.GetEnvironment().GetId())
	}
	if n := te.control.EgressPolicyCalls(); n != 0 {
		t.Errorf("egress policy calls = %d, want 0", n)
	}
}

func setPolicy(t *testing.T, te *testEnv, id string, p *ateenvv1alpha.EgressPolicy) (*ateenvv1alpha.EgressPolicy, error) {
	t.Helper()
	resp, err := te.envClient.SetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Id: id, EgressPolicy: p})
	return resp.GetEgressPolicy(), err
}

// TestEG7SetEgressPolicyReplacesPolicy checks EG-7: on a running
// environment, Set replaces the stored rules with an update that carries the
// stored policy's uid and version, and returns the policy as stored.
func TestEG7SetEgressPolicyReplacesPolicy(t *testing.T) {
	te := newFullTestEnv(t)
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-7", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))}); err != nil {
		t.Fatal(err)
	}
	before, err := storedPolicy(t, te, "eg-7")
	if err != nil {
		t.Fatal(err)
	}
	got, err := setPolicy(t, te, "eg-7", egPolicy(egTLS(egPorts(443), "github.com")))
	if err != nil {
		t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
	}
	want := egPolicy(egTLS(egPorts(443), "github.com"))
	if !proto.Equal(got, want) {
		t.Errorf("returned policy = %v, want %v", got, want)
	}
	after, err := storedPolicy(t, te, "eg-7")
	if err != nil {
		t.Fatal(err)
	}
	if after.GetMetadata().GetUid() != before.GetMetadata().GetUid() || after.GetMetadata().GetVersion() != before.GetMetadata().GetVersion()+1 {
		t.Errorf("stored metadata %v after %v, want the same uid and the next version: an update, not a new policy", after.GetMetadata(), before.GetMetadata())
	}
	if len(after.GetRules()) != 1 || after.GetRules()[0].GetTlsPassthrough().GetHostnames()[0] != "github.com" {
		t.Errorf("stored rules = %v, want the new rule only", after.GetRules())
	}
}

// TestEG8SetEgressPolicySuspendedNoWake checks EG-8: Set on a suspended
// environment stores the policy and does not resume it.
func TestEG8SetEgressPolicySuspendedNoWake(t *testing.T) {
	te := newFullTestEnv(t)
	te.control.BornSuspended = true
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-8"}); err != nil {
		t.Fatal(err)
	}
	if _, err := setPolicy(t, te, "eg-8", egPolicy(egHTTPS(nil, "pypi.org"))); err != nil {
		t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
	}
	if st := te.control.Status("eg-8"); st != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("actor state = %v, want SUSPENDED", st)
	}
	if n := te.control.Resumes(); n != 0 {
		t.Errorf("ResumeActor calls = %d, want 0", n)
	}
	if p, err := storedPolicy(t, te, "eg-8"); err != nil || len(p.GetRules()) != 1 {
		t.Errorf("stored policy = %v, %v, want the new rule: the next wake runs with it", p, err)
	}
}

// TestEG9SetEgressPolicyCreatesWhenMissing checks EG-9: Set on an
// environment with no policy creates one.
func TestEG9SetEgressPolicyCreatesWhenMissing(t *testing.T) {
	te := newFullTestEnv(t)
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-9"}); err != nil {
		t.Fatal(err)
	}
	if _, err := setPolicy(t, te, "eg-9", &ateenvv1alpha.EgressPolicy{}); err != nil {
		t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
	}
	if p, err := storedPolicy(t, te, "eg-9"); err != nil || len(p.GetRules()) != 0 {
		t.Errorf("stored policy = %v, %v, want a policy with no rules", p, err)
	}
}

// TestEG10SetEgressPolicyConflictRetriesThenAborted checks EG-10: when every
// update gets Aborted, Set stops after a bounded number of attempts and
// returns Aborted.
func TestEG10SetEgressPolicyConflictRetriesThenAborted(t *testing.T) {
	te := newFullTestEnv(t)
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-10", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))}); err != nil {
		t.Fatal(err)
	}
	var updates atomic.Int32
	te.control.OnUpdateEgressPolicy = func(context.Context) error {
		updates.Add(1)
		return status.Error(codes.Aborted, "EgressPolicy version conflict")
	}
	_, err := setPolicy(t, te, "eg-10", egPolicy(egHTTPS(nil, "github.com")))
	if status.Code(err) != codes.Aborted {
		t.Errorf("SetEnvironmentEgressPolicy = %v, want Aborted", err)
	}
	if n := updates.Load(); n < 2 || n > 5 {
		t.Errorf("update attempts = %d, want a few retries and then a stop", n)
	}
	if p, err := storedPolicy(t, te, "eg-10"); err != nil || p.GetRules()[0].GetHttps().GetHostnames()[0] != "pypi.org" {
		t.Errorf("stored policy = %v, %v, want the old rule", p, err)
	}
}

// TestEG11SetEgressPolicyInvalidRule checks EG-11: an invalid rule is
// InvalidArgument and the stored policy stays. A missing policy is refused
// too: an empty one is the way to deny all egress. So is a Set or a Get
// without an id.
func TestEG11SetEgressPolicyInvalidRule(t *testing.T) {
	te := newFullTestEnv(t)
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-11", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))}); err != nil {
		t.Fatal(err)
	}
	calls := te.control.EgressPolicyCalls()
	for name, p := range map[string]*ateenvv1alpha.EgressPolicy{
		"uppercase hostname": egPolicy(egHTTPS(nil, "PyPI.org")),
		"no policy":          nil,
	} {
		if _, err := setPolicy(t, te, "eg-11", p); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: SetEnvironmentEgressPolicy = %v, want InvalidArgument", name, err)
		}
	}
	if _, err := setPolicy(t, te, "", egPolicy(egHTTPS(nil, "github.com"))); status.Code(err) != codes.InvalidArgument {
		t.Errorf("no id: SetEnvironmentEgressPolicy = %v, want InvalidArgument", err)
	}
	if _, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("no id: GetEnvironmentEgressPolicy = %v, want InvalidArgument", err)
	}
	if n := te.control.EgressPolicyCalls(); n != calls {
		t.Errorf("egress policy calls = %d, want %d: an invalid request makes none", n, calls)
	}
	if p, err := storedPolicy(t, te, "eg-11"); err != nil || p.GetRules()[0].GetHttps().GetHostnames()[0] != "pypi.org" {
		t.Errorf("stored policy = %v, %v, want the old rule", p, err)
	}
}

// TestEG12EgressPolicyUnknownEnvironment checks EG-12: Set and Get on an
// unknown environment are NotFound, while Get on an existing environment with
// no stored policy row returns an empty deny-all EgressPolicy.
func TestEG12EgressPolicyUnknownEnvironment(t *testing.T) {
	te := newFullTestEnv(t)
	if _, err := setPolicy(t, te, "absent", &ateenvv1alpha.EgressPolicy{}); status.Code(err) != codes.NotFound {
		t.Errorf("Set on an unknown environment = %v, want NotFound", err)
	}
	_, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "absent"})
	if status.Code(err) != codes.NotFound || strings.Contains(status.Convert(err).Message(), "egress policy") {
		t.Errorf("Get on an unknown environment = %v, want NotFound for the environment", err)
	}
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-12"}); err != nil {
		t.Fatal(err)
	}
	resp, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-12"})
	if err != nil {
		t.Fatalf("Get on an environment with no stored policy = %v, want empty deny-all policy", err)
	}
	if n := len(resp.GetEgressPolicy().GetRules()); n != 0 {
		t.Errorf("Get on an environment with no stored policy: rules = %d, want 0", n)
	}
	if resp.GetMatchesServerDefault() {
		t.Errorf("Get on an environment with no stored policy: matches_server_default = true, want false")
	}
}

// TestEG12SetEgressPolicyEnvironmentDeletedMidway checks the second half of
// EG-12: the environment is deleted after Set read its actor, Substrate
// answers the policy write with FailedPrecondition, and Set returns NotFound.
func TestEG12SetEgressPolicyEnvironmentDeletedMidway(t *testing.T) {
	te := newFullTestEnv(t)
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-12m"}); err != nil {
		t.Fatal(err)
	}
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		_, err := te.control.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: "eg-12m"}})
		return err
	}
	if _, err := setPolicy(t, te, "eg-12m", &ateenvv1alpha.EgressPolicy{}); status.Code(err) != codes.NotFound {
		t.Errorf("SetEnvironmentEgressPolicy = %v, want NotFound", err)
	}
}

// TestEG12SetEgressPolicyEnvironmentDeletedDuringRetries checks EG-12 when
// the environment is deleted during the last update attempt, which a
// concurrent writer's Aborted made a retry: Set reads the actor again and
// returns NotFound, not Aborted.
func TestEG12SetEgressPolicyEnvironmentDeletedDuringRetries(t *testing.T) {
	te := newFullTestEnv(t)
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-12r", EgressPolicy: egPolicy(egHTTPS(nil, "pypi.org"))}); err != nil {
		t.Fatal(err)
	}
	var updates atomic.Int32
	te.control.OnUpdateEgressPolicy = func(context.Context) error {
		if updates.Add(1) == 3 {
			if _, err := te.control.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: "eg-12r"}}); err != nil {
				return err
			}
		}
		return status.Error(codes.Aborted, "EgressPolicy version conflict")
	}
	if _, err := setPolicy(t, te, "eg-12r", egPolicy(egHTTPS(nil, "github.com"))); status.Code(err) != codes.NotFound {
		t.Errorf("SetEnvironmentEgressPolicy = %v, want NotFound", err)
	}
	if n := updates.Load(); n != 3 {
		t.Errorf("update attempts = %d, want 3", n)
	}
}

// TestEG13GetEgressPolicyReturnsStoredRules checks EG-13: Get returns the
// rules last stored by Create or Set, with the port defaults.
func TestEG13GetEgressPolicyReturnsStoredRules(t *testing.T) {
	te := newFullTestEnv(t)
	get := func() *ateenvv1alpha.EgressPolicy {
		t.Helper()
		resp, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-13"})
		if err != nil {
			t.Fatalf("GetEnvironmentEgressPolicy: %v", err)
		}
		return resp.GetEgressPolicy()
	}
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-13", EgressPolicy: egPolicy(egHTTP(nil, "a.example.com"), egHTTPS(nil, "b.example.com"))}); err != nil {
		t.Fatal(err)
	}
	if got, want := get(), egPolicy(egHTTP(egPorts(80), "a.example.com"), egHTTPS(egPorts(443), "b.example.com")); !proto.Equal(got, want) {
		t.Errorf("after Create: %v, want %v", got, want)
	}
	if _, err := setPolicy(t, te, "eg-13", egPolicy(egTLS(egAllPorts(), "c.example.com"))); err != nil {
		t.Fatal(err)
	}
	if got, want := get(), egPolicy(egTLS(egAllPorts(), "c.example.com")); !proto.Equal(got, want) {
		t.Errorf("after Set: %v, want %v", got, want)
	}
}

// TestEG10SetEgressPolicyRetriesAfterAConcurrentWriter checks the retry
// paths of EG-10 with a writer that wins once: Set reads the policy again
// and its write lands, with the preconditions of the policy it read last.
func TestEG10SetEgressPolicyRetriesAfterAConcurrentWriter(t *testing.T) {
	ref := &ateapipb.ObjectRef{Atespace: "ate-env"}
	md := &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default"}
	want := egPolicy(egTLS(egPorts(443), "github.com"))
	cases := map[string]struct {
		initial *ateenvv1alpha.EgressPolicy
		install func(te *testEnv, id string)
	}{
		"update loses to an update": {
			initial: egPolicy(egHTTPS(nil, "pypi.org")),
			install: func(te *testEnv, id string) {
				var once atomic.Bool
				te.control.OnUpdateEgressPolicy = func(context.Context) error {
					if once.Swap(true) {
						return nil
					}
					cur, err := storedPolicy(t, te, id)
					if err != nil {
						return err
					}
					r := &ateapipb.ObjectRef{Atespace: ref.GetAtespace(), Name: id}
					_, err = te.control.UpdateActorEgressPolicy(context.Background(), &ateapipb.UpdateActorEgressPolicyRequest{Actor: r, EgressPolicy: &ateapipb.EgressPolicy{
						Metadata: &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default", Uid: cur.GetMetadata().GetUid(), Version: cur.GetMetadata().GetVersion()},
					}})
					return err
				}
			},
		},
		"create loses to a create": {
			install: func(te *testEnv, id string) {
				var once atomic.Bool
				te.control.OnCreateEgressPolicy = func(context.Context) error {
					if once.Swap(true) {
						return nil
					}
					r := &ateapipb.ObjectRef{Atespace: ref.GetAtespace(), Name: id}
					_, err := te.control.CreateActorEgressPolicy(context.Background(), &ateapipb.CreateActorEgressPolicyRequest{Actor: r, EgressPolicy: &ateapipb.EgressPolicy{Metadata: md}})
					return err
				}
			},
		},
		"update loses to a delete": {
			initial: egPolicy(egHTTPS(nil, "pypi.org")),
			install: func(te *testEnv, id string) {
				var once atomic.Bool
				te.control.OnUpdateEgressPolicy = func(context.Context) error {
					if once.Swap(true) {
						return nil
					}
					r := &ateapipb.ObjectRef{Atespace: ref.GetAtespace(), Name: id}
					_, err := te.control.DeleteActorEgressPolicy(context.Background(), &ateapipb.DeleteActorEgressPolicyRequest{Actor: r, Name: "default"})
					return err
				}
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			te := newFullTestEnv(t)
			if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-10r", EgressPolicy: tc.initial}); err != nil {
				t.Fatal(err)
			}
			tc.install(te, "eg-10r")
			got, err := setPolicy(t, te, "eg-10r", want)
			if err != nil {
				t.Fatalf("SetEnvironmentEgressPolicy: %v", err)
			}
			if !proto.Equal(got, want) {
				t.Errorf("returned policy = %v, want %v", got, want)
			}
			stored, err := storedPolicy(t, te, "eg-10r")
			if err != nil || len(stored.GetRules()) != 1 || stored.GetRules()[0].GetTlsPassthrough() == nil {
				t.Errorf("stored policy = %v, %v, want the request's rule", stored, err)
			}
		})
	}
}

// defaultPolicy is a server default for the EG-20 to EG-25 tests: the hosts
// pip installs from.
func defaultPolicy() *ateenvv1alpha.EgressPolicy {
	return egPolicy(egTLS(egPorts(443), "pypi.org", "files.pythonhosted.org"))
}

// TestEG20CreateEnvironmentWritesDefaultEgressPolicy checks EG-20: on a
// server with a default, a create without egress_policy stores the default's
// rules as the actor's Substrate policy before it responds, and the actor is
// still suspended then.
func TestEG20CreateEnvironmentWritesDefaultEgressPolicy(t *testing.T) {
	te := newFullTestEnv(t)
	te.control.BornSuspended = true
	te.srv.DefaultEgressPolicy = defaultPolicy()
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-20"}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	if st := te.control.Status("eg-20"); st != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("actor state = %v, want SUSPENDED: the default must be written before a wake", st)
	}
	if _, err := storedPolicy(t, te, "eg-20"); err != nil {
		t.Fatalf("stored policy: %v, want the default written by the create", err)
	}
	got, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-20"})
	if err != nil {
		t.Fatalf("GetEnvironmentEgressPolicy: %v", err)
	}
	if !proto.Equal(got.GetEgressPolicy(), defaultPolicy()) {
		t.Errorf("policy = %v, want the default's rules %v", got.GetEgressPolicy(), defaultPolicy())
	}
}

// TestEG21ExplicitEgressPolicyReplacesDefault checks EG-21: on a server with
// a default, a create with egress_policy stores the rules of the request and
// none of the default's, also for a policy with no rules.
func TestEG21ExplicitEgressPolicyReplacesDefault(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.DefaultEgressPolicy = defaultPolicy()

	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-21", EgressPolicy: egPolicy(egTLS(egPorts(443), "github.com"))}); err != nil {
		t.Fatalf("CreateEnvironment with a policy: %v", err)
	}
	got, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-21"})
	if err != nil {
		t.Fatalf("GetEnvironmentEgressPolicy: %v", err)
	}
	if want := egPolicy(egTLS(egPorts(443), "github.com")); !proto.Equal(got.GetEgressPolicy(), want) {
		t.Errorf("policy = %v, want the request's %v with none of the default's rules", got.GetEgressPolicy(), want)
	}

	// Explicit deny-all replaces the permissive default without writing a
	// Substrate egress policy row (Substrate fails closed with no row).
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		t.Error("CreateEnvironment with empty egress_policy must not call CreateActorEgressPolicy even when server has a default")
		return nil
	}
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-21-deny", EgressPolicy: egPolicy()}); err != nil {
		t.Fatalf("CreateEnvironment with no rules: %v", err)
	}
	if _, err := storedPolicy(t, te, "eg-21-deny"); status.Code(err) != codes.NotFound {
		t.Errorf("stored policy = %v, want NotFound (empty policy write skipped, not the default's)", err)
	}
	gotDeny, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-21-deny"})
	if err != nil {
		t.Fatalf("GetEnvironmentEgressPolicy(eg-21-deny): %v", err)
	}
	if n := len(gotDeny.GetEgressPolicy().GetRules()); n != 0 {
		t.Errorf("eg-21-deny rules = %d, want 0 (deny all), not the default's", n)
	}
	if gotDeny.GetMatchesServerDefault() {
		t.Errorf("eg-21-deny matches_server_default = true, want false against permissive default")
	}

	// An empty server default also skips CreateActorEgressPolicy while
	// GetEnvironmentEgressPolicy reports matches_server_default = true.
	te.srv.DefaultEgressPolicy = egPolicy()
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-21-empty-default"}); err != nil {
		t.Fatalf("CreateEnvironment under empty default: %v", err)
	}
	if _, err := storedPolicy(t, te, "eg-21-empty-default"); status.Code(err) != codes.NotFound {
		t.Errorf("stored policy under empty default = %v, want NotFound", err)
	}
	gotEmptyDef, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-21-empty-default"})
	if err != nil {
		t.Fatalf("GetEnvironmentEgressPolicy(eg-21-empty-default): %v", err)
	}
	if len(gotEmptyDef.GetEgressPolicy().GetRules()) != 0 || !gotEmptyDef.GetMatchesServerDefault() {
		t.Errorf("under empty default: got %v, want empty rules and matches_server_default=true", gotEmptyDef)
	}
}

// TestEG22DefaultEgressPolicyFailureDeletesActor checks EG-22: a failed
// write of the default rolls back as EG-4 and EG-5 describe.
func TestEG22DefaultEgressPolicyFailureDeletesActor(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.DefaultEgressPolicy = defaultPolicy()
	te.control.OnCreateEgressPolicy = func(context.Context) error {
		return status.Error(codes.ResourceExhausted, "policy store is full")
	}
	_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-22"})
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "policy store is full") {
		t.Errorf("CreateEnvironment = %v, want ResourceExhausted with the reason (EG-4)", err)
	}
	// The caller sent no policy: the error names the server's default.
	if !strings.Contains(err.Error(), "the server's default egress policy of environment") {
		t.Errorf("CreateEnvironment = %v, want an error that names the server's default egress policy", err)
	}
	if te.control.Creates() != 1 || te.control.ActorCount() != 0 {
		t.Errorf("after the failed create: %d CreateActor calls, %d actors; want the one actor created and deleted again", te.control.Creates(), te.control.ActorCount())
	}

	// A request's own policy is not named as the server's default.
	_, err = te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-22-own", EgressPolicy: egPolicy(egTLS(egPorts(443), "github.com"))})
	if status.Code(err) != codes.ResourceExhausted || strings.Contains(err.Error(), "server's default") || !strings.Contains(err.Error(), "the egress policy of environment") {
		t.Errorf("CreateEnvironment with a policy = %v, want ResourceExhausted that names the egress policy and not the server's default", err)
	}

	// EG-5: the delete fails too.
	te.control.FailDeletes(1, codes.Internal)
	_, err = te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-22-kept"})
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "policy store is full") || !strings.Contains(err.Error(), "delete failed") {
		t.Errorf("CreateEnvironment = %v, want Internal that names the policy write and the delete failure (EG-5)", err)
	}
	if !strings.Contains(err.Error(), "the server's default egress policy of environment") {
		t.Errorf("CreateEnvironment = %v, want an error that names the server's default egress policy", err)
	}
	if n := te.control.ActorCount(); n != 1 {
		t.Errorf("actors = %d, want 1: the delete failed, and the environment stays", n)
	}
}

// TestEG24WarmImageProbesGetNoDefaultEgressPolicy checks EG-24: on a server
// with a default, WarmImage probe actors get no egress policy.
func TestEG24WarmImageProbesGetNoDefaultEgressPolicy(t *testing.T) {
	te := newFullTestEnv(t)
	te.srv.DefaultEgressPolicy = defaultPolicy()
	seedDomains(t, te.control)
	probes, cov, err := warm(t, te.envClient, &ateenvv1alpha.WarmImageRequest{
		RootfsImage:    testRootfsImage,
		WorkerSelector: map[string]string{"ate-env/domain": "d0"},
		ProbesPerNode:  1,
	})
	if err != nil {
		t.Fatalf("WarmImage: %v", err)
	}
	if len(probes) == 0 || !cov.GetComplete() {
		t.Fatalf("probes = %v, coverage = %v; want probes that cover the domain", probes, cov)
	}
	if n := te.control.EgressPolicyCalls(); n != 0 {
		t.Errorf("egress policy calls = %d, want 0: a probe gets no policy", n)
	}
}

// TestEgressPolicySummary checks the line the server logs for its default
// egress policy: what each rule allows after the port defaults, and a bounded
// length for the largest valid policy.
func TestEgressPolicySummary(t *testing.T) {
	for name, tc := range map[string]struct {
		policy *ateenvv1alpha.EgressPolicy
		want   string
	}{
		"nil":            {nil, "no rules (denies all egress)"},
		"no rules":       {egPolicy(), "no rules (denies all egress)"},
		"default ports":  {egPolicy(egHTTP(nil, "example.com"), egHTTPS(nil, "pypi.org")), "2 rules, 2 hostnames: http to example.com on port 80; https to pypi.org on port 443"},
		"explicit ports": {egPolicy(egTLS(egPorts(443, 8443), "pypi.org", "files.pythonhosted.org")), "1 rules, 2 hostnames: tls_passthrough to pypi.org, files.pythonhosted.org on port 443, port 8443"},
		"all ports":      {egPolicy(egHTTP(egAllPorts(), "*.example.com")), "1 rules, 1 hostnames: http to *.example.com on every port"},
	} {
		if got := apiservice.EgressPolicySummary(tc.policy); got != tc.want {
			t.Errorf("%s: summary = %q, want %q", name, got, tc.want)
		}
	}

	// More hostnames than the summary names: the first ones, and a count.
	hosts := make([]string, 10)
	for i := range hosts {
		hosts[i] = fmt.Sprintf("h%d.example.com", i)
	}
	got := apiservice.EgressPolicySummary(egPolicy(egHTTPS(nil, hosts...)))
	if want := "1 rules, 10 hostnames: https to " + strings.Join(hosts[:8], ", ") + " and 2 more on port 443"; got != want {
		t.Errorf("long rule: summary = %q, want %q", got, want)
	}

	// The largest valid policy: 256 rules of 256 hostnames of 253 bytes,
	// each on 16 ports. The summary counts them all and stays one short line.
	label := strings.Repeat("a", 63)
	ports := make([]int32, 16)
	for i := range ports {
		ports[i] = int32(60000 + i)
	}
	rules := make([]*ateenvv1alpha.EgressRule, 256)
	for r := range rules {
		names := make([]string, 256)
		for h := range names {
			names[h] = fmt.Sprintf("r%03d-h%03d.%s.%s.%s.%s", r, h, label, label, label, strings.Repeat("a", 49))
		}
		rules[r] = egTLS(egPorts(ports...), names...)
	}
	largest := egPolicy(rules...)
	data, err := protojson.Marshal(largest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := apiservice.ParseDefaultEgressPolicy(data); err != nil {
		t.Fatalf("the largest policy is not a valid default, so the bound below proves nothing: %v", err)
	}
	got = apiservice.EgressPolicySummary(largest)
	if !strings.HasPrefix(got, "256 rules, 65536 hostnames: ") || !strings.HasSuffix(got, "; and 248 more rules") || !strings.Contains(got, " and 248 more on port 60000, ") {
		t.Errorf("largest policy: summary starts %q and ends %q, want the counts, 8 rules of 8 hostnames, and what is left out", got[:min(len(got), 60)], got[max(0, len(got)-40):])
	}
	if len(got) > 32<<10 {
		t.Errorf("largest policy: summary is %d bytes, want at most 32 KiB", len(got))
	}
}

// getPolicy reads an environment's egress policy through the API.
func getPolicy(t *testing.T, te *testEnv, id string) *ateenvv1alpha.GetEnvironmentEgressPolicyResponse {
	t.Helper()
	resp, err := te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: id})
	if err != nil {
		t.Fatalf("GetEnvironmentEgressPolicy(%s): %v", id, err)
	}
	return resp
}

// TestEG26GetEgressPolicyMatchesServerDefault checks EG-26: the get returns
// matches_server_default as true when the stored rules and the server's
// default allow the same set of (protocol, hostname, port) after the port
// defaults, with all ports kept as one value, and false otherwise.
func TestEG26GetEgressPolicyMatchesServerDefault(t *testing.T) {
	te := newFullTestEnv(t)
	pypi := egTLS(egPorts(443, 8443), "pypi.org", "files.pythonhosted.org")
	github := egHTTPS(nil, "github.com")
	wild := egHTTP(egAllPorts(), "*.example.com")
	te.srv.DefaultEgressPolicy = egPolicy(pypi, github, wild)

	// An environment created without a policy gets the default.
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-26"}); err != nil {
		t.Fatal(err)
	}
	if !getPolicy(t, te, "eg-26").GetMatchesServerDefault() {
		t.Error("after a create without a policy: matches_server_default = false, want true")
	}

	for name, tc := range map[string]struct {
		policy *ateenvv1alpha.EgressPolicy
		want   bool
	}{
		"the same rules": {egPolicy(pypi, github, wild), true},
		"split rules": {egPolicy(
			egTLS(egPorts(443, 8443), "pypi.org"),
			egTLS(egPorts(443, 8443), "files.pythonhosted.org"),
			github, wild,
		), true},
		"split ports": {egPolicy(
			egTLS(egPorts(443), "pypi.org", "files.pythonhosted.org"),
			egTLS(egPorts(8443), "pypi.org", "files.pythonhosted.org"),
			github, wild,
		), true},
		"reordered rules, hostnames and ports": {egPolicy(
			wild, github,
			egTLS(egPorts(8443, 443), "files.pythonhosted.org", "pypi.org"),
		), true},
		"the port default written out":                   {egPolicy(pypi, egHTTPS(egPorts(443), "github.com"), wild), true},
		"one hostname less":                              {egPolicy(egTLS(egPorts(443, 8443), "pypi.org"), github, wild), false},
		"one hostname more":                              {egPolicy(pypi, egHTTPS(nil, "github.com", "gitlab.com"), wild), false},
		"one port less":                                  {egPolicy(egTLS(egPorts(443), "pypi.org", "files.pythonhosted.org"), github, wild), false},
		"another protocol on the same hostname and port": {egPolicy(pypi, egTLS(egPorts(443), "github.com"), wild), false},
		"a number where the default has all ports":       {egPolicy(pypi, github, egHTTP(egPorts(80), "*.example.com")), false},
		"a name where the default has a wildcard":        {egPolicy(pypi, github, egHTTP(egAllPorts(), "a.example.com")), false},
		"no rules": {egPolicy(), false},
	} {
		if _, err := setPolicy(t, te, "eg-26", tc.policy); err != nil {
			t.Fatalf("%s: SetEnvironmentEgressPolicy: %v", name, err)
		}
		if got := getPolicy(t, te, "eg-26").GetMatchesServerDefault(); got != tc.want {
			t.Errorf("%s: matches_server_default = %v, want %v", name, got, tc.want)
		}
	}

	// A default with no rules: only a policy with no rules matches it.
	te.srv.DefaultEgressPolicy = egPolicy()
	if _, err := setPolicy(t, te, "eg-26", egPolicy()); err != nil {
		t.Fatal(err)
	}
	if !getPolicy(t, te, "eg-26").GetMatchesServerDefault() {
		t.Error("deny-all policy under a deny-all default: matches_server_default = false, want true")
	}
	if _, err := setPolicy(t, te, "eg-26", egPolicy(github)); err != nil {
		t.Fatal(err)
	}
	if getPolicy(t, te, "eg-26").GetMatchesServerDefault() {
		t.Error("a policy with a rule under a deny-all default: matches_server_default = true, want false")
	}

	// A server with no default: false, also for a policy with no rules.
	te.srv.DefaultEgressPolicy = nil
	for name, p := range map[string]*ateenvv1alpha.EgressPolicy{"a rule": egPolicy(github), "no rules": egPolicy()} {
		if _, err := setPolicy(t, te, "eg-26", p); err != nil {
			t.Fatal(err)
		}
		if getPolicy(t, te, "eg-26").GetMatchesServerDefault() {
			t.Errorf("no default, %s: matches_server_default = true, want false", name)
		}
	}
}

// TestEG27ChangedDefaultAppliesToNewEnvironmentsOnly checks EG-27: an
// environment keeps the policy written at its create when the server
// restarts with another default, and its matches_server_default is then
// false. An environment created after the restart gets the new default. The
// test changes the server's default in place: the server reads the file once
// at start, so a restart is the only way the default changes.
func TestEG27ChangedDefaultAppliesToNewEnvironmentsOnly(t *testing.T) {
	te := newFullTestEnv(t)
	before := egPolicy(egTLS(egPorts(443), "pypi.org"))
	after := egPolicy(egTLS(egPorts(443), "pypi.org", "github.com"))

	te.srv.DefaultEgressPolicy = before
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-27-a"}); err != nil {
		t.Fatal(err)
	}
	if resp := getPolicy(t, te, "eg-27-a"); !resp.GetMatchesServerDefault() || !proto.Equal(resp.GetEgressPolicy(), before) {
		t.Fatalf("before the change: %v, want the first default and matches_server_default", resp)
	}

	te.srv.DefaultEgressPolicy = after
	calls := te.control.EgressPolicyCalls()
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "eg-27-b"}); err != nil {
		t.Fatal(err)
	}
	if n := te.control.EgressPolicyCalls() - calls; n != 1 {
		t.Errorf("egress policy calls of the second create = %d, want 1: the server must not rewrite the policy of another environment", n)
	}

	if resp := getPolicy(t, te, "eg-27-a"); resp.GetMatchesServerDefault() || !proto.Equal(resp.GetEgressPolicy(), before) {
		t.Errorf("the environment created before the change: %v, want the first default kept and matches_server_default false", resp)
	}
	if resp := getPolicy(t, te, "eg-27-b"); !resp.GetMatchesServerDefault() || !proto.Equal(resp.GetEgressPolicy(), after) {
		t.Errorf("the environment created after the change: %v, want the new default and matches_server_default", resp)
	}
}
