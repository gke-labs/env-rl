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

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

// TestEG2CreateEnvironmentEmptyRulesStoresDenyAll checks EG-2: a policy with
// no rules is stored as a Substrate policy with no rules.
func TestEG2CreateEnvironmentEmptyRulesStoresDenyAll(t *testing.T) {
	te := newFullTestEnv(t)
	if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "eg-2", EgressPolicy: &ateenvv1alpha.EgressPolicy{},
	}); err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	got, err := storedPolicy(t, te, "eg-2")
	if err != nil {
		t.Fatalf("stored policy: %v (want a policy with no rules)", err)
	}
	if n := len(got.GetRules()); n != 0 {
		t.Errorf("stored rules = %d, want 0", n)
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
// unknown environment are NotFound, and Get on an environment with no policy
// is NotFound with a message that names the policy.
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
	_, err = te.envClient.GetEnvironmentEgressPolicy(t.Context(), &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "eg-12"})
	if status.Code(err) != codes.NotFound || !strings.Contains(status.Convert(err).Message(), "no egress policy") {
		t.Errorf("Get on an environment with no policy = %v, want NotFound that names the policy", err)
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
