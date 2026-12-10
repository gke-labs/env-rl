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
	"maps"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/unknownfields"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func createLabeledAndWait(t *testing.T, te *testEnv, id, atespace string, labels map[string]string, ttl time.Duration) *ateenvv1alpha.Environment {
	t.Helper()
	req := &ateenvv1alpha.CreateEnvironmentRequest{
		Id:       id,
		Atespace: atespace,
		Labels:   labels,
	}
	if ttl > 0 {
		req.TimeToLive = durationpb.New(ttl)
	}
	resp, err := te.envClient.CreateEnvironment(t.Context(), req)
	if err != nil {
		t.Fatalf("CreateEnvironment(%s, %s): %v", atespace, id, err)
	}
	space := atespace
	if space == "" {
		space = apiservice.DefaultAtespace
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		r, ok, getErr := te.srv.Store.Get(space, id)
		if getErr == nil && ok && maps.Equal(r.Labels, labels) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for informer object %s/%s with labels %v (last: %+v, %v, %v)", space, id, labels, r, ok, getErr)
		}
		time.Sleep(time.Millisecond)
	}
	return resp.GetEnvironment()
}

func TestLabelValidation(t *testing.T) {
	many := make(map[string]string, apiservice.MaxLabels+1)
	for i := range apiservice.MaxLabels + 1 {
		many[fmt.Sprintf("k%02d", i)] = "v"
	}

	maxValid := make(map[string]string, apiservice.MaxLabels)
	for i := range apiservice.MaxLabels {
		maxValid[fmt.Sprintf("k%02d", i)] = "v"
	}

	badCases := []struct {
		name    string
		labels  map[string]string
		wantSub string
		direct  bool // proto3 refuses non-UTF-8 strings during client marshaling
	}{
		{"too many", many, "33 labels", false},
		{"empty key", map[string]string{"": "v"}, "empty label key", false},
		{"key too long", map[string]string{strings.Repeat("a", apiservice.MaxLabelKeyBytes+1): "v"}, strings.Repeat("a", apiservice.MaxLabelKeyBytes) + "...", false},
		{"key control byte", map[string]string{"bad\nkey": "v"}, `"bad\nkey"`, false},
		{"key del byte", map[string]string{"bad\x7fkey": "v"}, "printable ASCII", false},
		{"key non-ascii", map[string]string{"café": "v"}, "printable ASCII", false},
		{"value invalid utf8", map[string]string{"k": "\xff"}, `"k"`, true},
		{"value too long", map[string]string{"k": strings.Repeat("x", apiservice.MaxLabelValueBytes+1)}, `"k"`, false},
		// 129 runes (under 256 chars) but 258 UTF-8 bytes (over 256-byte limit).
		{"value multibyte >256 bytes", map[string]string{"k": strings.Repeat("é", 129)}, "258 bytes", false},
	}

	// Store-off server must still validate label limits with InvalidArgument.
	plain := newFullTestEnv(t)
	ctx := t.Context()
	for _, tc := range badCases {
		createReq := &ateenvv1alpha.CreateEnvironmentRequest{Id: "e-bad", Labels: tc.labels}
		listReq := &ateenvv1alpha.ListEnvironmentsRequest{LabelSelector: tc.labels}
		var err error
		if tc.direct {
			_, err = plain.srv.CreateEnvironment(ctx, createReq)
		} else {
			_, err = plain.envClient.CreateEnvironment(ctx, createReq)
		}
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), tc.wantSub) {
			t.Errorf("CreateEnvironment(%s) = %v, want InvalidArgument containing %q", tc.name, err, tc.wantSub)
		}
		if tc.direct {
			_, err = plain.srv.ListEnvironments(ctx, listReq)
		} else {
			_, err = plain.envClient.ListEnvironments(ctx, listReq)
		}
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), tc.wantSub) {
			t.Errorf("ListEnvironments(%s) = %v, want InvalidArgument containing %q", tc.name, err, tc.wantSub)
		}
	}
	if plain.control.Creates() != 0 {
		t.Errorf("invalid CreateEnvironment calls created %d actors, want 0", plain.control.Creates())
	}

	// Oversized keys (20k ASCII and multi-byte UTF-8) are truncated on a rune boundary
	// while still reporting the full byte count and staying well under header limits.
	for _, tc := range []struct {
		name      string
		key       string
		wantBytes string
		wantRune  bool
	}{
		{"20000 byte ASCII key", strings.Repeat("a", 20000), "20000 bytes", false},
		{"64 byte multibyte key", strings.Repeat("é", 32), "64 bytes", true},
	} {
		for _, op := range []string{"CreateEnvironment", "ListEnvironments"} {
			var err error
			if op == "CreateEnvironment" {
				_, err = plain.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id:     "e-long",
					Labels: map[string]string{tc.key: "v"},
				})
			} else {
				_, err = plain.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
					LabelSelector: map[string]string{tc.key: "v"},
				})
			}
			msg := err.Error()
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(msg, tc.wantBytes) || !strings.Contains(msg, "...") || len(msg) >= 512 || !utf8.ValidString(msg) {
				t.Errorf("%s(%s): err = %q (code=%v, len=%d, validUTF8=%v), want InvalidArgument containing %q and '...' with len < 512",
					op, tc.name, msg, status.Code(err), len(msg), utf8.ValidString(msg), tc.wantBytes)
			}
			if tc.wantRune && !strings.Contains(msg, strings.Repeat("é", 31)+"...") {
				t.Errorf("%s(%s): err = %q, want rune-aligned truncation at 62 bytes (31x 'é' + '...')", op, tc.name, msg)
			}
		}
	}

	// Boundary valid inputs succeed when store is on.
	te, _, _ := ttlEnv(t)
	boundary := map[string]string{
		" " + strings.Repeat("a", apiservice.MaxLabelKeyBytes-2) + "~": strings.Repeat("b", apiservice.MaxLabelValueBytes),
		"empty-val": "",
		"utf8":      strings.Repeat("é", apiservice.MaxLabelValueBytes/2),
	}
	env := createLabeledAndWait(t, te, "valid-boundary", "", boundary, 0)
	if !maps.Equal(env.GetLabels(), boundary) {
		t.Errorf("boundary labels = %v, want %v", env.GetLabels(), boundary)
	}
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "valid-32", Labels: maxValid}); err != nil {
		t.Errorf("32 valid labels failed: %v", err)
	}
}

func TestLabelsWhenStoreIsOff(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := t.Context()

	info, err := te.envClient.GetServerInfo(ctx, &ateenvv1alpha.GetServerInfoRequest{})
	if err != nil || slices.Contains(info.GetFeatures(), apiservice.FeatureLabels) {
		t.Fatalf("GetServerInfo = %v, %v, want no %q", info.GetFeatures(), err, apiservice.FeatureLabels)
	}

	_, err = te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:     "env-1",
		Labels: map[string]string{"run": "r1"},
	})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), apiservice.FeatureLabels) {
		t.Errorf("CreateEnvironment with labels and store off = %v, want FailedPrecondition mentioning %q", err, apiservice.FeatureLabels)
	}
	if te.control.Creates() != 0 {
		t.Errorf("CreateEnvironment with store off created %d actors, want 0", te.control.Creates())
	}

	getsBefore, listsBefore := te.control.Gets(), te.control.ListCalls()
	_, err = te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1"},
	})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), apiservice.FeatureLabels) {
		t.Errorf("ListEnvironments with label_selector and store off = %v, want FailedPrecondition mentioning %q", err, apiservice.FeatureLabels)
	}
	if te.control.Gets() != getsBefore || te.control.ListCalls() != listsBefore {
		t.Errorf("ListEnvironments with store off called Substrate (gets %d->%d, lists %d->%d)", getsBefore, te.control.Gets(), listsBefore, te.control.ListCalls())
	}

	// AE-11: disallowed atespace fails with PermissionDenied before label_selector validation.
	te.srv.ListEnvironmentsAtespaces = []string{apiservice.DefaultAtespace}
	_, err = te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace:      "other",
		LabelSelector: map[string]string{"": "bad"},
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("ListEnvironments(disallowed atespace, bad selector) = %v, want PermissionDenied", err)
	}
	te.srv.ListEnvironmentsAtespaces = nil

	// Empty labels and empty selector still succeed when store is off.
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "plain"}); err != nil {
		t.Fatalf("CreateEnvironment without labels = %v", err)
	}
	list, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{})
	if err != nil || !slices.Equal(envIDs(list.GetEnvironments()), []string{"plain"}) {
		t.Errorf("ListEnvironments without selector = %v, %v, want [plain]", list, err)
	}
}

func TestCreateWithLabelsOnlyAndWithTTL(t *testing.T) {
	te, store, kube := ttlEnv(t)
	ctx := t.Context()

	info, err := te.envClient.GetServerInfo(ctx, &ateenvv1alpha.GetServerInfoRequest{})
	if err != nil || !slices.Contains(info.GetFeatures(), apiservice.FeatureLabels) || !slices.Contains(info.GetFeatures(), apiservice.FeatureTimeToLive) {
		t.Fatalf("GetServerInfo = %v, %v, want both %q and %q", info.GetFeatures(), err, apiservice.FeatureTimeToLive, apiservice.FeatureLabels)
	}

	labelsA := map[string]string{"run": "r1", "task": "t1"}
	envA := createLabeledAndWait(t, te, "labels-only", "", labelsA, 0)
	if !maps.Equal(envA.GetLabels(), labelsA) || envA.GetExpireTime() != nil {
		t.Fatalf("CreateEnvironment(labels-only) = %+v, want labels %v and no expire_time", envA, labelsA)
	}
	if cm := object(t, kube, "labels-only"); cm == nil || cm.Labels[envstore.LabelDeadline] != "" {
		t.Errorf("labels-only ConfigMap = %+v, want no deadline label", cm)
	}

	// Combined labels + TTL performs a single ConfigMap create and returns both.
	kube.ClearActions()
	labelsB := map[string]string{"run": "r1", "task": "t2"}
	envB := createLabeledAndWait(t, te, "labels-and-ttl", "", labelsB, time.Hour)
	if writes := kubeWrites(kube); !slices.Equal(writes, []string{"create"}) {
		t.Errorf("combined create Kubernetes writes = %v, want single [create]", writes)
	}
	if !maps.Equal(envB.GetLabels(), labelsB) || envB.GetExpireTime() == nil {
		t.Fatalf("CreateEnvironment(labels-and-ttl) = %+v, want labels %v and expire_time", envB, labelsB)
	}

	// GetEnvironment and ListEnvironments read from the informer with no Kube calls.
	kube.ClearActions()
	gotA, err := te.envClient.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "labels-only"})
	if err != nil || !maps.Equal(gotA.GetEnvironment().GetLabels(), labelsA) || gotA.GetEnvironment().GetExpireTime() != nil {
		t.Errorf("GetEnvironment(labels-only) = %v, %v, want labels %v", gotA, err, labelsA)
	}
	list, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{})
	if err != nil || len(list.GetEnvironments()) != 2 {
		t.Fatalf("ListEnvironments = %v, %v, want 2 envs", list, err)
	}
	if calls := kubeWrites(kube); len(calls) != 0 {
		t.Errorf("Get/List made Kubernetes calls %v, want none", calls)
	}

	// SetEnvironmentTimeToLive sets, moves, and clears a deadline while preserving labels.
	setResp, err := te.envClient.SetEnvironmentTimeToLive(ctx, &ateenvv1alpha.SetEnvironmentTimeToLiveRequest{
		Id:         "labels-only",
		TimeToLive: durationpb.New(30 * time.Minute),
	})
	if err != nil || !maps.Equal(setResp.GetEnvironment().GetLabels(), labelsA) || setResp.GetEnvironment().GetExpireTime() == nil {
		t.Fatalf("SetEnvironmentTimeToLive(set) = %v, %v, want labels %v and expire_time", setResp, err, labelsA)
	}
	movedResp, err := te.envClient.SetEnvironmentTimeToLive(ctx, &ateenvv1alpha.SetEnvironmentTimeToLiveRequest{
		Id:         "labels-only",
		TimeToLive: durationpb.New(2 * time.Hour),
	})
	if err != nil || !maps.Equal(movedResp.GetEnvironment().GetLabels(), labelsA) || !movedResp.GetEnvironment().GetExpireTime().AsTime().After(setResp.GetEnvironment().GetExpireTime().AsTime()) {
		t.Fatalf("SetEnvironmentTimeToLive(move) = %v, %v, want labels %v and later expire_time", movedResp, err, labelsA)
	}
	wantExp := movedResp.GetEnvironment().GetExpireTime().AsTime()
	waitForObject(t, store, "labels-only", func(r envstore.Record, ok bool) bool {
		return ok && r.ExpireTime.Equal(wantExp) && maps.Equal(r.Labels, labelsA)
	})

	clearedResp, err := te.envClient.SetEnvironmentTimeToLive(ctx, &ateenvv1alpha.SetEnvironmentTimeToLiveRequest{
		Id:         "labels-only",
		TimeToLive: durationpb.New(0),
	})
	if err != nil || !maps.Equal(clearedResp.GetEnvironment().GetLabels(), labelsA) || clearedResp.GetEnvironment().GetExpireTime() != nil {
		t.Fatalf("SetEnvironmentTimeToLive(0) = %v, %v, want labels %v and nil expire_time", clearedResp, err, labelsA)
	}
	waitForObject(t, store, "labels-only", func(r envstore.Record, ok bool) bool {
		return ok && r.ExpireTime.IsZero() && maps.Equal(r.Labels, labelsA)
	})
}

func TestCreateWithLabelsRollsBackWhenStoreFails(t *testing.T) {
	te, _, kube := ttlEnv(t)
	kube.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the Kubernetes API is down")
	})
	_, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id:     "env-1",
		Labels: map[string]string{"run": "r1"},
	})
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "labels") || !strings.Contains(err.Error(), "the Kubernetes API is down") {
		t.Errorf("CreateEnvironment(labels) = %v, want Unavailable mentioning labels and reason", err)
	}
	if te.control.ActorCount() != 0 || exists(t, te, "env-1") {
		t.Errorf("after failed labels create, actor count = %d, want 0", te.control.ActorCount())
	}

	_, err = te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id:         "env-2",
		Labels:     map[string]string{"run": "r1"},
		TimeToLive: durationpb.New(time.Minute),
	})
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "metadata") || !strings.Contains(err.Error(), "the Kubernetes API is down") {
		t.Errorf("CreateEnvironment(labels+ttl) = %v, want Unavailable mentioning metadata and reason", err)
	}
	if te.control.ActorCount() != 0 || exists(t, te, "env-2") {
		t.Errorf("after failed metadata create, actor count = %d, want 0", te.control.ActorCount())
	}
}

func TestListEnvironmentsLabelSelectorPagingStatusesAndOrphans(t *testing.T) {
	te, _, kube := ttlEnv(t)
	ctx := t.Context()

	// Seed out of alphabetical order, across two atespaces, plus an empty-value label.
	createLabeledAndWait(t, te, "e-4", "", map[string]string{"run": "r1", "stage": "train"}, 0)
	createLabeledAndWait(t, te, "e-1", "", map[string]string{"run": "r1", "stage": "train", "flag": ""}, 0)
	createLabeledAndWait(t, te, "e-3", "", map[string]string{"run": "r1", "stage": "eval"}, 0)
	createLabeledAndWait(t, te, "e-2", "", map[string]string{"run": "r1", "stage": "train"}, 0)
	createLabeledAndWait(t, te, "e-5", "", map[string]string{"run": "r2", "stage": "train"}, 0)
	createLabeledAndWait(t, te, "e-other", "other", map[string]string{"run": "r1", "stage": "train"}, 0)
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e-plain"}); err != nil {
		t.Fatal(err)
	}

	// Single and multi-key selectors return sorted IDs within the requested atespace.
	resp, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1"},
	})
	if err != nil || !slices.Equal(envIDs(resp.GetEnvironments()), []string{"e-1", "e-2", "e-3", "e-4"}) || resp.GetNextPageToken() != "" {
		t.Fatalf("List(run=r1) = %v, token=%q, err=%v", envIDs(resp.GetEnvironments()), resp.GetNextPageToken(), err)
	}

	resp, err = te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1", "stage": "train"},
	})
	if err != nil || !slices.Equal(envIDs(resp.GetEnvironments()), []string{"e-1", "e-2", "e-4"}) {
		t.Fatalf("List(run=r1,stage=train) = %v, err=%v", envIDs(resp.GetEnvironments()), err)
	}

	resp, err = te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"flag": ""},
	})
	if err != nil || !slices.Equal(envIDs(resp.GetEnvironments()), []string{"e-1"}) {
		t.Fatalf("List(flag='') = %v, err=%v", envIDs(resp.GetEnvironments()), err)
	}

	resp, err = te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace:      "other",
		LabelSelector: map[string]string{"run": "r1"},
	})
	if err != nil || !slices.Equal(envIDs(resp.GetEnvironments()), []string{"e-other"}) {
		t.Fatalf("List(other, run=r1) = %v, err=%v", envIDs(resp.GetEnvironments()), err)
	}

	// Paging with page_size=2 over 4 matches returns [e-1, e-2] then [e-3, e-4] with empty final token.
	p1, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1"},
		PageSize:      2,
	})
	if err != nil || !slices.Equal(envIDs(p1.GetEnvironments()), []string{"e-1", "e-2"}) || p1.GetNextPageToken() != "e-2" {
		t.Fatalf("page 1 = %v, token=%q, err=%v", envIDs(p1.GetEnvironments()), p1.GetNextPageToken(), err)
	}
	p2, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1"},
		PageSize:      2,
		PageToken:     p1.GetNextPageToken(),
	})
	if err != nil || !slices.Equal(envIDs(p2.GetEnvironments()), []string{"e-3", "e-4"}) || p2.GetNextPageToken() != "" {
		t.Fatalf("page 2 = %v, token=%q, err=%v", envIDs(p2.GetEnvironments()), p2.GetNextPageToken(), err)
	}

	// Status filter runs after selector paging: page 1 can be empty while next_page_token is set.
	te.control.SetState("e-1", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	te.control.SetState("e-2", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	te.control.SetState("e-3", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	te.control.SetState("e-4", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	fp1, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1"},
		PageSize:      2,
		Statuses:      []ateenvv1alpha.EnvironmentStatus{ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED},
	})
	if err != nil || len(fp1.GetEnvironments()) != 0 || fp1.GetNextPageToken() != "e-2" {
		t.Fatalf("filtered page 1 = %v, token=%q, err=%v", envIDs(fp1.GetEnvironments()), fp1.GetNextPageToken(), err)
	}
	fp2, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1"},
		PageSize:      2,
		PageToken:     fp1.GetNextPageToken(),
		Statuses:      []ateenvv1alpha.EnvironmentStatus{ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED},
	})
	if err != nil || !slices.Equal(envIDs(fp2.GetEnvironments()), []string{"e-3", "e-4"}) || fp2.GetNextPageToken() != "" {
		t.Fatalf("filtered page 2 = %v, token=%q, err=%v", envIDs(fp2.GetEnvironments()), fp2.GetNextPageToken(), err)
	}

	// Orphans:
	// 1. e-1 deleted directly from Substrate (NotFound) is skipped by label_selector.
	// 2. e-2 deleted and recreated with a new UID (no new store object) is skipped by label_selector and has no stale labels on Get/List.
	if _, err := te.control.DeleteActor(ctx, &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: "e-1"}}); err != nil {
		t.Fatal(err)
	}
	recreateBehind(t, te, "e-2")

	gotE2, err := te.envClient.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "e-2"})
	if err != nil || len(gotE2.GetEnvironment().GetLabels()) != 0 {
		t.Errorf("recreated e-2 labels = %v, err=%v, want empty (EM-8)", gotE2.GetEnvironment().GetLabels(), err)
	}
	kube.ClearActions()
	afterOrphans, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1"},
	})
	if err != nil || !slices.Equal(envIDs(afterOrphans.GetEnvironments()), []string{"e-3", "e-4"}) {
		t.Fatalf("List after orphans = %v, err=%v, want [e-3 e-4]", envIDs(afterOrphans.GetEnvironments()), err)
	}
	if calls := kubeWrites(kube); len(calls) != 0 {
		t.Errorf("ListEnvironments with label_selector made Kubernetes calls %v, want none", calls)
	}

	// Non-NotFound Substrate error during label_selector fetch propagates instead of skipping.
	te.control.FailGets(1, codes.Unavailable)
	_, err = te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"run": "r1"},
	})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("ListEnvironments with GetActor failure = %v, want Unavailable", err)
	}

	// Edge cases for label_selector page_token (after orphans above: matches are e-3, e-4, plus orphans e-1, e-2 in informer):
	// token after last ID -> empty page, empty token;
	// token between IDs or pointing to deleted ID -> resumes at next greater ID;
	// non-DNS-label token (e.g. opaque Substrate cursor) -> InvalidArgument with zero Substrate calls.
	for _, tc := range []struct {
		name     string
		token    string
		wantCode codes.Code
		wantIDs  []string
	}{
		{"after last", "e-99", codes.OK, nil},
		{"between matching IDs", "e-2a", codes.OK, []string{"e-3", "e-4"}},
		{"deleted environment token", "e-1", codes.OK, []string{"e-3", "e-4"}},
		{"opaque cursor invalid", "eyJvZmZzZXQiOjEwMH0=", codes.InvalidArgument, nil},
		{"uppercase invalid", "BadToken", codes.InvalidArgument, nil},
	} {
		getsBefore, listsBefore := te.control.Gets(), te.control.ListCalls()
		r, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
			LabelSelector: map[string]string{"run": "r1"},
			PageToken:     tc.token,
		})
		if status.Code(err) != tc.wantCode {
			t.Errorf("page_token %s (%q): code = %v, want %v (err=%v)", tc.name, tc.token, status.Code(err), tc.wantCode, err)
			continue
		}
		if tc.wantCode != codes.OK {
			if te.control.Gets() != getsBefore || te.control.ListCalls() != listsBefore {
				t.Errorf("page_token %s made Substrate calls (gets %d->%d, lists %d->%d), want 0", tc.name, getsBefore, te.control.Gets(), listsBefore, te.control.ListCalls())
			}
			continue
		}
		if got := envIDs(r.GetEnvironments()); !slices.Equal(got, tc.wantIDs) || r.GetNextPageToken() != "" {
			t.Errorf("page_token %s: got %v (token=%q), want %v (empty token)", tc.name, got, r.GetNextPageToken(), tc.wantIDs)
		}
	}
	for _, tc := range []struct {
		name      string
		token     string
		wantBytes string
		wantRune  bool
	}{
		{"20000 byte token", strings.Repeat("a", 20000), "20000 bytes", false},
		{"64 byte multibyte token", strings.Repeat("é", 32), "64 bytes", true},
	} {
		getsBefore, listsBefore := te.control.Gets(), te.control.ListCalls()
		_, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
			LabelSelector: map[string]string{"run": "r1"},
			PageToken:     tc.token,
		})
		msg := err.Error()
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(msg, tc.wantBytes) || !strings.Contains(msg, "...") || len(msg) >= 512 || !utf8.ValidString(msg) {
			t.Errorf("page_token %s: err = %q (code=%v, len=%d, validUTF8=%v), want InvalidArgument containing %q and '...' with len < 512",
				tc.name, msg, status.Code(err), len(msg), utf8.ValidString(msg), tc.wantBytes)
		}
		if tc.wantRune && !strings.Contains(msg, strings.Repeat("é", 31)+"...") {
			t.Errorf("page_token %s: err = %q, want rune-aligned truncation at 62 bytes (31x 'é' + '...')", tc.name, msg)
		}
		if te.control.Gets() != getsBefore || te.control.ListCalls() != listsBefore {
			t.Errorf("page_token %s made Substrate calls (gets %d->%d, lists %d->%d), want 0", tc.name, getsBefore, te.control.Gets(), listsBefore, te.control.ListCalls())
		}
	}
}

type hookControlClient struct {
	ateapipb.ControlClient
	onGetActor func(ctx context.Context, req *ateapipb.GetActorRequest, next func(context.Context, *ateapipb.GetActorRequest) (*ateapipb.Actor, error)) (*ateapipb.Actor, error)
}

func (c *hookControlClient) GetActor(ctx context.Context, req *ateapipb.GetActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	return c.onGetActor(ctx, req, func(c2 context.Context, r2 *ateapipb.GetActorRequest) (*ateapipb.Actor, error) {
		return c.ControlClient.GetActor(c2, r2, opts...)
	})
}

func newHookedLabelEnv(t *testing.T, onGetActor func(context.Context, *ateapipb.GetActorRequest, func(context.Context, *ateapipb.GetActorRequest) (*ateapipb.Actor, error)) (*ateapipb.Actor, error)) *testEnv {
	t.Helper()
	control := fakecontrol.New()
	client := ate.NewControlClient(&hookControlClient{
		ControlClient: control.Client(),
		onGetActor:    onGetActor,
	})
	t.Cleanup(func() { client.Close() })

	srv := apiservice.New(client, "", "")
	kube := fake.NewSimpleClientset()
	likeTheAPIServer(kube)
	srv.Store = runStore(t, kube)
	t.Cleanup(srv.Close)

	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(unknownfields.UnaryServerInterceptor()),
		grpc.ChainStreamInterceptor(unknownfields.StreamServerInterceptor()),
	)
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	return &testEnv{
		envClient: ateenvv1alpha.NewEnvironmentServiceClient(conn),
		conn:      conn,
		control:   control,
		srv:       srv,
	}
}

func TestListEnvironmentsLabelSelectorBoundedConcurrency(t *testing.T) {
	var inFlight, maxInFlight, getCalls atomic.Int64
	te := newHookedLabelEnv(t, func(ctx context.Context, req *ateapipb.GetActorRequest, next func(context.Context, *ateapipb.GetActorRequest) (*ateapipb.Actor, error)) (*ateapipb.Actor, error) {
		getCalls.Add(1)
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		inFlight.Add(-1)
		return next(ctx, req)
	})
	ctx := t.Context()

	var want []string
	for i := 24; i >= 0; i-- {
		id := fmt.Sprintf("batch-%02d", i)
		createLabeledAndWait(t, te, id, "", map[string]string{"batch": "big"}, 0)
		want = append(want, id)
	}
	slices.Sort(want)

	getCalls.Store(0)
	maxInFlight.Store(0)
	listsBefore := te.control.ListCalls()
	resp, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"batch": "big"},
	})
	if err != nil {
		t.Fatalf("ListEnvironments(25 matches): %v", err)
	}
	if got := envIDs(resp.GetEnvironments()); !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if max := maxInFlight.Load(); max <= 1 || max > 16 {
		t.Errorf("peak concurrent GetActor calls = %d, want > 1 and <= 16", max)
	}
	if got := getCalls.Load(); got != 25 {
		t.Errorf("GetActor calls for 25 matches = %d, want 25", got)
	}
	if te.control.ListCalls() != listsBefore {
		t.Errorf("ListActors calls = %d, want 0", te.control.ListCalls()-listsBefore)
	}

	// EM-5: with page_size=10 out of 25 matches, read exact 10 actors and 0 ListActors calls.
	getCalls.Store(0)
	listsBefore = te.control.ListCalls()
	paged, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{"batch": "big"},
		PageSize:      10,
	})
	if err != nil {
		t.Fatalf("ListEnvironments(page_size=10): %v", err)
	}
	if got := envIDs(paged.GetEnvironments()); !slices.Equal(got, want[:10]) || paged.GetNextPageToken() != "batch-09" {
		t.Errorf("paged = %v (token=%q), want %v (token=batch-09)", got, paged.GetNextPageToken(), want[:10])
	}
	if got := getCalls.Load(); got != 10 {
		t.Errorf("GetActor calls for page_size=10 = %d, want 10", got)
	}
	if te.control.ListCalls() != listsBefore {
		t.Errorf("ListActors calls = %d, want 0", te.control.ListCalls()-listsBefore)
	}
}

func TestListEnvironmentsLabelSelectorContextDeadline(t *testing.T) {
	var blockGets atomic.Bool
	entered := make(chan struct{}, 32)
	te := newHookedLabelEnv(t, func(ctx context.Context, req *ateapipb.GetActorRequest, next func(context.Context, *ateapipb.GetActorRequest) (*ateapipb.Actor, error)) (*ateapipb.Actor, error) {
		if blockGets.Load() {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return next(ctx, req)
	})

	for i := range 25 {
		id := fmt.Sprintf("dl-%02d", i)
		createLabeledAndWait(t, te, id, "", map[string]string{"run": "dl"}, 0)
	}
	blockGets.Store(true)

	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err := te.srv.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
			LabelSelector: map[string]string{"run": "dl"},
		})
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("ListEnvironments on deadline = %v (code %v), want DeadlineExceeded", err, status.Code(err))
		}
	})

	t.Run("cancel", func(t *testing.T) {
		// Drain entered channel first.
		for len(entered) > 0 {
			<-entered
		}
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			<-entered
			cancel()
		}()
		_, err := te.srv.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
			LabelSelector: map[string]string{"run": "dl"},
		})
		if status.Code(err) != codes.Canceled {
			t.Fatalf("ListEnvironments on cancel = %v (code %v), want Canceled", err, status.Code(err))
		}
	})
}

func TestLabelsFollowInformerOnLateReplica(t *testing.T) {
	te, kube, feed := lateEnv(t)
	ctx := t.Context()
	labels := map[string]string{"run": "late"}

	resp, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:     "env-late",
		Labels: labels,
	})
	if err != nil || !maps.Equal(resp.GetEnvironment().GetLabels(), labels) {
		t.Fatalf("CreateEnvironment = %v, %v, want labels %v", resp, err, labels)
	}

	// Before the informer catches up, GetEnvironment and ListEnvironments do not see the labels.
	beforeGet, err := te.envClient.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "env-late"})
	if err != nil || len(beforeGet.GetEnvironment().GetLabels()) != 0 {
		t.Errorf("GetEnvironment before informer sync = %v, %v, want empty labels", beforeGet, err)
	}
	beforeSel, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{LabelSelector: labels})
	if err != nil || len(beforeSel.GetEnvironments()) != 0 {
		t.Errorf("ListEnvironments(selector) before informer sync = %v, %v, want empty", beforeSel, err)
	}

	// Feed the watch event, then reads and selector queries see the labels without further Kubernetes calls.
	feed("env-late")
	kube.ClearActions()
	afterGet, err := te.envClient.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "env-late"})
	if err != nil || !maps.Equal(afterGet.GetEnvironment().GetLabels(), labels) {
		t.Errorf("GetEnvironment after informer sync = %v, %v, want labels %v", afterGet, err, labels)
	}
	afterSel, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{LabelSelector: labels})
	if err != nil || !slices.Equal(envIDs(afterSel.GetEnvironments()), []string{"env-late"}) || !maps.Equal(afterSel.GetEnvironments()[0].GetLabels(), labels) {
		t.Errorf("ListEnvironments(selector) after informer sync = %v, %v", afterSel, err)
	}
	if calls := kubeWrites(kube); len(calls) != 0 {
		t.Errorf("reads after sync made Kubernetes calls %v, want none", calls)
	}
}

// TestNoLabelsMakesNoKubernetesCall checks EM-3: creating, reading, listing,
// and deleting an environment with no labels and no TTL makes zero Kubernetes
// API calls when the store is on. Also verifies label validation runs before
// store-off checks even when time_to_live is set.
func TestNoLabelsMakesNoKubernetesCall(t *testing.T) {
	te, _, kube := ttlEnv(t)
	ctx := t.Context()
	kube.ClearActions()

	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "plain"}); err != nil {
		t.Fatal(err)
	}
	if _, err := te.envClient.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "plain"}); err != nil {
		t.Fatal(err)
	}
	if _, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{}); err != nil {
		t.Fatal(err)
	}
	if _, err := te.envClient.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "plain"}); err != nil {
		t.Fatal(err)
	}
	if actions := kube.Actions(); len(actions) != 0 {
		t.Errorf("plain lifecycle with store on made Kubernetes actions %v, want none", actions)
	}

	plain := newFullTestEnv(t)
	_, err := plain.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:         "bad-both",
		TimeToLive: durationpb.New(time.Minute),
		Labels:     map[string]string{"": "v"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateEnvironment(ttl>0, bad labels, store off) = %v, want InvalidArgument before store check", err)
	}
}

// TestLabelsOrphanAndReplacement checks EM-8 and EM-14 for labels: recreating
// an environment with the same id while an orphan object remains never inherits
// the old labels when recreated without labels, and replaces the object when
// recreated with new labels.
func TestLabelsOrphanAndReplacement(t *testing.T) {
	te, store, kube := ttlEnv(t)
	ctx := t.Context()

	oldLabels := map[string]string{"run": "old"}
	createLabeledAndWait(t, te, "reused", "", oldLabels, 0)
	oldUID := actorUID(t, te, "reused")
	if _, err := te.control.DeleteActor(ctx, &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: "reused"}}); err != nil {
		t.Fatal(err)
	}

	// EM-8: recreated without labels inherits nothing from the orphan.
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "reused"}); err != nil {
		t.Fatal(err)
	}
	got, err := te.envClient.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "reused"})
	if err != nil || len(got.GetEnvironment().GetLabels()) != 0 {
		t.Errorf("GetEnvironment(recreated plain) labels = %v, err=%v, want empty", got.GetEnvironment().GetLabels(), err)
	}
	listed, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{})
	if err != nil || len(listed.GetEnvironments()) != 1 || len(listed.GetEnvironments()[0].GetLabels()) != 0 {
		t.Errorf("ListEnvironments(recreated plain) = %v, err=%v, want empty labels", listed, err)
	}
	byOld, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{LabelSelector: oldLabels})
	if err != nil || len(byOld.GetEnvironments()) != 0 {
		t.Errorf("ListEnvironments(old selector) = %v, err=%v, want empty", byOld, err)
	}

	// EM-14: recreated with new labels replaces the orphan object.
	if _, err := te.control.DeleteActor(ctx, &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: "reused"}}); err != nil {
		t.Fatal(err)
	}
	if cm := object(t, kube, "reused"); cm == nil || cm.Data["uid"] != oldUID {
		t.Fatalf("orphan object = %+v, want old uid %q still present", cm, oldUID)
	}
	newLabels := map[string]string{"run": "new"}
	created := createLabeledAndWait(t, te, "reused", "", newLabels, 0)
	newUID := actorUID(t, te, "reused")
	if newUID == "" || newUID == oldUID {
		t.Fatalf("newUID = %q, oldUID = %q, want distinct", newUID, oldUID)
	}
	waitForObject(t, store, "reused", func(r envstore.Record, ok bool) bool {
		return ok && r.UID == newUID && maps.Equal(r.Labels, newLabels)
	})
	if !maps.Equal(created.GetLabels(), newLabels) {
		t.Errorf("CreateEnvironment(reused, newLabels) = %v, want %v", created.GetLabels(), newLabels)
	}
	byNew, err := te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{LabelSelector: newLabels})
	if err != nil || !slices.Equal(envIDs(byNew.GetEnvironments()), []string{"reused"}) {
		t.Errorf("ListEnvironments(new selector) = %v, err=%v, want [reused]", byNew, err)
	}
	byOld, err = te.envClient.ListEnvironments(ctx, &ateenvv1alpha.ListEnvironmentsRequest{LabelSelector: oldLabels})
	if err != nil || len(byOld.GetEnvironments()) != 0 {
		t.Errorf("ListEnvironments(old selector after replace) = %v, err=%v, want empty", byOld, err)
	}
}

// TestWriteObjectSameUIDPreservesLabelsAndExpireTime verifies that a same-UID
// ExistsError merge in writeObject preserves existing ExpireTime on a
// labels-only write and preserves existing Labels on a TTL-only write.
func TestWriteObjectSameUIDPreservesLabelsAndExpireTime(t *testing.T) {
	te, store, kube := ttlEnv(t)
	ctx := t.Context()

	// Case A: labels-only create hits an existing same-UID object that already
	// has an ExpireTime (e.g. a concurrent SetEnvironmentTimeToLive).
	wantExp := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	var onceA atomic.Bool
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if onceA.CompareAndSwap(false, true) {
			cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
			delete(cm.Data, "labels")
			if cm.Labels == nil {
				cm.Labels = map[string]string{}
			}
			cm.Labels[envstore.LabelDeadline] = envstore.DeadlineSet
			cm.Data["expire_time"] = wantExp.UTC().Format(time.RFC3339Nano)
			cm.UID, cm.ResourceVersion, cm.CreationTimestamp = "object-concurrent", "1000", metav1.Now()
			if err := kube.Tracker().Add(cm); err != nil {
				t.Error(err)
			}
			return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, cm.Name)
		}
		return false, nil, nil
	})
	labelsA := map[string]string{"run": "a"}
	created, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:     "merge-a",
		Labels: labelsA,
	})
	if err != nil {
		t.Fatalf("CreateEnvironment(merge-a): %v", err)
	}
	if !maps.Equal(created.GetEnvironment().GetLabels(), labelsA) || !created.GetEnvironment().GetExpireTime().AsTime().Equal(wantExp) {
		t.Errorf("CreateEnvironment(merge-a) = %+v, want labels %v and expire_time %v", created.GetEnvironment(), labelsA, wantExp)
	}
	waitForObject(t, store, "merge-a", func(r envstore.Record, ok bool) bool {
		return ok && maps.Equal(r.Labels, labelsA) && r.ExpireTime.Equal(wantExp)
	})

	// Case B: TTL-only SetEnvironmentTimeToLive hits a same-UID ExistsError on
	// an object that already carries Labels (simulate a missed Read once).
	labelsB := map[string]string{"run": "b"}
	teB, kubeB, _ := lateEnv(t) // informer stays empty so SetEnvironmentTimeToLive reads from API server
	if _, err := teB.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:     "merge-b",
		Labels: labelsB,
	}); err != nil {
		t.Fatalf("CreateEnvironment(merge-b): %v", err)
	}
	var onceList atomic.Bool
	kubeB.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if onceList.CompareAndSwap(false, true) {
			return true, &corev1.ConfigMapList{}, nil
		}
		return false, nil, nil
	})
	setResp, err := teB.envClient.SetEnvironmentTimeToLive(ctx, &ateenvv1alpha.SetEnvironmentTimeToLiveRequest{
		Id:         "merge-b",
		TimeToLive: durationpb.New(30 * time.Minute),
	})
	if err != nil {
		t.Fatalf("SetEnvironmentTimeToLive(merge-b): %v", err)
	}
	if !maps.Equal(setResp.GetEnvironment().GetLabels(), labelsB) || setResp.GetEnvironment().GetExpireTime() == nil {
		t.Errorf("SetEnvironmentTimeToLive(merge-b) = %+v, want labels %v and expire_time", setResp.GetEnvironment(), labelsB)
	}
	fresh, found, err := teB.srv.Store.Read(ctx, apiservice.DefaultAtespace, "merge-b")
	if err != nil || !found || !maps.Equal(fresh.Labels, labelsB) || fresh.ExpireTime.IsZero() {
		t.Errorf("stored record(merge-b) = %+v, found=%v, err=%v; want labels %v and expire_time", fresh, found, err, labelsB)
	}
}
