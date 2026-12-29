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
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func seedSnapshotTemplate(control *fakecontrol.Server, atespace, name, uid string) {
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Atespace: atespace,
			Name:     name,
			Uid:      uid,
		},
		Containers: []*ateapipb.Container{{
			Name:  "guest",
			Image: "example.com/guest@sha256:" + strings.Repeat("a", 64),
		}},
	})
}

func makeTag(atespace, name, uid, sourceActor, tmplUID string, state ateapipb.SnapshotStorageState, uri string) *ateapipb.Tag {
	return &ateapipb.Tag{
		Metadata: &ateapipb.ResourceMetadata{
			Atespace: atespace,
			Name:     name,
			Uid:      uid,
			Version:  1,
		},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: &ateapipb.ObjectRef{Atespace: atespace, Name: sourceActor},
		Status: &ateapipb.TagStatus{
			ActorTemplateUid: tmplUID,
			Snapshot: &ateapipb.Snapshot{
				Generation:       1,
				Owner:            ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG,
				ActorTemplateUid: tmplUID,
				DurableSnapshot: &ateapipb.SnapshotStorage{
					State:  state,
					Object: &ateapipb.ObjectSnapshot{SnapshotUri: uri},
				},
			},
		},
	}
}

func httpsPolicy(host string) *ateenvv1alpha.EgressPolicy {
	return &ateenvv1alpha.EgressPolicy{
		Rules: []*ateenvv1alpha.EgressRule{{
			Protocol: &ateenvv1alpha.EgressRule_Https{
				Https: &ateenvv1alpha.HttpsRule{Hostnames: []string{host}},
			},
		}},
	}
}

func policyHosts(p *ateenvv1alpha.EgressPolicy) []string {
	var out []string
	for _, r := range p.GetRules() {
		out = append(out, r.GetHttps().GetHostnames()...)
	}
	return out
}

// TestSN1CreateSnapshot checks SN-1: CreateSnapshot suspends a running source
// locally, creates a TAG_SCOPE_ATESPACE tag, returns SNAPSHOT_STATUS_READY
// with resolved template and template_uid, defaults empty atespace, returns
// NotFound for a missing source, and resolves a template created after the
// initial ListActorTemplates.
func TestSN1CreateSnapshot(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	seedSnapshotTemplate(control, "snap-space", "custom", "tmpl-uid-2")
	seedSnapshotTemplate(control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")

	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "src", Atespace: "snap-space", Template: &ateenvv1alpha.Template{Name: "custom"},
	}); err != nil {
		t.Fatalf("CreateEnvironment(src): %v", err)
	}

	resp, err := client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "snap-1", Atespace: "snap-space", SourceEnvironmentId: "src",
	})
	if err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	snap := resp.GetSnapshot()
	if snap.GetId() != "snap-1" || snap.GetAtespace() != "snap-space" || snap.GetSourceEnvironmentId() != "src" {
		t.Errorf("snapshot identity = %+v, want snap-1 in snap-space from src", snap)
	}
	if snap.GetTemplate().GetName() != "custom" || snap.GetTemplate().GetAtespace() != "snap-space" || snap.GetTemplateUid() != "tmpl-uid-2" {
		t.Errorf("snapshot template = %v uid=%q, want snap-space/custom uid=tmpl-uid-2", snap.GetTemplate(), snap.GetTemplateUid())
	}
	if snap.GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY {
		t.Errorf("status = %v, want READY", snap.GetStatus())
	}
	if snap.GetOrigin() != ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER {
		t.Errorf("origin = %v, want USER", snap.GetOrigin())
	}
	if snap.GetCreateTime() == nil || snap.GetExpireTime() != nil || len(snap.GetLabels()) != 0 {
		t.Errorf("create_time=%v expire_time=%v labels=%v", snap.GetCreateTime(), snap.GetExpireTime(), snap.GetLabels())
	}

	stored := control.Tag("snap-space", "snap-1")
	if stored == nil {
		t.Fatal("tag snap-space/snap-1 not stored")
	}
	if stored.GetScope() != ateapipb.TagScope_TAG_SCOPE_ATESPACE {
		t.Errorf("scope = %v, want TAG_SCOPE_ATESPACE", stored.GetScope())
	}
	if stored.GetMetadata().GetUid() == "" {
		t.Error("stored tag has empty uid")
	}
	if got := control.SuspendModes; len(got) != 1 || got[0] != ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
		t.Errorf("suspend modes = %v, want one ASYNCHRONOUS", got)
	}
	if got := control.Status("src"); got != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("src state = %v, want SUSPENDED", got)
	}

	// A second snapshot of the already-suspended source succeeds.
	if _, err := client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "snap-2", Atespace: "snap-space", SourceEnvironmentId: "src",
	}); err != nil {
		t.Fatalf("second CreateSnapshot: %v", err)
	}

	// Empty atespace defaults to DefaultAtespace.
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "def-src"}); err != nil {
		t.Fatalf("CreateEnvironment(def-src): %v", err)
	}
	defResp, err := client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "def-snap", SourceEnvironmentId: "def-src",
	})
	if err != nil {
		t.Fatalf("CreateSnapshot(default atespace): %v", err)
	}
	if defResp.GetSnapshot().GetAtespace() != apiservice.DefaultAtespace || defResp.GetSnapshot().GetTemplateUid() != "tmpl-uid-1" {
		t.Errorf("default snapshot = %+v, want atespace %q uid tmpl-uid-1", defResp.GetSnapshot(), apiservice.DefaultAtespace)
	}

	// Missing source returns NotFound before SuspendLocal or CreateTag.
	suspendsBefore := len(control.SuspendModes)
	createsBefore := control.TagCreates()
	_, err = client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "no-src", Atespace: "snap-space", SourceEnvironmentId: "missing",
	})
	if status.Code(err) != codes.NotFound {
		t.Errorf("missing source: err = %v, want NotFound", err)
	}
	if len(control.SuspendModes) != suspendsBefore || control.TagCreates() != createsBefore {
		t.Errorf("missing source touched suspend (%d->%d) or CreateTag (%d->%d)",
			suspendsBefore, len(control.SuspendModes), createsBefore, control.TagCreates())
	}

	// A template appearing after ListActorTemplates is resolved via GetActorTemplate.
	t.Run("late template resolved via fallback", func(t *testing.T) {
		lateClient, lateCtrl := newTestEnv(t)
		lateCtrl.OnCreateTag = func(context.Context) error {
			seedSnapshotTemplate(lateCtrl, "snap-space", "late-tmpl", "late-uid")
			return nil
		}
		if _, err := lateClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "late-src", Atespace: "snap-space", Template: &ateenvv1alpha.Template{Name: "late-tmpl"},
		}); err != nil {
			t.Fatalf("CreateEnvironment(late-src): %v", err)
		}
		lateResp, err := lateClient.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "late-snap", Atespace: "snap-space", SourceEnvironmentId: "late-src",
		})
		if err != nil {
			t.Fatalf("CreateSnapshot(late-snap): %v", err)
		}
		if lateResp.GetSnapshot().GetTemplate().GetName() != "late-tmpl" || lateResp.GetSnapshot().GetTemplateUid() != "late-uid" {
			t.Errorf("late snapshot template = %v uid=%q, want late-tmpl/late-uid",
				lateResp.GetSnapshot().GetTemplate(), lateResp.GetSnapshot().GetTemplateUid())
		}
	})

	t.Run("late template fallback read failure leaves template unset", func(t *testing.T) {
		lateCtrl := fakecontrol.New()
		lateCtrl.OnCreateTag = func(context.Context) error {
			seedSnapshotTemplate(lateCtrl, "snap-space", "late-tmpl", "late-uid")
			return nil
		}
		srv := apiservice.New(ate.NewControlClient(snapshotHookControlClient{
			ControlClient: lateCtrl.Client(),
			onGetActorTemplate: func(context.Context, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error) {
				return nil, status.Error(codes.Unavailable, "template read down")
			},
		}), "", "")
		t.Cleanup(srv.Close)
		if _, err := srv.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "late-src", Atespace: "snap-space", Template: &ateenvv1alpha.Template{Name: "late-tmpl"},
		}); err != nil {
			t.Fatalf("CreateEnvironment(late-src): %v", err)
		}
		lateResp, err := srv.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "late-snap", Atespace: "snap-space", SourceEnvironmentId: "late-src",
		})
		if err != nil {
			t.Fatalf("CreateSnapshot(late-snap): %v", err)
		}
		if lateResp.GetSnapshot().GetTemplate() != nil || lateResp.GetSnapshot().GetTemplateUid() != "late-uid" {
			t.Errorf("late snapshot template = %v uid=%q, want nil/late-uid",
				lateResp.GetSnapshot().GetTemplate(), lateResp.GetSnapshot().GetTemplateUid())
		}
	})
}

// TestSN1CreateSnapshotRejectsInvalidNamesAndExistingID checks SN-1 rejection
// of invalid names and existing tags (including TAG_SCOPE_PUBLISHED) before
// reading, suspending, or tagging the source.
func TestSN1CreateSnapshotRejectsInvalidNamesAndExistingID(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	seedSnapshotTemplate(control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatal(err)
	}
	control.AddTag(makeTag(apiservice.DefaultAtespace, "taken", "u-1", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-1"))
	pub := makeTag(apiservice.DefaultAtespace, "published", "u-2", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-2")
	pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
	control.AddTag(pub)

	invalid := []struct {
		name string
		req  *ateenvv1alpha.CreateSnapshotRequest
	}{
		{"empty id", &ateenvv1alpha.CreateSnapshotRequest{SourceEnvironmentId: "src"}},
		{"uppercase", &ateenvv1alpha.CreateSnapshotRequest{Id: "Bad_Name", SourceEnvironmentId: "src"}},
		{"leading dash", &ateenvv1alpha.CreateSnapshotRequest{Id: "-lead", SourceEnvironmentId: "src"}},
		{"trailing dash", &ateenvv1alpha.CreateSnapshotRequest{Id: "trail-", SourceEnvironmentId: "src"}},
		{"dot", &ateenvv1alpha.CreateSnapshotRequest{Id: "a.b", SourceEnvironmentId: "src"}},
		{"64 chars", &ateenvv1alpha.CreateSnapshotRequest{Id: strings.Repeat("a", 64), SourceEnvironmentId: "src"}},
		{"fork prefix", &ateenvv1alpha.CreateSnapshotRequest{Id: "fork-abc", SourceEnvironmentId: "src"}},
		{"fork bare", &ateenvv1alpha.CreateSnapshotRequest{Id: "fork-", SourceEnvironmentId: "src"}},
		{"template uid", &ateenvv1alpha.CreateSnapshotRequest{Id: "tmpl-uid-1", SourceEnvironmentId: "src"}},
		{"empty source", &ateenvv1alpha.CreateSnapshotRequest{Id: "ok"}},
		{"bad source", &ateenvv1alpha.CreateSnapshotRequest{Id: "ok", SourceEnvironmentId: "Bad_Src"}},
		{"bad atespace", &ateenvv1alpha.CreateSnapshotRequest{Id: "ok", Atespace: "Bad_Space", SourceEnvironmentId: "src"}},
	}
	for _, tc := range invalid {
		_, err := client.CreateSnapshot(ctx, tc.req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", tc.name, err)
		}
	}

	// Oversized invalid ID is truncated in the error message.
	_, err := client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: strings.Repeat("x", 200), SourceEnvironmentId: "src",
	})
	if status.Code(err) != codes.InvalidArgument || strings.Contains(err.Error(), strings.Repeat("x", 64)) || !strings.Contains(err.Error(), "...") {
		t.Errorf("oversized id err = %v, want truncated InvalidArgument", err)
	}

	for _, id := range []string{"taken", "published"} {
		_, err := client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: id, SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.AlreadyExists {
			t.Errorf("existing %q: err = %v, want AlreadyExists", id, err)
		}
	}

	if control.Gets() != 0 || len(control.SuspendModes) != 0 || control.TagCreates() != 0 {
		t.Errorf("rejected calls touched source: gets=%d suspends=%d tagCreates=%d",
			control.Gets(), len(control.SuspendModes), control.TagCreates())
	}
}

// TestSN1CreateSnapshotValidatesBeforeGetTag checks SN-1 ordering: syntax,
// fork- prefix, and ActorTemplate UID checks return InvalidArgument without
// calling GetTag, even when a tag of that name already exists.
func TestSN1CreateSnapshotValidatesBeforeGetTag(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	seedSnapshotTemplate(control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
	for _, name := range []string{"Bad_Name", "fork-existing", "tmpl-uid-1"} {
		control.AddTag(makeTag(apiservice.DefaultAtespace, name, "u-"+name, "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/"+name))
	}

	syntax := []*ateenvv1alpha.CreateSnapshotRequest{
		{Id: "", SourceEnvironmentId: "src"},
		{Id: "Bad_Name", SourceEnvironmentId: "src"},
		{Id: strings.Repeat("a", 64), SourceEnvironmentId: "src"},
		{Id: "fork-existing", SourceEnvironmentId: "src"},
		{Id: "valid-id", SourceEnvironmentId: "Bad_Src"},
		{Id: "valid-id", Atespace: "Bad_Space", SourceEnvironmentId: "src"},
	}
	for _, req := range syntax {
		_, err := client.CreateSnapshot(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("req %+v: err = %v, want InvalidArgument", req, err)
		}
	}
	if control.ListTemplateCalls() != 0 || control.TagGets() != 0 {
		t.Errorf("syntax failures reached Substrate: listTemplates=%d tagGets=%d",
			control.ListTemplateCalls(), control.TagGets())
	}

	_, err := client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "tmpl-uid-1", SourceEnvironmentId: "src",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("template uid tag: err = %v, want InvalidArgument", err)
	}
	if control.TagGets() != 0 || len(control.SuspendModes) != 0 || control.TagCreates() != 0 {
		t.Errorf("template uid check called GetTag/Suspend/CreateTag: tagGets=%d suspends=%d tagCreates=%d",
			control.TagGets(), len(control.SuspendModes), control.TagCreates())
	}
}

// TestSN1CreateSnapshotLeavesCutOffTag checks SN-1: a cut-off CreateTag
// (createOutcomeUnknown) returns the error and sends no DeleteTag, so a tag of
// that name stays whether this call stored it or a concurrent caller did
// (same source, another source or atespace, golden, non-TAG_SCOPE_ATESPACE, or
// no UID), and so does ForkEnvironment(snapshot_id). A refusal deletes
// nothing either.
func TestSN1CreateSnapshotLeavesCutOffTag(t *testing.T) {
	const ns = apiservice.DefaultAtespace
	setup := func(t *testing.T, hook func(*fakecontrol.Server) func(context.Context) error) (ateenvv1alpha.EnvironmentServiceClient, *fakecontrol.Server) {
		t.Helper()
		client, control := newTestEnv(t)
		if hook != nil {
			control.OnCreateTag = hook(control)
		}
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := client.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		return client, control
	}

	t.Run("stored and reply lost kept", func(t *testing.T) {
		client, control := setup(t, nil)
		control.FailCreateTags(1, codes.Unavailable, true)
		_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "snap-1", SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "snap-1") == nil {
			t.Errorf("stored tag was touched: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
	})

	// A concurrent caller B creates the same name from the same source while
	// A's CreateTag is cut off. A must not delete B's tag.
	t.Run("concurrent tag from same source kept", func(t *testing.T) {
		client, control := setup(t, func(c *fakecontrol.Server) func(context.Context) error {
			return func(context.Context) error {
				c.AddTag(makeTag(ns, "shared", "tag-shared-1", "src", "tmpl-uid-1",
					ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/shared"))
				return status.Error(codes.Unavailable, "lost reply")
			}
		})
		_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "shared", SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "shared").GetMetadata().GetUid() != "tag-shared-1" {
			t.Errorf("same-source tag was touched: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
		if _, err := client.GetSnapshot(t.Context(), &ateenvv1alpha.GetSnapshotRequest{Id: "shared"}); err != nil {
			t.Errorf("GetSnapshot(shared) after the winner's create: %v", err)
		}
	})

	t.Run("fork snapshot_id concurrent tag from same source kept", func(t *testing.T) {
		client, control := setup(t, func(c *fakecontrol.Server) func(context.Context) error {
			return func(context.Context) error {
				c.AddTag(makeTag(ns, "shared", "tag-shared-1", "src", "tmpl-uid-1",
					ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/shared"))
				return status.Error(codes.Unavailable, "lost reply")
			}
		})
		createsBefore := control.Creates()
		_, err := client.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Count: 1, IdPrefix: "f", SnapshotId: "shared",
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "shared").GetMetadata().GetUid() != "tag-shared-1" {
			t.Errorf("same-source tag was touched: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
		if control.Creates() != createsBefore {
			t.Errorf("creates = %d, want %d (no copy after a cut-off tag)", control.Creates(), createsBefore)
		}
		if _, err := client.GetSnapshot(t.Context(), &ateenvv1alpha.GetSnapshotRequest{Id: "shared"}); err != nil {
			t.Errorf("GetSnapshot(shared) after the winner's create: %v", err)
		}
	})

	t.Run("not stored", func(t *testing.T) {
		client, control := setup(t, nil)
		control.FailCreateTags(1, codes.DeadlineExceeded, false)
		_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "snap-1", SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("err = %v, want DeadlineExceeded", err)
		}
		if control.TagDeletes() != 0 {
			t.Errorf("tagDeletes = %d, want 0", control.TagDeletes())
		}
	})

	t.Run("concurrent tag from another source kept", func(t *testing.T) {
		client, control := setup(t, func(c *fakecontrol.Server) func(context.Context) error {
			return func(context.Context) error {
				c.AddTag(makeTag(ns, "snap-1", "other-uid", "other-src", "tmpl-uid-1",
					ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/other"))
				return status.Error(codes.Unavailable, "lost reply")
			}
		})
		_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "snap-1", SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "snap-1") == nil {
			t.Errorf("other caller's tag was touched: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
	})

	t.Run("concurrent tag from another source atespace kept", func(t *testing.T) {
		client, control := setup(t, func(c *fakecontrol.Server) func(context.Context) error {
			return func(context.Context) error {
				tag := makeTag(ns, "snap-1", "other-ns-uid", "src", "tmpl-uid-1",
					ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/other-ns")
				tag.SourceActor.Atespace = "other-space"
				c.AddTag(tag)
				return status.Error(codes.Unavailable, "lost reply")
			}
		})
		_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "snap-1", SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "snap-1") == nil {
			t.Errorf("cross-atespace source tag was touched: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
	})

	t.Run("golden tag kept", func(t *testing.T) {
		// Use id == sourceID == actor_template_uid == "src" so source_actor
		// matches and only the golden-tag guard blocks DeleteTag.
		client, control := setup(t, func(c *fakecontrol.Server) func(context.Context) error {
			return func(context.Context) error {
				c.AddTag(makeTag(ns, "src", "golden-uid", "src", "src",
					ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/golden"))
				return status.Error(codes.Unavailable, "lost reply")
			}
		})
		_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "src", SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "src") == nil {
			t.Errorf("golden tag was touched: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
	})

	t.Run("tag with empty uid kept", func(t *testing.T) {
		client, control := setup(t, func(c *fakecontrol.Server) func(context.Context) error {
			return func(context.Context) error {
				c.AddTag(makeTag(ns, "snap-1", "", "src", "tmpl-uid-1",
					ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/no-uid"))
				return status.Error(codes.Unavailable, "lost reply")
			}
		})
		_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "snap-1", SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "snap-1") == nil {
			t.Errorf("empty-uid tag was touched: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
	})

	t.Run("non-atespace scope tag kept", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			scope ateapipb.TagScope
		}{
			{"published", ateapipb.TagScope_TAG_SCOPE_PUBLISHED},
			{"unspecified", ateapipb.TagScope_TAG_SCOPE_UNSPECIFIED},
			{"unknown", ateapipb.TagScope(3)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				client, control := setup(t, func(c *fakecontrol.Server) func(context.Context) error {
					return func(context.Context) error {
						tag := makeTag(ns, "snap-1", "scoped-uid", "src", "tmpl-uid-1",
							ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/scoped")
						tag.Scope = tc.scope
						c.AddTag(tag)
						return status.Error(codes.Unavailable, "lost reply")
					}
				})
				_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
					Id: "snap-1", SourceEnvironmentId: "src",
				})
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("err = %v, want Unavailable", err)
				}
				if control.TagDeletes() != 0 || control.Tag(ns, "snap-1") == nil {
					t.Errorf("scope %v tag was touched: deletes=%d", tc.scope, control.TagDeletes())
				}
			})
		}
	})

	t.Run("refusal does not delete", func(t *testing.T) {
		for _, code := range []codes.Code{codes.FailedPrecondition, codes.AlreadyExists} {
			client, control := setup(t, func(c *fakecontrol.Server) func(context.Context) error {
				return func(context.Context) error {
					c.AddTag(makeTag(ns, "snap-1", "keep-uid", "src", "tmpl-uid-1",
						ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/keep"))
					return status.Error(code, "refused")
				}
			})
			_, err := client.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
				Id: "snap-1", SourceEnvironmentId: "src",
			})
			if status.Code(err) != code {
				t.Fatalf("code %v: err = %v", code, err)
			}
			if control.TagDeletes() != 0 {
				t.Errorf("code %v: tagDeletes = %d, want 0", code, control.TagDeletes())
			}
		}
	})

	t.Run("canceled caller leaves tag", func(t *testing.T) {
		control := fakecontrol.New()
		ctx, cancel := context.WithCancel(t.Context())
		control.OnCreateTag = func(context.Context) error {
			control.AddTag(makeTag(ns, "snap-1", "cut-uid", "src", "tmpl-uid-1",
				ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/cut"))
			cancel()
			return status.Error(codes.Canceled, "canceled")
		}
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		srv := apiservice.New(ate.NewControlClient(control.Client()), "", "")
		t.Cleanup(srv.Close)
		if _, err := srv.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		_, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "snap-1", SourceEnvironmentId: "src",
		})
		if status.Code(err) != codes.Canceled {
			t.Fatalf("err = %v, want Canceled", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "snap-1") == nil {
			t.Errorf("canceled caller touched the tag: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
	})
}

// TestSN2CreateEnvironmentFromSnapshot checks SN-2: CreateEnvironment with
// source_snapshot resolves the template by UID, sets Actor.source_tag, works
// after the source is deleted, and never calls ensureImageTemplate.
func TestSN2CreateEnvironmentFromSnapshot(t *testing.T) {
	client, control := newTestEnv(t)
	control.RequireSourceTag = true
	control.RequireTemplate = true
	ctx := t.Context()

	// Seed a template with an old failed golden snapshot so any accidental
	// ensureImageTemplate call would attempt a delete/create.
	old := timestamppb.New(time.Now().Add(-time.Hour))
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Atespace: "snap-space", Name: "custom", Uid: "tmpl-uid-2", CreateTime: old, UpdateTime: old,
		},
		Containers: []*ateapipb.Container{{Name: "guest", Image: "example.com/img@sha256:" + strings.Repeat("b", 64)}},
		Status:     &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "old failure"}},
	})
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "src", Atespace: "snap-space", Template: &ateenvv1alpha.Template{Name: "custom"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "snap-1", Atespace: "snap-space", SourceEnvironmentId: "src",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{
		Id: "src", Atespace: "snap-space",
	}); err != nil {
		t.Fatal(err)
	}

	sel := map[string]string{"pool": "b"}
	resp, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "clone", Atespace: "snap-space", SourceSnapshot: "snap-1", WorkerSelector: sel,
	})
	if err != nil {
		t.Fatalf("CreateEnvironment(source_snapshot): %v", err)
	}
	env := resp.GetEnvironment()
	if env.GetTemplate().GetName() != "custom" || env.GetTemplate().GetAtespace() != "snap-space" || !maps.Equal(env.GetWorkerSelector(), sel) {
		t.Errorf("clone = %+v, want template snap-space/custom selector %v", env, sel)
	}
	dels, creates := control.TemplateCalls()
	if dels != 0 || creates != 0 {
		t.Errorf("template calls = (deletes=%d, creates=%d), want (0, 0)", dels, creates)
	}
	created := control.Created()
	clone := created[len(created)-1]
	if ref := clone.GetSourceTag(); ref.GetAtespace() != "snap-space" || ref.GetName() != "snap-1" {
		t.Errorf("clone source_tag = %v, want snap-space/snap-1", ref)
	}
	if ref := clone.GetActorTemplate(); ref.GetAtespace() != "snap-space" || ref.GetName() != "custom" {
		t.Errorf("clone actor_template = %v, want snap-space/custom", ref)
	}
	snaps := clone.GetStatus().GetSnapshots()
	if len(snaps) != 1 || snaps[0].GetGeneration() != 1 || snaps[0].GetOwner() != ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG {
		t.Errorf("clone snapshots = %v, want gen-1 SNAPSHOT_OWNER_TAG", snaps)
	}
}

// TestSN2CreateEnvironmentFromSnapshotRejectsConflictsMissingAndPending checks
// SN-2 validation and error codes before creating any actor.
func TestSN2CreateEnvironmentFromSnapshotRejectsConflictsMissingAndPending(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	const ns = apiservice.DefaultAtespace
	seedSnapshotTemplate(control, ns, "custom", "tmpl-uid-1")
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Atespace: ns, Name: "dying-tmpl", Uid: "dying-uid-1", DeleteTime: timestamppb.Now(),
		},
	})
	control.AddTag(makeTag(ns, "tmpl-uid-1", "g-1", "tmpl-uid-1", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/g-1"))
	for name, scope := range map[string]ateapipb.TagScope{
		"pub":           ateapipb.TagScope_TAG_SCOPE_PUBLISHED,
		"unspec":        ateapipb.TagScope_TAG_SCOPE_UNSPECIFIED,
		"unknown-scope": ateapipb.TagScope(3),
	} {
		tag := makeTag(ns, name, "p-"+name, "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/"+name)
		tag.Scope = scope
		control.AddTag(tag)
	}
	control.AddTag(makeTag(ns, "pending", "u-1", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, ""))
	control.AddTag(makeTag(ns, "no-uri", "u-2", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, ""))
	deleting := makeTag(ns, "deleting", "u-3", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-3")
	deleting.Metadata.DeleteTime = timestamppb.Now()
	control.AddTag(deleting)
	control.AddTag(makeTag(ns, "no-tmpl-uid", "u-4", "src", "",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-4"))
	control.AddTag(makeTag(ns, "orphan-tmpl", "u-5", "src", "gone-uid-99",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-5"))
	control.AddTag(makeTag(ns, "deleting-tmpl", "u-6", "src", "dying-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-6"))

	// Conflicts and syntax errors fail before any GetTag.
	for name, req := range map[string]*ateenvv1alpha.CreateEnvironmentRequest{
		"with template":       {Id: "c", SourceSnapshot: "snap", Template: &ateenvv1alpha.Template{Name: "custom"}},
		"with empty template": {Id: "c", SourceSnapshot: "snap", Template: &ateenvv1alpha.Template{}},
		"with rootfs_image":   {Id: "c", SourceSnapshot: "snap", RootfsImage: "example.com/x@sha256:" + strings.Repeat("a", 64)},
		"bad snapshot id":     {Id: "c", SourceSnapshot: "Bad_Snap"},
		"bad atespace":        {Id: "c", Atespace: "Bad_Space", SourceSnapshot: "snap"},
	} {
		_, err := client.CreateEnvironment(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", name, err)
		}
	}
	if control.TagGets() != 0 {
		t.Errorf("conflict/syntax checks called GetTag %d times, want 0", control.TagGets())
	}

	for _, snap := range []string{"missing", "tmpl-uid-1", "pub", "unspec", "unknown-scope"} {
		_, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "c", SourceSnapshot: snap})
		if status.Code(err) != codes.NotFound {
			t.Errorf("snapshot %q: err = %v, want NotFound", snap, err)
		}
	}
	for _, snap := range []string{"pending", "no-uri", "deleting", "no-tmpl-uid", "orphan-tmpl", "deleting-tmpl"} {
		_, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "c", SourceSnapshot: snap})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("snapshot %q: err = %v, want FailedPrecondition", snap, err)
			continue
		}
		if snap == "orphan-tmpl" && (!strings.Contains(err.Error(), "orphan-tmpl") || !strings.Contains(err.Error(), "gone-uid-99")) {
			t.Errorf("orphan-tmpl err = %v, want snapshot and missing UID named", err)
		}
		if snap == "deleting-tmpl" && (!strings.Contains(err.Error(), "deleting-tmpl") || !strings.Contains(err.Error(), "dying-tmpl") || !strings.Contains(err.Error(), "dying-uid-1")) {
			t.Errorf("deleting-tmpl err = %v, want snapshot, template, and UID named", err)
		}
	}
	if control.Creates() != 0 {
		t.Errorf("creates = %d, want 0", control.Creates())
	}
}

// TestSN2CreateEnvironmentFromSnapshotEgressPolicy checks SN-2 egress rules:
// req.egress_policy (EG-21), else DefaultEgressPolicy (EG-20), else no policy
// (EG-6), without reading the original source's egress policy.
func TestSN2CreateEnvironmentFromSnapshotEgressPolicy(t *testing.T) {
	setup := func(t *testing.T, defaultPol *ateenvv1alpha.EgressPolicy) (*testEnv, *atomic.Int32) {
		t.Helper()
		te := newFullTestEnv(t)
		te.srv.DefaultEgressPolicy = defaultPol
		egressGets := &atomic.Int32{}
		te.control.OnGetEgressPolicy = func(context.Context) error {
			egressGets.Add(1)
			return nil
		}
		seedSnapshotTemplate(te.control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "src", EgressPolicy: httpsPolicy("secret.example.com"),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := te.envClient.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "snap-1", SourceEnvironmentId: "src",
		}); err != nil {
			t.Fatal(err)
		}
		return te, egressGets
	}

	ctx := t.Context()

	// 1. No default, no request policy -> deny-all (no stored row).
	teNone, getsNone := setup(t, nil)
	callsBefore := teNone.control.EgressPolicyCalls()
	if _, err := teNone.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "c-none", SourceSnapshot: "snap-1",
	}); err != nil {
		t.Fatal(err)
	}
	if teNone.control.EgressPolicyCalls() != callsBefore {
		t.Errorf("c-none made egress policy calls (%d -> %d), want none", callsBefore, teNone.control.EgressPolicyCalls())
	}
	if got := getsNone.Load(); got != 0 {
		t.Errorf("GetEgressPolicy called %d times without default policy, want 0", got)
	}
	gotNone, err := teNone.envClient.GetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "c-none"})
	if err != nil {
		t.Fatalf("GetEnvironmentEgressPolicy(c-none): %v", err)
	}
	if hosts := policyHosts(gotNone.GetEgressPolicy()); len(hosts) != 0 {
		t.Errorf("c-none egress hosts = %v, want empty", hosts)
	}

	// 2-4. Separate server with DefaultEgressPolicy set before any RPC.
	teDef, getsDef := setup(t, httpsPolicy("default.example.com"))
	if _, err := teDef.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "c-default", SourceSnapshot: "snap-1",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := teDef.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "c-override", SourceSnapshot: "snap-1", EgressPolicy: httpsPolicy("override.example.com"),
	}); err != nil {
		t.Fatal(err)
	}
	callsBefore = teDef.control.EgressPolicyCalls()
	if _, err := teDef.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "c-empty", SourceSnapshot: "snap-1", EgressPolicy: &ateenvv1alpha.EgressPolicy{},
	}); err != nil {
		t.Fatal(err)
	}
	if teDef.control.EgressPolicyCalls() != callsBefore {
		t.Errorf("c-empty made egress policy calls (%d -> %d), want none", callsBefore, teDef.control.EgressPolicyCalls())
	}
	if got := getsDef.Load(); got != 0 {
		t.Errorf("GetEgressPolicy called %d times during CreateEnvironment(source_snapshot), want 0", got)
	}

	for id, want := range map[string][]string{
		"c-default":  {"default.example.com"},
		"c-override": {"override.example.com"},
		"c-empty":    nil,
	} {
		got, err := teDef.envClient.GetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: id})
		if err != nil {
			t.Fatalf("GetEnvironmentEgressPolicy(%s): %v", id, err)
		}
		if hosts := policyHosts(got.GetEgressPolicy()); !slices.Equal(hosts, want) {
			t.Errorf("%s egress hosts = %v, want %v", id, hosts, want)
		}
	}
}

// TestSN3ForkFromExistingSnapshot checks SN-3 for ForkEnvironment with
// source_snapshot: no SuspendLocal/CreateTag/Get(source)/GetEgressPolicy,
// default egress policy, count bounds, conflicts, and error codes.
func TestSN3ForkFromExistingSnapshot(t *testing.T) {
	const ns = "snap-space"
	setup := func(t *testing.T, defaultPol *ateenvv1alpha.EgressPolicy) (*testEnv, *atomic.Int32) {
		t.Helper()
		te := newFullTestEnv(t)
		te.control.RequireSourceTag = true
		te.srv.DefaultEgressPolicy = defaultPol
		egressGets := &atomic.Int32{}
		te.control.OnGetEgressPolicy = func(context.Context) error {
			egressGets.Add(1)
			return nil
		}
		seedSnapshotTemplate(te.control, ns, "custom", "tmpl-uid-1")
		if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "src", Atespace: ns, Template: &ateenvv1alpha.Template{Name: "custom"},
			WorkerSelector: map[string]string{"pool": "src"},
			EgressPolicy:   httpsPolicy("secret.example.com"),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := te.envClient.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
			Id: "snap-1", Atespace: ns, SourceEnvironmentId: "src",
		}); err != nil {
			t.Fatal(err)
		}
		return te, egressGets
	}

	ctx := t.Context()
	te, egressGets := setup(t, nil)
	suspendsBefore := len(te.control.SuspendModes)
	tagCreatesBefore := te.control.TagCreates()
	getsBefore := te.control.Gets()

	resp, err := te.envClient.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Atespace: ns, SourceSnapshot: "snap-1", Count: 3, IdPrefix: "c",
	})
	if err != nil {
		t.Fatalf("ForkEnvironment(source_snapshot): %v", err)
	}
	if resp.GetSourceTag() != "snap-1" || len(resp.GetEnvironments()) != 3 {
		t.Fatalf("resp = tag %q, %d envs; want snap-1, 3", resp.GetSourceTag(), len(resp.GetEnvironments()))
	}
	for i, e := range resp.GetEnvironments() {
		if e.GetId() != fmt.Sprintf("c-%d", i) || e.GetTemplate().GetName() != "custom" || len(e.GetWorkerSelector()) != 0 {
			t.Errorf("copy %d = %+v, want c-%d template custom empty selector", i, e, i)
		}
	}

	// MaxForkCount (64) succeeds.
	resp64, err := te.envClient.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Atespace: ns, SourceSnapshot: "snap-1", Count: apiservice.MaxForkCount, IdPrefix: "m",
	})
	if err != nil || len(resp64.GetEnvironments()) != apiservice.MaxForkCount {
		t.Fatalf("ForkEnvironment(64): len=%d err=%v", len(resp64.GetEnvironments()), err)
	}

	if len(te.control.SuspendModes) != suspendsBefore || te.control.TagCreates() != tagCreatesBefore ||
		te.control.Gets() != getsBefore || egressGets.Load() != 0 {
		t.Errorf("source_snapshot touched source: suspends %d->%d tagCreates %d->%d gets %d->%d egressGets=%d",
			suspendsBefore, len(te.control.SuspendModes), tagCreatesBefore, te.control.TagCreates(),
			getsBefore, te.control.Gets(), egressGets.Load())
	}

	gotC0, err := te.envClient.GetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "c-0", Atespace: ns})
	if err != nil {
		t.Fatal(err)
	}
	if hosts := policyHosts(gotC0.GetEgressPolicy()); len(hosts) != 0 {
		t.Errorf("c-0 egress hosts = %v, want empty", hosts)
	}

	// Default egress policy and explicit worker selector on a separate server.
	teDef, defEgressGets := setup(t, httpsPolicy("default.example.com"))
	resp2, err := teDef.envClient.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Atespace: ns, SourceSnapshot: "snap-1", Count: 2, IdPrefix: "d",
		WorkerSelector: map[string]string{"pool": "b"},
	})
	if err != nil {
		t.Fatalf("ForkEnvironment(default egress): %v", err)
	}
	if got := defEgressGets.Load(); got != 0 {
		t.Errorf("default-egress fork called GetEgressPolicy %d times, want 0", got)
	}
	if got := len(resp2.GetEnvironments()); got != 2 {
		t.Fatalf("ForkEnvironment(default egress): got %d envs, want 2", got)
	}
	for _, e := range resp2.GetEnvironments() {
		if e.GetWorkerSelector()["pool"] != "b" {
			t.Errorf("copy %s selector = %v, want pool=b", e.GetId(), e.GetWorkerSelector())
		}
		got, err := teDef.envClient.GetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: e.GetId(), Atespace: ns})
		if err != nil {
			t.Fatal(err)
		}
		if hosts := policyHosts(got.GetEgressPolicy()); !slices.Equal(hosts, []string{"default.example.com"}) {
			t.Errorf("%s egress hosts = %v, want [default.example.com]", e.GetId(), hosts)
		}
	}

	// Conflicts and invalid inputs fail before GetTag.
	tagGetsBefore := te.control.TagGets()
	for name, req := range map[string]*ateenvv1alpha.ForkEnvironmentRequest{
		"neither":          {Atespace: ns, Count: 1},
		"id and snap":      {Atespace: ns, Id: "src", SourceSnapshot: "snap-1", Count: 1},
		"snap and snap_id": {Atespace: ns, SourceSnapshot: "snap-1", SnapshotId: "out", Count: 1},
		"bad snap":         {Atespace: ns, SourceSnapshot: "Bad_Snap", Count: 1},
		"bad atespace":     {Atespace: "Bad_Space", SourceSnapshot: "snap-1", Count: 1},
		"count 65":         {Atespace: ns, SourceSnapshot: "snap-1", Count: apiservice.MaxForkCount + 1},
	} {
		_, err := te.envClient.ForkEnvironment(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", name, err)
		}
	}
	if te.control.TagGets() != tagGetsBefore {
		t.Errorf("invalid forks called GetTag (%d -> %d)", tagGetsBefore, te.control.TagGets())
	}

	te.control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Atespace: ns, Name: "dying-tmpl", Uid: "dying-uid-1", DeleteTime: timestamppb.Now(),
		},
	})
	te.control.AddTag(makeTag(ns, "tmpl-uid-1", "g-1", "tmpl-uid-1", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/g-1"))
	for name, scope := range map[string]ateapipb.TagScope{
		"pub":           ateapipb.TagScope_TAG_SCOPE_PUBLISHED,
		"unspec":        ateapipb.TagScope_TAG_SCOPE_UNSPECIFIED,
		"unknown-scope": ateapipb.TagScope(3),
	} {
		tag := makeTag(ns, name, "p-"+name, "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/"+name)
		tag.Scope = scope
		te.control.AddTag(tag)
	}
	te.control.AddTag(makeTag(ns, "pending", "u-1", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, ""))
	deleting := makeTag(ns, "deleting", "u-2", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-2")
	deleting.Metadata.DeleteTime = timestamppb.Now()
	te.control.AddTag(deleting)
	te.control.AddTag(makeTag(ns, "orphan", "u-3", "src", "gone-uid",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-3"))
	te.control.AddTag(makeTag(ns, "deleting-tmpl", "u-4", "src", "dying-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-4"))

	for _, snap := range []string{"missing", "tmpl-uid-1", "pub", "unspec", "unknown-scope"} {
		_, err := te.envClient.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Atespace: ns, SourceSnapshot: snap, Count: 1})
		if status.Code(err) != codes.NotFound {
			t.Errorf("snapshot %q: err = %v, want NotFound", snap, err)
		}
	}
	for _, snap := range []string{"pending", "deleting", "orphan", "deleting-tmpl"} {
		_, err := te.envClient.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Atespace: ns, SourceSnapshot: snap, Count: 1})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("snapshot %q: err = %v, want FailedPrecondition", snap, err)
			continue
		}
		if snap == "deleting-tmpl" && (!strings.Contains(err.Error(), "deleting-tmpl") || !strings.Contains(err.Error(), "dying-tmpl") || !strings.Contains(err.Error(), "dying-uid-1")) {
			t.Errorf("deleting-tmpl err = %v, want snapshot, template, and UID named", err)
		}
	}
}

// TestSN3ForkWithSnapshotIDAndAlreadyExists checks SN-3 for ForkEnvironment
// with id and snapshot_id: saves a SNAPSHOT_ORIGIN_USER tag, preserves AE-18
// egress copying, rejects an existing snapshot_id before suspending or
// tagging, and does not coalesce with an in-flight ephemeral fork.
func TestSN3ForkWithSnapshotIDAndAlreadyExists(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	seedSnapshotTemplate(control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
	if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "src", EgressPolicy: httpsPolicy("src.example.com"),
	}); err != nil {
		t.Fatal(err)
	}

	resp, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Count: 2, IdPrefix: "s", SnapshotId: "saved-1",
	})
	if err != nil {
		t.Fatalf("ForkEnvironment(snapshot_id): %v", err)
	}
	if resp.GetSourceTag() != "saved-1" {
		t.Errorf("source_tag = %q, want saved-1", resp.GetSourceTag())
	}
	snapResp, err := client.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "saved-1"})
	if err != nil {
		t.Fatalf("GetSnapshot(saved-1): %v", err)
	}
	if snap := snapResp.GetSnapshot(); snap.GetOrigin() != ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER ||
		snap.GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY ||
		snap.GetSourceEnvironmentId() != "src" {
		t.Errorf("saved snapshot = %+v, want USER/READY from src", snap)
	}
	pol, err := client.GetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: "s-0"})
	if err != nil {
		t.Fatal(err)
	}
	if hosts := policyHosts(pol.GetEgressPolicy()); !slices.Equal(hosts, []string{"src.example.com"}) {
		t.Errorf("s-0 egress hosts = %v, want [src.example.com]", hosts)
	}

	// Existing snapshot_id fails with AlreadyExists before Get/Suspend/CreateTag/CreateActor.
	getsBefore := control.Gets()
	suspendsBefore := len(control.SuspendModes)
	tagCreatesBefore := control.TagCreates()
	createsBefore := control.Creates()
	_, err = client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Count: 1, IdPrefix: "dup", SnapshotId: "saved-1",
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate snapshot_id: err = %v, want AlreadyExists", err)
	}
	if control.Gets() != getsBefore || len(control.SuspendModes) != suspendsBefore ||
		control.TagCreates() != tagCreatesBefore || control.Creates() != createsBefore {
		t.Errorf("duplicate snapshot_id touched control plane: gets %d->%d suspends %d->%d tagCreates %d->%d creates %d->%d",
			getsBefore, control.Gets(), suspendsBefore, len(control.SuspendModes),
			tagCreatesBefore, control.TagCreates(), createsBefore, control.Creates())
	}

	// A fork with snapshot_id does not join an in-flight ephemeral fork prep.
	t.Run("does not coalesce with ephemeral fork", func(t *testing.T) {
		cClient, cCtrl := newTestEnv(t)
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
		defer release()
		var call atomic.Int32
		cCtrl.OnCreateTag = func(context.Context) error {
			if call.Add(1) == 1 {
				close(firstEntered)
				<-releaseFirst
			}
			return nil
		}
		seedSnapshotTemplate(cCtrl, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := cClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		type forkOut struct {
			resp *ateenvv1alpha.ForkEnvironmentResponse
			err  error
		}
		ephemCh := make(chan forkOut, 1)
		go func() {
			r, e := cClient.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 1, IdPrefix: "ep"})
			ephemCh <- forkOut{r, e}
		}()
		select {
		case <-firstEntered:
		case out := <-ephemCh:
			t.Fatalf("ephemeral fork returned before CreateTag: %+v", out)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for ephemeral fork to enter CreateTag")
		}

		namedCtx, cancelNamed := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelNamed()
		namedResp, err := cClient.ForkEnvironment(namedCtx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Count: 1, IdPrefix: "nm", SnapshotId: "saved-2",
		})
		release()
		if err != nil {
			t.Fatalf("named fork alongside ephemeral fork: %v", err)
		}
		if namedResp.GetSourceTag() != "saved-2" {
			t.Errorf("named fork source_tag = %q, want saved-2", namedResp.GetSourceTag())
		}
		ephem := <-ephemCh
		if ephem.err != nil {
			t.Fatalf("ephemeral fork: %v", ephem.err)
		}
		if !strings.HasPrefix(ephem.resp.GetSourceTag(), "fork-") {
			t.Errorf("ephemeral fork source_tag = %q, want fork-*", ephem.resp.GetSourceTag())
		}
	})
}

// TestSN3ForkValidatesBeforeGetTag checks SN-3 ordering for snapshot_id.
func TestSN3ForkValidatesBeforeGetTag(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	seedSnapshotTemplate(control, apiservice.DefaultAtespace, apiservice.DefaultTemplate, "tmpl-uid-1")
	for _, name := range []string{"Bad_Name", "fork-existing", "tmpl-uid-1"} {
		control.AddTag(makeTag(apiservice.DefaultAtespace, name, "u-"+name, "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/"+name))
	}

	syntax := []*ateenvv1alpha.ForkEnvironmentRequest{
		{Id: "src", Count: 1, SnapshotId: "Bad_Name"},
		{Id: "src", Count: 1, SnapshotId: "fork-existing"},
		{Id: "src", Count: 1, SnapshotId: strings.Repeat("a", 64)},
		{Id: "src", Count: 1, Atespace: "Bad_Space", SnapshotId: "ok"},
		{Id: "Bad_ID", Count: 1, Ids: []string{"c-0"}, SnapshotId: "ok"},
		{Id: "src", Count: 0, SnapshotId: "ok"},
	}
	for _, req := range syntax {
		_, err := client.ForkEnvironment(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("req %+v: err = %v, want InvalidArgument", req, err)
		}
	}
	if control.ListTemplateCalls() != 0 || control.TagGets() != 0 {
		t.Errorf("syntax failures reached Substrate: listTemplates=%d tagGets=%d",
			control.ListTemplateCalls(), control.TagGets())
	}

	_, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Count: 1, SnapshotId: "tmpl-uid-1",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("template uid snapshot_id: err = %v, want InvalidArgument", err)
	}
	if control.TagGets() != 0 || len(control.SuspendModes) != 0 || control.TagCreates() != 0 {
		t.Errorf("template uid check called GetTag/Suspend/CreateTag: tagGets=%d suspends=%d tagCreates=%d",
			control.TagGets(), len(control.SuspendModes), control.TagCreates())
	}
}

// TestSN3ForkFromSnapshotDefaultIDs checks SN-3 default copy naming from
// source_snapshot, including cutting at 50 characters and trimming trailing
// dashes.
func TestSN3ForkFromSnapshotDefaultIDs(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	const ns = apiservice.DefaultAtespace
	seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
	control.AddTag(makeTag(ns, "snap-1", "u-1", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-1"))
	longName := strings.Repeat("a", 48) + "--" + strings.Repeat("b", 13)
	control.AddTag(makeTag(ns, longName, "u-2", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-2"))

	resp, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		SourceSnapshot: "snap-1", Count: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`^snap-1-([0-9a-f]{6})-([0-9]+)$`)
	var suffix string
	for i, e := range resp.GetEnvironments() {
		m := re.FindStringSubmatch(e.GetId())
		if m == nil || m[2] != fmt.Sprint(i) {
			t.Fatalf("copy %d id = %q, want snap-1-<6 hex>-%d", i, e.GetId(), i)
		}
		if i == 0 {
			suffix = m[1]
		} else if m[1] != suffix {
			t.Errorf("copy %d suffix = %q, want %q", i, m[1], suffix)
		}
	}

	longResp, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		SourceSnapshot: longName, Count: 1,
	})
	if err != nil {
		t.Fatalf("long snapshot fork: %v", err)
	}
	longID := longResp.GetEnvironments()[0].GetId()
	longRe := regexp.MustCompile(`^a{48}-[0-9a-f]{6}-0$`)
	if !longRe.MatchString(longID) || len(longID) > 63 {
		t.Errorf("long copy id = %q (len %d), want a{48}-<6 hex>-0", longID, len(longID))
	}
}

// TestSN3ForkPartialFailureKeepsPreexistingSnapshot checks SN-3 rollback for
// both pre-existing source_snapshot (never deleted, and uncertain copies left
// in place) and caller-named snapshot_id (deleted by UID only when all copies
// are undone).
func TestSN3ForkPartialFailureKeepsPreexistingSnapshot(t *testing.T) {
	const ns = apiservice.DefaultAtespace

	t.Run("source_snapshot kept on partial failure", func(t *testing.T) {
		client, control := newTestEnv(t)
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		control.AddTag(makeTag(ns, "snap-1", "u-1", "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-1"))
		control.FailCreates(1, codes.ResourceExhausted, "quota")

		_, err := client.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
			SourceSnapshot: "snap-1", Count: 3, IdPrefix: "c",
		})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("err = %v, want ResourceExhausted", err)
		}
		if control.ActorCount() != 0 || control.Deletes() != 2 {
			t.Errorf("actors=%v deletes=%d, want 0 actors and 2 deletes", control.ActorNames(), control.Deletes())
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "snap-1") == nil {
			t.Errorf("pre-existing snapshot touched: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
	})

	t.Run("source_snapshot leaves existing copy on uncertain create", func(t *testing.T) {
		client, control := newTestEnv(t)
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		control.AddTag(makeTag(ns, "snap-1", "u-1", "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-1"))
		if _, err := client.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "existing", SourceSnapshot: "snap-1",
		}); err != nil {
			t.Fatal(err)
		}
		control.PlanCreates("existing", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "lost", Stored: false})

		_, err := client.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
			SourceSnapshot: "snap-1", Ids: []string{"existing", "new-copy"},
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if got := control.ActorNames(); !slices.Equal(got, []string{"existing"}) {
			t.Errorf("actors = %v, want [existing]", got)
		}
		if control.TagDeletes() != 0 {
			t.Errorf("tagDeletes = %d, want 0", control.TagDeletes())
		}
	})

	t.Run("source_snapshot leaves stored copy on lost reply", func(t *testing.T) {
		client, control := newTestEnv(t)
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		control.AddTag(makeTag(ns, "snap-1", "u-1", "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-1"))
		control.PlanCreates("lost", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "lost", Stored: true})

		_, err := client.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
			SourceSnapshot: "snap-1", Ids: []string{"lost", "ok"},
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		if got := control.ActorNames(); !slices.Equal(got, []string{"lost"}) {
			t.Errorf("actors = %v, want [lost]", got)
		}
		if control.TagDeletes() != 0 {
			t.Errorf("tagDeletes = %d, want 0", control.TagDeletes())
		}
	})

	t.Run("snapshot_id deleted by uid on partial failure", func(t *testing.T) {
		client, control := newTestEnv(t)
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := client.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		control.FailCreates(1, codes.ResourceExhausted, "quota")

		_, err := client.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Count: 3, IdPrefix: "c", SnapshotId: "new-snap",
		})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("err = %v, want ResourceExhausted", err)
		}
		if got := control.ActorNames(); !slices.Equal(got, []string{"src"}) {
			t.Errorf("actors = %v, want [src]", got)
		}
		reqs := control.DeleteTagRequests()
		if len(reqs) != 1 || reqs[0].GetTag().GetName() != "new-snap" || reqs[0].GetOptions().GetUid() == "" || reqs[0].GetOptions().GetVersion() != 1 || len(control.TagNames()) != 0 {
			t.Errorf("delete tag reqs=%v tags=%v, want new-snap deleted by uid and version 1", reqs, control.TagNames())
		}
	})

	t.Run("snapshot_id kept when copy delete fails", func(t *testing.T) {
		client, control := newTestEnv(t)
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := client.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		control.FailCreates(1, codes.ResourceExhausted, "quota")
		control.FailDeletes(1, codes.Unavailable)

		_, err := client.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Count: 2, IdPrefix: "c", SnapshotId: "keep-snap",
		})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("err = %v, want ResourceExhausted", err)
		}
		if control.TagDeletes() != 0 || control.Tag(ns, "keep-snap") == nil {
			t.Errorf("keep-snap should remain: deletes=%d tags=%v", control.TagDeletes(), control.TagNames())
		}
	})

	t.Run("snapshot_id kept when CreateTag returns empty uid", func(t *testing.T) {
		ctrl := fakecontrol.New()
		seedSnapshotTemplate(ctrl, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		srv := apiservice.New(ate.NewControlClient(snapshotHookControlClient{
			ControlClient: ctrl.Client(),
			afterCreateTag: func(tag *ateapipb.Tag) {
				tag.Metadata.Uid = ""
			},
		}), "", "")
		t.Cleanup(srv.Close)
		if _, err := srv.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		ctrl.FailCreates(1, codes.ResourceExhausted, "quota")

		_, err := srv.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Count: 1, IdPrefix: "c", SnapshotId: "no-uid-snap",
		})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("err = %v, want ResourceExhausted", err)
		}
		if ctrl.TagDeletes() != 0 || ctrl.Tag(ns, "no-uid-snap") == nil {
			t.Errorf("no-uid-snap should remain: deletes=%d tags=%v", ctrl.TagDeletes(), ctrl.TagNames())
		}
	})

	t.Run("source_snapshot policy write undo failure names copy only", func(t *testing.T) {
		ctrl := fakecontrol.New()
		ctrl.OnCreateEgressPolicy = func(context.Context) error {
			return status.Error(codes.Unavailable, "policy down")
		}
		seedSnapshotTemplate(ctrl, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		ctrl.AddTag(makeTag(ns, "snap-1", "u-1", "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-1"))
		ctrl.FailDeletes(1, codes.Unavailable)
		srv := apiservice.New(ate.NewControlClient(ctrl.Client()), "", "")
		srv.DefaultEgressPolicy = httpsPolicy("default.example.com")
		t.Cleanup(srv.Close)

		_, err := srv.ForkEnvironment(t.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
			SourceSnapshot: "snap-1", Count: 1, IdPrefix: "p",
		})
		if err == nil || !strings.Contains(err.Error(), "a copy is left") || strings.Contains(err.Error(), "a copy or the tag is left") {
			t.Errorf("err = %v, want message saying 'a copy is left' only", err)
		}
		if ctrl.TagDeletes() != 0 || ctrl.Tag(ns, "snap-1") == nil {
			t.Errorf("pre-existing snapshot touched: deletes=%d", ctrl.TagDeletes())
		}
	})

	t.Run("reused snapshot_id after durable suspend preserves old copy", func(t *testing.T) {
		client, control := newTestEnv(t)
		ctx := t.Context()
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "my-snap", Ids: []string{"env-0"},
		}); err != nil {
			t.Fatal(err)
		}
		u1 := control.Tag(ns, "my-snap").GetMetadata().GetUid()
		if _, err := client.SuspendEnvironment(ctx, &ateenvv1alpha.SuspendEnvironmentRequest{
			Id: "env-0", Mode: ateenvv1alpha.SuspendMode_SUSPEND_MODE_DURABLE,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "my-snap"}); err != nil {
			t.Fatalf("DeleteSnapshot(force=false): %v", err)
		}
		control.PlanCreates("env-0", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "lost", Stored: false})

		_, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "my-snap", Ids: []string{"env-0", "env-1"},
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		got := control.ActorNames()
		slices.Sort(got)
		if !slices.Equal(got, []string{"env-0", "src"}) {
			t.Errorf("actors = %v, want [env-0 src]", got)
		}
		reqs := control.DeleteTagRequests()
		if len(reqs) != 2 || reqs[1].GetOptions().GetUid() == "" || reqs[1].GetOptions().GetUid() == u1 ||
			reqs[1].GetOptions().GetVersion() != 1 || len(control.TagNames()) != 0 {
			t.Errorf("delete tag reqs=%v tags=%v, want new my-snap deleted (u1=%q)", reqs, control.TagNames(), u1)
		}
	})

	t.Run("reused snapshot_id after force delete preserves old copy", func(t *testing.T) {
		client, control := newTestEnv(t)
		ctx := t.Context()
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "my-snap", Ids: []string{"env-0"},
		}); err != nil {
			t.Fatal(err)
		}
		u1 := control.Tag(ns, "my-snap").GetMetadata().GetUid()
		if _, err := client.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "my-snap", Force: true}); err != nil {
			t.Fatal(err)
		}
		control.PlanCreates("env-0", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "lost", Stored: false})

		_, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "my-snap", Ids: []string{"env-0"},
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		got := control.ActorNames()
		slices.Sort(got)
		if !slices.Equal(got, []string{"env-0", "src"}) {
			t.Errorf("actors = %v, want [env-0 src]", got)
		}
		reqs := control.DeleteTagRequests()
		if len(reqs) != 2 || reqs[1].GetOptions().GetUid() == u1 || len(control.TagNames()) != 0 {
			t.Errorf("delete tag reqs=%v tags=%v, want new my-snap deleted (u1=%q)", reqs, control.TagNames(), u1)
		}
	})

	t.Run("reused snapshot_id self-fork preserves source copy", func(t *testing.T) {
		client, control := newTestEnv(t)
		ctx := t.Context()
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "my-snap", Ids: []string{"env-0"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "my-snap", Force: true}); err != nil {
			t.Fatal(err)
		}
		control.PlanCreates("env-0", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "lost", Stored: false})

		_, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "env-0", SnapshotId: "my-snap", Ids: []string{"env-0"},
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		got := control.ActorNames()
		slices.Sort(got)
		if !slices.Equal(got, []string{"env-0", "src"}) {
			t.Errorf("actors = %v, want [env-0 src]", got)
		}
		if len(control.TagNames()) != 0 {
			t.Errorf("tags = %v, want new my-snap deleted", control.TagNames())
		}
	})

	t.Run("snapshot_id with empty tag URI leaves copy and keeps tag", func(t *testing.T) {
		ctrl := fakecontrol.New()
		ctx := t.Context()
		seedSnapshotTemplate(ctrl, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		srv := apiservice.New(ate.NewControlClient(snapshotHookControlClient{
			ControlClient: ctrl.Client(),
			afterCreateTag: func(tag *ateapipb.Tag) {
				tag.Status.Snapshot.DurableSnapshot.Object.SnapshotUri = ""
			},
		}), "", "")
		t.Cleanup(srv.Close)
		if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		// Seed an older env-0 whose source_tag names my-snap without a live tag.
		if _, err := ctrl.Client().CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
			Metadata:      &ateapipb.ResourceMetadata{Atespace: ns, Name: "env-0"},
			ActorTemplate: &ateapipb.ObjectRef{Atespace: ns, Name: apiservice.DefaultTemplate},
			SourceTag:     &ateapipb.ObjectRef{Atespace: ns, Name: "my-snap"},
		}}); err != nil {
			t.Fatal(err)
		}
		ctrl.PlanCreates("env-0", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "lost", Stored: false})

		_, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "my-snap", Ids: []string{"env-0"},
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		got := ctrl.ActorNames()
		slices.Sort(got)
		if !slices.Equal(got, []string{"env-0", "src"}) {
			t.Errorf("actors = %v, want [env-0 src]", got)
		}
		if ctrl.TagDeletes() != 0 || ctrl.Tag(ns, "my-snap") == nil {
			t.Errorf("tagDeletes=%d tags=%v, want tag kept with 0 deletes", ctrl.TagDeletes(), ctrl.TagNames())
		}
	})

	t.Run("reused snapshot_id deletes stored cut-off copy of new tag", func(t *testing.T) {
		client, control := newTestEnv(t)
		ctx := t.Context()
		seedSnapshotTemplate(control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
		if _, err := client.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "my-snap", Ids: []string{"old-0"},
		}); err != nil {
			t.Fatal(err)
		}
		u1 := control.Tag(ns, "my-snap").GetMetadata().GetUid()
		if _, err := client.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "my-snap", Force: true}); err != nil {
			t.Fatal(err)
		}
		control.PlanCreates("lost-0", fakecontrol.CreateOutcome{Code: codes.Unavailable, Msg: "lost", Stored: true})

		_, err := client.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "my-snap", Ids: []string{"lost-0"},
		})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		got := control.ActorNames()
		slices.Sort(got)
		if !slices.Equal(got, []string{"old-0", "src"}) {
			t.Errorf("actors = %v, want [old-0 src]", got)
		}
		reqs := control.DeleteTagRequests()
		if len(reqs) != 2 || reqs[1].GetOptions().GetUid() == "" || reqs[1].GetOptions().GetUid() == u1 ||
			reqs[1].GetOptions().GetVersion() != 1 || len(control.TagNames()) != 0 {
			t.Errorf("delete tag reqs=%v tags=%v, want new my-snap deleted (u1=%q)", reqs, control.TagNames(), u1)
		}
	})
}

// TestSN4ListSnapshotsFiltersGoldenAndForkTags checks SN-4 filtering,
// pagination (including empty filtered pages with next_page_token), page_size
// bounds, and skipping ListActorTemplates when no kept tag carries a UID.
func TestSN4ListSnapshotsFiltersGoldenAndForkTags(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	const ns = apiservice.DefaultAtespace
	seedSnapshotTemplate(control, ns, "custom", "tmpl-uid-1")

	// Golden tag (omitted).
	control.AddTag(makeTag(ns, "tmpl-uid-1", "g-1", "tmpl-uid-1", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/g-1"))
	// Name matches template UID, but source_actor differs (not golden -> kept).
	control.AddTag(makeTag(ns, "other-uid", "u-other", "src", "other-uid",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/other"))
	// Non-TAG_SCOPE_ATESPACE tags (omitted).
	for name, scope := range map[string]ateapipb.TagScope{
		"pub-1":     ateapipb.TagScope_TAG_SCOPE_PUBLISHED,
		"unspec-1":  ateapipb.TagScope_TAG_SCOPE_UNSPECIFIED,
		"unknown-1": ateapipb.TagScope(3),
	} {
		tag := makeTag(ns, name, "p-"+name, "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/"+name)
		tag.Scope = scope
		control.AddTag(tag)
	}
	// Internal fork tag (hidden unless include_internal).
	control.AddTag(makeTag(ns, "fork-0001", "f-1", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/f-1"))
	// User tags in all three statuses.
	control.AddTag(makeTag(ns, "user-a", "u-a", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-a"))
	control.AddTag(makeTag(ns, "user-b", "u-b", "src", "gone-uid",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, ""))
	del := makeTag(ns, "user-c", "u-c", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-c")
	del.Metadata.DeleteTime = timestamppb.Now()
	control.AddTag(del)
	// Tag in another atespace (omitted).
	control.AddTag(makeTag("other-space", "foreign", "u-f", "src", "",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/u-f"))

	var (
		mu        sync.Mutex
		pageSizes []int32
	)
	control.OnListTags = func(_ context.Context, req *ateapipb.ListTagsRequest) error {
		mu.Lock()
		pageSizes = append(pageSizes, req.GetOptions().GetPageSize())
		mu.Unlock()
		return nil
	}

	resp, err := client.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	byID := map[string]*ateenvv1alpha.Snapshot{}
	for _, s := range resp.GetSnapshots() {
		ids = append(ids, s.GetId())
		byID[s.GetId()] = s
	}
	if want := []string{"other-uid", "user-a", "user-b", "user-c"}; !slices.Equal(ids, want) {
		t.Errorf("ids = %v, want %v", ids, want)
	}
	if byID["user-a"].GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY || byID["user-a"].GetTemplate().GetName() != "custom" {
		t.Errorf("user-a = %+v", byID["user-a"])
	}
	if byID["user-b"].GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_PENDING || byID["user-b"].GetTemplate() != nil {
		t.Errorf("user-b = %+v", byID["user-b"])
	}
	if byID["user-c"].GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING {
		t.Errorf("user-c = %+v", byID["user-c"])
	}

	// include_internal=true includes fork-0001 with SNAPSHOT_ORIGIN_FORK;
	// page_size above MaxListPageSize is clamped to 1000.
	respAll, err := client.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
		IncludeInternal: true, PageSize: apiservice.MaxListPageSize + 500,
	})
	if err != nil {
		t.Fatal(err)
	}
	var allIDs []string
	for _, s := range respAll.GetSnapshots() {
		allIDs = append(allIDs, s.GetId())
		if s.GetId() == "fork-0001" && s.GetOrigin() != ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_FORK {
			t.Errorf("fork-0001 origin = %v, want FORK", s.GetOrigin())
		}
	}
	if want := []string{"fork-0001", "other-uid", "user-a", "user-b", "user-c"}; !slices.Equal(allIDs, want) {
		t.Errorf("include_internal ids = %v, want %v", allIDs, want)
	}
	mu.Lock()
	gotSizes := slices.Clone(pageSizes)
	mu.Unlock()
	if !slices.Equal(gotSizes, []int32{apiservice.DefaultListPageSize, apiservice.MaxListPageSize}) {
		t.Errorf("page sizes sent to Substrate = %v, want [%d %d]", gotSizes, apiservice.DefaultListPageSize, apiservice.MaxListPageSize)
	}

	// Page size 1 yields empty pages with next_page_token for filtered tags.
	var paged []string
	sawEmptyWithToken := false
	token := ""
	for {
		p, err := client.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{PageSize: 1, PageToken: token})
		if err != nil {
			t.Fatal(err)
		}
		if len(p.GetSnapshots()) == 0 && p.GetNextPageToken() != "" {
			sawEmptyWithToken = true
		}
		for _, s := range p.GetSnapshots() {
			paged = append(paged, s.GetId())
		}
		token = p.GetNextPageToken()
		if token == "" {
			break
		}
	}
	if !sawEmptyWithToken {
		t.Error("expected at least one empty filtered page with next_page_token")
	}
	if want := []string{"other-uid", "user-a", "user-b", "user-c"}; !slices.Equal(paged, want) {
		t.Errorf("paged ids = %v, want %v", paged, want)
	}

	// Skip ListActorTemplates when no kept tag has actor_template_uid.
	tmplListsBefore := control.ListTemplateCalls()
	other, err := client.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{Atespace: "other-space"})
	if err != nil || len(other.GetSnapshots()) != 1 {
		t.Fatalf("other-space list: resp=%v err=%v", other, err)
	}
	if control.ListTemplateCalls() != tmplListsBefore {
		t.Errorf("ListActorTemplates called when no kept tag had a template UID")
	}

	for name, req := range map[string]*ateenvv1alpha.ListSnapshotsRequest{
		"negative page_size": {PageSize: -1},
		"bad page_token":     {PageToken: "not-a-token"},
		"bad atespace":       {Atespace: "Bad_Space"},
	} {
		_, err := client.ListSnapshots(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", name, err)
		}
	}
}

// TestSN4GetAndDeleteSnapshotRejectGoldenTag checks SN-4 for GetSnapshot and
// DeleteSnapshot on golden tags, non-TAG_SCOPE_ATESPACE tags, internal fork
// tags, missing tags, and invalid identifiers.
func TestSN4GetAndDeleteSnapshotRejectGoldenTag(t *testing.T) {
	client, control := newTestEnv(t)
	ctx := t.Context()
	const ns = apiservice.DefaultAtespace
	seedSnapshotTemplate(control, ns, "custom", "tmpl-uid-1")
	control.AddTag(makeTag(ns, "tmpl-uid-1", "g-1", "tmpl-uid-1", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/g-1"))
	for name, scope := range map[string]ateapipb.TagScope{
		"pub-1":     ateapipb.TagScope_TAG_SCOPE_PUBLISHED,
		"unspec-1":  ateapipb.TagScope_TAG_SCOPE_UNSPECIFIED,
		"unknown-1": ateapipb.TagScope(3),
	} {
		tag := makeTag(ns, name, "p-"+name, "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/"+name)
		tag.Scope = scope
		control.AddTag(tag)
	}
	control.AddTag(makeTag(ns, "fork-1234", "f-1", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/f-1"))

	for _, tc := range []struct {
		id      string
		wantMsg string
	}{
		{"tmpl-uid-1", "golden tag"},
		{"pub-1", "scope TAG_SCOPE_PUBLISHED"},
		{"unspec-1", "scope TAG_SCOPE_UNSPECIFIED"},
		{"unknown-1", "scope 3"},
	} {
		if _, err := client.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: tc.id}); status.Code(err) != codes.NotFound {
			t.Errorf("GetSnapshot(%q) = %v, want NotFound", tc.id, err)
		}
		for _, force := range []bool{false, true} {
			_, err := client.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: tc.id, Force: force})
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.wantMsg) {
				t.Errorf("DeleteSnapshot(%q, force=%v) = %v, want FailedPrecondition containing %q", tc.id, force, err, tc.wantMsg)
			}
		}
	}
	if control.TagDeletes() != 0 || control.ListCalls() != 0 {
		t.Errorf("refused deletes touched control plane: tagDeletes=%d listCalls=%d", control.TagDeletes(), control.ListCalls())
	}

	got, err := client.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "fork-1234"})
	if err != nil || got.GetSnapshot().GetOrigin() != ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_FORK ||
		got.GetSnapshot().GetTemplate().GetName() != "custom" {
		t.Errorf("GetSnapshot(fork-1234) = %v, %v", got, err)
	}

	if _, err := client.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "missing"}); status.Code(err) != codes.NotFound {
		t.Errorf("GetSnapshot(missing) = %v, want NotFound", err)
	}
	if _, err := client.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "missing"}); status.Code(err) != codes.NotFound {
		t.Errorf("DeleteSnapshot(missing) = %v, want NotFound", err)
	}
	for _, tc := range []struct{ id, ns string }{{"", ""}, {"Bad_ID", ""}, {"ok", "Bad_Space"}} {
		if _, err := client.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: tc.id, Atespace: tc.ns}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("GetSnapshot(%+v) = %v, want InvalidArgument", tc, err)
		}
		if _, err := client.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: tc.id, Atespace: tc.ns}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("DeleteSnapshot(%+v) = %v, want InvalidArgument", tc, err)
		}
	}
}

type snapshotHookControlClient struct {
	ateapipb.ControlClient
	afterCreateTag     func(*ateapipb.Tag)
	beforeListActors   func(context.Context)
	beforeDeleteTag    func()
	onGetActorTemplate func(context.Context, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error)
}

func (c snapshotHookControlClient) CreateTag(ctx context.Context, in *ateapipb.CreateTagRequest, opts ...grpc.CallOption) (*ateapipb.Tag, error) {
	tag, err := c.ControlClient.CreateTag(ctx, in, opts...)
	if err == nil && c.afterCreateTag != nil {
		c.afterCreateTag(tag)
	}
	return tag, err
}

func (c snapshotHookControlClient) ListActors(ctx context.Context, in *ateapipb.ListActorsRequest, opts ...grpc.CallOption) (*ateapipb.ListActorsResponse, error) {
	if c.beforeListActors != nil {
		c.beforeListActors(ctx)
	}
	return c.ControlClient.ListActors(ctx, in, opts...)
}

func (c snapshotHookControlClient) DeleteTag(ctx context.Context, in *ateapipb.DeleteTagRequest, opts ...grpc.CallOption) (*ateapipb.Tag, error) {
	if c.beforeDeleteTag != nil {
		c.beforeDeleteTag()
	}
	return c.ControlClient.DeleteTag(ctx, in, opts...)
}

func (c snapshotHookControlClient) GetActorTemplate(ctx context.Context, in *ateapipb.GetActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	if c.onGetActorTemplate != nil {
		return c.onGetActorTemplate(ctx, in)
	}
	return c.ControlClient.GetActorTemplate(ctx, in, opts...)
}

// TestSN6DeleteSnapshotStoreOffRefusesBorrowersAndForceDeletesWithUID checks
// SN-6 synchronous borrower scanning, async suspend completion, borrower-list
// truncation, force=true skipping ListActors, UID preconditions, empty-UID
// refusal, and synchronous behavior when s.SnapshotStore is nil (even when
// s.Store is set).
func TestSN6DeleteSnapshotStoreOffRefusesBorrowersAndForceDeletesWithUID(t *testing.T) {
	te := newFullTestEnv(t)
	ctx := t.Context()
	const ns = apiservice.DefaultAtespace
	seedSnapshotTemplate(te.control, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatal(err)
	}
	if _, err := te.envClient.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{Id: "snap-1", SourceEnvironmentId: "src"}); err != nil {
		t.Fatal(err)
	}
	snap1UID := te.control.Tag(ns, "snap-1").GetMetadata().GetUid()

	for _, id := range []string{"b-2", "b-1"} {
		if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: id, SourceSnapshot: "snap-1"}); err != nil {
			t.Fatal(err)
		}
	}

	_, err := te.envClient.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-1"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "b-1, b-2") {
		t.Fatalf("DeleteSnapshot with borrowers = %v, want FailedPrecondition naming b-1, b-2", err)
	}
	if te.control.TagDeletes() != 0 || te.control.ListCalls() != 1 {
		t.Errorf("tagDeletes=%d listCalls=%d, want 0 and 1", te.control.TagDeletes(), te.control.ListCalls())
	}

	// Async local suspend keeps b-1 borrowing until its upload completes.
	if _, err := te.envClient.SuspendEnvironment(ctx, &ateenvv1alpha.SuspendEnvironmentRequest{
		Id: "b-1", Mode: ateenvv1alpha.SuspendMode_SUSPEND_MODE_LOCAL,
	}); err != nil {
		t.Fatal(err)
	}
	_, err = te.envClient.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-1"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "b-1, b-2") {
		t.Fatalf("after local suspend: err = %v, want b-1, b-2", err)
	}

	te.control.CompleteUpload("b-1")
	_, err = te.envClient.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-1"})
	if status.Code(err) != codes.FailedPrecondition || strings.Contains(err.Error(), "b-1") || !strings.Contains(err.Error(), "b-2") {
		t.Fatalf("after upload complete: err = %v, want only b-2", err)
	}

	// With s.Store set and s.SnapshotStore nil, deletion stays synchronous (SN-6).
	storeSrv := apiservice.New(ate.NewControlClient(te.control.Client()), "", "")
	storeSrv.Store = &envstore.Store{}
	t.Cleanup(storeSrv.Close)
	_, err = storeSrv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-1"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "b-2") {
		t.Fatalf("with Store set: err = %v, want FailedPrecondition naming b-2", err)
	}

	if _, err := te.envClient.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "b-2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := te.envClient.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-1"}); err != nil {
		t.Fatalf("DeleteSnapshot after drain: %v", err)
	}
	reqs := te.control.DeleteTagRequests()
	if len(reqs) != 1 || reqs[0].GetOptions().GetUid() != snap1UID || reqs[0].GetOptions().GetVersion() != 1 {
		t.Fatalf("delete reqs = %v, want uid %q version 1", reqs, snap1UID)
	}

	// More than 16 borrowers are capped in the error message; force=true skips ListActors.
	if _, err := te.envClient.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{Id: "snap-2", SourceEnvironmentId: "src"}); err != nil {
		t.Fatal(err)
	}
	snap2UID := te.control.Tag(ns, "snap-2").GetMetadata().GetUid()
	for i := range 18 {
		if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: fmt.Sprintf("c-%02d", i), SourceSnapshot: "snap-2",
		}); err != nil {
			t.Fatal(err)
		}
	}
	_, err = te.envClient.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-2"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "c-00") ||
		!strings.Contains(err.Error(), "c-15, and 2 more") || strings.Contains(err.Error(), "c-16") {
		t.Errorf("18 borrowers err = %v, want c-00..c-15, and 2 more", err)
	}
	listsBefore := te.control.ListCalls()
	if _, err := te.envClient.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-2", Force: true}); err != nil {
		t.Fatalf("DeleteSnapshot(force=true): %v", err)
	}
	if te.control.ListCalls() != listsBefore {
		t.Errorf("force=true called ListActors (%d -> %d)", listsBefore, te.control.ListCalls())
	}
	reqs = te.control.DeleteTagRequests()
	if len(reqs) != 2 || reqs[1].GetOptions().GetUid() != snap2UID || reqs[1].GetOptions().GetVersion() != 1 {
		t.Errorf("force delete reqs = %v, want uid %q version 1", reqs, snap2UID)
	}

	// A tag with no UID is refused with Internal (never sent unguarded).
	te.control.AddTag(makeTag(ns, "no-uid", "", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/no-uid"))
	delsBefore := te.control.TagDeletes()
	for _, force := range []bool{false, true} {
		_, err := te.envClient.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "no-uid", Force: force})
		if status.Code(err) != codes.Internal {
			t.Errorf("no-uid force=%v: err = %v, want Internal", force, err)
		}
	}
	if te.control.TagDeletes() != delsBefore {
		t.Errorf("no-uid sent DeleteTag")
	}

	// A tag replaced with a new UID between GetTag and DeleteTag returns Aborted.
	ctrl := fakecontrol.New()
	ctrl.AddTag(makeTag(ns, "raced", "uid-old", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/old"))
	srv := apiservice.New(ate.NewControlClient(snapshotHookControlClient{
		ControlClient: ctrl.Client(),
		beforeDeleteTag: func() {
			ctrl.AddTag(makeTag(ns, "raced", "uid-new", "src", "tmpl-uid-1",
				ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/new"))
		},
	}), "", "")
	t.Cleanup(srv.Close)
	_, err = srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "raced"})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("raced DeleteSnapshot: err = %v, want Aborted", err)
	}
	if got := ctrl.Tag(ns, "raced").GetMetadata().GetUid(); got != "uid-new" {
		t.Errorf("surviving tag uid = %q, want uid-new", got)
	}

	// A tag promoted from v1 ATESPACE to v2 PUBLISHED between GetTag and
	// DeleteTag returns Aborted and stays, with or without force.
	for _, force := range []bool{false, true} {
		pCtrl := fakecontrol.New()
		pCtrl.AddTag(makeTag(ns, "promoted", "uid-1", "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/p"))
		pSrv := apiservice.New(ate.NewControlClient(snapshotHookControlClient{
			ControlClient: pCtrl.Client(),
			beforeDeleteTag: func() {
				pub := makeTag(ns, "promoted", "uid-1", "src", "tmpl-uid-1",
					ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/p")
				pub.Metadata.Version = 2
				pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
				pCtrl.AddTag(pub)
			},
		}), "", "")
		t.Cleanup(pSrv.Close)
		_, err := pSrv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "promoted", Force: force})
		if status.Code(err) != codes.Aborted {
			t.Fatalf("promoted DeleteSnapshot(force=%v): err = %v, want Aborted", force, err)
		}
		if got := pCtrl.Tag(ns, "promoted"); got.GetMetadata().GetVersion() != 2 || got.GetScope() != ateapipb.TagScope_TAG_SCOPE_PUBLISHED {
			t.Errorf("promoted force=%v: surviving tag = %+v, want v2 PUBLISHED", force, got)
		}
	}

	// A v1 PENDING tag (empty URI) finalized to v3 READY and cloned before
	// ListActors returns Aborted and stays instead of deleting under the clone.
	fCtrl := fakecontrol.New()
	seedSnapshotTemplate(fCtrl, ns, apiservice.DefaultTemplate, "tmpl-uid-1")
	fCtrl.AddTag(makeTag(ns, "finishing", "uid-1", "src", "tmpl-uid-1",
		ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, ""))
	var cloneErr error
	fSrv := apiservice.New(ate.NewControlClient(snapshotHookControlClient{
		ControlClient: fCtrl.Client(),
		beforeListActors: func(lctx context.Context) {
			ready := makeTag(ns, "finishing", "uid-1", "src", "tmpl-uid-1",
				ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/finishing")
			ready.Metadata.Version = 3
			fCtrl.AddTag(ready)
			_, cloneErr = fCtrl.Client().CreateActor(lctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
				Metadata:      &ateapipb.ResourceMetadata{Atespace: ns, Name: "clone"},
				ActorTemplate: &ateapipb.ObjectRef{Atespace: ns, Name: apiservice.DefaultTemplate},
				SourceTag:     &ateapipb.ObjectRef{Atespace: ns, Name: "finishing"},
			}})
		},
	}), "", "")
	t.Cleanup(fSrv.Close)
	_, err = fSrv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "finishing"})
	if cloneErr != nil {
		t.Fatalf("seed clone before ListActors: %v", cloneErr)
	}
	if status.Code(err) != codes.Aborted {
		t.Fatalf("finalized DeleteSnapshot: err = %v, want Aborted", err)
	}
	if got := fCtrl.Tag(ns, "finishing"); got.GetMetadata().GetVersion() != 3 {
		t.Errorf("finalized surviving tag = %+v, want v3", got)
	}
}
