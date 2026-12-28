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

package fakecontrol_test

import (
	"testing"

	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func makeFakeTag(atespace, name, uid, tmplUID string, scope ateapipb.TagScope, state ateapipb.SnapshotStorageState, uri string) *ateapipb.Tag {
	return &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: atespace, Name: name, Uid: uid, Version: 1},
		Scope:       scope,
		SourceActor: &ateapipb.ObjectRef{Atespace: atespace, Name: "src"},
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

func latestSnapshot(a *ateapipb.Actor) *ateapipb.Snapshot {
	var latest *ateapipb.Snapshot
	for _, s := range a.GetStatus().GetSnapshots() {
		if latest == nil || s.GetGeneration() > latest.GetGeneration() {
			latest = s
		}
	}
	return latest
}

// TestCreateTagValidationAndPromotion checks SN-1 and SN-6 fake parity with
// Substrate v1.1.0: CreateTag rejects unspecified and unknown scopes with
// InvalidArgument, maps a missing source actor to FailedPrecondition, and
// promotes a pending local snapshot to COMPLETED when tagging.
func TestCreateTagValidationAndPromotion(t *testing.T) {
	const ns = "ate-env"
	s := fakecontrol.New()
	c := s.Client()
	ctx := t.Context()

	srcRef := &ateapipb.ObjectRef{Atespace: ns, Name: "src"}
	if _, err := c.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
		Metadata: &ateapipb.ResourceMetadata{Atespace: ns, Name: "src"},
	}}); err != nil {
		t.Fatalf("CreateActor(src): %v", err)
	}
	if _, err := c.SuspendActor(ctx, &ateapipb.SuspendActorRequest{
		Actor:   srcRef,
		Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
	}); err != nil {
		t.Fatalf("SuspendActor(src): %v", err)
	}

	for _, scope := range []ateapipb.TagScope{ateapipb.TagScope_TAG_SCOPE_UNSPECIFIED, ateapipb.TagScope(3)} {
		_, err := c.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
			Metadata:    &ateapipb.ResourceMetadata{Atespace: ns, Name: "bad-scope"},
			Scope:       scope,
			SourceActor: srcRef,
		}})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("CreateTag(scope=%v): err = %v, want InvalidArgument", scope, err)
		}
	}
	if s.Tag(ns, "bad-scope") != nil {
		t.Error("rejected CreateTag stored bad-scope")
	}

	_, err := c.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: ns, Name: "no-src"},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: &ateapipb.ObjectRef{Atespace: ns, Name: "missing"},
	}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateTag(missing source): err = %v, want FailedPrecondition", err)
	}

	if _, err := c.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: ns, Name: "base"},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: srcRef,
	}}); err != nil {
		t.Fatalf("CreateTag(base): %v", err)
	}
	if _, err := c.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: ns, Name: "pub"},
		Scope:       ateapipb.TagScope_TAG_SCOPE_PUBLISHED,
		SourceActor: srcRef,
	}}); err != nil {
		t.Fatalf("CreateTag(pub): %v", err)
	}

	cloneRef := &ateapipb.ObjectRef{Atespace: ns, Name: "clone"}
	if _, err := c.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
		Metadata:  &ateapipb.ResourceMetadata{Atespace: ns, Name: "clone"},
		SourceTag: &ateapipb.ObjectRef{Atespace: ns, Name: "base"},
	}}); err != nil {
		t.Fatalf("CreateActor(clone): %v", err)
	}
	if _, err := c.SuspendActor(ctx, &ateapipb.SuspendActorRequest{
		Actor:   cloneRef,
		Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
	}); err != nil {
		t.Fatalf("SuspendActor(clone, async): %v", err)
	}
	before, err := c.GetActor(ctx, &ateapipb.GetActorRequest{Actor: cloneRef})
	if err != nil {
		t.Fatalf("GetActor(clone before): %v", err)
	}
	if snap := latestSnapshot(before); snap.GetGeneration() != 2 ||
		snap.GetDurableSnapshot().GetState() != ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING ||
		snap.GetLocality() == "" {
		t.Fatalf("clone latest snapshot before CreateTag = %+v, want pending local gen 2", snap)
	}

	child, err := c.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: ns, Name: "child"},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: cloneRef,
	}})
	if err != nil {
		t.Fatalf("CreateTag(child): %v", err)
	}
	if snap := child.GetStatus().GetSnapshot(); snap.GetGeneration() != 1 || snap.GetActorTemplateUid() != "" {
		t.Errorf("child tag snapshot = %+v, want generation 1 and empty actor_template_uid", snap)
	}
	after, err := c.GetActor(ctx, &ateapipb.GetActorRequest{Actor: cloneRef})
	if err != nil {
		t.Fatalf("GetActor(clone after): %v", err)
	}
	if snap := latestSnapshot(after); snap.GetGeneration() != 2 ||
		snap.GetOwner() != ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR ||
		snap.GetDurableSnapshot().GetState() != ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
		t.Errorf("clone latest snapshot after CreateTag = %+v, want completed actor-owned gen 2", snap)
	}
}

// TestCreateActorRequireSourceTag checks SN-2 and SN-3 fake parity when
// RequireSourceTag is true: CreateActor rejects missing, invalid-scope,
// deleting, pending, empty-URI, and template-UID-mismatched source tags with
// FailedPrecondition.
func TestCreateActorRequireSourceTag(t *testing.T) {
	const (
		ns        = "ate-env"
		completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		pending   = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
		atespace  = ateapipb.TagScope_TAG_SCOPE_ATESPACE
	)
	s := fakecontrol.New()
	s.RequireSourceTag = true
	s.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: ns, Name: "tmpl", Uid: "tmpl-uid-1"},
	})
	s.AddTag(makeFakeTag(ns, "unspec", "u-1", "tmpl-uid-1", ateapipb.TagScope_TAG_SCOPE_UNSPECIFIED, completed, "gs://b/u-1"))
	s.AddTag(makeFakeTag(ns, "unknown", "u-2", "tmpl-uid-1", ateapipb.TagScope(3), completed, "gs://b/u-2"))
	deleting := makeFakeTag(ns, "deleting", "u-3", "tmpl-uid-1", atespace, completed, "gs://b/u-3")
	deleting.Metadata.DeleteTime = timestamppb.Now()
	s.AddTag(deleting)
	s.AddTag(makeFakeTag(ns, "pending", "u-4", "tmpl-uid-1", atespace, pending, "gs://b/u-4"))
	s.AddTag(makeFakeTag(ns, "empty-uri", "u-5", "tmpl-uid-1", atespace, completed, ""))
	s.AddTag(makeFakeTag(ns, "wrong-uid", "u-6", "tmpl-uid-other", atespace, completed, "gs://b/u-6"))
	s.AddTag(makeFakeTag(ns, "ready", "u-7", "tmpl-uid-1", atespace, completed, "gs://b/u-7"))
	s.AddTag(makeFakeTag(ns, "ready-pub", "u-8", "tmpl-uid-1", ateapipb.TagScope_TAG_SCOPE_PUBLISHED, completed, "gs://b/u-8"))

	c := s.Client()
	ctx := t.Context()
	for _, tag := range []string{"missing", "unspec", "unknown", "deleting", "pending", "empty-uri", "wrong-uid"} {
		_, err := c.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
			Metadata:      &ateapipb.ResourceMetadata{Atespace: ns, Name: "c-" + tag},
			ActorTemplate: &ateapipb.ObjectRef{Atespace: ns, Name: "tmpl"},
			SourceTag:     &ateapipb.ObjectRef{Atespace: ns, Name: tag},
		}})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("CreateActor(source_tag=%q): err = %v, want FailedPrecondition", tag, err)
		}
	}
	for _, tag := range []string{"ready", "ready-pub"} {
		if _, err := c.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
			Metadata:      &ateapipb.ResourceMetadata{Atespace: ns, Name: "c-" + tag},
			ActorTemplate: &ateapipb.ObjectRef{Atespace: ns, Name: "tmpl"},
			SourceTag:     &ateapipb.ObjectRef{Atespace: ns, Name: tag},
		}}); err != nil {
			t.Errorf("CreateActor(source_tag=%q): err = %v, want nil", tag, err)
		}
	}

	// Cross-atespace clones require TAG_SCOPE_PUBLISHED.
	if _, err := c.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
		Metadata:      &ateapipb.ResourceMetadata{Atespace: "other", Name: "c-cross-priv"},
		ActorTemplate: &ateapipb.ObjectRef{Atespace: ns, Name: "tmpl"},
		SourceTag:     &ateapipb.ObjectRef{Atespace: ns, Name: "ready"},
	}}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateActor(cross-atespace ATESPACE tag): err = %v, want FailedPrecondition", err)
	}
	if _, err := c.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
		Metadata:      &ateapipb.ResourceMetadata{Atespace: "other", Name: "c-cross-pub"},
		ActorTemplate: &ateapipb.ObjectRef{Atespace: ns, Name: "tmpl"},
		SourceTag:     &ateapipb.ObjectRef{Atespace: ns, Name: "ready-pub"},
	}}); err != nil {
		t.Errorf("CreateActor(cross-atespace PUBLISHED tag): err = %v, want nil", err)
	}
}
