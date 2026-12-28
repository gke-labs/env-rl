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
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureSlog(t *testing.T) *lockedBuffer {
	t.Helper()
	buf := &lockedBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func newFailedTemplateRecoveryFixture(t *testing.T, deleting bool) (*Server, *fakecontrol.Server, string, string) {
	t.Helper()
	img := "example.com/task@sha256:" + strings.Repeat("1", 64)
	derived, err := ate.ImageTemplateName(DefaultTemplate, img)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := fakecontrol.New()
	ctrl.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:   &ateapipb.ResourceMetadata{Atespace: DefaultAtespace, Name: DefaultTemplate, Uid: "base-uid"},
		Containers: []*ateapipb.Container{{Name: "guest", Image: "example.com/guest@sha256:" + strings.Repeat("a", 64)}},
	})
	old := timestamppb.New(time.Now().Add(-2 * failedTemplateRecreateAfter))
	md := &ateapipb.ResourceMetadata{
		Atespace:   DefaultAtespace,
		Name:       derived,
		Uid:        "failed-uid",
		CreateTime: old,
		UpdateTime: old,
	}
	if deleting {
		md.DeleteTime = old
	}
	ctrl.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:   md,
		Containers: []*ateapipb.Container{{Name: "guest", Image: img}},
		Status:     &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "bake failed"}},
	})
	srv := New(ate.NewControlClient(ctrl.Client()), "", "")
	return srv, ctrl, derived, img
}

func recoveryTag(atespace, name, source, tmplUID string, scope ateapipb.TagScope) *ateapipb.Tag {
	return &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: atespace, Name: name, Uid: "tag-" + name},
		Scope:       scope,
		SourceActor: &ateapipb.ObjectRef{Atespace: atespace, Name: source},
		Status:      &ateapipb.TagStatus{ActorTemplateUid: tmplUID},
	}
}

// TestSN5TemplateRecoveryKeepsTemplateUsedBySnapshot checks SN-5:
// recreateFailedImageTemplate keeps a failed derived template when any
// non-golden tag in any atespace carries its UID (or when ListAllTags fails
// with a non-PermissionDenied error), logs that tags use it, and recreates
// when only its own golden tag or an unrelated tag exists.
func TestSN5TemplateRecoveryKeepsTemplateUsedBySnapshot(t *testing.T) {
	cases := []struct {
		name         string
		tag          *ateapipb.Tag
		wantRecreate bool
	}{
		{
			name:         "same atespace user tag",
			tag:          recoveryTag(DefaultAtespace, "snap-1", "src", "failed-uid", ateapipb.TagScope_TAG_SCOPE_ATESPACE),
			wantRecreate: false,
		},
		{
			name:         "other atespace tag named like uid",
			tag:          recoveryTag("other-space", "failed-uid", "src", "failed-uid", ateapipb.TagScope_TAG_SCOPE_ATESPACE),
			wantRecreate: false,
		},
		{
			name:         "published tag",
			tag:          recoveryTag(DefaultAtespace, "pub-1", "src", "failed-uid", ateapipb.TagScope_TAG_SCOPE_PUBLISHED),
			wantRecreate: false,
		},
		{
			name:         "own golden tag only",
			tag:          recoveryTag(DefaultAtespace, "failed-uid", "failed-uid", "failed-uid", ateapipb.TagScope_TAG_SCOPE_ATESPACE),
			wantRecreate: true,
		},
		{
			name:         "different template uid",
			tag:          recoveryTag(DefaultAtespace, "snap-other", "src", "other-uid", ateapipb.TagScope_TAG_SCOPE_ATESPACE),
			wantRecreate: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureSlog(t)
			srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(t, false)
			ctrl.AddTag(tc.tag)

			if _, err := srv.EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: img,
			}); err != nil {
				t.Fatalf("EnsureImageTemplate: %v", err)
			}
			dels, creates := ctrl.TemplateCalls()
			gotUID := ctrl.Template(DefaultAtespace, derived).GetMetadata().GetUid()
			if tc.wantRecreate {
				if dels != 1 || creates != 1 || gotUID == "failed-uid" {
					t.Errorf("dels=%d creates=%d uid=%q, want recreated", dels, creates, gotUID)
				}
			} else {
				if dels != 0 || creates != 0 || gotUID != "failed-uid" {
					t.Errorf("dels=%d creates=%d uid=%q, want kept", dels, creates, gotUID)
				}
				if !strings.Contains(logs.String(), "tags use it") {
					t.Errorf("logs = %q, want 'tags use it'", logs.String())
				}
			}
		})
	}

	t.Run("non-PermissionDenied ListAllTags error keeps without fallback", func(t *testing.T) {
		logs := captureSlog(t)
		srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(t, false)
		ctrl.OnListTags = func(context.Context, *ateapipb.ListTagsRequest) error {
			return status.Error(codes.Unavailable, "api down")
		}
		if _, err := srv.EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: img,
		}); err != nil {
			t.Fatalf("EnsureImageTemplate: %v", err)
		}
		dels, creates := ctrl.TemplateCalls()
		if dels != 0 || creates != 0 || ctrl.Template(DefaultAtespace, derived).GetMetadata().GetUid() != "failed-uid" {
			t.Errorf("dels=%d creates=%d, want kept", dels, creates)
		}
		if ctrl.TagLists() != 1 {
			t.Errorf("tagLists = %d, want 1 (no fallback on Unavailable)", ctrl.TagLists())
		}
		if !strings.Contains(logs.String(), "cannot list tags") {
			t.Errorf("logs = %q, want 'cannot list tags'", logs.String())
		}
	})

	t.Run("deleting template with tag returns recreateWaitOnly", func(t *testing.T) {
		logs := captureSlog(t)
		srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(t, true)
		ctrl.AddTag(recoveryTag(DefaultAtespace, "snap-1", "src", "failed-uid", ateapipb.TagScope_TAG_SCOPE_ATESPACE))
		lock := srv.imageTemplates.get(DefaultAtespace, derived)
		lock.mu.Lock()
		defer lock.mu.Unlock()
		dl, wait, waitUID, err := srv.recreateFailedImageTemplate(t.Context(), lock, DefaultAtespace, DefaultTemplate, derived, img, time.Time{}, true, nil)
		if err != nil || wait != recreateWaitOnly || waitUID != "failed-uid" || dl.IsZero() {
			t.Fatalf("got (dl=%v, wait=%v, uid=%q, err=%v), want recreateWaitOnly for failed-uid", dl, wait, waitUID, err)
		}
		if lock.keptUID != "failed-uid" {
			t.Errorf("keptUID = %q, want failed-uid", lock.keptUID)
		}
		if dels, _ := ctrl.TemplateCalls(); dels != 0 {
			t.Errorf("deletes = %d, want 0", dels)
		}
		if !strings.Contains(logs.String(), "tags use it") {
			t.Errorf("logs = %q, want 'tags use it'", logs.String())
		}
	})

	t.Run("caller cancel during ListAllTags leaves keptUID unset", func(t *testing.T) {
		srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(t, false)
		ctx, cancel := context.WithCancel(t.Context())
		ctrl.OnListTags = func(context.Context, *ateapipb.ListTagsRequest) error {
			cancel()
			return status.Error(codes.Canceled, "canceled")
		}
		lock := srv.imageTemplates.get(DefaultAtespace, derived)
		lock.mu.Lock()
		defer lock.mu.Unlock()
		_, _, _, err := srv.recreateFailedImageTemplate(ctx, lock, DefaultAtespace, DefaultTemplate, derived, img, time.Time{}, false, nil)
		if status.Code(err) != codes.Canceled {
			t.Fatalf("err = %v, want Canceled", err)
		}
		if lock.keptUID != "" {
			t.Errorf("keptUID = %q, want empty", lock.keptUID)
		}
	})
}

// TestSN5TemplateRecoveryFallsBackToAtespaceOnPermissionDenied checks SN-5
// fallback from global ListAllTags to ListTags(atespace) on PermissionDenied.
func TestSN5TemplateRecoveryFallsBackToAtespaceOnPermissionDenied(t *testing.T) {
	t.Run("fallback finds tag and keeps template", func(t *testing.T) {
		logs := captureSlog(t)
		srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(t, false)
		ctrl.AddTag(recoveryTag(DefaultAtespace, "snap-1", "src", "failed-uid", ateapipb.TagScope_TAG_SCOPE_ATESPACE))
		var seen []string
		ctrl.OnListTags = func(_ context.Context, req *ateapipb.ListTagsRequest) error {
			seen = append(seen, req.GetAtespace())
			if req.GetAtespace() == "" {
				return status.Error(codes.PermissionDenied, "no global viewer")
			}
			return nil
		}
		if _, err := srv.EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: img}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(seen, []string{"", DefaultAtespace}) {
			t.Errorf("ListTags atespaces = %v, want [\"\" %q]", seen, DefaultAtespace)
		}
		if dels, _ := ctrl.TemplateCalls(); dels != 0 || ctrl.Template(DefaultAtespace, derived).GetMetadata().GetUid() != "failed-uid" {
			t.Errorf("template was not kept (dels=%d)", dels)
		}
		if !strings.Contains(logs.String(), "tags use it") {
			t.Errorf("logs = %q, want 'tags use it'", logs.String())
		}
	})

	t.Run("fallback finds no tag in atespace and recreates", func(t *testing.T) {
		srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(t, false)
		ctrl.AddTag(recoveryTag("other-space", "snap-other", "src", "failed-uid", ateapipb.TagScope_TAG_SCOPE_ATESPACE))
		var seen []string
		ctrl.OnListTags = func(_ context.Context, req *ateapipb.ListTagsRequest) error {
			seen = append(seen, req.GetAtespace())
			if req.GetAtespace() == "" {
				return status.Error(codes.PermissionDenied, "no global viewer")
			}
			return nil
		}
		if _, err := srv.EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: img}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(seen, []string{"", DefaultAtespace}) {
			t.Errorf("ListTags atespaces = %v, want [\"\" %q]", seen, DefaultAtespace)
		}
		dels, creates := ctrl.TemplateCalls()
		if dels != 1 || creates != 1 || ctrl.Template(DefaultAtespace, derived).GetMetadata().GetUid() == "failed-uid" {
			t.Errorf("dels=%d creates=%d, want recreated", dels, creates)
		}
	})

	t.Run("fallback failure keeps template and logs both errors", func(t *testing.T) {
		logs := captureSlog(t)
		srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(t, false)
		ctrl.OnListTags = func(_ context.Context, req *ateapipb.ListTagsRequest) error {
			if req.GetAtespace() == "" {
				return status.Error(codes.PermissionDenied, "no global viewer")
			}
			return status.Error(codes.Unavailable, "atespace list down")
		}
		if _, err := srv.EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: img}); err != nil {
			t.Fatal(err)
		}
		if dels, _ := ctrl.TemplateCalls(); dels != 0 || ctrl.Template(DefaultAtespace, derived).GetMetadata().GetUid() != "failed-uid" {
			t.Errorf("template was not kept (dels=%d)", dels)
		}
		if ctrl.TagLists() != 2 {
			t.Errorf("tagLists = %d, want 2", ctrl.TagLists())
		}
		got := logs.String()
		if !strings.Contains(got, "no global viewer") || !strings.Contains(got, "atespace list down") {
			t.Errorf("logs = %q, want both errors recorded", got)
		}
	})
}

// TestSN6BorrowerPredicateHandlesAsyncSuspendAndRevert checks SN-6: an actor
// borrows tagURI iff its highest-generation COMPLETED durable snapshot has
// owner SNAPSHOT_OWNER_TAG and durable_snapshot.object.snapshot_uri == tagURI.
func TestSN6BorrowerPredicateHandlesAsyncSuspendAndRevert(t *testing.T) {
	const (
		tagURI   = "gs://bucket/tags/t1/snapshot"
		otherURI = "gs://bucket/tags/t2/snapshot"
		actorURI = "gs://bucket/actors/a1/gen-2"
	)
	mk := func(gen int32, owner ateapipb.SnapshotOwner, state ateapipb.SnapshotStorageState, uri string) *ateapipb.Snapshot {
		return &ateapipb.Snapshot{
			Generation: gen,
			Owner:      owner,
			DurableSnapshot: &ateapipb.SnapshotStorage{
				State:  state,
				Object: &ateapipb.ObjectSnapshot{SnapshotUri: uri},
			},
		}
	}
	const (
		ownerTag   = ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG
		ownerActor = ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR
		completed  = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		pending    = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	)

	cases := []struct {
		name   string
		tagURI string
		snaps  []*ateapipb.Snapshot
		want   bool
	}{
		{"empty tagURI never matches empty actor URI", "", []*ateapipb.Snapshot{mk(1, ownerTag, completed, "")}, false},
		{"no snapshots", tagURI, nil, false},
		{"fresh clone gen 1 tag", tagURI, []*ateapipb.Snapshot{mk(1, ownerTag, completed, tagURI)}, true},
		{"clone of different tag", tagURI, []*ateapipb.Snapshot{mk(1, ownerTag, completed, otherURI)}, false},
		{"async local suspend pending gen 2", tagURI, []*ateapipb.Snapshot{
			mk(1, ownerTag, completed, tagURI),
			mk(2, ownerActor, pending, actorURI),
		}, true},
		{"revert dropped pending gen 2 back to gen 1 tag", tagURI, []*ateapipb.Snapshot{
			mk(1, ownerTag, completed, tagURI),
		}, true},
		{"gen 2 actor completed before pruning gen 1", tagURI, []*ateapipb.Snapshot{
			mk(1, ownerTag, completed, tagURI),
			mk(2, ownerActor, completed, actorURI),
		}, false},
		{"gen 2 actor completed listed before gen 1", tagURI, []*ateapipb.Snapshot{
			mk(2, ownerActor, completed, actorURI),
			mk(1, ownerTag, completed, tagURI),
		}, false},
		{"gen 2 actor completed plus gen 3 pending", tagURI, []*ateapipb.Snapshot{
			mk(1, ownerTag, completed, tagURI),
			mk(2, ownerActor, completed, actorURI),
			mk(3, ownerActor, pending, "gs://bucket/actors/a1/gen-3"),
		}, false},
		{"revert back to completed gen 2 actor", tagURI, []*ateapipb.Snapshot{
			mk(2, ownerActor, completed, actorURI),
		}, false},
		{"actor owner with matching URI", tagURI, []*ateapipb.Snapshot{mk(1, ownerActor, completed, tagURI)}, false},
		{"only pending tag snapshot", tagURI, []*ateapipb.Snapshot{mk(1, ownerTag, pending, tagURI)}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := &ateapipb.Actor{Status: &ateapipb.ActorStatus{Snapshots: tc.snaps}}
			if got := actorBorrowsTag(a, tc.tagURI); got != tc.want {
				t.Errorf("actorBorrowsTag = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCreateSnapshotEvictsAwakeCache(t *testing.T) {
	ctrl := fakecontrol.New()
	ctrl.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: DefaultAtespace, Name: DefaultTemplate, Uid: "tmpl-uid-1"},
	})
	srv := New(ate.NewControlClient(ctrl.Client()), "", "")
	srv.ReactiveWake = true
	if _, err := srv.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatal(err)
	}
	key := DefaultAtespace + "/src"
	srv.awakeEnvs.Add(key)
	if !srv.awakeEnvs.Contains(key) {
		t.Fatal("expected src in awakeEnvs before CreateSnapshot")
	}
	if _, err := srv.CreateSnapshot(t.Context(), &ateenvv1alpha.CreateSnapshotRequest{
		Id: "snap-1", SourceEnvironmentId: "src",
	}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if srv.awakeEnvs.Contains(key) {
		t.Error("CreateSnapshot left suspended source in awakeEnvs")
	}
}
