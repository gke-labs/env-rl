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
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/snapstore"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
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

type recoveryHookClient struct {
	ateapipb.ControlClient
	mu                sync.Mutex
	listTagsAtespaces []string
	onListActors      func(context.Context, *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error)
	onListTags        func(context.Context, *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error)
}

func (c *recoveryHookClient) ListActors(ctx context.Context, req *ateapipb.ListActorsRequest, opts ...grpc.CallOption) (*ateapipb.ListActorsResponse, error) {
	if c.onListActors != nil {
		return c.onListActors(ctx, req)
	}
	return c.ControlClient.ListActors(ctx, req, opts...)
}

func (c *recoveryHookClient) ListTags(ctx context.Context, req *ateapipb.ListTagsRequest, opts ...grpc.CallOption) (*ateapipb.ListTagsResponse, error) {
	c.mu.Lock()
	c.listTagsAtespaces = append(c.listTagsAtespaces, req.GetAtespace())
	c.mu.Unlock()
	if c.onListTags != nil {
		return c.onListTags(ctx, req)
	}
	return c.ControlClient.ListTags(ctx, req, opts...)
}

func (c *recoveryHookClient) seenListTags() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.listTagsAtespaces)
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
		dl, wait, waitUID, _, err := srv.recreateFailedImageTemplate(t.Context(), lock, DefaultAtespace, DefaultTemplate, derived, img, time.Time{}, true, nil)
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
		_, _, _, _, err := srv.recreateFailedImageTemplate(ctx, lock, DefaultAtespace, DefaultTemplate, derived, img, time.Time{}, false, nil)
		if status.Code(err) != codes.Canceled {
			t.Fatalf("err = %v, want Canceled", err)
		}
		if lock.keptUID != "" {
			t.Errorf("keptUID = %q, want empty", lock.keptUID)
		}
	})

	t.Run("tag cloned suspended and deleted during ListActors kept by first tag read", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			logs := captureSlog(bt)
			_, ctrl, derived, img := newFailedTemplateRecoveryFixture(bt, false)
			tag := recoveryTag(DefaultAtespace, "snap-1", "src", "failed-uid", ateapipb.TagScope_TAG_SCOPE_ATESPACE)
			tag.Status.Snapshot = &ateapipb.Snapshot{
				Generation:       1,
				Owner:            ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG,
				ActorTemplateUid: "failed-uid",
				DurableSnapshot: &ateapipb.SnapshotStorage{
					State:  ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
					Object: &ateapipb.ObjectSnapshot{SnapshotUri: "gs://b/snap-1"},
				},
			}
			ctrl.AddTag(tag)
			raw := ctrl.Client()
			hook := &recoveryHookClient{
				ControlClient: raw,
				onListActors: func(ctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error) {
					resp, err := raw.ListActors(ctx, req)
					if err != nil {
						return nil, err
					}
					if _, err := raw.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
						Metadata:      &ateapipb.ResourceMetadata{Atespace: DefaultAtespace, Name: "clone"},
						ActorTemplate: &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: derived},
						SourceTag:     &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: "snap-1"},
					}}); err != nil {
						return nil, err
					}
					if _, err := raw.SuspendActor(ctx, &ateapipb.SuspendActorRequest{
						Actor:   &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: "clone"},
						Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
					}); err != nil {
						return nil, err
					}
					if _, err := raw.DeleteTag(ctx, &ateapipb.DeleteTagRequest{
						Tag: &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: "snap-1"},
					}); err != nil {
						return nil, err
					}
					return resp, nil
				},
			}
			srv := New(ate.NewControlClient(hook), "", "")
			if _, err := srv.EnsureImageTemplate(bt.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: img}); err != nil {
				bt.Fatalf("EnsureImageTemplate: %v", err)
			}
			if dels, creates := ctrl.TemplateCalls(); dels != 0 || creates != 0 || ctrl.Template(DefaultAtespace, derived).GetMetadata().GetUid() != "failed-uid" {
				bt.Errorf("dels=%d creates=%d, want kept", dels, creates)
			}
			if ctrl.ListCalls() != 0 || !slices.Equal(hook.seenListTags(), []string{""}) {
				bt.Errorf("listCalls=%d listTags=%v, want 0 and [\"\"]", ctrl.ListCalls(), hook.seenListTags())
			}
			if !strings.Contains(logs.String(), "tags use it") {
				bt.Errorf("logs = %q, want 'tags use it'", logs.String())
			}
		})
	})

	t.Run("actor snapshotted and deleted before ListActors kept by second tag read", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			logs := captureSlog(bt)
			_, ctrl, derived, img := newFailedTemplateRecoveryFixture(bt, false)
			raw := ctrl.Client()
			srcRef := &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: "src"}
			if _, err := raw.CreateActor(bt.Context(), &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
				Metadata:      &ateapipb.ResourceMetadata{Atespace: DefaultAtespace, Name: "src"},
				ActorTemplate: &ateapipb.ObjectRef{Atespace: DefaultAtespace, Name: derived},
			}}); err != nil {
				bt.Fatal(err)
			}
			hook := &recoveryHookClient{
				ControlClient: raw,
				onListActors: func(ctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error) {
					if _, err := raw.SuspendActor(ctx, &ateapipb.SuspendActorRequest{
						Actor:   srcRef,
						Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
					}); err != nil {
						return nil, err
					}
					if _, err := raw.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
						Metadata:    &ateapipb.ResourceMetadata{Atespace: DefaultAtespace, Name: "snap-1"},
						Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
						SourceActor: srcRef,
					}}); err != nil {
						return nil, err
					}
					if _, err := raw.DeleteActor(ctx, &ateapipb.DeleteActorRequest{Actor: srcRef}); err != nil {
						return nil, err
					}
					return raw.ListActors(ctx, req)
				},
			}
			srv := New(ate.NewControlClient(hook), "", "")
			if _, err := srv.EnsureImageTemplate(bt.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: img}); err != nil {
				bt.Fatalf("EnsureImageTemplate: %v", err)
			}
			if dels, creates := ctrl.TemplateCalls(); dels != 0 || creates != 0 || ctrl.Template(DefaultAtespace, derived).GetMetadata().GetUid() != "failed-uid" {
				bt.Errorf("dels=%d creates=%d, want kept", dels, creates)
			}
			if got := hook.seenListTags(); !slices.Equal(got, []string{"", ""}) {
				bt.Errorf("listTags = %v, want two global reads", got)
			}
			if !strings.Contains(logs.String(), "tags use it") {
				bt.Errorf("logs = %q, want 'tags use it'", logs.String())
			}
		})
	})

	t.Run("deleting template stalled ListAllTags bounded at deleteDeadline", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(bt, true)
			wantDL := time.Now().Add(templateRecreateTimeout)
			ctrl.OnListTags = func(ctx context.Context, _ *ateapipb.ListTagsRequest) error {
				<-ctx.Done()
				return status.FromContextError(ctx.Err()).Err()
			}
			lock := srv.imageTemplates.get(DefaultAtespace, derived)
			lock.mu.Lock()
			defer lock.mu.Unlock()
			dl, wait, waitUID, _, err := srv.recreateFailedImageTemplate(bt.Context(), lock, DefaultAtespace, DefaultTemplate, derived, img, time.Time{}, true, nil)
			if err != nil || wait != recreateWaitOnly || waitUID != "failed-uid" || !dl.Equal(wantDL) {
				bt.Fatalf("got (dl=%v, wait=%v, uid=%q, err=%v), want recreateWaitOnly at %v", dl, wait, waitUID, err, wantDL)
			}
			if !time.Now().Equal(wantDL) {
				bt.Errorf("now = %v, want %v", time.Now(), wantDL)
			}
			if lock.keptUID != "failed-uid" {
				bt.Errorf("keptUID = %q, want failed-uid", lock.keptUID)
			}
			if dels, _ := ctrl.TemplateCalls(); dels != 0 {
				bt.Errorf("deletes = %d, want 0", dels)
			}
		})
	})

	t.Run("deleting template Unavailable ListAllTags returns recreateWaitOnly", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(bt, true)
			ctrl.OnListTags = func(context.Context, *ateapipb.ListTagsRequest) error {
				return status.Error(codes.Unavailable, "api down")
			}
			lock := srv.imageTemplates.get(DefaultAtespace, derived)
			lock.mu.Lock()
			defer lock.mu.Unlock()
			dl, wait, waitUID, _, err := srv.recreateFailedImageTemplate(bt.Context(), lock, DefaultAtespace, DefaultTemplate, derived, img, time.Time{}, true, nil)
			if err != nil || wait != recreateWaitOnly || waitUID != "failed-uid" || dl.IsZero() {
				bt.Fatalf("got (dl=%v, wait=%v, uid=%q, err=%v), want recreateWaitOnly for failed-uid", dl, wait, waitUID, err)
			}
			if lock.keptUID != "failed-uid" || ctrl.TagLists() != 1 {
				bt.Errorf("keptUID=%q tagLists=%d, want failed-uid and 1", lock.keptUID, ctrl.TagLists())
			}
			if dels, _ := ctrl.TemplateCalls(); dels != 0 {
				bt.Errorf("deletes = %d, want 0", dels)
			}
		})
	})

	t.Run("deleting template first ListTags finishing at deleteDeadline skips ListActors", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, derived, img := newFailedTemplateRecoveryFixture(bt, true)
			wantDL := time.Now().Add(5 * time.Second)
			ctrl.OnListTags = func(context.Context, *ateapipb.ListTagsRequest) error {
				time.Sleep(time.Until(wantDL))
				return nil
			}
			lock := srv.imageTemplates.get(DefaultAtespace, derived)
			lock.mu.Lock()
			defer lock.mu.Unlock()
			dl, wait, _, _, err := srv.recreateFailedImageTemplate(bt.Context(), lock, DefaultAtespace, DefaultTemplate, derived, img, wantDL, true, nil)
			if status.Code(err) != codes.Unavailable || wait != recreateNoWait || !dl.Equal(wantDL) {
				bt.Fatalf("got (dl=%v, wait=%v, err=%v), want Unavailable at %v", dl, wait, err, wantDL)
			}
			if ctrl.ListCalls() != 0 || ctrl.TagLists() != 1 || lock.keptUID != "" {
				bt.Errorf("listCalls=%d tagLists=%d keptUID=%q, want 0, 1, empty", ctrl.ListCalls(), ctrl.TagLists(), lock.keptUID)
			}
		})
	})

	t.Run("deleting template ListActors finishing at deleteDeadline skips second ListTags", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			_, ctrl, derived, img := newFailedTemplateRecoveryFixture(bt, true)
			wantDL := time.Now().Add(5 * time.Second)
			hook := &recoveryHookClient{
				ControlClient: ctrl.Client(),
				onListActors: func(context.Context, *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error) {
					time.Sleep(time.Until(wantDL))
					return &ateapipb.ListActorsResponse{}, nil
				},
			}
			srv := New(ate.NewControlClient(hook), "", "")
			lock := srv.imageTemplates.get(DefaultAtespace, derived)
			lock.mu.Lock()
			defer lock.mu.Unlock()
			dl, wait, _, _, err := srv.recreateFailedImageTemplate(bt.Context(), lock, DefaultAtespace, DefaultTemplate, derived, img, wantDL, true, nil)
			if status.Code(err) != codes.Unavailable || wait != recreateNoWait || !dl.Equal(wantDL) {
				bt.Fatalf("got (dl=%v, wait=%v, err=%v), want Unavailable at %v", dl, wait, err, wantDL)
			}
			if got := hook.seenListTags(); len(got) != 1 || lock.keptUID != "" {
				bt.Errorf("listTags=%v keptUID=%q, want 1 call and empty keptUID", got, lock.keptUID)
			}
			if dels, _ := ctrl.TemplateCalls(); dels != 0 {
				bt.Errorf("deletes = %d, want 0", dels)
			}
		})
	})

	t.Run("deleting template ListActors finishing at deleteDeadline with gc=failed", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			start := time.Now()
			old := timestamppb.New(start.Add(-2 * failedTemplateRecreateAfter))
			tmpl := makeTG8Derived(bt, h.ctrl, "failed-uid", tg8RootfsImage, true, 2*failedTemplateRecreateAfter)
			tmpl.Metadata.CreateTime = old
			tmpl.Metadata.DeleteTime = old
			h.ctrl.AddTemplate(tmpl)

			wantDL := start.Add(5 * time.Second)
			hook := &recoveryHookClient{
				ControlClient: h.ctrl.Client(),
				onListActors: func(context.Context, *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error) {
					failedCM := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "failed-uid", start.Add(-48*time.Hour), envstore.TemplateGCFailed, start, 5))
					h.events.Add(failedCM)
					time.Sleep(time.Until(wantDL))
					synctest.Wait()
					return &ateapipb.ListActorsResponse{}, nil
				},
			}
			srv := New(ate.NewControlClient(hook), "127.0.0.1:1", "")
			srv.TemplateStore = h.store
			srv.TemplateGCIdle = time.Hour
			srv.Metrics = h.metrics
			cfg, ok, err := srv.templateGCConfig()
			if err != nil || !ok {
				bt.Fatalf("templateGCConfig: ok=%v err=%v", ok, err)
			}
			gc := &recreateGC{cfg: cfg, expectedUID: "failed-uid"}
			lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.Lock()
			defer lock.mu.Unlock()
			dl, wait, _, _, err := srv.recreateFailedImageTemplate(bt.Context(), lock, tg8Atespace, tg8Base, tg8Derived, tg8RootfsImage, wantDL, true, gc)
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tg4RecordName) || wait != recreateNoWait || !dl.Equal(wantDL) {
				bt.Fatalf("got (dl=%v, wait=%v, err=%v), want FailedPrecondition naming %s at %v", dl, wait, err, tg4RecordName, wantDL)
			}
			if got := hook.seenListTags(); len(got) != 1 || lock.keptUID != "" {
				bt.Errorf("listTags=%v keptUID=%q, want 1 call and empty keptUID", got, lock.keptUID)
			}
			if dels, _ := h.ctrl.TemplateCalls(); dels != 0 {
				bt.Errorf("deletes = %d, want 0", dels)
			}
		})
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
		if want := []string{"", DefaultAtespace, "", DefaultAtespace}; !slices.Equal(seen, want) {
			t.Errorf("ListTags atespaces = %v, want %v", seen, want)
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

	t.Run("PermissionDenied at deleteDeadline skips fallback", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			logs := captureSlog(bt)
			_, ctrl, derived, img := newFailedTemplateRecoveryFixture(bt, true)
			wantDL := time.Now().Add(5 * time.Second)
			hook := &recoveryHookClient{
				ControlClient: ctrl.Client(),
				onListTags: func(context.Context, *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error) {
					time.Sleep(time.Until(wantDL))
					return nil, status.Error(codes.PermissionDenied, "no global viewer")
				},
			}
			srv := New(ate.NewControlClient(hook), "", "")
			lock := srv.imageTemplates.get(DefaultAtespace, derived)
			lock.mu.Lock()
			defer lock.mu.Unlock()
			dl, wait, waitUID, _, err := srv.recreateFailedImageTemplate(bt.Context(), lock, DefaultAtespace, DefaultTemplate, derived, img, wantDL, true, nil)
			if err != nil || wait != recreateWaitOnly || waitUID != "failed-uid" || !dl.Equal(wantDL) {
				bt.Fatalf("got (dl=%v, wait=%v, uid=%q, err=%v), want recreateWaitOnly at %v", dl, wait, waitUID, err, wantDL)
			}
			if got := hook.seenListTags(); !slices.Equal(got, []string{""}) {
				bt.Errorf("ListTags calls = %v, want [\"\"] (no fallback at deadline)", got)
			}
			if lock.keptUID != "failed-uid" {
				bt.Errorf("keptUID = %q, want failed-uid", lock.keptUID)
			}
			if dels, _ := ctrl.TemplateCalls(); dels != 0 {
				bt.Errorf("deletes = %d, want 0", dels)
			}
			if got := logs.String(); !strings.Contains(got, "no global viewer") || !strings.Contains(got, "context deadline exceeded") {
				bt.Errorf("logs = %q, want global error and deadline exceeded", got)
			}
		})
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

// TestSN2CreateFromSnapshotDeletingTemplateWithGC checks SN-2 when
// TemplateGCIdle is positive: CreateEnvironment(source_snapshot) rejects a
// tracked template with delete_time set immediately with FailedPrecondition,
// without entering useDirectTemplate's 30-second wait or calling CreateActor.
func TestSN2CreateFromSnapshotDeletingTemplateWithGC(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		now := time.Now()
		rec := makeTG4RecordCM(tg8Atespace, tg8Derived, "tmpl-uid-del", now.Add(-time.Minute), "", time.Time{}, 0)
		h := newTG4Harness(bt, false, rec)
		h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "tmpl-uid-del", tg8RootfsImage, true, 0))
		tag := recoveryTag(tg8Atespace, "snap-del", "src", "tmpl-uid-del", ateapipb.TagScope_TAG_SCOPE_ATESPACE)
		tag.Status.Snapshot = &ateapipb.Snapshot{
			Generation:       1,
			Owner:            ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG,
			ActorTemplateUid: "tmpl-uid-del",
			DurableSnapshot: &ateapipb.SnapshotStorage{
				State:  ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
				Object: &ateapipb.ObjectSnapshot{SnapshotUri: "gs://b/snap-del"},
			},
		}
		h.ctrl.AddTag(tag)

		start := time.Now()
		_, err := h.srv.CreateEnvironment(bt.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "clone", Atespace: tg8Atespace, SourceSnapshot: "snap-del",
		})
		if status.Code(err) != codes.FailedPrecondition ||
			!strings.Contains(err.Error(), "snap-del") ||
			!strings.Contains(err.Error(), tg8Derived) ||
			!strings.Contains(err.Error(), "tmpl-uid-del") {
			bt.Fatalf("err = %v, want FailedPrecondition naming snap-del, %s, and tmpl-uid-del", err, tg8Derived)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			bt.Errorf("elapsed = %v, want 0 (no wait)", elapsed)
		}
		if h.ctrl.Creates() != 0 {
			bt.Errorf("creates = %d, want 0", h.ctrl.Creates())
		}
	})
}

// TestCreateSnapshotEvictsAwakeCache checks SN-1 and WF-12: CreateSnapshot
// suspends the source locally and evicts it from the reactive-wake cache.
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

// TestSN7ForkPrepWaiterCancelAfterSiblingSuccessRecordsTag checks SN-7 and
// AE-45 when a coalesced sibling already succeeded and released, and the last
// remaining copyHolder exits waitForForkPrep via ctx.Done() after prepDone.
func TestSN7ForkPrepWaiterCancelAfterSiblingSuccessRecordsTag(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		ctx, cancel := context.WithCancel(bt.Context())
		defer cancel()
		maps := newTG4Maps()
		store := snapstore.New(maps, tg8Atespace)
		if err := store.Run(ctx, 5*time.Second); err != nil {
			bt.Fatal(err)
		}
		ctrl := fakecontrol.New()
		srv := New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
		srv.SnapshotStore = store

		prep := &forkPrep{
			key:          forkSourceKey{atespace: tg8Atespace, id: "src"},
			done:         make(chan struct{}), // kept open so select deterministically takes ctx.Done()
			cancelPrep:   func() {},
			tagName:      "fork-0123456789abcdef",
			tagUID:       "tag-uid-1",
			templateUID:  "tmpl-uid-1",
			prepWaiters:  1,
			copyHolders:  1,
			prepDone:     true,
			keepTag:      true,
			recordTag:    true,
			templateName: DefaultTemplate,
		}
		canceled, stop := context.WithCancel(ctx)
		stop()
		_, err := srv.waitForForkPrep(canceled, prep)
		if status.Code(err) != codes.Canceled {
			bt.Fatalf("waitForForkPrep err = %v, want Canceled", err)
		}
		synctest.Wait()
		if ctrl.TagDeletes() != 0 {
			bt.Fatalf("tagDeletes = %d, want 0", ctrl.TagDeletes())
		}
		rec, ok, err := store.Get(tg8Atespace, prep.tagName)
		if err != nil || !ok {
			bt.Fatalf("store.Get = (%+v, %v, %v), want recorded fork tag", rec, ok, err)
		}
		if rec.UID != "tag-uid-1" || rec.Origin != snapstore.OriginFork || !rec.GCWhenUnreferenced ||
			rec.SourceEnvID != "src" || rec.TemplateName != DefaultTemplate || rec.TemplateUID != "tmpl-uid-1" ||
			rec.DeletingSince.IsZero() {
			bt.Errorf("unexpected fork tag record: %+v", rec)
		}
		cancel()
		synctest.Wait()
	})
}

type nilCreateTimeTagClient struct {
	ateapipb.ControlClient
}

func (c nilCreateTimeTagClient) CreateTag(ctx context.Context, req *ateapipb.CreateTagRequest, opts ...grpc.CallOption) (*ateapipb.Tag, error) {
	tag, err := c.ControlClient.CreateTag(ctx, req, opts...)
	if err != nil {
		return nil, err
	}
	tag.Metadata.CreateTime = nil
	return tag, nil
}

// TestSN10SnapshotExpireTimeRejectsZero checks SN-10 when a year-0000 clock
// plus a positive TTL lands on 0001-01-01T00:00:00Z (time.Time's zero value),
// plus expiry ordering rotation and rate-limiter deadline error matching.
func TestSN10SnapshotExpireTimeRejectsZero(t *testing.T) {
	yearZero := time.Date(0, 12, 31, 23, 59, 59, 0, time.UTC)
	if _, err := snapshotExpireTime("time_to_live", yearZero, time.Second); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("snapshotExpireTime(zero) = %v, want InvalidArgument", err)
	}
	got, err := snapshotExpireTime("time_to_live", yearZero, time.Second+time.Nanosecond)
	if err != nil || !got.Equal(time.Date(1, 1, 1, 0, 0, 0, 1, time.UTC)) {
		t.Fatalf("snapshotExpireTime(1ns) = (%v, %v), want 0001-01-01T00:00:00.000000001Z", got, err)
	}

	synctest.Test(t, func(bt *testing.T) {
		ctx, cancel := context.WithCancel(bt.Context())
		defer cancel()
		maps := newTG4Maps()
		store := snapstore.New(maps, tg8Atespace)
		if err := store.Run(ctx, 5*time.Second); err != nil {
			bt.Fatal(err)
		}
		ctrl := fakecontrol.New()
		ctrl.AddTemplate(&ateapipb.ActorTemplate{
			Metadata: &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: DefaultTemplate, Uid: "tmpl-uid-1"},
		})
		srv := New(ate.NewControlClient(nilCreateTimeTagClient{ctrl.Client()}), "127.0.0.1:1", "")
		srv.SnapshotStore = store
		srv.now = func() time.Time { return yearZero }
		bt.Cleanup(srv.Close)

		if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "src", Atespace: tg8Atespace,
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "zero-exp", Atespace: tg8Atespace, SourceEnvironmentId: "src",
			TimeToLive: durationpb.New(time.Second),
		}); status.Code(err) != codes.InvalidArgument {
			bt.Fatalf("CreateSnapshot(zero expire) = %v, want InvalidArgument", err)
		}
		if ctrl.Tag(tg8Atespace, "zero-exp") != nil {
			bt.Errorf("zero-exp tag was not rolled back")
		}
		if _, found, err := store.Read(ctx, tg8Atespace, "zero-exp"); err != nil || found {
			bt.Errorf("zero-exp store.Read = (%v, %v), want (false, nil)", found, err)
		}
		if _, err := srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "any", Atespace: tg8Atespace, TimeToLive: durationpb.New(time.Second),
		}); status.Code(err) != codes.InvalidArgument {
			bt.Fatalf("SetSnapshotTimeToLive(zero expire) = %v, want InvalidArgument", err)
		}
		cancel()
		synctest.Wait()
	})

	// orderExpiredSnapshots rotates atespaces across ticks and interleaves.
	in := []snapstore.Record{
		{Atespace: "aaa-ns", ID: "a1"},
		{Atespace: "aaa-ns", ID: "a2"},
		{Atespace: "zzz-ns", ID: "z1"},
	}
	o0 := orderExpiredSnapshots(in, 0, rand.New(rand.NewPCG(0, 1)))
	o1 := orderExpiredSnapshots(in, 1, rand.New(rand.NewPCG(1, 1)))
	if o0[0].Atespace != "aaa-ns" || o0[1].Atespace != "zzz-ns" || o0[2].Atespace != "aaa-ns" {
		t.Errorf("tick 0 order = %+v, want [aaa-ns zzz-ns aaa-ns]", o0)
	}
	if o1[0].Atespace != "zzz-ns" || o1[1].Atespace != "aaa-ns" || o1[2].Atespace != "aaa-ns" {
		t.Errorf("tick 1 order = %+v, want [zzz-ns aaa-ns aaa-ns]", o1)
	}

	// isRateLimitDeadlineErr matches only rate.Limiter deadline refusals.
	bare := errors.New("rate: Wait(n=1) would exceed context deadline")
	wrapped := fmt.Errorf("snapstore: reading x: client rate limiter Wait returned an error: %w", bare)
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{bare, true},
		{wrapped, true},
		{nil, false},
		{context.DeadlineExceeded, false},
		{errors.New("rate: Wait(n=200) exceeds limiter's burst 100"), false},
		{errors.New("etcd down"), false},
	} {
		if got := isRateLimitDeadlineErr(tc.err); got != tc.want {
			t.Errorf("isRateLimitDeadlineErr(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
