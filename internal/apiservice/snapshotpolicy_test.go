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
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/snapstore"
	"github.com/agent-substrate/env/internal/telemetry"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/flowcontrol"
)

const snapCompleted = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED

// manualWatchMaps replaces Watch with a buffered FakeWatcher so tests can keep
// a snapstore informer behind the API server and feed chosen objects on demand.
type manualWatchMaps struct {
	corev1client.ConfigMapInterface
	mu sync.Mutex
	fw *watch.FakeWatcher
}

func (m *manualWatchMaps) Watch(context.Context, metav1.ListOptions) (watch.Interface, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fw = watch.NewFakeWithChanSize(64, false)
	return m.fw, nil
}

func (m *manualWatchMaps) send(t *testing.T, cm *corev1.ConfigMap, exists bool) {
	t.Helper()
	m.mu.Lock()
	fw := m.fw
	m.mu.Unlock()
	if fw == nil || fw.IsStopped() {
		t.Fatal("manual watch is not active")
	}
	if exists {
		fw.Modify(cm)
	} else {
		fw.Add(cm)
	}
	synctest.Wait()
}

func newLateSnapHarness(t *testing.T, objects ...runtime.Object) (*snapHarness, func(atespace, id string)) {
	t.Helper()
	ctrl := fakecontrol.New()
	seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
	hook := &snapSweepHookClient{ControlClient: ctrl.Client()}
	kube := fake.NewSimpleClientset(objects...)
	likeTheAPIServer(kube)
	mw := &manualWatchMaps{ConfigMapInterface: ctxCheckingMaps{kube.CoreV1().ConfigMaps(snapTestNS)}}
	store := runSnapStoreOn(t, mw)
	srv := apiservice.New(ate.NewControlClient(hook), "127.0.0.1:1", "")
	srv.SnapshotStore = store
	t.Cleanup(srv.Close)
	feed := func(atespace, id string) {
		t.Helper()
		cm := trackerCM(kube, snapstore.ObjectName(atespace, id))
		if cm == nil {
			t.Fatalf("no ConfigMap for %s/%s to feed", atespace, id)
		}
		_, ok, _ := store.Get(atespace, id)
		mw.send(t, cm, ok)
	}
	return &snapHarness{ctrl: ctrl, hook: hook, kube: kube, store: store, srv: srv}, feed
}

func newBoundedSnapHarness(t *testing.T, objects ...runtime.Object) (*snapHarness, *hookConfigMaps) {
	t.Helper()
	ctrl := fakecontrol.New()
	seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
	hook := &snapSweepHookClient{ControlClient: ctrl.Client()}
	kube := fake.NewSimpleClientset(objects...)
	likeTheAPIServer(kube)
	hm := &hookConfigMaps{ConfigMapInterface: ctxCheckingMaps{kube.CoreV1().ConfigMaps(snapTestNS)}}
	store := runSnapStoreOn(t, hm)
	srv := apiservice.New(ate.NewControlClient(hook), "127.0.0.1:1", "")
	srv.SnapshotStore = store
	t.Cleanup(srv.Close)
	return &snapHarness{ctrl: ctrl, hook: hook, kube: kube, store: store, srv: srv}, hm
}

func snapshotIDs(snaps []*ateenvv1alpha.Snapshot) []string {
	out := make([]string, len(snaps))
	for i, s := range snaps {
		out[i] = s.GetId()
	}
	return out
}

func createSrcEnv(t *testing.T, srv *apiservice.Server, atespace, id string) {
	t.Helper()
	if _, err := srv.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id: id, Atespace: atespace,
	}); err != nil {
		t.Fatalf("CreateEnvironment(%s/%s): %v", atespace, id, err)
	}
}

func makeConflictErr(name string) error {
	return apierrors.NewConflict(configMapsGVR.GroupResource(), name, errors.New("modified"))
}

// TestSN9SnapshotLabelsAndSelectorPaging checks SN-9: EM-4 label limits, EM-3
// no ConfigMap when empty, immediate return and informer lag, sorted selector
// paging (EM-G) with zero Kubernetes API calls, orphan/golden/scope/fork-*
// filtering, metadata-write rollback and EM-14 ExistsError handling, and
// preservation of labels and expire_time across DeleteSnapshot and
// recordForkTag.
func TestSN9SnapshotLabelsAndSelectorPaging(t *testing.T) {
	t.Run("limits_empty_and_immediate_return", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, feed := newLateSnapHarness(bt)
			ctx := bt.Context()
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			// EM-4 limits rejected before any Substrate call.
			tooMany := make(map[string]string, apiservice.MaxLabels+1)
			for i := range apiservice.MaxLabels + 1 {
				tooMany[fmt.Sprintf("k%d", i)] = "v"
			}
			beforeTmpl := h.ctrl.ListTemplateCalls()
			for name, bad := range map[string]map[string]string{
				"too many":      tooMany,
				"empty key":     {"": "v"},
				"long key":      {strings.Repeat("k", apiservice.MaxLabelKeyBytes+1): "v"},
				"non-ascii key": {"k\x01": "v"},
				"long value":    {"k": strings.Repeat("v", apiservice.MaxLabelValueBytes+1)},
				"invalid utf8":  {"k": string([]byte{0xff})},
			} {
				if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "bad", SourceEnvironmentId: "src", Labels: bad,
				}); status.Code(err) != codes.InvalidArgument {
					bt.Errorf("CreateSnapshot(%s) = %v, want InvalidArgument", name, err)
				}
				if _, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
					LabelSelector: bad,
				}); status.Code(err) != codes.InvalidArgument {
					bt.Errorf("ListSnapshots(%s) = %v, want InvalidArgument", name, err)
				}
			}
			if h.ctrl.ListTemplateCalls() != beforeTmpl || h.ctrl.TagCreates() != 0 {
				bt.Fatalf("invalid labels hit Substrate: tmpl=%d creates=%d", h.ctrl.ListTemplateCalls()-beforeTmpl, h.ctrl.TagCreates())
			}

			// EM-3: no labels and zero/unset TTL write no ConfigMap.
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "plain", SourceEnvironmentId: "src", Labels: map[string]string{}, TimeToLive: durationpb.New(0),
			}); err != nil {
				bt.Fatal(err)
			}
			if n := trackerSnapCount(bt, h.kube); n != 0 {
				bt.Fatalf("plain snapshot wrote %d ConfigMaps, want 0", n)
			}

			// EM-D: CreateSnapshot returns written labels at once while a late
			// informer still omits them on GetSnapshot/ListSnapshots until fed.
			want := map[string]string{"run": "r1", "empty": "", "utf8": "ok-✓"}
			resp, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "labeled", SourceEnvironmentId: "src", Labels: want,
			})
			if err != nil {
				bt.Fatal(err)
			}
			if !maps.Equal(resp.GetSnapshot().GetLabels(), want) {
				bt.Fatalf("CreateSnapshot labels = %v, want %v", resp.GetSnapshot().GetLabels(), want)
			}
			gotBefore, err := h.srv.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "labeled"})
			if err != nil || len(gotBefore.GetSnapshot().GetLabels()) != 0 {
				bt.Fatalf("GetSnapshot before feed = (%v, %v), want empty labels", gotBefore, err)
			}
			feed(snapTestNS, "labeled")
			gotAfter, err := h.srv.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "labeled"})
			if err != nil || !maps.Equal(gotAfter.GetSnapshot().GetLabels(), want) {
				bt.Fatalf("GetSnapshot after feed = (%v, %v), want %v", gotAfter, err, want)
			}
			// Unfiltered ListSnapshots also attaches labels.
			list, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{})
			if err != nil {
				bt.Fatal(err)
			}
			var sawLabeled bool
			for _, s := range list.GetSnapshots() {
				if s.GetId() == "labeled" {
					sawLabeled = maps.Equal(s.GetLabels(), want)
				}
			}
			if !sawLabeled {
				bt.Errorf("unfiltered ListSnapshots missed labels: %+v", list.GetSnapshots())
			}
			assertNoGetOrPatch(bt, h.kube)
		})
	})

	t.Run("selector_paging_filtering_and_zero_k8s_calls", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, _ := newBoundedSnapHarness(bt)
			ctx := bt.Context()
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			// Valid snapshots: a-live (with empty=""), z-del (deleting + TTL).
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "a-live", SourceEnvironmentId: "src", Labels: map[string]string{"run": "r1", "empty": ""},
			}); err != nil {
				bt.Fatal(err)
			}
			zResp, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "z-del", SourceEnvironmentId: "src",
				Labels:     map[string]string{"run": "r1"},
				TimeToLive: durationpb.New(time.Hour),
			})
			if err != nil {
				bt.Fatal(err)
			}
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "z-del"}); err != nil {
				bt.Fatal(err)
			}

			// Seed: b-missing (NotFound), c-mismatch (wrong UID), d-emptyuid,
			// fork-1 (internal), g-golden (golden), p-pub (published), corrupt.
			h.ctrl.AddTag(makeTag(snapTestNS, "c-mismatch", "uid-new", "src", "tmpl-uid-1", snapCompleted, "gs://b/c"))
			h.ctrl.AddTag(makeTag(snapTestNS, "d-emptyuid", "", "src", "tmpl-uid-1", snapCompleted, "gs://b/d"))
			h.ctrl.AddTag(makeTag(snapTestNS, "fork-1", "uid-fork", "src", "tmpl-uid-1", snapCompleted, "gs://b/f"))
			h.ctrl.AddTag(makeTag(snapTestNS, "g-golden", "uid-gold", "g-golden", "g-golden", snapCompleted, "gs://b/g"))
			pub := makeTag(snapTestNS, "p-pub", "uid-pub", "src", "tmpl-uid-1", snapCompleted, "gs://b/p")
			pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
			h.ctrl.AddTag(pub)
			h.ctrl.AddTag(makeTag(snapTestNS, "corrupt", "uid-corrupt", "src", "tmpl-uid-1", snapCompleted, "gs://b/x"))
			for _, rec := range []snapstore.Record{
				{Atespace: snapTestNS, ID: "b-missing", UID: "uid-b", Origin: snapstore.OriginUser, Labels: map[string]string{"run": "r1"}},
				{Atespace: snapTestNS, ID: "c-mismatch", UID: "uid-old", Origin: snapstore.OriginUser, Labels: map[string]string{"run": "r1"}},
				{Atespace: snapTestNS, ID: "d-emptyuid", UID: "uid-d", Origin: snapstore.OriginUser, Labels: map[string]string{"run": "r1"}},
				{Atespace: snapTestNS, ID: "fork-1", UID: "uid-fork", Origin: snapstore.OriginFork, Labels: map[string]string{"run": "r1"}},
				{Atespace: snapTestNS, ID: "g-golden", UID: "uid-gold", Origin: snapstore.OriginUser, Labels: map[string]string{"run": "r1"}},
				{Atespace: snapTestNS, ID: "p-pub", UID: "uid-pub", Origin: snapstore.OriginUser, Labels: map[string]string{"run": "r1"}},
			} {
				putCtx, cancel := context.WithTimeout(ctx, time.Second)
				err := h.store.Put(putCtx, rec)
				cancel()
				if err != nil {
					bt.Fatal(err)
				}
			}
			if _, err := h.kube.CoreV1().ConfigMaps(snapTestNS).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: snapstore.ObjectName(snapTestNS, "corrupt"), Namespace: snapTestNS,
					Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateActive},
				},
				Data: map[string]string{"uid": "uid-corrupt", "origin": "user", "labels": "{bad"},
			}, metav1.CreateOptions{}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()

			// Track GetTag calls to confirm fork-1 is skipped before slicing.
			raw := h.ctrl.Client()
			var (
				getMu   sync.Mutex
				getSeen []string
			)
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				getMu.Lock()
				getSeen = append(getSeen, req.GetTag().GetName())
				getMu.Unlock()
				return raw.GetTag(gctx, req)
			}

			k8sBefore := len(h.kube.Actions())
			// Without include_internal, sorted matches are:
			// [a-live, b-missing, c-mismatch, d-emptyuid, g-golden, p-pub, z-del].
			// Page size 2 yields: [a-live] next=b-missing, [] next=d-emptyuid,
			// [] next=p-pub, [z-del] next="".
			wantPages := []struct {
				ids  []string
				next string
			}{
				{[]string{"a-live"}, "b-missing"},
				{nil, "d-emptyuid"},
				{nil, "p-pub"},
				{[]string{"z-del"}, ""},
			}
			token := ""
			for i, wp := range wantPages {
				p, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
					LabelSelector: map[string]string{"run": "r1"},
					PageSize:      2,
					PageToken:     token,
				})
				if err != nil {
					bt.Fatalf("page %d: %v", i, err)
				}
				if !slices.Equal(snapshotIDs(p.GetSnapshots()), wp.ids) || p.GetNextPageToken() != wp.next {
					bt.Errorf("page %d = (%v, %q), want (%v, %q)", i, snapshotIDs(p.GetSnapshots()), p.GetNextPageToken(), wp.ids, wp.next)
				}
				token = p.GetNextPageToken()
			}
			if slices.Contains(getSeen, "fork-1") {
				bt.Errorf("fork-1 fetched via GetTag despite include_internal=false: %v", getSeen)
			}

			// Full page with include_internal=true calls ListActorTemplates once
			// and attaches DELETING status, labels, and expire_time on z-del.
			tmplBefore := h.ctrl.ListTemplateCalls()
			all, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector:   map[string]string{"run": "r1"},
				IncludeInternal: true,
				PageSize:        5000, // capped to 1000
			})
			if err != nil {
				bt.Fatal(err)
			}
			if got := snapshotIDs(all.GetSnapshots()); !slices.Equal(got, []string{"a-live", "fork-1", "z-del"}) {
				bt.Fatalf("all = %v, want [a-live fork-1 z-del]", got)
			}
			if got := h.ctrl.ListTemplateCalls() - tmplBefore; got != 1 {
				bt.Errorf("ListActorTemplates calls = %d, want 1", got)
			}
			z := all.GetSnapshots()[2]
			if z.GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING ||
				!maps.Equal(z.GetLabels(), map[string]string{"run": "r1"}) ||
				!z.GetExpireTime().AsTime().Equal(zResp.GetSnapshot().GetExpireTime().AsTime()) ||
				z.GetTemplate().GetName() != apiservice.DefaultTemplate {
				bt.Errorf("z-del = %+v", z)
			}

			// Empty-value selector distinguishes "" from absent; page_size 0 uses default.
			emptyMatch, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector: map[string]string{"run": "r1", "empty": ""},
			})
			if err != nil || !slices.Equal(snapshotIDs(emptyMatch.GetSnapshots()), []string{"a-live"}) {
				bt.Errorf("empty match = (%v, %v), want [a-live]", emptyMatch, err)
			}

			// Empty page with no kept tags skips ListActorTemplates.
			tmplBefore = h.ctrl.ListTemplateCalls()
			if _, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector: map[string]string{"run": "r1"}, PageSize: 2, PageToken: "b-missing",
			}); err != nil {
				bt.Fatal(err)
			}
			if h.ctrl.ListTemplateCalls() != tmplBefore {
				bt.Errorf("empty kept page called ListActorTemplates")
			}

			// Negative page_size and non-DNS / oversized page_token.
			if _, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector: map[string]string{"run": "r1"}, PageSize: -1,
			}); status.Code(err) != codes.InvalidArgument {
				bt.Errorf("page_size=-1: %v", err)
			}
			if _, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector: map[string]string{"run": "r1"}, PageToken: "Bad_Token",
			}); status.Code(err) != codes.InvalidArgument {
				bt.Errorf("Bad_Token: %v", err)
			}
			longTok := strings.Repeat("a", 80)
			if _, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector: map[string]string{"run": "r1"}, PageToken: longTok,
			}); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "...") || !strings.Contains(err.Error(), "80 bytes") {
				bt.Errorf("oversized token err = %v", err)
			}

			// Non-NotFound GetTag error surfaces (preferring non-canceled error).
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				if req.GetTag().GetName() == "z-del" {
					return nil, status.Error(codes.Unavailable, "boom")
				}
				<-gctx.Done()
				return nil, status.FromContextError(gctx.Err()).Err()
			}
			if _, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector: map[string]string{"run": "r1"},
			}); status.Code(err) != codes.Unavailable {
				bt.Errorf("GetTag error = %v, want Unavailable", err)
			}

			// Caller cancellation wins over a concurrent GetTag error or NotFound.
			for _, getErr := range []error{
				status.Error(codes.Unavailable, "boom"),
				status.Error(codes.NotFound, "gone"),
			} {
				listCtx, cancelList := context.WithCancel(ctx)
				h.hook.onGetTag = func(context.Context, *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
					cancelList()
					return nil, getErr
				}
				if _, err := h.srv.ListSnapshots(listCtx, &ateenvv1alpha.ListSnapshotsRequest{
					LabelSelector: map[string]string{"run": "r1"}, PageSize: 1,
				}); status.Code(err) != codes.Canceled {
					bt.Errorf("canceled ListSnapshots (getErr=%v) = %v, want Canceled", getErr, err)
				}
			}

			if k8sAfter := len(h.kube.Actions()); k8sAfter != k8sBefore {
				bt.Errorf("selector reads made %d Kubernetes API calls, want 0", k8sAfter-k8sBefore)
			}

			// Unsynced store returns Unavailable (after validating page_token).
			unsynced := apiservice.New(ate.NewControlClient(h.ctrl.Client()), "127.0.0.1:1", "")
			unsynced.SnapshotStore = snapstore.New(h.kube.CoreV1().ConfigMaps(snapTestNS), snapTestNS)
			if _, err := unsynced.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector: map[string]string{"run": "r1"},
			}); status.Code(err) != codes.Unavailable {
				bt.Errorf("unsynced ListSnapshots = %v, want Unavailable", err)
			}
			assertNoGetOrPatch(bt, h.kube)
		})
	})

	t.Run("bounded_concurrency_16", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, _ := newBoundedSnapHarness(bt)
			ctx := bt.Context()
			for i := range 24 {
				id := fmt.Sprintf("s-%02d", i)
				h.ctrl.AddTag(makeTag(snapTestNS, id, "u-"+id, "src", "", snapCompleted, "gs://b/"+id))
				pctx, cancel := context.WithTimeout(ctx, time.Second)
				err := h.store.Put(pctx, snapstore.Record{
					Atespace: snapTestNS, ID: id, UID: "u-" + id, Origin: snapstore.OriginUser,
					Labels: map[string]string{"batch": "1"},
				})
				cancel()
				if err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()
			raw := h.ctrl.Client()
			var active, peak atomic.Int32
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				cur := active.Add(1)
				for {
					p := peak.Load()
					if cur <= p || peak.CompareAndSwap(p, cur) {
						break
					}
				}
				time.Sleep(10 * time.Millisecond)
				active.Add(-1)
				return raw.GetTag(gctx, req)
			}
			resp, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
				LabelSelector: map[string]string{"batch": "1"},
			})
			if err != nil || len(resp.GetSnapshots()) != 24 {
				bt.Fatalf("ListSnapshots = (%d, %v), want 24", len(resp.GetSnapshots()), err)
			}
			if got := peak.Load(); got != 16 {
				bt.Errorf("peak concurrent GetTag = %d, want 16", got)
			}
		})
	})

	t.Run("create_rollback_and_exists_error", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, hm := newBoundedSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			// Store write timeout (10 s) -> Unavailable and tag rolled back.
			hm.onCreate = func(cctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
				<-cctx.Done()
				return nil, cctx.Err()
			}
			start := time.Now()
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "rb-timeout", SourceEnvironmentId: "src", Labels: map[string]string{"k": "v"},
			}); status.Code(err) != codes.Unavailable {
				bt.Fatalf("timeout err = %v, want Unavailable", err)
			}
			if elapsed := time.Since(start); elapsed != 10*time.Second {
				bt.Errorf("timeout elapsed = %v, want 10s", elapsed)
			}
			if h.ctrl.Tag(snapTestNS, "rb-timeout") != nil {
				bt.Errorf("rb-timeout tag was not rolled back")
			}
			dels := h.ctrl.DeleteTagRequests()
			if len(dels) == 0 || dels[len(dels)-1].GetOptions().GetUid() == "" || dels[len(dels)-1].GetOptions().GetVersion() <= 0 {
				bt.Errorf("rollback DeleteTag lacked uid/version precondition: %+v", dels)
			}

			// Rollback failure -> Internal and tag stays.
			hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
				return nil, errors.New("etcd down")
			}
			h.hook.onDeleteTag = func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				return nil, status.Error(codes.Unavailable, "delete down")
			}
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "rb-fail", SourceEnvironmentId: "src", Labels: map[string]string{"k": "v"},
			}); status.Code(err) != codes.Internal {
				bt.Fatalf("rollback failure err = %v, want Internal", err)
			}
			if h.ctrl.Tag(snapTestNS, "rb-fail") == nil {
				bt.Errorf("rb-fail should remain when rollback fails")
			}
			h.hook.onDeleteTag = nil
			hm.onCreate = nil

			// Empty tag UID -> Internal, skips DeleteTag.
			delsBefore := h.ctrl.TagDeletes()
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				tag.Metadata.Uid = ""
				return tag, nil
			}
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "no-uid", SourceEnvironmentId: "src", Labels: map[string]string{"k": "v"},
			}); status.Code(err) != codes.Internal {
				bt.Fatalf("empty UID err = %v, want Internal", err)
			}
			if h.ctrl.TagDeletes() != delsBefore {
				bt.Errorf("empty UID called DeleteTag")
			}
			h.hook.onCreateTag = nil

			// Same-UID ExistsError preserves a concurrent deleting tombstone
			// and refusal counters, and writes labels + expire_time.
			delSince := time.Now().UTC().Add(-5 * time.Second)
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				pctx, cancel := context.WithTimeout(cctx, time.Second)
				defer cancel()
				if err := h.store.Put(pctx, snapstore.Record{
					Atespace: snapTestNS, ID: "race-del", UID: tag.GetMetadata().GetUid(),
					Origin: snapstore.OriginUser, DeletingSince: delSince,
					DeleteFailures: 2, LastDeleteFailure: delSince.Add(time.Second),
				}); err != nil {
					return nil, err
				}
				return tag, nil
			}
			raced, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "race-del", SourceEnvironmentId: "src",
				Labels: map[string]string{"k": "v"}, TimeToLive: durationpb.New(time.Hour),
			})
			if err != nil {
				bt.Fatalf("race-del: %v", err)
			}
			if raced.GetSnapshot().GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING ||
				!maps.Equal(raced.GetSnapshot().GetLabels(), map[string]string{"k": "v"}) ||
				raced.GetSnapshot().GetExpireTime() == nil {
				bt.Errorf("race-del resp = %+v", raced.GetSnapshot())
			}
			synctest.Wait()
			rec, ok, err := h.store.Get(snapTestNS, "race-del")
			if err != nil || !ok || !rec.DeletingSince.Equal(delSince) || rec.DeleteFailures != 2 {
				bt.Errorf("race-del record lost tombstone: %+v", rec)
			}
			h.hook.onCreateTag = nil

			// Same-UID ExistsError preserves a concurrent SetSnapshotTimeToLive deadline.
			concurrentExp := time.Now().UTC().Add(5 * time.Hour)
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				pctx, cancel := context.WithTimeout(cctx, time.Second)
				defer cancel()
				if err := h.store.Put(pctx, snapstore.Record{
					Atespace: snapTestNS, ID: "race-ttl", UID: tag.GetMetadata().GetUid(),
					Origin: snapstore.OriginUser, ExpireTime: concurrentExp,
				}); err != nil {
					return nil, err
				}
				return tag, nil
			}
			racedTTL, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "race-ttl", SourceEnvironmentId: "src",
				Labels: map[string]string{"k": "v"}, TimeToLive: durationpb.New(time.Hour),
			})
			if err != nil || !racedTTL.GetSnapshot().GetExpireTime().AsTime().Equal(concurrentExp) {
				bt.Errorf("race-ttl = (%v, %v), want expire %v", racedTTL, err, concurrentExp)
			}
			h.hook.onCreateTag = nil

			// 3 conflicts on same-UID Update -> Aborted and tag rolled back.
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				pctx, cancel := context.WithTimeout(cctx, time.Second)
				defer cancel()
				_ = h.store.Put(pctx, snapstore.Record{
					Atespace: snapTestNS, ID: "rb-conflict", UID: tag.GetMetadata().GetUid(),
					Origin: snapstore.OriginUser,
				})
				return tag, nil
			}
			var conflictUpdates atomic.Int32
			hm.onUpdate = func(_ context.Context, cm *corev1.ConfigMap, _ metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				conflictUpdates.Add(1)
				return nil, makeConflictErr(cm.Name)
			}
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "rb-conflict", SourceEnvironmentId: "src", Labels: map[string]string{"k": "v"},
			}); status.Code(err) != codes.Aborted || conflictUpdates.Load() != 3 {
				bt.Fatalf("conflict = (%v, updates=%d), want Aborted after 3", err, conflictUpdates.Load())
			}
			if h.ctrl.Tag(snapTestNS, "rb-conflict") != nil {
				bt.Errorf("rb-conflict tag was not rolled back")
			}
			h.hook.onCreateTag = nil
			hm.onUpdate = nil

			// Different-UID ExistsError while our tag is still live -> Replace.
			pctx, cancel := context.WithTimeout(ctx, time.Second)
			if err := h.store.Put(pctx, snapstore.Record{
				Atespace: snapTestNS, ID: "stale-cm", UID: "uid-old", Origin: snapstore.OriginUser,
				Labels: map[string]string{"old": "1"},
			}); err != nil {
				bt.Fatal(err)
			}
			cancel()
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "stale-cm", SourceEnvironmentId: "src", Labels: map[string]string{"new": "2"},
			}); err != nil {
				bt.Fatalf("stale-cm: %v", err)
			}
			synctest.Wait()
			if r, ok, _ := h.store.Get(snapTestNS, "stale-cm"); !ok || r.UID != h.ctrl.Tag(snapTestNS, "stale-cm").GetMetadata().GetUid() || !maps.Equal(r.Labels, map[string]string{"new": "2"}) {
				bt.Errorf("stale-cm not replaced: %+v", r)
			}

			// Late write (different-UID ExistsError and tag was replaced) ->
			// Aborted without calling DeleteTag, keeping the newer tag and record.
			delsBefore = h.ctrl.TagDeletes()
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				h.ctrl.AddTag(makeTag(snapTestNS, "late", "uid-newer", "src", "tmpl-uid-1", snapCompleted, "gs://b/newer"))
				pctx, cancel := context.WithTimeout(cctx, time.Second)
				defer cancel()
				if err := h.store.Put(pctx, snapstore.Record{
					Atespace: snapTestNS, ID: "late", UID: "uid-newer", Origin: snapstore.OriginUser,
					Labels: map[string]string{"owner": "newer"},
				}); err != nil {
					return nil, err
				}
				return tag, nil
			}
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "late", SourceEnvironmentId: "src", Labels: map[string]string{"owner": "old"},
			}); status.Code(err) != codes.Aborted {
				bt.Fatalf("late write err = %v, want Aborted", err)
			}
			if h.ctrl.TagDeletes() != delsBefore {
				bt.Errorf("late write called DeleteTag")
			}
			if h.ctrl.Tag(snapTestNS, "late").GetMetadata().GetUid() != "uid-newer" {
				bt.Errorf("newer tag was altered")
			}
			synctest.Wait()
			if r, ok, _ := h.store.Get(snapTestNS, "late"); !ok || r.UID != "uid-newer" || r.Labels["owner"] != "newer" {
				bt.Errorf("newer record overwritten: %+v", r)
			}
			h.hook.onCreateTag = nil

			// recordForkTag preserves existing Labels and ExpireTime on a same-UID fork-* record.
			forkExp := time.Now().UTC().Add(2 * time.Hour)
			var forkTagName string
			h.hook.onCreateActor = func(cctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
				forkTagName = req.GetActor().GetSourceTag().GetName()
				tag := h.ctrl.Tag(snapTestNS, forkTagName)
				pctx, cancel := context.WithTimeout(cctx, time.Second)
				defer cancel()
				if err := h.store.Put(pctx, snapstore.Record{
					Atespace: snapTestNS, ID: forkTagName, UID: tag.GetMetadata().GetUid(),
					Origin: snapstore.OriginFork, Labels: map[string]string{"keep": "yes"},
					ExpireTime: forkExp,
				}); err != nil {
					return nil, err
				}
				return raw.CreateActor(cctx, req)
			}
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", Ids: []string{"fk-0"},
			}); err != nil {
				bt.Fatalf("ForkEnvironment: %v", err)
			}
			synctest.Wait()
			frec, ok, err := h.store.Get(snapTestNS, forkTagName)
			if err != nil || !ok || !frec.GCWhenUnreferenced || frec.DeletingSince.IsZero() ||
				!maps.Equal(frec.Labels, map[string]string{"keep": "yes"}) || !frec.ExpireTime.Equal(forkExp) {
				bt.Errorf("recordForkTag dropped metadata: %+v", frec)
			}
			assertNoGetOrPatch(bt, h.kube)
		})
	})

	t.Run("create_rollback_aborted_version_and_races", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			logs := captureStdLog(bt)
			h, hm := newBoundedSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			base := hm.ConfigMapInterface
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			reset := func() {
				hm.onCreate = nil
				hm.onUpdate = nil
				hm.onDelete = nil
				h.hook.onCreateTag = nil
				h.hook.onGetTag = nil
				h.hook.onDeleteTag = nil
			}
			createLabeled := func(c context.Context, id string) error {
				_, err := h.srv.CreateSnapshot(c, &ateenvv1alpha.CreateSnapshotRequest{
					Id: id, SourceEnvironmentId: "src", Labels: map[string]string{"k": "v"},
				})
				return err
			}
			putOld := func(id, uid string) {
				bt.Helper()
				pctx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				if err := h.store.Put(pctx, snapstore.Record{
					Atespace: snapTestNS, ID: id, UID: uid, Origin: snapstore.OriginUser,
					Labels: map[string]string{"old": "1"},
				}); err != nil {
					bt.Fatal(err)
				}
			}
			const remainWarn = "can remain without its requested metadata"

			// Canceled outer context still rolls back on a detached 10 s context.
			cctx, cancelCreate := context.WithCancel(ctx)
			hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
				cancelCreate()
				return nil, cctx.Err()
			}
			var (
				rbCtxErr error
				rbHasDL  bool
				rbRem    time.Duration
			)
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				rbCtxErr = dctx.Err()
				if dl, ok := dctx.Deadline(); ok {
					rbHasDL = true
					rbRem = time.Until(dl)
				}
				if rbCtxErr != nil {
					return nil, status.FromContextError(rbCtxErr).Err()
				}
				return raw.DeleteTag(dctx, req)
			}
			if err := createLabeled(cctx, "rb-cancel"); status.Code(err) != codes.Canceled {
				bt.Fatalf("rb-cancel err = %v, want Canceled", err)
			}
			if rbCtxErr != nil || !rbHasDL || rbRem != 10*time.Second || h.ctrl.Tag(snapTestNS, "rb-cancel") != nil {
				bt.Errorf("rb-cancel rollback ctxErr=%v hasDL=%v rem=%v tag=%v", rbCtxErr, rbHasDL, rbRem, h.ctrl.Tag(snapTestNS, "rb-cancel"))
			}
			reset()

			// Rollback NotFound preserves writeErr code and notes deletion.
			hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
				return nil, errors.New("etcd down")
			}
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				if _, err := raw.DeleteTag(dctx, req); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.NotFound, "already gone")
			}
			if err := createLabeled(ctx, "rb-nf"); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "was deleted") {
				bt.Errorf("rb-nf err = %v, want Unavailable with 'was deleted'", err)
			}
			reset()

			// Rollback Aborted on version bump (same UID) -> Internal warning.
			var verUID string
			hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
				verUID = h.ctrl.Tag(snapTestNS, "rb-abort-ver").GetMetadata().GetUid()
				bumped := makeTag(snapTestNS, "rb-abort-ver", verUID, "src", "tmpl-uid-1", snapCompleted, "gs://b/ver")
				bumped.Metadata.Version = 2
				h.ctrl.AddTag(bumped)
				return nil, errors.New("etcd down")
			}
			if err := createLabeled(ctx, "rb-abort-ver"); status.Code(err) != codes.Internal ||
				!strings.Contains(err.Error(), "etcd down") ||
				!strings.Contains(err.Error(), "aborted") ||
				!strings.Contains(err.Error(), remainWarn) {
				bt.Errorf("rb-abort-ver err = %v, want Internal naming both errors and warning", err)
			}
			if tag := h.ctrl.Tag(snapTestNS, "rb-abort-ver"); tag == nil || tag.GetMetadata().GetUid() != verUID || tag.GetMetadata().GetVersion() != 2 {
				bt.Errorf("rb-abort-ver tag = %+v, want uid=%s v2", tag, verUID)
			}
			reset()

			// Rollback Aborted on tag-lease conflict (same UID) -> Internal warning.
			hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
				return nil, errors.New("etcd down")
			}
			h.hook.onDeleteTag = func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				return nil, status.Error(codes.Aborted, "tag lease held")
			}
			if err := createLabeled(ctx, "rb-abort-lease"); status.Code(err) != codes.Internal ||
				!strings.Contains(err.Error(), "etcd down") ||
				!strings.Contains(err.Error(), "tag lease held") ||
				!strings.Contains(err.Error(), remainWarn) {
				bt.Errorf("rb-abort-lease err = %v, want Internal naming lease conflict and warning", err)
			}
			if h.ctrl.Tag(snapTestNS, "rb-abort-lease") == nil {
				bt.Errorf("rb-abort-lease tag was unexpectedly deleted")
			}
			reset()

			// Rollback Aborted when tag was replaced by another non-empty UID -> writeErr.
			hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
				h.ctrl.AddTag(makeTag(snapTestNS, "rb-abort-repl", "uid-repl", "src", "tmpl-uid-1", snapCompleted, "gs://b/repl"))
				return nil, errors.New("etcd down")
			}
			if err := createLabeled(ctx, "rb-abort-repl"); status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "was deleted") {
				bt.Errorf("rb-abort-repl err = %v, want bare Unavailable", err)
			}
			if tag := h.ctrl.Tag(snapTestNS, "rb-abort-repl"); tag == nil || tag.GetMetadata().GetUid() != "uid-repl" {
				bt.Errorf("rb-abort-repl tag = %+v, want uid-repl", tag)
			}
			if !strings.Contains(logs.String(), "replaced by uid uid-repl") {
				bt.Errorf("missing replaced-UID log; logs:\n%s", logs.String())
			}
			reset()

			// Rollback Aborted when GetTag returns NotFound -> writeErr.
			hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
				return nil, errors.New("etcd down")
			}
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				if _, err := raw.DeleteTag(dctx, req); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.Aborted, "concurrent delete")
			}
			if err := createLabeled(ctx, "rb-abort-gone"); status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "was deleted") {
				bt.Errorf("rb-abort-gone err = %v, want bare Unavailable", err)
			}
			if !strings.Contains(logs.String(), "rb-abort-gone") || !strings.Contains(logs.String(), "the tag is already gone") {
				bt.Errorf("missing already-gone log; logs:\n%s", logs.String())
			}
			reset()

			// Rollback Aborted when GetTag fails or returns empty UID -> Internal warning.
			for _, tc := range []struct {
				id       string
				emptyUID bool
				wantSub  string
			}{
				{"rb-abort-geterr", false, "get down"},
				{"rb-abort-nouid", true, "no uid"},
			} {
				var afterDel atomic.Bool
				hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
					return nil, errors.New("etcd down")
				}
				h.hook.onDeleteTag = func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
					afterDel.Store(true)
					return nil, status.Error(codes.Aborted, "tag lease held")
				}
				h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
					if !afterDel.Load() {
						return raw.GetTag(gctx, req)
					}
					if tc.emptyUID {
						return makeTag(snapTestNS, tc.id, "", "src", "tmpl-uid-1", snapCompleted, "gs://b/"+tc.id), nil
					}
					return nil, status.Error(codes.Unavailable, "get down")
				}
				if err := createLabeled(ctx, tc.id); status.Code(err) != codes.Internal ||
					!strings.Contains(err.Error(), "etcd down") ||
					!strings.Contains(err.Error(), "tag lease held") ||
					!strings.Contains(err.Error(), tc.wantSub) ||
					!strings.Contains(err.Error(), remainWarn) {
					bt.Errorf("%s err = %v, want Internal with %q and warning", tc.id, err, tc.wantSub)
				}
				if h.ctrl.Tag(snapTestNS, tc.id) == nil {
					bt.Errorf("%s tag was unexpectedly deleted", tc.id)
				}
				reset()
			}

			// Non-positive tag version (0 with concurrent promotion, and -1)
			// skips DeleteTagWithPrecondition and returns Internal.
			for _, tc := range []struct {
				id      string
				version int64
				promote bool
			}{
				{"rb-ver0", 0, true},
				{"rb-ver-neg", -1, false},
			} {
				var delCalls atomic.Int32
				h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
					tag, err := raw.CreateTag(cctx, req)
					if err != nil {
						return nil, err
					}
					if tc.promote {
						pub := makeTag(snapTestNS, tc.id, tag.GetMetadata().GetUid(), "src", "tmpl-uid-1", snapCompleted, "gs://b/"+tc.id)
						pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
						pub.Metadata.Version = 2
						h.ctrl.AddTag(pub)
					}
					tag.Metadata.Version = tc.version
					return tag, nil
				}
				hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
					return nil, errors.New("etcd down")
				}
				h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
					delCalls.Add(1)
					return raw.DeleteTag(dctx, req)
				}
				wantVer := fmt.Sprintf("non-positive version %d", tc.version)
				if err := createLabeled(ctx, tc.id); status.Code(err) != codes.Internal ||
					!strings.Contains(err.Error(), "etcd down") ||
					!strings.Contains(err.Error(), wantVer) ||
					!strings.Contains(err.Error(), remainWarn) {
					bt.Errorf("%s err = %v, want Internal with %q and warning", tc.id, err, wantVer)
				}
				if delCalls.Load() != 0 {
					bt.Errorf("%s called DeleteTag %d times, want 0", tc.id, delCalls.Load())
				}
				stored := h.ctrl.Tag(snapTestNS, tc.id)
				if stored == nil {
					bt.Errorf("%s tag was deleted despite version %d", tc.id, tc.version)
				} else if tc.promote && (stored.GetScope() != ateapipb.TagScope_TAG_SCOPE_PUBLISHED || stored.GetMetadata().GetVersion() != 2) {
					bt.Errorf("%s promoted tag altered: %+v", tc.id, stored)
				}
				reset()
			}

			// Different-UID ExistsError with GetTag NotFound -> NotFound, no rollback DeleteTag.
			putOld("late-gone", "uid-old")
			var lateDelCalls atomic.Int32
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				if _, err := raw.DeleteTag(cctx, &ateapipb.DeleteTagRequest{
					Tag: &ateapipb.ObjectRef{Atespace: snapTestNS, Name: "late-gone"},
				}); err != nil {
					return nil, err
				}
				return tag, nil
			}
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				lateDelCalls.Add(1)
				return raw.DeleteTag(dctx, req)
			}
			if err := createLabeled(ctx, "late-gone"); status.Code(err) != codes.NotFound {
				bt.Errorf("late-gone err = %v, want NotFound", err)
			}
			if lateDelCalls.Load() != 0 {
				bt.Errorf("late-gone called rollback DeleteTag %d times, want 0", lateDelCalls.Load())
			}
			if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "late-gone")); cm == nil || cm.Data["uid"] != "uid-old" {
				bt.Errorf("late-gone ConfigMap altered: %+v", cm)
			}
			reset()

			// Different-UID ExistsError with empty-UID GetTag -> Internal and
			// rolls back our own tag using its UID and version, keeping uid-old CM.
			putOld("late-nouid", "uid-old")
			var (
				createdUID string
				createdVer int64
				afterMk    atomic.Bool
				delReq     *ateapipb.DeleteTagRequest
			)
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				createdUID = tag.GetMetadata().GetUid()
				createdVer = tag.GetMetadata().GetVersion()
				afterMk.Store(true)
				return tag, nil
			}
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				if afterMk.Load() {
					return makeTag(snapTestNS, "late-nouid", "", "src", "tmpl-uid-1", snapCompleted, "gs://b/ln"), nil
				}
				return raw.GetTag(gctx, req)
			}
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				delReq = req
				return raw.DeleteTag(dctx, req)
			}
			if err := createLabeled(ctx, "late-nouid"); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "no uid") {
				bt.Errorf("late-nouid err = %v, want Internal with 'no uid'", err)
			}
			if delReq == nil || delReq.GetOptions().GetUid() != createdUID || delReq.GetOptions().GetVersion() != createdVer {
				bt.Errorf("late-nouid delete req = %+v, want uid=%s ver=%d", delReq, createdUID, createdVer)
			}
			if h.ctrl.Tag(snapTestNS, "late-nouid") != nil {
				bt.Errorf("late-nouid tag was not rolled back")
			}
			if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "late-nouid")); cm == nil || cm.Data["uid"] != "uid-old" {
				bt.Errorf("late-nouid ConfigMap altered: %+v", cm)
			}
			reset()

			// Replace returning ExistsError retries and succeeds.
			putOld("replace-race", "uid-old-1")
			var cmDeletes atomic.Int32
			hm.onDelete = func(dctx context.Context, name string, opts metav1.DeleteOptions) error {
				if err := base.Delete(dctx, name, opts); err != nil {
					return err
				}
				if cmDeletes.Add(1) == 1 {
					_, err := base.Create(dctx, &corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{
							Name: name, Namespace: snapTestNS,
							Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateActive},
						},
						Data: map[string]string{"uid": "uid-old-2", "origin": snapstore.OriginUser},
					}, metav1.CreateOptions{})
					return err
				}
				return nil
			}
			if err := createLabeled(ctx, "replace-race"); err != nil {
				bt.Fatalf("replace-race err = %v, want nil", err)
			}
			if cmDeletes.Load() != 2 {
				bt.Errorf("replace-race ConfigMap deletes = %d, want 2", cmDeletes.Load())
			}
			synctest.Wait()
			if r, ok, _ := h.store.Get(snapTestNS, "replace-race"); !ok ||
				r.UID != h.ctrl.Tag(snapTestNS, "replace-race").GetMetadata().GetUid() ||
				!maps.Equal(r.Labels, map[string]string{"k": "v"}) {
				bt.Errorf("replace-race record = (%+v, %v)", r, ok)
			}
			assertNoGetOrPatch(bt, h.kube)
		})
	})
}

// TestSN9SnapshotLabelsRefusedWithoutStore checks SN-9 with SnapshotStore nil:
// syntax, fork- prefix, invalid labels, and ActorTemplate UID return
// InvalidArgument before FailedPrecondition; non-empty labels and
// label_selector return FailedPrecondition before GetTag, SuspendLocal, or
// CreateTag; empty maps succeed.
func TestSN9SnapshotLabelsRefusedWithoutStore(t *testing.T) {
	ctrl := fakecontrol.New()
	seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
	var suspends atomic.Int32
	ctrl.OnSuspendActor = func(context.Context) error {
		suspends.Add(1)
		return nil
	}
	srv := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
	t.Cleanup(srv.Close)
	ctx := t.Context()
	createSrcEnv(t, srv, snapTestNS, "src")
	ctrl.AddTag(makeTag(snapTestNS, "existing", "uid-ex", "src", "tmpl-uid-1", snapCompleted, "gs://b/ex"))

	for _, id := range []string{"", "Bad_ID", "fork-1", "tmpl-uid-1"} {
		if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: id, SourceEnvironmentId: "src", Labels: map[string]string{"run": "r1"},
		}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("CreateSnapshot(id=%q, labels) = %v, want InvalidArgument", id, err)
		}
	}
	if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "existing", SourceEnvironmentId: "src", Labels: map[string]string{"": "v"},
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateSnapshot(invalid labels) = %v, want InvalidArgument", err)
	}
	if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "existing", SourceEnvironmentId: "src", Labels: map[string]string{"run": "r1"},
	}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "snapshot_policy") {
		t.Errorf("CreateSnapshot(existing, labels) = %v, want FailedPrecondition naming snapshot_policy", err)
	}
	if _, err := srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
		LabelSelector: map[string]string{"": "v"},
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("ListSnapshots(invalid selector) = %v, want InvalidArgument", err)
	}
	if _, err := srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
		LabelSelector: map[string]string{"run": "r1"},
	}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "snapshot_policy") {
		t.Errorf("ListSnapshots(selector) = %v, want FailedPrecondition naming snapshot_policy", err)
	}
	if ctrl.TagGets() != 0 || suspends.Load() != 0 || ctrl.TagCreates() != 0 || ctrl.TagLists() != 0 {
		t.Fatalf("store-off refusals hit tag RPCs: gets=%d suspends=%d creates=%d lists=%d",
			ctrl.TagGets(), suspends.Load(), ctrl.TagCreates(), ctrl.TagLists())
	}

	// Empty labels map and empty selector succeed without the store.
	if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "ok", SourceEnvironmentId: "src", Labels: map[string]string{},
	}); err != nil {
		t.Fatalf("CreateSnapshot(empty labels): %v", err)
	}
	if _, err := srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
		LabelSelector: map[string]string{},
	}); err != nil {
		t.Fatalf("ListSnapshots(empty selector): %v", err)
	}
}

// TestSN10SnapshotTimeToLiveAndExpirySweep checks SN-10: create_time-based TTL
// and clock fallback, ForkEnvironment.snapshot_time_to_live and rollback,
// SetSnapshotTimeToLive set/move/clear, SweepSnapshots expiry with EM-F
// re-read, grace window and borrower checks, and expiry-backlog budgeting so
// due-deleting snapshots are never starved.
func TestSN10SnapshotTimeToLiveAndExpirySweep(t *testing.T) {
	t.Run("create_fork_set_and_expiry_lifecycle", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, _ := newBoundedSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			// CreateSnapshot uses tag.create_time when valid, else server clock.
			fixedCT := time.Now().UTC().Add(-10 * time.Second)
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				switch req.GetTag().GetMetadata().GetName() {
				case "from-ct":
					tag.Metadata.CreateTime = timestamppb.New(fixedCT)
				case "nil-ct":
					tag.Metadata.CreateTime = nil
				case "bad-ct":
					tag.Metadata.CreateTime = &timestamppb.Timestamp{Seconds: 1, Nanos: -1}
				}
				return tag, nil
			}
			r1, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "from-ct", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Minute),
				Labels: map[string]string{"run": "r1"},
			})
			if err != nil || !r1.GetSnapshot().GetExpireTime().AsTime().Equal(fixedCT.Add(time.Minute)) {
				bt.Fatalf("from-ct = (%v, %v), want %v", r1, err, fixedCT.Add(time.Minute))
			}
			now := time.Now().UTC()
			for _, id := range []string{"nil-ct", "bad-ct"} {
				r, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: id, SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Hour),
				})
				if err != nil || !r.GetSnapshot().GetExpireTime().AsTime().Equal(now.Add(time.Hour)) {
					bt.Fatalf("%s = (%v, %v), want %v", id, r, err, now.Add(time.Hour))
				}
			}
			h.hook.onCreateTag = nil

			// SetSnapshotTimeToLive: clear with no record writes no ConfigMap;
			// set/move/clear on existing keeps ConfigMap and labels.
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "no-rec", SourceEnvironmentId: "src",
			}); err != nil {
				bt.Fatal(err)
			}
			if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Id: "no-rec"}); err != nil {
				bt.Fatal(err)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "no-rec")) != nil {
				bt.Errorf("clearing snapshot without record created a ConfigMap")
			}
			setResp, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "nil-ct", TimeToLive: durationpb.New(2 * time.Hour),
			})
			if err != nil || !setResp.GetSnapshot().GetExpireTime().AsTime().Equal(time.Now().UTC().Add(2*time.Hour)) ||
				setResp.GetSnapshot().GetTemplate().GetName() != apiservice.DefaultTemplate {
				bt.Fatalf("SetSnapshotTimeToLive(move) = (%v, %v)", setResp, err)
			}
			clrResp, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "nil-ct", TimeToLive: durationpb.New(0),
			})
			if err != nil || clrResp.GetSnapshot().GetExpireTime() != nil {
				bt.Fatalf("SetSnapshotTimeToLive(clear) = (%v, %v)", clrResp, err)
			}
			if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "nil-ct")); cm == nil || cm.Labels[snapstore.LabelDeadline] != "" || cm.Data["expire_time"] != "" {
				bt.Errorf("cleared ConfigMap = %+v, want kept without deadline", cm)
			}

			// Create a borrower of from-ct, advance past its deadline (50 s),
			// and sweep: transitions to deleting with 0 ListActors calls.
			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "clone", SourceSnapshot: "from-ct",
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(50 * time.Second)
			h.hook.resetListCounts()
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("expiry sweep = (%d, %v), want (0, nil)", n, err)
			}
			if h.hook.listCount(snapTestNS) != 0 {
				bt.Errorf("expiry-only sweep called ListActors %d times, want 0", h.hook.listCount(snapTestNS))
			}
			synctest.Wait()
			cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "from-ct"))
			if cm.Labels[snapstore.LabelState] != snapstore.StateDeleting || cm.Labels[snapstore.LabelDeadline] != snapstore.DeadlineSet || cm.Data["labels"] != `{"run":"r1"}` {
				bt.Fatalf("expired ConfigMap = %+v", cm)
			}
			// Before grace: still kept.
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace - time.Second)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("pre-grace sweep = (%d, %v), want (0, nil)", n, err)
			}
			// After grace, still borrowed: kept.
			time.Sleep(time.Second)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("borrowed sweep = (%d, %v), want (0, nil)", n, err)
			}
			if h.ctrl.Tag(snapTestNS, "from-ct") == nil {
				bt.Fatal("from-ct deleted while borrowed")
			}
			// Delete borrower: next sweep deletes tag and ConfigMap.
			if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "clone"}); err != nil {
				bt.Fatal(err)
			}
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 1 || err != nil {
				bt.Fatalf("final sweep = (%d, %v), want (1, nil)", n, err)
			}
			if h.ctrl.Tag(snapTestNS, "from-ct") != nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "from-ct")) != nil {
				bt.Errorf("from-ct tag or ConfigMap remained after sweep")
			}
			assertNoGetOrPatch(bt, h.kube)
		})
	})

	t.Run("fork_snapshot_ttl_and_rollbacks", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, hm := newBoundedSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			// Success writes deadline record; zero writes no record.
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", SnapshotId: "fk-zero", Ids: []string{"z0"},
				SnapshotTimeToLive: durationpb.New(0),
			}); err != nil {
				bt.Fatal(err)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "fk-zero")) != nil {
				bt.Errorf("fk-zero wrote a ConfigMap")
			}
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", SnapshotId: "fk-ok", Ids: []string{"ok0"},
				SnapshotTimeToLive: durationpb.New(20 * time.Minute),
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			if r, ok, _ := h.store.Get(snapTestNS, "fk-ok"); !ok || r.ExpireTime.IsZero() || !r.DeletingSince.IsZero() {
				bt.Fatalf("fk-ok record = (%+v, %v)", r, ok)
			}

			// Metadata write failure rolls back tag and creates zero copies.
			createsBefore := h.ctrl.Creates()
			hm.onCreate = func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error) {
				return nil, errors.New("store down")
			}
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", SnapshotId: "fk-meta-fail", Ids: []string{"mf0"},
				SnapshotTimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != codes.Unavailable {
				bt.Fatalf("fk-meta-fail err = %v, want Unavailable", err)
			}
			if h.ctrl.Creates() != createsBefore || h.ctrl.Tag(snapTestNS, "fk-meta-fail") != nil {
				bt.Errorf("fk-meta-fail left copies=%d or tag=%v", h.ctrl.Creates()-createsBefore, h.ctrl.Tag(snapTestNS, "fk-meta-fail"))
			}
			hm.onCreate = nil

			// Copy failure with successful undo deletes both tag and ConfigMap.
			h.hook.onCreateActor = func(cctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
				if req.GetActor().GetMetadata().GetName() == "cf1" {
					return nil, status.Error(codes.AlreadyExists, "exists")
				}
				return raw.CreateActor(cctx, req)
			}
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", SnapshotId: "fk-copy-fail", Ids: []string{"cf0", "cf1"},
				SnapshotTimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != codes.AlreadyExists {
				bt.Fatalf("fk-copy-fail err = %v, want AlreadyExists", err)
			}
			if h.ctrl.Tag(snapTestNS, "fk-copy-fail") != nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "fk-copy-fail")) != nil {
				bt.Errorf("fk-copy-fail left tag or ConfigMap behind")
			}

			// Copy failure with failed copy undo keeps both tag and ConfigMap.
			h.hook.onCreateActor = func(cctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
				if req.GetActor().GetMetadata().GetName() == "uf1" {
					return nil, status.Error(codes.AlreadyExists, "exists")
				}
				return raw.CreateActor(cctx, req)
			}
			h.hook.onDeleteActor = func(context.Context, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
				return nil, status.Error(codes.Unavailable, "undo down")
			}
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", SnapshotId: "fk-undo-fail", Ids: []string{"uf0", "uf1"},
				SnapshotTimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != codes.AlreadyExists {
				bt.Fatalf("fk-undo-fail err = %v, want AlreadyExists", err)
			}
			if h.ctrl.Tag(snapTestNS, "fk-undo-fail") == nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "fk-undo-fail")) == nil {
				bt.Errorf("fk-undo-fail dropped tag or ConfigMap when copy undo failed")
			}

			// Copy failure where copy undo succeeds yet tag delete fails keeps
			// both tag and ConfigMap.
			h.hook.onDeleteActor = nil
			h.hook.onCreateActor = func(cctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
				if req.GetActor().GetMetadata().GetName() == "td1" {
					return nil, status.Error(codes.AlreadyExists, "exists")
				}
				return raw.CreateActor(cctx, req)
			}
			h.hook.onDeleteTag = func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				return nil, status.Error(codes.Aborted, "version conflict")
			}
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", SnapshotId: "fk-tagdel-fail", Ids: []string{"td0", "td1"},
				SnapshotTimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != codes.AlreadyExists {
				bt.Fatalf("fk-tagdel-fail err = %v, want AlreadyExists", err)
			}
			if _, err := raw.GetActor(ctx, &ateapipb.GetActorRequest{Actor: &ateapipb.ObjectRef{Atespace: snapTestNS, Name: "td0"}}); status.Code(err) != codes.NotFound {
				bt.Errorf("td0 was not undone: err = %v", err)
			}
			if h.ctrl.Tag(snapTestNS, "fk-tagdel-fail") == nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "fk-tagdel-fail")) == nil {
				bt.Errorf("fk-tagdel-fail dropped tag or ConfigMap when tag delete failed")
			}
			assertNoGetOrPatch(bt, h.kube)
		})
	})

	t.Run("expiry_rereads_api_server_and_ignores_conflict", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, feed := newLateSnapHarness(bt)
			ctx := bt.Context()
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			for _, id := range []string{"ext", "clr", "rep", "del"} {
				if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: id, SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Minute),
				}); err != nil {
					bt.Fatal(err)
				}
				feed(snapTestNS, id)
			}
			// Another replica extends ext, clears clr, replaces rep's UID, and
			// marks del deleting; h's informer still sees all four as expired active.
			other := runSnapStore(bt, h.kube)
			otherSrv := apiservice.New(ate.NewControlClient(h.ctrl.Client()), "127.0.0.1:1", "")
			otherSrv.SnapshotStore = other
			bt.Cleanup(otherSrv.Close)

			if _, err := otherSrv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "ext", TimeToLive: durationpb.New(2 * time.Hour),
			}); err != nil {
				bt.Fatal(err)
			}
			if _, err := otherSrv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Id: "clr"}); err != nil {
				bt.Fatal(err)
			}
			repRec, _, err := other.Read(ctx, snapTestNS, "rep")
			if err != nil {
				bt.Fatal(err)
			}
			if err := other.Replace(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "rep", UID: "uid-new", Origin: snapstore.OriginUser,
				ExpireTime: time.Now().UTC().Add(time.Minute),
			}, repRec); err != nil {
				bt.Fatal(err)
			}
			if _, err := otherSrv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "del"}); err != nil {
				bt.Fatal(err)
			}
			delBefore := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "del")).Data["deleting_since"]

			time.Sleep(2 * time.Minute)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("SweepSnapshots = (%d, %v), want (0, nil)", n, err)
			}
			for _, id := range []string{"ext", "clr", "rep"} {
				if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, id)); cm.Labels[snapstore.LabelState] != snapstore.StateActive {
					bt.Errorf("%s transitioned unexpectedly: %v", id, cm.Labels)
				}
			}
			if got := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "del")).Data["deleting_since"]; got != delBefore {
				bt.Errorf("del deleting_since changed from %q to %q", delBefore, got)
			}

			// ErrObjectChanged during expiry Update is ignored cleanly.
			hb, hm := newBoundedSnapHarness(bt)
			createSrcEnv(bt, hb.srv, snapTestNS, "src")
			if _, err := hb.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "race", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Second),
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(2 * time.Second)
			var raceUpdates atomic.Int32
			hm.onUpdate = func(_ context.Context, cm *corev1.ConfigMap, _ metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				raceUpdates.Add(1)
				return nil, makeConflictErr(cm.Name)
			}
			if n, err := hb.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("conflict expiry sweep = (%d, %v), want (0, nil)", n, err)
			}
			if raceUpdates.Load() != 1 {
				bt.Errorf("conflict expiry Update calls = %d, want 1", raceUpdates.Load())
			}
		})
	})

	t.Run("stalled_expiry_does_not_starve_due_deletes", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, hm := newBoundedSnapHarness(bt)
			ctx := bt.Context()
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			// One due-deleting snapshot and 20 expired snapshots whose Update stalls.
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "due-del", SourceEnvironmentId: "src",
			}); err != nil {
				bt.Fatal(err)
			}
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "due-del"}); err != nil {
				bt.Fatal(err)
			}
			for i := range 20 {
				id := fmt.Sprintf("exp-%02d", i)
				if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: id, SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Second),
				}); err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			base := hm.ConfigMapInterface
			hm.onUpdate = func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				if strings.Contains(cm.Name, ".exp-") {
					<-uctx.Done()
					return nil, uctx.Err()
				}
				return base.Update(uctx, cm, opts)
			}

			sweepCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			start := time.Now()
			h.hook.resetListCounts()
			deleted, err := h.srv.SweepSnapshots(sweepCtx, time.Now())
			elapsed := time.Since(start)
			if deleted != 1 {
				bt.Fatalf("deleted = %d (err=%v), want 1 (due-del must not starve)", deleted, err)
			}
			if h.ctrl.Tag(snapTestNS, "due-del") != nil {
				bt.Errorf("due-del tag still exists")
			}
			if elapsed != 2*time.Second {
				bt.Errorf("elapsed = %v, want 2s (half of 4s sweep deadline)", elapsed)
			}
			if err == nil || strings.Count(err.Error(), snapSweepTimeoutPrefix) != 1 {
				bt.Errorf("err = %v, want exactly one %q", err, snapSweepTimeoutPrefix)
			}
			if h.hook.listCount(snapTestNS) != 1 {
				bt.Errorf("ListActors = %d, want 1", h.hook.listCount(snapTestNS))
			}
		})
	})

	t.Run("expiry_caps_shuffle_clock_and_cancel", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctx := bt.Context()

			// No due deletes: expiry uses the full deadline, emits one timeout
			// error, and shuffles candidates across ticks.
			h, hm := newBoundedSnapHarness(bt)
			createSrcEnv(bt, h.srv, snapTestNS, "src")
			first16 := make([]string, 16)
			for i := range 20 {
				id := fmt.Sprintf("exp-%02d", i)
				if i < 16 {
					first16[i] = snapstore.ObjectName(snapTestNS, id)
				}
				if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: id, SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Second),
				}); err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()
			time.Sleep(2 * time.Second)

			runStalledTick := func() ([]string, time.Duration, int, error) {
				var (
					mu   sync.Mutex
					seen []string
				)
				hm.onUpdate = func(uctx context.Context, cm *corev1.ConfigMap, _ metav1.UpdateOptions) (*corev1.ConfigMap, error) {
					mu.Lock()
					seen = append(seen, cm.Name)
					mu.Unlock()
					<-uctx.Done()
					return nil, uctx.Err()
				}
				sctx, cancel := context.WithTimeout(ctx, 4*time.Second)
				defer cancel()
				start := time.Now()
				n, err := h.srv.SweepSnapshots(sctx, time.Now())
				slices.Sort(seen)
				return seen, time.Since(start), n, err
			}
			h.hook.resetListCounts()
			seen1, dt1, n1, err1 := runStalledTick()
			if n1 != 0 || dt1 != 4*time.Second {
				bt.Fatalf("no-due tick 1 = (n=%d, dt=%v), want (0, 4s)", n1, dt1)
			}
			if err1 == nil || !errors.Is(err1, context.DeadlineExceeded) || strings.Count(err1.Error(), snapSweepTimeoutPrefix) != 1 {
				bt.Fatalf("no-due tick 1 err = %v, want DeadlineExceeded and one %q", err1, snapSweepTimeoutPrefix)
			}
			seen2, dt2, _, _ := runStalledTick()
			if dt2 != 4*time.Second || len(seen1) != 16 || len(seen2) != 16 {
				bt.Fatalf("tick counts = (%d, %d, dt2=%v), want (16, 16, 4s)", len(seen1), len(seen2), dt2)
			}
			if slices.Equal(seen1, first16) || slices.Equal(seen1, seen2) {
				bt.Errorf("expiry candidates were not shuffled: seen1=%v seen2=%v", seen1, seen2)
			}
			if h.hook.listCount(snapTestNS) != 0 {
				bt.Errorf("no-due expiry called ListActors %d times, want 0", h.hook.listCount(snapTestNS))
			}

			// Expiry Read is capped at 5 s even under a 30 s sweep deadline.
			hr, hmr := newBoundedSnapHarness(bt)
			createSrcEnv(bt, hr.srv, snapTestNS, "src")
			if _, err := hr.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "slow-read", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Second),
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(2 * time.Second)
			baseR := hmr.ConfigMapInterface
			hmr.onList = func(lctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
				if opts.FieldSelector == "metadata.name="+snapstore.ObjectName(snapTestNS, "slow-read") {
					<-lctx.Done()
					return nil, lctx.Err()
				}
				return baseR.List(lctx, opts)
			}
			rctx, cancelR := context.WithTimeout(ctx, 30*time.Second)
			defer cancelR()
			startR := time.Now()
			if _, err := hr.srv.SweepSnapshots(rctx, time.Now()); !errors.Is(err, context.DeadlineExceeded) || time.Since(startR) != 5*time.Second {
				bt.Errorf("stalled expiry Read = (%v, %v), want DeadlineExceeded at 5s", err, time.Since(startR))
			}
			if cm := trackerCM(hr.kube, snapstore.ObjectName(snapTestNS, "slow-read")); cm.Labels[snapstore.LabelState] != snapstore.StateActive {
				bt.Errorf("slow-read state = %q, want active", cm.Labels[snapstore.LabelState])
			}

			// Cancellation after Read skips Update.
			cctx, cancelC := context.WithCancel(ctx)
			var updateCalls atomic.Int32
			hmr.onList = func(lctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
				res, err := baseR.List(lctx, opts)
				if opts.FieldSelector == "metadata.name="+snapstore.ObjectName(snapTestNS, "slow-read") {
					cancelC()
				}
				return res, err
			}
			hmr.onUpdate = func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				updateCalls.Add(1)
				return baseR.Update(uctx, cm, opts)
			}
			if _, err := hr.srv.SweepSnapshots(cctx, time.Now()); !errors.Is(err, context.Canceled) || updateCalls.Load() != 0 {
				bt.Errorf("cancel after Read = (%v, updates=%d), want Canceled and 0 updates", err, updateCalls.Load())
			}
			hmr.onList = nil
			hmr.onUpdate = nil

			// DeletingSince uses the later of now and the wall clock.
			hc, _ := newBoundedSnapHarness(bt)
			createSrcEnv(bt, hc.srv, snapTestNS, "src")
			if _, err := hc.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "s-stale", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Second),
			}); err != nil {
				bt.Fatal(err)
			}
			if _, err := hc.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "s-fut", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Hour),
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(time.Minute)
			wall := time.Now().UTC()
			if n, err := hc.srv.SweepSnapshots(ctx, wall.Add(-30*time.Second)); n != 0 || err != nil {
				bt.Fatalf("stale-now sweep = (%d, %v), want (0, nil)", n, err)
			}
			synctest.Wait()
			if r, ok, _ := hc.store.Get(snapTestNS, "s-stale"); !ok || !r.DeletingSince.Equal(wall) {
				bt.Errorf("s-stale DeletingSince = %v, want wall %v", r.DeletingSince, wall)
			}
			fut := wall.Add(2 * time.Hour)
			if n, err := hc.srv.SweepSnapshots(ctx, fut); n != 1 || err != nil {
				bt.Fatalf("future-now sweep 1 = (%d, %v), want (1, nil)", n, err)
			}
			synctest.Wait()
			if r, ok, _ := hc.store.Get(snapTestNS, "s-fut"); !ok || !r.DeletingSince.Equal(fut) {
				bt.Errorf("s-fut DeletingSince = %v, want fut %v", r.DeletingSince, fut)
			}
			if n, err := hc.srv.SweepSnapshots(ctx, fut); n != 0 || err != nil || hc.ctrl.Tag(snapTestNS, "s-fut") == nil {
				bt.Fatalf("future-now sweep 2 = (%d, %v), want (0, nil) with s-fut kept", n, err)
			}
			if n, err := hc.srv.SweepSnapshots(ctx, fut.Add(apiservice.DefaultSnapshotDeleteGrace)); n != 1 || err != nil || hc.ctrl.Tag(snapTestNS, "s-fut") != nil {
				bt.Fatalf("future-now sweep 3 = (%d, %v), want (1, nil) with s-fut deleted", n, err)
			}

			// Outer cancellation during the delete phase overrides an earlier
			// expiry sub-deadline timeout with context.Canceled.
			ho, hmo := newBoundedSnapHarness(bt)
			rawO := ho.ctrl.Client()
			createSrcEnv(bt, ho.srv, snapTestNS, "src")
			if _, err := ho.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{Id: "due-1", SourceEnvironmentId: "src"}); err != nil {
				bt.Fatal(err)
			}
			if _, err := ho.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "due-1"}); err != nil {
				bt.Fatal(err)
			}
			for i := range 20 {
				if _, err := ho.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: fmt.Sprintf("exp-%02d", i), SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Second),
				}); err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			baseO := hmo.ConfigMapInterface
			hmo.onUpdate = func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				if strings.Contains(cm.Name, ".exp-") {
					<-uctx.Done()
					return nil, uctx.Err()
				}
				return baseO.Update(uctx, cm, opts)
			}
			octx, cancelO := context.WithTimeout(ctx, 4*time.Second)
			defer cancelO()
			ho.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				tag, err := rawO.DeleteTag(dctx, req)
				cancelO()
				return tag, err
			}
			delO, errO := ho.srv.SweepSnapshots(octx, time.Now())
			if delO != 1 || !errors.Is(errO, context.Canceled) || strings.Count(errO.Error(), snapSweepTimeoutPrefix) != 1 {
				bt.Errorf("expTO+outerCancel = (del=%d, err=%v), want 1, Canceled, and one timeout", delO, errO)
			}

			// An expiry-only tick leaves the delete-phase atespace cursor at 0.
			hk, _ := newBoundedSnapHarness(bt)
			for _, sp := range []string{"aaa-ns", "zzz-ns"} {
				seedSnapshotTemplate(hk.ctrl, sp, apiservice.DefaultTemplate, "tmpl-"+sp)
				createSrcEnv(bt, hk.srv, sp, "src")
				if _, err := hk.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "s1", Atespace: sp, SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Second),
				}); err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()
			time.Sleep(2 * time.Second)
			if n, err := hk.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("expiry-only tick = (%d, %v), want (0, nil)", n, err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			hk.hook.resetListCounts()
			if n, err := hk.srv.SweepSnapshots(ctx, time.Now()); n != 2 || err != nil {
				bt.Fatalf("delete tick = (%d, %v), want (2, nil)", n, err)
			}
			if got := hk.hook.listOrder(); !slices.Equal(got, []string{"aaa-ns", "zzz-ns"}) {
				bt.Errorf("ListActors order after expiry-only tick = %v, want [aaa-ns zzz-ns]", got)
			}
		})
	})

	t.Run("expiry_rate_limited_multi_atespace_backlog", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			const aaaCount = 1650
			ctrl := fakecontrol.New()
			hook := &snapSweepHookClient{ControlClient: ctrl.Client()}
			old := time.Now().UTC().Add(-2 * apiservice.DefaultSnapshotDeleteGrace)
			oldTS := metav1.NewTime(old)
			oldStr := old.Format(time.RFC3339Nano)

			seed := make([]runtime.Object, 0, aaaCount+3)
			addExp := func(sp, id string) {
				uid := "uid-" + sp + "-" + id
				seed = append(seed, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: snapstore.ObjectName(sp, id), Namespace: snapTestNS,
						UID: types.UID("cm-" + uid), ResourceVersion: "1", CreationTimestamp: oldTS,
						Labels: map[string]string{
							snapstore.LabelAtespace: sp,
							snapstore.LabelState:    snapstore.StateActive,
							snapstore.LabelDeadline: snapstore.DeadlineSet,
						},
					},
					Data: map[string]string{
						"uid": uid, "origin": snapstore.OriginUser, "expire_time": oldStr,
					},
				})
			}
			addDue := func(sp, id string) {
				uid := "uid-" + sp + "-" + id
				ctrl.AddTag(makeTag(sp, id, uid, "src", "tmpl-uid-1", snapCompleted, "gs://b/"+uid))
				seed = append(seed, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: snapstore.ObjectName(sp, id), Namespace: snapTestNS,
						UID: types.UID("cm-" + uid), ResourceVersion: "1", CreationTimestamp: oldTS,
						Labels: map[string]string{
							snapstore.LabelAtespace: sp,
							snapstore.LabelState:    snapstore.StateDeleting,
						},
					},
					Data: map[string]string{
						"uid": uid, "origin": snapstore.OriginUser, "deleting_since": oldStr,
					},
				})
			}
			for i := range aaaCount {
				addExp("aaa-ns", fmt.Sprintf("exp-%04d", i))
			}
			addExp("zzz-ns", "z-exp")
			addDue("aaa-ns", "a-due")
			addDue("zzz-ns", "z-due")

			kube := fake.NewSimpleClientset(seed...)
			likeTheAPIServer(kube)
			base := kube.CoreV1().ConfigMaps(snapTestNS)
			limiter := flowcontrol.NewTokenBucketRateLimiter(50, 100)
			var (
				limitOn      atomic.Bool
				injectedBoom atomic.Bool
				expReads     atomic.Int32
			)
			waitLimit := func(wctx context.Context) error {
				err := limiter.Wait(wctx)
				if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					return fmt.Errorf("client rate limiter Wait returned an error: %w", err)
				}
				return err
			}
			hm := &hookConfigMaps{
				ConfigMapInterface: base,
				onList: func(lctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
					name, single := strings.CutPrefix(opts.FieldSelector, "metadata.name=")
					if !single || !limitOn.Load() {
						return base.List(lctx, opts)
					}
					if strings.Contains(name, ".exp-") || strings.HasSuffix(name, ".z-exp") {
						expReads.Add(1)
					}
					if err := waitLimit(lctx); err != nil {
						return nil, err
					}
					out := &corev1.ConfigMapList{}
					if cm := trackerCM(kube, name); cm != nil {
						out.Items = append(out.Items, *cm)
					}
					return out, nil
				},
				onUpdate: func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
					if limitOn.Load() {
						if err := waitLimit(uctx); err != nil {
							return nil, err
						}
						if strings.Contains(cm.Name, ".exp-") && injectedBoom.CompareAndSwap(false, true) {
							return nil, errors.New("etcd boom")
						}
					}
					return base.Update(uctx, cm, opts)
				},
				onDelete: func(dctx context.Context, name string, opts metav1.DeleteOptions) error {
					if limitOn.Load() {
						if err := waitLimit(dctx); err != nil {
							return err
						}
					}
					return base.Delete(dctx, name, opts)
				},
			}
			store := runSnapStoreOn(bt, hm)
			srv := apiservice.New(ate.NewControlClient(hook), "127.0.0.1:1", "")
			srv.SnapshotStore = store
			bt.Cleanup(srv.Close)

			limitOn.Store(true)
			sweepCtx, cancel := context.WithTimeout(bt.Context(), envstore.SweepInterval)
			defer cancel()
			deleted, err := srv.SweepSnapshots(sweepCtx, time.Now())
			synctest.Wait()

			if deleted != 2 || ctrl.Tag("aaa-ns", "a-due") != nil || ctrl.Tag("zzz-ns", "z-due") != nil {
				bt.Fatalf("deleted = %d (err=%v), want both due tags deleted", deleted, err)
			}
			if cm := trackerCM(kube, snapstore.ObjectName("zzz-ns", "z-exp")); cm == nil || cm.Labels[snapstore.LabelState] != snapstore.StateDeleting {
				bt.Fatalf("zzz-ns/z-exp was starved on tick 1: %+v", cm)
			}
			if rem := len(store.Expired(time.Now())); rem == 0 || rem >= 1300 {
				bt.Fatalf("remaining expired = %d, want in (0, 1300)", rem)
			}
			if err == nil {
				bt.Fatal("expected timeout and rate-limiter summary error, got nil")
			}
			if got := strings.Count(err.Error(), snapSweepTimeoutPrefix); got != 1 {
				bt.Errorf("timeoutMsgCount = %d, want 1; err:\n%v", got, err)
			}
			if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "client rate limiter refused") {
				bt.Errorf("err missing DeadlineExceeded or rate-limiter summary: %v", err)
			}
			if !strings.Contains(err.Error(), "etcd boom") {
				bt.Errorf("unrelated error was swallowed: %v", err)
			}
			if lines := strings.Split(err.Error(), "\n"); len(lines) > 20 {
				bt.Errorf("error line count = %d, want <= 20", len(lines))
			}
			if got := expReads.Load(); got >= 600 {
				bt.Errorf("expiry reads = %d, want < 600 (dispatch should stop on rate-limit refusal)", got)
			}
		})
	})
}

// TestSN10SnapshotSetTTLOverLateInformer checks SN-10 and EM-10:
// SetSnapshotTimeToLive reads from the API server or retries on conflict when
// the informer is behind, never skipping a clear or reviving a deleting
// snapshot.
func TestSN10SnapshotSetTTLOverLateInformer(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h, feed := newLateSnapHarness(bt)
		ctx := bt.Context()
		createSrcEnv(bt, h.srv, snapTestNS, "src")

		// 1. Stale cached record: second move hits conflict, re-reads, and succeeds.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "s1", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Minute),
			Labels: map[string]string{"k": "v"},
		}); err != nil {
			bt.Fatal(err)
		}
		feed(snapTestNS, "s1")
		if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s1", TimeToLive: durationpb.New(time.Hour),
		}); err != nil {
			bt.Fatal(err)
		}
		second, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s1", TimeToLive: durationpb.New(3 * time.Hour),
		})
		if err != nil {
			bt.Fatalf("move over late informer: %v", err)
		}
		want := second.GetSnapshot().GetExpireTime().AsTime().UTC().Format(time.RFC3339Nano)
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s1")); cm.Data["expire_time"] != want || cm.Data["labels"] != `{"k":"v"}` {
			bt.Errorf("s1 cm = %+v, want expire %s and labels", cm.Data, want)
		}

		// 2. Informer has no record, API server has a deadline: clear removes it.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "s2", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Minute),
			Labels: map[string]string{"keep": "1"},
		}); err != nil {
			bt.Fatal(err)
		}
		if _, ok, _ := h.store.Get(snapTestNS, "s2"); ok {
			bt.Fatal("informer unexpectedly observed s2")
		}
		cleared, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Id: "s2"})
		if err != nil || cleared.GetSnapshot().GetExpireTime() != nil || !maps.Equal(cleared.GetSnapshot().GetLabels(), map[string]string{"keep": "1"}) {
			bt.Fatalf("clear s2 = (%v, %v)", cleared, err)
		}
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s2")); cm.Data["expire_time"] != "" || cm.Labels[snapstore.LabelDeadline] != "" {
			bt.Errorf("s2 still has deadline: %+v", cm)
		}

		// 3. Informer has record with no deadline, API server has a new deadline: clear removes it.
		feed(snapTestNS, "s2")
		if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s2", TimeToLive: durationpb.New(time.Minute),
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Id: "s2"}); err != nil {
			bt.Fatal(err)
		}
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s2")); cm.Data["expire_time"] != "" || cm.Labels[snapstore.LabelDeadline] != "" {
			bt.Errorf("s2 kept deadline after second clear: %+v", cm)
		}
		// Clearing again when the API server already holds no deadline is a no-op that keeps labels.
		s2RV := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s2")).ResourceVersion
		noop, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Id: "s2"})
		if err != nil || noop.GetSnapshot().GetExpireTime() != nil || !maps.Equal(noop.GetSnapshot().GetLabels(), map[string]string{"keep": "1"}) {
			bt.Fatalf("noop clear s2 = (%v, %v)", noop, err)
		}
		if got := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s2")).ResourceVersion; got != s2RV {
			bt.Errorf("noop clear s2 modified ResourceVersion: %s -> %s", s2RV, got)
		}

		// 4. Informer has no record, API server has active record with labels and unknown field: set preserves both.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "s3", SourceEnvironmentId: "src", Labels: map[string]string{"run": "r3"},
		}); err != nil {
			bt.Fatal(err)
		}
		cm3 := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s3"))
		cm3.Data["future_key"] = "keep"
		if _, err := h.kube.CoreV1().ConfigMaps(snapTestNS).Update(ctx, cm3, metav1.UpdateOptions{}); err != nil {
			bt.Fatal(err)
		}
		set3, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s3", TimeToLive: durationpb.New(time.Hour),
		})
		if err != nil || !maps.Equal(set3.GetSnapshot().GetLabels(), map[string]string{"run": "r3"}) {
			bt.Fatalf("set s3 = (%v, %v)", set3, err)
		}
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s3")); cm.Data["future_key"] != "keep" {
			bt.Errorf("s3 lost future_key: %v", cm.Data)
		}

		// 5. Informer misses deleting tombstone: both set and clear return FailedPrecondition.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "s4", SourceEnvironmentId: "src",
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s4"}); err != nil {
			bt.Fatal(err)
		}
		if _, ok, _ := h.store.Get(snapTestNS, "s4"); ok {
			bt.Fatal("informer unexpectedly observed s4")
		}
		for _, ttl := range []*durationpb.Duration{nil, durationpb.New(0), durationpb.New(time.Hour)} {
			if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "s4", TimeToLive: ttl,
			}); status.Code(err) != codes.FailedPrecondition {
				bt.Errorf("SetSnapshotTimeToLive(s4, %v) = %v, want FailedPrecondition", ttl, err)
			}
		}

		// 6. Informer shows active, API server is deleting: set retries and refuses.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "s5", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Hour),
		}); err != nil {
			bt.Fatal(err)
		}
		feed(snapTestNS, "s5")
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s5"}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s5", TimeToLive: durationpb.New(2 * time.Hour),
		}); status.Code(err) != codes.FailedPrecondition {
			bt.Errorf("SetSnapshotTimeToLive(s5 stale active) = %v, want FailedPrecondition", err)
		}
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s5")); cm.Labels[snapstore.LabelState] != snapstore.StateDeleting {
			bt.Errorf("s5 tombstone altered: %v", cm.Labels)
		}

		// 7. Informer caches deleting, API server removed the object: set
		// re-reads from the API server and creates a fresh active record.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "s6", SourceEnvironmentId: "src",
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s6"}); err != nil {
			bt.Fatal(err)
		}
		feed(snapTestNS, "s6")
		if err := h.kube.CoreV1().ConfigMaps(snapTestNS).Delete(ctx, snapstore.ObjectName(snapTestNS, "s6"), metav1.DeleteOptions{}); err != nil {
			bt.Fatal(err)
		}
		set6, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s6", TimeToLive: durationpb.New(time.Hour),
		})
		if err != nil || set6.GetSnapshot().GetExpireTime() == nil {
			bt.Fatalf("set s6 after removed tombstone = (%v, %v)", set6, err)
		}
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "s6")); cm == nil ||
			cm.Labels[snapstore.LabelState] != snapstore.StateActive ||
			cm.Labels[snapstore.LabelDeadline] != snapstore.DeadlineSet {
			bt.Errorf("s6 cm = %+v, want active with deadline=true", cm)
		}

		// 8. Unreadable ConfigMap: clear leaves it in place; positive TTL replaces it.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "s-corrupt", SourceEnvironmentId: "src",
		}); err != nil {
			bt.Fatal(err)
		}
		corruptUID := h.ctrl.Tag(snapTestNS, "s-corrupt").GetMetadata().GetUid()
		corruptName := snapstore.ObjectName(snapTestNS, "s-corrupt")
		if _, err := h.kube.CoreV1().ConfigMaps(snapTestNS).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: corruptName, Namespace: snapTestNS,
				Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateDeleting},
			},
			Data: map[string]string{"uid": corruptUID, "origin": snapstore.OriginUser, "labels": "{bad"},
		}, metav1.CreateOptions{}); err != nil {
			bt.Fatal(err)
		}
		clrCorrupt, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s-corrupt", TimeToLive: durationpb.New(0),
		})
		if err != nil || clrCorrupt.GetSnapshot().GetExpireTime() != nil {
			bt.Fatalf("clear s-corrupt = (%v, %v)", clrCorrupt, err)
		}
		if cm := trackerCM(h.kube, corruptName); cm == nil || cm.Labels[snapstore.LabelState] != snapstore.StateDeleting || cm.Data["labels"] != "{bad" {
			bt.Errorf("clear altered unreadable s-corrupt: %+v", cm)
		}
		setCorrupt, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s-corrupt", TimeToLive: durationpb.New(time.Hour),
		})
		if err != nil || setCorrupt.GetSnapshot().GetExpireTime() == nil {
			bt.Fatalf("set s-corrupt = (%v, %v)", setCorrupt, err)
		}
		if cm := trackerCM(h.kube, corruptName); cm == nil ||
			cm.Labels[snapstore.LabelState] != snapstore.StateActive ||
			cm.Labels[snapstore.LabelDeadline] != snapstore.DeadlineSet ||
			cm.Data["uid"] != corruptUID || cm.Data["labels"] != "" {
			bt.Errorf("set s-corrupt cm = %+v, want active replaced record", cm)
		}

		// 9. Other-UID ConfigMap (EM-14): clear is a no-op; positive TTL
		// re-reads GetTag and replaces without copying unknown metadata.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "s-other", SourceEnvironmentId: "src",
		}); err != nil {
			bt.Fatal(err)
		}
		otherUID := h.ctrl.Tag(snapTestNS, "s-other").GetMetadata().GetUid()
		otherName := snapstore.ObjectName(snapTestNS, "s-other")
		oldCM, err := h.kube.CoreV1().ConfigMaps(snapTestNS).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: otherName, Namespace: snapTestNS,
				Labels: map[string]string{
					snapstore.LabelAtespace: snapTestNS,
					snapstore.LabelState:    snapstore.StateActive,
					snapstore.LabelDeadline: snapstore.DeadlineSet,
				},
			},
			Data: map[string]string{
				"uid": "uid-old", "origin": snapstore.OriginUser,
				"labels":      `{"old":"1"}`,
				"expire_time": time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339Nano),
				"extra":       "drop",
			},
		}, metav1.CreateOptions{})
		if err != nil {
			bt.Fatal(err)
		}
		getsBefore := h.ctrl.TagGets()
		clrOther, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s-other", TimeToLive: durationpb.New(0),
		})
		if err != nil || clrOther.GetSnapshot().GetExpireTime() != nil || len(clrOther.GetSnapshot().GetLabels()) != 0 {
			bt.Fatalf("clear s-other = (%v, %v)", clrOther, err)
		}
		if got := h.ctrl.TagGets() - getsBefore; got != 1 {
			bt.Errorf("clear s-other GetTag calls = %d, want 1", got)
		}
		if cm := trackerCM(h.kube, otherName); cm == nil || cm.Data["uid"] != "uid-old" || cm.Data["expire_time"] == "" || cm.Data["labels"] != `{"old":"1"}` {
			bt.Errorf("clear altered other-UID s-other: %+v", cm)
		}

		raw := h.ctrl.Client()
		pubOther := makeTag(snapTestNS, "s-other", otherUID, "src", "tmpl-uid-1", snapCompleted, "gs://b/other")
		pubOther.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
		for _, tc := range []struct {
			name string
			tag  *ateapipb.Tag
			err  error
			want codes.Code
		}{
			{"notfound", nil, status.Error(codes.NotFound, "gone"), codes.NotFound},
			{"geterr", nil, status.Error(codes.Unavailable, "get down"), codes.Unavailable},
			{"replaced", makeTag(snapTestNS, "s-other", "uid-newer", "src", "tmpl-uid-1", snapCompleted, "gs://b/new"), nil, codes.Aborted},
			{"empty-uid", makeTag(snapTestNS, "s-other", "", "src", "tmpl-uid-1", snapCompleted, "gs://b/empty"), nil, codes.Internal},
			{"promoted", pubOther, nil, codes.FailedPrecondition},
		} {
			var calls atomic.Int32
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				if calls.Add(1) == 1 {
					return raw.GetTag(gctx, req)
				}
				return tc.tag, tc.err
			}
			if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "s-other", TimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != tc.want {
				bt.Errorf("s-other reread %s = %v, want %v", tc.name, err, tc.want)
			}
			if cm := trackerCM(h.kube, otherName); cm == nil || cm.Data["uid"] != "uid-old" {
				bt.Errorf("s-other reread %s replaced uid-old: %+v", tc.name, cm)
			}
		}
		h.hook.onGetTag = nil

		getsBefore = h.ctrl.TagGets()
		setOther, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "s-other", TimeToLive: durationpb.New(time.Hour),
		})
		if err != nil || setOther.GetSnapshot().GetExpireTime() == nil || len(setOther.GetSnapshot().GetLabels()) != 0 {
			bt.Fatalf("set s-other = (%v, %v)", setOther, err)
		}
		if got := h.ctrl.TagGets() - getsBefore; got != 2 {
			bt.Errorf("set s-other GetTag calls = %d, want 2", got)
		}
		if cm := trackerCM(h.kube, otherName); cm == nil || cm.UID == oldCM.UID ||
			cm.Data["uid"] != otherUID || cm.Data["extra"] != "" || cm.Data["labels"] != "" ||
			cm.Labels[snapstore.LabelDeadline] != snapstore.DeadlineSet {
			bt.Errorf("set s-other did not Replace cleanly: oldUID=%s cm=%+v", oldCM.UID, cm)
		}

		// 10. Post-Read missing-object Put error and ExistsError, plus pinning
		// the tag UID from try 0 across retries (with and without uid-2 CM).
		hb, hm := newBoundedSnapHarness(bt)
		baseB := hm.ConfigMapInterface
		createSrcEnv(bt, hb.srv, snapTestNS, "src")

		for _, tc := range []struct {
			id      string
			exists  bool
			wantErr codes.Code
		}{
			{"post-read-err", false, codes.Unavailable},
			{"post-read-exists", true, codes.OK},
		} {
			if _, err := hb.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: tc.id, SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Minute),
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			tagUID := hb.ctrl.Tag(snapTestNS, tc.id).GetMetadata().GetUid()
			var updCalls atomic.Int32
			hm.onUpdate = func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				if updCalls.Add(1) == 1 {
					if err := baseB.Delete(uctx, cm.Name, metav1.DeleteOptions{}); err != nil {
						return nil, err
					}
					return nil, makeConflictErr(cm.Name)
				}
				return baseB.Update(uctx, cm, opts)
			}
			hm.onCreate = func(cctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
				if !tc.exists {
					return nil, errors.New("put down")
				}
				if _, err := baseB.Create(cctx, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: cm.Name, Namespace: snapTestNS,
						Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateActive},
					},
					Data: map[string]string{"uid": tagUID, "origin": snapstore.OriginUser, "labels": `{"race":"1"}`},
				}, opts); err != nil {
					return nil, err
				}
				return nil, apierrors.NewAlreadyExists(configMapsGVR.GroupResource(), cm.Name)
			}
			resp, err := hb.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: tc.id, TimeToLive: durationpb.New(time.Hour),
			})
			if status.Code(err) != tc.wantErr {
				bt.Fatalf("%s = %v, want %v", tc.id, err, tc.wantErr)
			}
			if !tc.exists && !strings.Contains(err.Error(), "was not written") {
				bt.Errorf("%s err = %v, want 'was not written'", tc.id, err)
			}
			if tc.exists && (resp.GetSnapshot().GetExpireTime() == nil || !maps.Equal(resp.GetSnapshot().GetLabels(), map[string]string{"race": "1"})) {
				bt.Errorf("%s resp = %+v, want expire_time and race=1", tc.id, resp.GetSnapshot())
			}
			hm.onUpdate = nil
			hm.onCreate = nil
		}

		for _, withCM := range []bool{false, true} {
			id := "pin-nocm"
			tmplName := "t2-nocm"
			if withCM {
				id = "pin-withcm"
				tmplName = "t2-withcm"
			}
			tmplUID := "uid-" + tmplName
			uid2 := "uid-2-" + id
			if _, err := hb.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: id, SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Hour),
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			var (
				updCalls atomic.Int32
				rv2      string
			)
			hm.onUpdate = func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				if updCalls.Add(1) == 1 {
					seedSnapshotTemplate(hb.ctrl, snapTestNS, tmplName, tmplUID)
					hb.ctrl.AddTag(makeTag(snapTestNS, id, uid2, "src", tmplUID, snapCompleted, "gs://b/"+uid2))
					if err := baseB.Delete(uctx, cm.Name, metav1.DeleteOptions{}); err != nil {
						return nil, err
					}
					if withCM {
						cm2, err := baseB.Create(uctx, &corev1.ConfigMap{
							ObjectMeta: metav1.ObjectMeta{
								Name: cm.Name, Namespace: snapTestNS,
								Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateActive},
							},
							Data: map[string]string{
								"uid": uid2, "origin": snapstore.OriginUser,
								"template_name": tmplName, "template_uid": tmplUID,
								"labels": `{"owner":"v2"}`,
							},
						}, metav1.CreateOptions{})
						if err != nil {
							return nil, err
						}
						rv2 = cm2.ResourceVersion
					}
					return nil, makeConflictErr(cm.Name)
				}
				return baseB.Update(uctx, cm, opts)
			}
			if _, err := hb.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: id, TimeToLive: durationpb.New(time.Second),
			}); status.Code(err) != codes.Aborted {
				bt.Fatalf("%s err = %v, want Aborted", id, err)
			}
			if updCalls.Load() != 1 {
				bt.Errorf("%s Update calls = %d, want 1", id, updCalls.Load())
			}
			hm.onUpdate = nil
			cm := trackerCM(hb.kube, snapstore.ObjectName(snapTestNS, id))
			if !withCM {
				if cm != nil {
					bt.Errorf("%s wrote ConfigMap for uid-2: %+v", id, cm)
				}
			} else if cm == nil || cm.Data["uid"] != uid2 || cm.ResourceVersion != rv2 ||
				cm.Data["expire_time"] != "" || cm.Data["template_name"] != tmplName || cm.Data["labels"] != `{"owner":"v2"}` {
				bt.Errorf("%s altered uid-2 ConfigMap: rv2=%s cm=%+v", id, rv2, cm)
			}
			synctest.Wait()
			got, err := hb.srv.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: id})
			if err != nil || got.GetSnapshot().GetTemplate().GetName() != tmplName || got.GetSnapshot().GetExpireTime() != nil {
				bt.Errorf("%s GetSnapshot = (%v, %v), want template %s and nil expire_time", id, got, err, tmplName)
			}
		}
		assertNoGetOrPatch(bt, h.kube)
		assertNoGetOrPatch(bt, hb.kube)
	})
}

// TestSN10SnapshotDeleteStopsAfterFiveRefusals checks SN-10 and EM-I: an
// expired snapshot enters deleting, waits DefaultSnapshotDeleteGrace, counts 5
// permanent FailedPrecondition refusals at least 15 s apart, sets both
// ate-env.dev/snapshot-state=failed and ate-env.dev/snapshot-deadline=failed
// while preserving labels and expire_time, logs and increments
// ate_env_api_snapshot_delete_failed_total once, and resets both labels on a
// subsequent DeleteSnapshot(force=false).
func TestSN10SnapshotDeleteStopsAfterFiveRefusals(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		logs := captureStdLog(bt)
		h, _ := newBoundedSnapHarness(bt)
		metrics := telemetry.NewMetrics()
		h.srv.Metrics = metrics
		ctx := bt.Context()
		createSrcEnv(bt, h.srv, snapTestNS, "src")

		resp, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "stuck", SourceEnvironmentId: "src",
			TimeToLive: durationpb.New(time.Minute),
			Labels:     map[string]string{"run": "r1"},
		})
		if err != nil {
			bt.Fatal(err)
		}
		wantExp := resp.GetSnapshot().GetExpireTime().AsTime().UTC().Format(time.RFC3339Nano)
		synctest.Wait()

		// Expire into deleting.
		time.Sleep(time.Minute)
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
			bt.Fatalf("expire sweep = (%d, %v)", n, err)
		}
		synctest.Wait()
		cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "stuck"))
		if cm.Labels[snapstore.LabelState] != snapstore.StateDeleting ||
			cm.Labels[snapstore.LabelDeadline] != snapstore.DeadlineSet ||
			cm.Data["expire_time"] != wantExp || cm.Data["labels"] != `{"run":"r1"}` {
			bt.Fatalf("after expire cm = %+v", cm)
		}

		// Wait grace, then refuse DeleteTag with FailedPrecondition.
		time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
		var deleteCalls atomic.Int32
		h.hook.onDeleteTag = func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
			deleteCalls.Add(1)
			return nil, status.Error(codes.FailedPrecondition, "held")
		}
		for try := 1; try <= 5; try++ {
			if try > 1 {
				time.Sleep(15 * time.Second)
			}
			n, err := h.srv.SweepSnapshots(ctx, time.Now())
			synctest.Wait()
			if n != 0 {
				bt.Fatalf("try %d deleted = %d", try, n)
			}
			if try < 5 && err == nil {
				bt.Fatalf("try %d err = nil, want refusal error", try)
			}
			if try == 5 && err != nil {
				bt.Fatalf("try 5 err = %v, want nil after marking failed", err)
			}
			if try == 1 {
				// Within 15 s, a second refusal is deduplicated.
				time.Sleep(5 * time.Second)
				if _, err := h.srv.SweepSnapshots(ctx, time.Now()); err != nil {
					bt.Fatalf("dedup sweep err = %v, want nil", err)
				}
				synctest.Wait()
				if r, _, _ := h.store.Get(snapTestNS, "stuck"); r.DeleteFailures != 1 {
					bt.Fatalf("dedup failures = %d, want 1", r.DeleteFailures)
				}
			}
		}

		cm = trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "stuck"))
		if cm.Labels[snapstore.LabelState] != snapstore.StateFailed ||
			cm.Labels[snapstore.LabelDeadline] != snapstore.DeadlineFailed ||
			cm.Data["expire_time"] != wantExp || cm.Data["labels"] != `{"run":"r1"}` {
			bt.Fatalf("failed cm = %+v", cm)
		}
		callsAtStop := deleteCalls.Load()
		time.Sleep(time.Minute)
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
			bt.Fatalf("post-fail sweep = (%d, %v)", n, err)
		}
		if deleteCalls.Load() != callsAtStop {
			bt.Errorf("sweep retried failed snapshot: %d -> %d", callsAtStop, deleteCalls.Load())
		}
		if got := strings.Count(logs.String(), "the delete sweep stops for ate-env/stuck"); got != 1 {
			bt.Errorf("stop log count = %d, want 1; logs:\n%s", got, logs.String())
		}
		if !strings.Contains(logs.String(), snapstore.LabelDeadline+"="+snapstore.DeadlineFailed) {
			bt.Errorf("stop log missing %s=%s; logs:\n%s", snapstore.LabelDeadline, snapstore.DeadlineFailed, logs.String())
		}
		if got := snapshotFailedTotal(bt, metrics, snapTestNS); got != 1 {
			bt.Errorf("metric = %v, want 1", got)
		}

		// SetSnapshotTimeToLive refuses a failed record; DeleteSnapshot(force=false)
		// resets state=deleting and snapshot-deadline=true while keeping labels and expire_time.
		if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
			Id: "stuck", TimeToLive: durationpb.New(time.Hour),
		}); status.Code(err) != codes.FailedPrecondition {
			bt.Errorf("SetSnapshotTimeToLive(failed) = %v, want FailedPrecondition", err)
		}
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "stuck"}); err != nil {
			bt.Fatalf("DeleteSnapshot(reset): %v", err)
		}
		cm = trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "stuck"))
		if cm.Labels[snapstore.LabelState] != snapstore.StateDeleting ||
			cm.Labels[snapstore.LabelDeadline] != snapstore.DeadlineSet ||
			cm.Data["expire_time"] != wantExp || cm.Data["labels"] != `{"run":"r1"}` {
			bt.Errorf("reset cm = %+v", cm)
		}
		assertNoGetOrPatch(bt, h.kube)
	})
}

// TestSN10SnapshotTimeToLiveRefusals checks SN-10 error cases: invalid,
// negative, and overflowing durations, timestamp overflow, zero-TTL and
// store-off ordering, invalid ForkEnvironment combinations, and
// SetSnapshotTimeToLive refusals, conflicts, timeouts, and cancellation.
func TestSN10SnapshotTimeToLiveRefusals(t *testing.T) {
	t.Run("store_off_ordering_and_zero_ttl", func(t *testing.T) {
		ctrl := fakecontrol.New()
		seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
		var suspends atomic.Int32
		ctrl.OnSuspendActor = func(context.Context) error {
			suspends.Add(1)
			return nil
		}
		srv := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
		t.Cleanup(srv.Close)
		ctx := t.Context()
		createSrcEnv(t, srv, snapTestNS, "src")
		ctrl.AddTag(makeTag(snapTestNS, "existing", "uid-ex", "src", "tmpl-uid-1", snapCompleted, "gs://b/ex"))

		// SN-1 / SN-3 validation runs before store-off FailedPrecondition.
		for _, id := range []string{"Bad_ID", "fork-1", "tmpl-uid-1"} {
			if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: id, SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Minute),
			}); status.Code(err) != codes.InvalidArgument {
				t.Errorf("CreateSnapshot(%q) = %v, want InvalidArgument", id, err)
			}
			if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", Count: 1, SnapshotId: id, SnapshotTimeToLive: durationpb.New(time.Minute),
			}); status.Code(err) != codes.InvalidArgument {
				t.Errorf("ForkEnvironment(%q) = %v, want InvalidArgument", id, err)
			}
		}
		// snapshot_time_to_live (including 0s) with source_snapshot or empty snapshot_id.
		for _, d := range []*durationpb.Duration{durationpb.New(0), durationpb.New(time.Minute)} {
			if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				SourceSnapshot: "existing", Count: 1, SnapshotTimeToLive: d,
			}); status.Code(err) != codes.InvalidArgument {
				t.Errorf("Fork(source_snapshot, ttl=%v) = %v, want InvalidArgument", d, err)
			}
			if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
				Id: "src", Count: 1, SnapshotTimeToLive: d,
			}); status.Code(err) != codes.InvalidArgument {
				t.Errorf("Fork(no snapshot_id, ttl=%v) = %v, want InvalidArgument", d, err)
			}
		}
		// Positive TTL and SetSnapshotTimeToLive (even 0/nil) return FailedPrecondition before GetTag.
		if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "existing", SourceEnvironmentId: "src", TimeToLive: durationpb.New(time.Minute),
		}); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("CreateSnapshot(ttl, off) = %v, want FailedPrecondition", err)
		}
		if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Count: 1, SnapshotId: "existing", SnapshotTimeToLive: durationpb.New(time.Minute),
		}); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("ForkEnvironment(ttl, off) = %v, want FailedPrecondition", err)
		}
		for _, d := range []*durationpb.Duration{nil, durationpb.New(0), durationpb.New(time.Minute)} {
			if _, err := srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "existing", TimeToLive: d,
			}); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("SetSnapshotTimeToLive(%v, off) = %v, want FailedPrecondition", d, err)
			}
		}
		if ctrl.TagGets() != 0 || suspends.Load() != 0 || ctrl.TagCreates() != 0 {
			t.Fatalf("refusals hit tag RPCs: gets=%d suspends=%d creates=%d", ctrl.TagGets(), suspends.Load(), ctrl.TagCreates())
		}

		// Explicit zero TTL on CreateSnapshot and ForkEnvironment(snapshot_id) succeeds with store off.
		if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "zero-c", SourceEnvironmentId: "src", TimeToLive: durationpb.New(0),
		}); err != nil {
			t.Fatalf("CreateSnapshot(0s, off): %v", err)
		}
		if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "zero-f", Ids: []string{"zf-0"}, SnapshotTimeToLive: durationpb.New(0),
		}); err != nil {
			t.Fatalf("ForkEnvironment(0s, off): %v", err)
		}
	})

	t.Run("durations_tags_conflicts_and_timeouts", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h, hm := newBoundedSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			createSrcEnv(bt, h.srv, snapTestNS, "src")

			maxSec := int64(math.MaxInt64 / int64(time.Second))
			maxNanos := int32(math.MaxInt64 % int64(time.Second))
			badDurations := []*durationpb.Duration{
				durationpb.New(-time.Nanosecond),
				{Seconds: -100},
				{Seconds: 1, Nanos: -1},
				{Seconds: 0, Nanos: 1_000_000_000},
				{Seconds: maxSec, Nanos: maxNanos + 1},
				{Seconds: maxSec + 1},
			}
			for _, d := range badDurations {
				if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "s", SourceEnvironmentId: "src", TimeToLive: d,
				}); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "time_to_live") {
					bt.Errorf("CreateSnapshot(%v) = %v", d, err)
				}
				if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
					Id: "src", Count: 1, SnapshotId: "s", SnapshotTimeToLive: d,
				}); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "snapshot_time_to_live") {
					bt.Errorf("ForkEnvironment(%v) = %v", d, err)
				}
				if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
					Id: "s", TimeToLive: d,
				}); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "time_to_live") {
					bt.Errorf("SetSnapshotTimeToLive(%v) = %v", d, err)
				}
			}

			// Exact math.MaxInt64 ns is accepted when expire_time fits year <= 9999.
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "max-ok", SourceEnvironmentId: "src", TimeToLive: &durationpb.Duration{Seconds: maxSec, Nanos: maxNanos},
			}); err != nil {
				bt.Fatalf("CreateSnapshot(max duration): %v", err)
			}

			// expire_time past year 9999 returns InvalidArgument and rolls back the tag.
			h.hook.onCreateTag = func(cctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.CreateTag(cctx, req)
				if err != nil {
					return nil, err
				}
				tag.Metadata.CreateTime = timestamppb.New(time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC))
				return tag, nil
			}
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "y10k", SourceEnvironmentId: "src", TimeToLive: durationpb.New(10 * time.Second),
			}); status.Code(err) != codes.InvalidArgument {
				bt.Fatalf("y10k err = %v, want InvalidArgument", err)
			}
			if h.ctrl.Tag(snapTestNS, "y10k") != nil {
				bt.Errorf("y10k tag was not rolled back")
			}
			h.hook.onCreateTag = nil

			// SetSnapshotTimeToLive tag-state refusals.
			h.ctrl.AddTag(makeTag(snapTestNS, "golden", "u-g", "golden", "golden", snapCompleted, "gs://b/g"))
			pub := makeTag(snapTestNS, "pub", "u-p", "src", "tmpl-uid-1", snapCompleted, "gs://b/p")
			pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
			h.ctrl.AddTag(pub)
			h.ctrl.AddTag(makeTag(snapTestNS, "no-uid", "", "src", "tmpl-uid-1", snapCompleted, "gs://b/n"))
			delTag := makeTag(snapTestNS, "sub-del", "u-d", "src", "tmpl-uid-1", snapCompleted, "gs://b/d")
			delTag.Metadata.DeleteTime = timestamppb.New(time.Now())
			h.ctrl.AddTag(delTag)

			for id, want := range map[string]codes.Code{
				"missing": codes.NotFound,
				"no-uid":  codes.Internal,
				"sub-del": codes.FailedPrecondition,
			} {
				if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
					Id: id, TimeToLive: durationpb.New(time.Minute),
				}); status.Code(err) != want {
					bt.Errorf("SetSnapshotTimeToLive(%s) = %v, want %v", id, err, want)
				}
			}
			for id, wantSub := range map[string]string{
				"golden": "cannot have its deadline changed",
				"pub":    "only TAG_SCOPE_ATESPACE can have its deadline changed",
			} {
				for _, ttl := range []*durationpb.Duration{durationpb.New(0), durationpb.New(time.Minute)} {
					_, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
						Id: id, TimeToLive: ttl,
					})
					if status.Code(err) != codes.FailedPrecondition ||
						!strings.Contains(err.Error(), wantSub) ||
						strings.Contains(err.Error(), "deleted") {
						bt.Errorf("SetSnapshotTimeToLive(%s, %v) = %v, want FailedPrecondition containing %q without 'deleted'", id, ttl, err, wantSub)
					}
				}
			}

			// ListActorTemplates failure returns the error before writing to the store.
			if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
				Id: "tmpl-err", SourceEnvironmentId: "src",
			}); err != nil {
				bt.Fatal(err)
			}
			h.hook.onListActorTemplates = func(context.Context, *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error) {
				return nil, status.Error(codes.Unavailable, "templates down")
			}
			if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "tmpl-err", TimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "templates down") {
				bt.Errorf("SetSnapshotTimeToLive(tmpl-err) = %v, want Unavailable", err)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "tmpl-err")) != nil {
				bt.Errorf("tmpl-err wrote a ConfigMap despite ListActorTemplates error")
			}
			h.hook.onListActorTemplates = nil

			// 3 conflicts -> Aborted.
			synctest.Wait()
			var updates atomic.Int32
			hm.onUpdate = func(_ context.Context, cm *corev1.ConfigMap, _ metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				updates.Add(1)
				return nil, makeConflictErr(cm.Name)
			}
			if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "max-ok", TimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != codes.Aborted || updates.Load() != 3 {
				bt.Errorf("conflict = (%v, updates=%d), want Aborted after 3", err, updates.Load())
			}

			// Store timeout (10 s) -> Unavailable; caller cancel -> Canceled.
			hm.onUpdate = func(uctx context.Context, _ *corev1.ConfigMap, _ metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				<-uctx.Done()
				return nil, uctx.Err()
			}
			start := time.Now()
			if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "max-ok", TimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != codes.Unavailable || time.Since(start) != 10*time.Second {
				bt.Errorf("timeout = (%v, %v), want Unavailable at 10s", err, time.Since(start))
			}
			cctx, cancel := context.WithCancel(ctx)
			hm.onUpdate = func(uctx context.Context, _ *corev1.ConfigMap, _ metav1.UpdateOptions) (*corev1.ConfigMap, error) {
				cancel()
				return nil, uctx.Err()
			}
			if _, err := h.srv.SetSnapshotTimeToLive(cctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "max-ok", TimeToLive: durationpb.New(time.Hour),
			}); status.Code(err) != codes.Canceled {
				bt.Errorf("cancel = %v, want Canceled", err)
			}
			hm.onUpdate = nil

			// Read timeout reports "was not read"; caller cancel stays Canceled.
			base := hm.ConfigMapInterface
			hm.onList = func(lctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
				if strings.HasPrefix(opts.FieldSelector, "metadata.name=") {
					<-lctx.Done()
					return nil, lctx.Err()
				}
				return base.List(lctx, opts)
			}
			start = time.Now()
			if _, err := h.srv.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "tmpl-err", TimeToLive: durationpb.New(0),
			}); status.Code(err) != codes.Unavailable || time.Since(start) != 10*time.Second ||
				!strings.Contains(err.Error(), "was not read") || strings.Contains(err.Error(), "was not written") {
				bt.Errorf("read timeout = (%v, %v), want Unavailable 'was not read' at 10s", err, time.Since(start))
			}
			rcctx, cancelRead := context.WithCancel(ctx)
			hm.onList = func(lctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
				if strings.HasPrefix(opts.FieldSelector, "metadata.name=") {
					cancelRead()
					return nil, lctx.Err()
				}
				return base.List(lctx, opts)
			}
			if _, err := h.srv.SetSnapshotTimeToLive(rcctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
				Id: "tmpl-err", TimeToLive: durationpb.New(0),
			}); status.Code(err) != codes.Canceled {
				bt.Errorf("read cancel = %v, want Canceled", err)
			}
			hm.onList = nil
		})
	})
}

// TestSN11MaxSnapshotsPerAtespaceQuota checks SN-11: default 0 is unlimited
// with zero ListTags calls, positive cap works with store on and off, counts
// all non-golden tags (user, fork-*, pending, deleting, non-atespace scope)
// while skipping golden tags, runs after GetTag AlreadyExists and before
// SuspendLocal/CreateTag, shares one check across coalesced forks, leaves
// ForkEnvironment(source_snapshot) unblocked, isolates atespaces, and fails
// closed on ListTags errors.
func TestSN11MaxSnapshotsPerAtespaceQuota(t *testing.T) {
	for _, storeOn := range []bool{false, true} {
		name := "store_off"
		if storeOn {
			name = "store_on"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				var (
					ctrl *fakecontrol.Server
					srv  *apiservice.Server
				)
				if storeOn {
					h := newSnapHarness(bt)
					ctrl, srv = h.ctrl, h.srv
				} else {
					ctrl = fakecontrol.New()
					seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
					srv = apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
					bt.Cleanup(srv.Close)
				}
				seedSnapshotTemplate(ctrl, "other", apiservice.DefaultTemplate, "tmpl-uid-other")
				ctx := bt.Context()
				createSrcEnv(bt, srv, snapTestNS, "src")
				createSrcEnv(bt, srv, "other", "src")

				// Default 0: unlimited and zero ListTags calls.
				if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "user-1", SourceEnvironmentId: "src",
				}); err != nil {
					bt.Fatal(err)
				}
				if ctrl.TagLists() != 0 {
					bt.Fatalf("default 0 called ListTags %d times", ctrl.TagLists())
				}

				// Add 4 more non-golden tags (fork-*, pending, deleting, published) + 1 golden tag.
				ctrl.AddTag(makeTag(snapTestNS, "fork-1", "u-f", "src", "tmpl-uid-1", snapCompleted, "gs://b/f"))
				ctrl.AddTag(makeTag(snapTestNS, "pend-1", "u-p", "src", "tmpl-uid-1", ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, ""))
				del := makeTag(snapTestNS, "del-1", "u-d", "src", "tmpl-uid-1", snapCompleted, "gs://b/d")
				del.Metadata.DeleteTime = timestamppb.New(time.Now())
				ctrl.AddTag(del)
				pub := makeTag(snapTestNS, "pub-1", "u-pub", "src", "tmpl-uid-1", snapCompleted, "gs://b/pub")
				pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
				ctrl.AddTag(pub)
				ctrl.AddTag(makeTag(snapTestNS, "tmpl-uid-1", "u-gold", "tmpl-uid-1", "tmpl-uid-1", snapCompleted, "gs://b/gold"))

				// 5 non-golden tags (golden skipped): limit 6 allows one more, making 6.
				srv.MaxSnapshotsPerAtespace = 6
				if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "user-2", SourceEnvironmentId: "src",
				}); err != nil {
					bt.Fatalf("CreateSnapshot at 5/6 (plus golden): %v", err)
				}

				// At 6/6: GetTag AlreadyExists runs before quota on named creates,
				// and ephemeral ForkEnvironment checks source NotFound before quota.
				listsBefore := ctrl.TagLists()
				if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "user-1", SourceEnvironmentId: "src",
				}); status.Code(err) != codes.AlreadyExists || ctrl.TagLists() != listsBefore {
					bt.Errorf("existing id = %v (lists delta %d), want AlreadyExists before ListTags", err, ctrl.TagLists()-listsBefore)
				}
				if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
					Id: "src", SnapshotId: "user-1", Ids: []string{"dup-0"},
				}); status.Code(err) != codes.AlreadyExists || ctrl.TagLists() != listsBefore {
					bt.Errorf("existing fork snapshot_id = %v (lists delta %d), want AlreadyExists before ListTags", err, ctrl.TagLists()-listsBefore)
				}
				if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
					Id: "missing", Ids: []string{"miss-0"},
				}); status.Code(err) != codes.NotFound || ctrl.TagLists() != listsBefore {
					bt.Errorf("ephemeral fork missing source = %v (lists delta %d), want NotFound before ListTags", err, ctrl.TagLists()-listsBefore)
				}

				// CreateSnapshot, Fork(snapshot_id), and Fork(id) all fail with
				// ResourceExhausted before SuspendLocal and CreateTag.
				var suspends atomic.Int32
				ctrl.OnSuspendActor = func(context.Context) error {
					suspends.Add(1)
					return nil
				}
				createsBefore := ctrl.TagCreates()
				checkQuotaErr := func(what string, err error) {
					bt.Helper()
					if status.Code(err) != codes.ResourceExhausted ||
						!strings.Contains(err.Error(), snapTestNS) ||
						!strings.Contains(err.Error(), "6") {
						bt.Errorf("%s = %v, want ResourceExhausted naming %s and 6", what, err, snapTestNS)
					}
				}
				_, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "user-3", SourceEnvironmentId: "src",
				})
				checkQuotaErr("CreateSnapshot", err)
				_, err = srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
					Id: "src", SnapshotId: "user-3", Ids: []string{"c1"},
				})
				checkQuotaErr("Fork(snapshot_id)", err)
				_, err = srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
					Id: "src", Ids: []string{"c2"},
				})
				checkQuotaErr("Fork(id)", err)
				if suspends.Load() != 0 || ctrl.TagCreates() != createsBefore {
					bt.Fatalf("quota refusal suspended=%d or created=%d", suspends.Load(), ctrl.TagCreates()-createsBefore)
				}

				// Above capacity (6/4) names both count and limit.
				srv.MaxSnapshotsPerAtespace = 4
				if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "user-3", SourceEnvironmentId: "src",
				}); status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "6") || !strings.Contains(err.Error(), "4") {
					bt.Errorf("6/4 err = %v, want count 6 and limit 4", err)
				}

				// ForkEnvironment(source_snapshot) is not blocked.
				if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
					SourceSnapshot: "user-1", Ids: []string{"from-snap-0"},
				}); err != nil {
					bt.Fatalf("Fork(source_snapshot) blocked by quota: %v", err)
				}

				// Other atespace is isolated and succeeds.
				ctrl.OnSuspendActor = nil
				if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "other-1", Atespace: "other", SourceEnvironmentId: "src",
				}); err != nil {
					bt.Fatalf("other atespace CreateSnapshot: %v", err)
				}

				// ListTags error fails closed.
				ctrl.OnListTags = func(context.Context, *ateapipb.ListTagsRequest) error {
					return status.Error(codes.Unavailable, "list down")
				}
				if _, err := srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
					Id: "other-2", Atespace: "other", SourceEnvironmentId: "src",
				}); status.Code(err) != codes.Unavailable {
					bt.Errorf("ListTags error = %v, want Unavailable", err)
				}
			})
		})
	}

	t.Run("coalesced_fork_shares_one_quota_check", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctrl := fakecontrol.New()
			seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
			srv := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
			srv.MaxSnapshotsPerAtespace = 1
			bt.Cleanup(srv.Close)
			ctx := bt.Context()
			createSrcEnv(bt, srv, snapTestNS, "src")

			entered := make(chan struct{}, 2)
			release := make(chan struct{})
			ctrl.OnListTags = func(context.Context, *ateapipb.ListTagsRequest) error {
				entered <- struct{}{}
				<-release
				return nil
			}
			var (
				r1, r2 *ateenvv1alpha.ForkEnvironmentResponse
				e1, e2 error
				wg     sync.WaitGroup
			)
			wg.Go(func() {
				r1, e1 = srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"c1"}})
			})
			<-entered
			wg.Go(func() {
				r2, e2 = srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"c2"}})
			})
			synctest.Wait()
			close(release)
			wg.Wait()

			if e1 != nil || e2 != nil || r1.GetSourceTag() != r2.GetSourceTag() {
				bt.Fatalf("coalesced forks = (%v, %v), (%v, %v)", r1, e1, r2, e2)
			}
			if ctrl.TagLists() != 1 || ctrl.TagCreates() != 1 {
				bt.Errorf("lists=%d creates=%d, want 1 and 1", ctrl.TagLists(), ctrl.TagCreates())
			}
		})
	})
}
