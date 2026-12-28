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
	"log"
	"os"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
)

const snapTestNS = "ate-env"

var configMapsGVR = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

func captureStdLog(t *testing.T) *syncLogBuffer {
	t.Helper()
	buf := &syncLogBuffer{}
	prev := log.Writer()
	if prev == nil {
		prev = os.Stderr
	}
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return buf
}

// snapSweepHookClient intercepts selected ControlClient RPCs while delegating
// everything else to fakecontrol.
type snapSweepHookClient struct {
	ateapipb.ControlClient
	mu sync.Mutex

	listActorsBySpace map[string]int

	onCreateActor        func(context.Context, *ateapipb.CreateActorRequest) (*ateapipb.Actor, error)
	onDeleteActor        func(context.Context, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error)
	onCreateEgressPolicy func(context.Context, *ateapipb.CreateActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error)
	onCreateTag          func(context.Context, *ateapipb.CreateTagRequest) (*ateapipb.Tag, error)
	onGetTag             func(context.Context, *ateapipb.GetTagRequest) (*ateapipb.Tag, error)
	onListActors         func(context.Context, *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error)
	onDeleteTag          func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error)
}

func (c *snapSweepHookClient) CreateActor(ctx context.Context, req *ateapipb.CreateActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	c.mu.Lock()
	fn := c.onCreateActor
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.CreateActor(ctx, req, opts...)
}

func (c *snapSweepHookClient) DeleteActor(ctx context.Context, req *ateapipb.DeleteActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	c.mu.Lock()
	fn := c.onDeleteActor
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.DeleteActor(ctx, req, opts...)
}

func (c *snapSweepHookClient) CreateActorEgressPolicy(ctx context.Context, req *ateapipb.CreateActorEgressPolicyRequest, opts ...grpc.CallOption) (*ateapipb.EgressPolicy, error) {
	c.mu.Lock()
	fn := c.onCreateEgressPolicy
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.CreateActorEgressPolicy(ctx, req, opts...)
}

func (c *snapSweepHookClient) CreateTag(ctx context.Context, req *ateapipb.CreateTagRequest, opts ...grpc.CallOption) (*ateapipb.Tag, error) {
	c.mu.Lock()
	fn := c.onCreateTag
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.CreateTag(ctx, req, opts...)
}

func (c *snapSweepHookClient) GetTag(ctx context.Context, req *ateapipb.GetTagRequest, opts ...grpc.CallOption) (*ateapipb.Tag, error) {
	c.mu.Lock()
	fn := c.onGetTag
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.GetTag(ctx, req, opts...)
}

func (c *snapSweepHookClient) ListActors(ctx context.Context, req *ateapipb.ListActorsRequest, opts ...grpc.CallOption) (*ateapipb.ListActorsResponse, error) {
	c.mu.Lock()
	if c.listActorsBySpace == nil {
		c.listActorsBySpace = make(map[string]int)
	}
	c.listActorsBySpace[req.GetAtespace()]++
	fn := c.onListActors
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.ListActors(ctx, req, opts...)
}

func (c *snapSweepHookClient) DeleteTag(ctx context.Context, req *ateapipb.DeleteTagRequest, opts ...grpc.CallOption) (*ateapipb.Tag, error) {
	c.mu.Lock()
	fn := c.onDeleteTag
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.DeleteTag(ctx, req, opts...)
}

func (c *snapSweepHookClient) resetListCounts() {
	c.mu.Lock()
	c.listActorsBySpace = make(map[string]int)
	c.mu.Unlock()
}

func (c *snapSweepHookClient) listCount(atespace string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.listActorsBySpace[atespace]
}

type snapHarness struct {
	ctrl  *fakecontrol.Server
	hook  *snapSweepHookClient
	kube  *fake.Clientset
	store *snapstore.Store
	srv   *apiservice.Server
}

func newSnapHarness(t *testing.T, objects ...runtime.Object) *snapHarness {
	t.Helper()
	ctrl := fakecontrol.New()
	seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
	hook := &snapSweepHookClient{ControlClient: ctrl.Client()}
	kube := fake.NewSimpleClientset(objects...)
	likeTheAPIServer(kube)
	store := runSnapStore(t, kube)
	srv := apiservice.New(ate.NewControlClient(hook), "127.0.0.1:1", "")
	srv.SnapshotStore = store
	t.Cleanup(srv.Close)
	return &snapHarness{ctrl: ctrl, hook: hook, kube: kube, store: store, srv: srv}
}

// ctxCheckingMaps fails Create when ctx is already canceled or has no deadline,
// verifying that detached writes use context.WithoutCancel with a timeout.
type ctxCheckingMaps struct {
	corev1client.ConfigMapInterface
}

func (m ctxCheckingMaps) Create(ctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("expected bounded deadline on Create")
	}
	return m.ConfigMapInterface.Create(ctx, cm, opts)
}

func runSnapStore(t *testing.T, kube *fake.Clientset) *snapstore.Store {
	t.Helper()
	store := snapstore.New(kube.CoreV1().ConfigMaps(snapTestNS), snapTestNS)
	if err := store.Run(t.Context(), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return store
}

// trackerCM reads a ConfigMap directly from the fake tracker without recording
// a "get" action on kube.Actions().
func trackerCM(kube *fake.Clientset, name string) *corev1.ConfigMap {
	obj, err := kube.Tracker().Get(configMapsGVR, snapTestNS, name)
	if err != nil {
		return nil
	}
	return obj.(*corev1.ConfigMap).DeepCopy()
}

func trackerSnapCount(t *testing.T, kube *fake.Clientset) int {
	t.Helper()
	obj, err := kube.Tracker().List(configMapsGVR, schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}, snapTestNS)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, cm := range obj.(*corev1.ConfigMapList).Items {
		if strings.HasPrefix(cm.Name, "ate-snap.") {
			n++
		}
	}
	return n
}

func assertNoGetOrPatch(t *testing.T, kube *fake.Clientset) {
	t.Helper()
	for _, a := range kube.Actions() {
		if v := a.GetVerb(); v == "get" || v == "patch" {
			t.Errorf("unexpected Kubernetes verb %q: %v", v, a)
		}
	}
}

func snapshotFailedTotal(t *testing.T, m *telemetry.Metrics, atespace string) float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != telemetry.MetricSnapshotDeleteFailed {
			continue
		}
		for _, metric := range mf.GetMetric() {
			for _, lp := range metric.GetLabel() {
				if lp.GetName() == "atespace" && lp.GetValue() == atespace {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// TestSN7ForkTagGCDeletesAfterCopiesSuspendOrDelete checks SN-7:
// ForkEnvironment without snapshot_id writes its deleting snapstore record only
// after all copies and their egress policies finish, reports DELETING and
// blocks new clones, waits DefaultSnapshotDeleteGrace, and deletes the fork-*
// tag with UID and version plus its ConfigMap once all copies durably suspend
// or are deleted. CreateSnapshot, ForkEnvironment(snapshot_id), and
// ForkEnvironment(source_snapshot) write no snapstore record.
func TestSN7ForkTagGCDeletesAfterCopiesSuspendOrDelete(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newSnapHarness(bt)
		ctx := bt.Context()
		raw := h.ctrl.Client()

		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "src", EgressPolicy: httpsPolicy("example.com"),
		}); err != nil {
			bt.Fatal(err)
		}

		// CreateSnapshot, ForkEnvironment(snapshot_id), and
		// ForkEnvironment(source_snapshot) write no snapstore record in PR 4.
		if _, err := h.srv.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
			Id: "user-snap", SourceEnvironmentId: "src",
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", SnapshotId: "named-fork", Ids: []string{"nf-0"},
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			SourceSnapshot: "user-snap", Ids: []string{"sf-0"},
		}); err != nil {
			bt.Fatal(err)
		}
		if n := trackerSnapCount(bt, h.kube); n != 0 {
			bt.Fatalf("expected 0 snapstore records for named/source_snapshot calls, got %d", n)
		}

		var policyWrites atomic.Int32
		var sawRecordDuringPolicy atomic.Bool
		h.hook.onCreateEgressPolicy = func(pctx context.Context, req *ateapipb.CreateActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error) {
			if trackerSnapCount(bt, h.kube) != 0 {
				sawRecordDuringPolicy.Store(true)
			}
			policyWrites.Add(1)
			return raw.CreateActorEgressPolicy(pctx, req)
		}

		forkAt := time.Now().UTC()
		resp, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Ids: []string{"c-0", "c-1"},
		})
		if err != nil {
			bt.Fatalf("ForkEnvironment: %v", err)
		}
		synctest.Wait()
		if policyWrites.Load() != 2 || sawRecordDuringPolicy.Load() {
			bt.Fatalf("policyWrites=%d sawRecordDuringPolicy=%v, want 2 and false", policyWrites.Load(), sawRecordDuringPolicy.Load())
		}

		tagName := resp.GetSourceTag()
		tag := h.ctrl.Tag(snapTestNS, tagName)
		if tag == nil {
			bt.Fatalf("missing fork tag %q", tagName)
		}
		rec, ok, err := h.store.Get(snapTestNS, tagName)
		if err != nil || !ok {
			bt.Fatalf("store.Get(%q) = (%+v, %v, %v)", tagName, rec, ok, err)
		}
		if rec.UID != tag.GetMetadata().GetUid() || rec.Origin != snapstore.OriginFork ||
			!rec.GCWhenUnreferenced || !rec.DeletingSince.Equal(forkAt) || rec.DeleteFailed ||
			rec.SourceEnvID != "src" || rec.TemplateName != apiservice.DefaultTemplate || rec.TemplateUID != "tmpl-uid-1" {
			bt.Fatalf("unexpected fork record: %+v", rec)
		}
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, tagName)); cm.Labels[snapstore.LabelState] != snapstore.StateDeleting {
			bt.Fatalf("state label = %q, want deleting", cm.Labels[snapstore.LabelState])
		}

		// Reads report DELETING and new clones are rejected with FailedPrecondition.
		got, err := h.srv.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: tagName})
		if err != nil || got.GetSnapshot().GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING {
			bt.Fatalf("GetSnapshot = (%v, %v), want DELETING", got, err)
		}
		listed, err := h.srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{IncludeInternal: true})
		if err != nil {
			bt.Fatal(err)
		}
		var foundDeleting bool
		for _, s := range listed.GetSnapshots() {
			if s.GetId() == tagName && s.GetStatus() == ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING {
				foundDeleting = true
			}
		}
		if !foundDeleting {
			bt.Fatalf("ListSnapshots(include_internal=true) did not report %q as DELETING", tagName)
		}
		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "late-c", SourceSnapshot: tagName}); status.Code(err) != codes.FailedPrecondition {
			bt.Errorf("CreateEnvironment from deleting fork tag = %v, want FailedPrecondition", err)
		}
		if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{SourceSnapshot: tagName, Ids: []string{"late-f"}}); status.Code(err) != codes.FailedPrecondition {
			bt.Errorf("ForkEnvironment from deleting fork tag = %v, want FailedPrecondition", err)
		}

		// Durably suspend c-0 and delete c-1.
		if _, err := h.srv.SuspendEnvironment(ctx, &ateenvv1alpha.SuspendEnvironmentRequest{
			Id: "c-0", Mode: ateenvv1alpha.SuspendMode_SUSPEND_MODE_DURABLE,
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "c-1"}); err != nil {
			bt.Fatal(err)
		}

		// Before grace elapses, nothing is listed or deleted.
		h.hook.resetListCounts()
		time.Sleep(apiservice.DefaultSnapshotDeleteGrace - time.Second)
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
			bt.Fatalf("sweep at 59s = (%d, %v), want (0, nil)", n, err)
		}
		if h.hook.listCount(snapTestNS) != 0 || h.ctrl.TagDeletes() != 0 {
			bt.Fatalf("sweep at 59s touched control plane: lists=%d deletes=%d", h.hook.listCount(snapTestNS), h.ctrl.TagDeletes())
		}

		// At grace, Server.Sweep deletes the fork tag with UID+version and removes its ConfigMap.
		time.Sleep(time.Second)
		h.srv.Sweep(ctx, time.Now())
		synctest.Wait()
		if h.ctrl.Tag(snapTestNS, tagName) != nil {
			bt.Fatalf("fork tag %q still exists after sweep", tagName)
		}
		if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, tagName)) != nil {
			bt.Fatalf("fork tag ConfigMap still exists after sweep")
		}
		reqs := h.ctrl.DeleteTagRequests()
		if len(reqs) != 1 || reqs[0].GetOptions().GetUid() != tag.GetMetadata().GetUid() || reqs[0].GetOptions().GetVersion() != tag.GetMetadata().GetVersion() {
			bt.Fatalf("delete reqs = %v, want uid=%q version=%d", reqs, tag.GetMetadata().GetUid(), tag.GetMetadata().GetVersion())
		}
		if h.ctrl.Tag(snapTestNS, "user-snap") == nil || h.ctrl.Tag(snapTestNS, "named-fork") == nil {
			bt.Error("named snapshots were unexpectedly deleted")
		}
		assertNoGetOrPatch(bt, h.kube)
	})
}

// TestSN7ForkTagGCWaitsWhileCopyBorrows checks SN-7: the sweeper keeps an
// ephemeral fork-* tag past DefaultSnapshotDeleteGrace while any copy still
// borrows it, including after an async local suspend whose upload is PENDING.
func TestSN7ForkTagGCWaitsWhileCopyBorrows(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newSnapHarness(bt)
		ctx := bt.Context()
		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			bt.Fatal(err)
		}
		resp, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Ids: []string{"c-0", "c-1"},
		})
		if err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()
		tagName := resp.GetSourceTag()

		time.Sleep(apiservice.DefaultSnapshotDeleteGrace + time.Second)
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil || h.ctrl.TagDeletes() != 0 {
			bt.Fatalf("sweep with 2 borrowers = (%d, %v, deletes=%d), want kept", n, err, h.ctrl.TagDeletes())
		}

		// Delete c-1 and locally suspend c-0 (upload still PENDING).
		if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "c-1"}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.SuspendEnvironment(ctx, &ateenvv1alpha.SuspendEnvironmentRequest{
			Id: "c-0", Mode: ateenvv1alpha.SuspendMode_SUSPEND_MODE_LOCAL,
		}); err != nil {
			bt.Fatal(err)
		}
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil || h.ctrl.TagDeletes() != 0 {
			bt.Fatalf("sweep with PENDING upload = (%d, %v, deletes=%d), want kept", n, err, h.ctrl.TagDeletes())
		}

		// Once c-0's durable upload completes, the next sweep removes the tag and record.
		h.ctrl.CompleteUpload("c-0")
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 1 || err != nil {
			bt.Fatalf("sweep after upload = (%d, %v), want (1, nil)", n, err)
		}
		if h.ctrl.Tag(snapTestNS, tagName) != nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, tagName)) != nil {
			bt.Fatal("fork tag or ConfigMap remained after upload completed")
		}
	})
}

// TestSN7ForkTagRecordWriteFailureAndUnrecordedTags checks SN-7: a failed
// snapstore write (or empty tag UID) logs a warning and returns the created
// copies without undoing them or deleting the tag, a failed fork with a failed
// undo writes no record, and unrecorded fork-* tags are left untouched by the
// sweeper.
func TestSN7ForkTagRecordWriteFailureAndUnrecordedTags(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		logs := captureStdLog(bt)
		h := newSnapHarness(bt)
		ctx := bt.Context()
		raw := h.ctrl.Client()

		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
			bt.Fatal(err)
		}
		// Pre-upgrade / store-off fork-* tag with no snapstore record.
		h.ctrl.AddTag(makeTag(snapTestNS, "fork-legacy0000000000", "uid-legacy", "src", "tmpl-uid-1",
			ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED, "gs://b/legacy"))

		var failCreate atomic.Bool
		failCreate.Store(true)
		h.kube.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failCreate.Load() {
				return true, nil, errors.New("kube api unavailable")
			}
			return false, nil, nil
		})

		resp, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Ids: []string{"w-0", "w-1"},
		})
		if err != nil || len(resp.GetEnvironments()) != 2 {
			bt.Fatalf("ForkEnvironment on store write failure = (%v, %v), want 2 copies", resp, err)
		}
		if h.ctrl.Tag(snapTestNS, resp.GetSourceTag()) == nil || h.ctrl.TagDeletes() != 0 {
			bt.Fatal("fork tag was deleted after store write failure")
		}
		for _, id := range []string{"w-0", "w-1"} {
			if _, err := h.srv.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: id}); err != nil {
				bt.Fatalf("copy %q was undone: %v", id, err)
			}
			if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: id}); err != nil {
				bt.Fatal(err)
			}
		}
		if !strings.Contains(logs.String(), "warning: recording fork tag") || !strings.Contains(logs.String(), resp.GetSourceTag()) {
			bt.Errorf("logs = %q, want warning naming %q", logs.String(), resp.GetSourceTag())
		}

		// Empty tag UID logs a warning and skips writing a record.
		failCreate.Store(false)
		h.hook.onCreateTag = func(tctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
			tag, err := raw.CreateTag(tctx, req)
			if err == nil {
				tag.Metadata.Uid = ""
			}
			return tag, err
		}
		noUIDResp, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Ids: []string{"u-0"},
		})
		if err != nil || len(noUIDResp.GetEnvironments()) != 1 {
			bt.Fatalf("ForkEnvironment with empty tag UID = (%v, %v)", noUIDResp, err)
		}
		if !strings.Contains(logs.String(), "because it has no uid") {
			bt.Errorf("logs = %q, want empty-uid warning", logs.String())
		}
		h.hook.onCreateTag = nil
		if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "u-0"}); err != nil {
			bt.Fatal(err)
		}

		// Failed fork whose undo fails keeps the tag (AE-13) and writes no GC record.
		h.hook.onCreateActor = func(actx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
			if req.GetActor().GetMetadata().GetName() == "f-1" {
				return nil, status.Error(codes.AlreadyExists, "taken")
			}
			return raw.CreateActor(actx, req)
		}
		h.hook.onDeleteActor = func(context.Context, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Unavailable, "delete down")
		}
		if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "src", Ids: []string{"f-0", "f-1"},
		}); status.Code(err) != codes.AlreadyExists {
			bt.Fatalf("failed fork err = %v, want AlreadyExists", err)
		}
		h.hook.onCreateActor = nil
		h.hook.onDeleteActor = nil

		if n := trackerSnapCount(bt, h.kube); n != 0 {
			bt.Fatalf("expected 0 snapstore records, got %d", n)
		}

		// Sweeping long after grace leaves every unrecorded fork-* tag untouched.
		time.Sleep(10 * time.Minute)
		h.srv.Sweep(ctx, time.Now())
		if h.ctrl.Tag(snapTestNS, "fork-legacy0000000000") == nil ||
			h.ctrl.Tag(snapTestNS, resp.GetSourceTag()) == nil ||
			h.ctrl.Tag(snapTestNS, noUIDResp.GetSourceTag()) == nil ||
			h.ctrl.TagDeletes() != 0 {
			bt.Fatalf("sweeper deleted an unrecorded fork tag (deletes=%d)", h.ctrl.TagDeletes())
		}
	})
}

// TestSN7ForkTagGCCoalesced checks SN-7 with AE-45 coalesced ForkEnvironment
// calls sharing one forkPrep and one fork-* tag.
func TestSN7ForkTagGCCoalesced(t *testing.T) {
	t.Run("slow_sibling_delays_record_past_grace", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
				bt.Fatal(err)
			}

			releaseTag := make(chan struct{})
			releaseB := make(chan struct{})
			h.hook.onCreateTag = func(tctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				<-releaseTag
				return raw.CreateTag(tctx, req)
			}
			h.hook.onCreateActor = func(actx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
				if req.GetActor().GetMetadata().GetName() == "b-0" {
					<-releaseB
				}
				return raw.CreateActor(actx, req)
			}

			type result struct {
				resp *ateenvv1alpha.ForkEnvironmentResponse
				err  error
			}
			chA, chB := make(chan result, 1), make(chan result, 1)
			go func() {
				r, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"a-0"}})
				chA <- result{r, err}
			}()
			go func() {
				r, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"b-0"}})
				chB <- result{r, err}
			}()
			synctest.Wait()
			close(releaseTag)
			synctest.Wait()

			resA := <-chA
			if resA.err != nil {
				bt.Fatalf("caller A failed: %v", resA.err)
			}
			tagName := resA.resp.GetSourceTag()
			if n := trackerSnapCount(bt, h.kube); n != 0 {
				bt.Fatalf("record written while caller B still creating copies (count=%d)", n)
			}

			// Caller A deletes its copy and 70 s pass while caller B is still creating.
			time.Sleep(10 * time.Second)
			if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "a-0"}); err != nil {
				bt.Fatal(err)
			}
			time.Sleep(60 * time.Second)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep at 70s = (%d, %v), want (0, nil)", n, err)
			}
			if h.ctrl.Tag(snapTestNS, tagName) == nil {
				bt.Fatal("shared fork tag deleted under slow caller B")
			}

			// Caller B finishes at t=90s; deleting_since starts at t=90s.
			time.Sleep(20 * time.Second)
			bDoneAt := time.Now().UTC()
			close(releaseB)
			synctest.Wait()
			resB := <-chB
			if resB.err != nil || resB.resp.GetSourceTag() != tagName {
				bt.Fatalf("caller B = (%v, %v), want shared tag %q", resB.resp, resB.err, tagName)
			}
			rec, ok, err := h.store.Get(snapTestNS, tagName)
			if err != nil || !ok || !rec.DeletingSince.Equal(bDoneAt) {
				bt.Fatalf("record = (%+v, %v, %v), want deleting_since=%v", rec, ok, err, bDoneAt)
			}

			if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "b-0"}); err != nil {
				bt.Fatal(err)
			}
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace - time.Second)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep at bDone+59s = (%d, %v), want (0, nil)", n, err)
			}
			time.Sleep(time.Second)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 1 || err != nil {
				bt.Fatalf("sweep at bDone+60s = (%d, %v), want (1, nil)", n, err)
			}
			if h.ctrl.Tag(snapTestNS, tagName) != nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, tagName)) != nil {
				bt.Fatal("shared fork tag or record remained after sweep")
			}
		})
	})

	t.Run("canceled_last_sibling_still_records_tag", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			checkedStore := snapstore.New(ctxCheckingMaps{h.kube.CoreV1().ConfigMaps(snapTestNS)}, snapTestNS)
			if err := checkedStore.Run(ctx, 5*time.Second); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			h.store = checkedStore
			h.srv.SnapshotStore = checkedStore
			raw := h.ctrl.Client()
			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
				bt.Fatal(err)
			}

			releaseTag := make(chan struct{})
			h.hook.onCreateTag = func(tctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
				<-releaseTag
				return raw.CreateTag(tctx, req)
			}
			h.hook.onCreateActor = func(actx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
				if req.GetActor().GetMetadata().GetName() == "b-0" {
					<-actx.Done()
					return nil, status.FromContextError(actx.Err()).Err()
				}
				return raw.CreateActor(actx, req)
			}

			ctxB, cancelB := context.WithCancel(ctx)
			defer cancelB()
			chA := make(chan *ateenvv1alpha.ForkEnvironmentResponse, 1)
			errA, errB := make(chan error, 1), make(chan error, 1)
			go func() {
				r, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"a-0"}})
				chA <- r
				errA <- err
			}()
			go func() {
				_, err := h.srv.ForkEnvironment(ctxB, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"b-0"}})
				errB <- err
			}()
			synctest.Wait()
			close(releaseTag)
			synctest.Wait()

			respA := <-chA
			if err := <-errA; err != nil {
				bt.Fatalf("caller A failed: %v", err)
			}
			cancelB()
			synctest.Wait()
			if err := <-errB; status.Code(err) != codes.Canceled {
				bt.Fatalf("caller B err = %v, want Canceled", err)
			}

			tagName := respA.GetSourceTag()
			if h.ctrl.Tag(snapTestNS, tagName) == nil {
				bt.Fatal("shared tag deleted after caller B canceled")
			}
			rec, ok, err := h.store.Get(snapTestNS, tagName)
			if err != nil || !ok || rec.Origin != snapstore.OriginFork || !rec.GCWhenUnreferenced {
				bt.Fatalf("record = (%+v, %v, %v), want recorded fork tag", rec, ok, err)
			}

			if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "a-0"}); err != nil {
				bt.Fatal(err)
			}
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 1 || err != nil {
				bt.Fatalf("sweep = (%d, %v), want (1, nil)", n, err)
			}
		})
	})
}

// TestSN16DeleteSnapshotDeferredGCWaitsForGraceAndBorrowers checks SN-16:
// deferred DeleteSnapshot(force=false) marks snapshots DELETING even with zero
// borrowers, rejects new clones across replicas, keeps earlier deleting_since
// on repeat calls, rejects golden/non-atespace/empty-UID tags, returns an
// error on store write failure without deleting, scans ListActors once per
// atespace with due tags (and 0 for others), fails closed on ListActors and
// transient GetTag errors, and wires SweepOrphans through Server.Sweep.
func TestSN16DeleteSnapshotDeferredGCWaitsForGraceAndBorrowers(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newSnapHarness(bt)
		ctx := bt.Context()
		raw := h.ctrl.Client()
		replica := apiservice.New(ate.NewControlClient(h.hook), "127.0.0.1:1", "")
		replica.SnapshotStore = runSnapStore(bt, h.kube)
		bt.Cleanup(replica.Close)

		const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		h.ctrl.AddTag(makeTag(snapTestNS, "zero", "uid-zero", "src", "tmpl-uid-1", completed, "gs://b/zero"))
		h.ctrl.AddTag(makeTag(snapTestNS, "borrowed", "uid-borrowed", "src", "tmpl-uid-1", completed, "gs://b/borrowed"))
		h.ctrl.AddTag(makeTag(snapTestNS, "was-active", "uid-active", "src", "tmpl-uid-1", completed, "gs://b/active"))
		subDel := makeTag(snapTestNS, "sub-del", "uid-subdel", "src", "tmpl-uid-1", completed, "gs://b/subdel")
		subDel.Metadata.DeleteTime = timestamppb.Now()
		h.ctrl.AddTag(subDel)
		h.ctrl.AddTag(makeTag("young-ns", "y1", "uid-y1", "src", "tmpl-uid-1", completed, "gs://b/y1"))
		h.ctrl.AddTag(makeTag(snapTestNS, "tmpl-uid-1", "uid-golden", "tmpl-uid-1", "tmpl-uid-1", completed, "gs://b/g"))
		pub := makeTag(snapTestNS, "pub", "uid-pub", "src", "tmpl-uid-1", completed, "gs://b/pub")
		pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
		h.ctrl.AddTag(pub)
		h.ctrl.AddTag(makeTag(snapTestNS, "no-uid", "", "src", "tmpl-uid-1", completed, "gs://b/nouid"))

		// Seed an active record for was-active and an orphan active record.
		if err := h.store.Put(ctx, snapstore.Record{
			Atespace: snapTestNS, ID: "was-active", UID: "uid-active",
			TemplateName: apiservice.DefaultTemplate, TemplateUID: "tmpl-uid-1", Origin: snapstore.OriginUser,
		}); err != nil {
			bt.Fatal(err)
		}
		if err := h.store.Put(ctx, snapstore.Record{
			Atespace: snapTestNS, ID: "orphan-rec", UID: "uid-orphan", Origin: snapstore.OriginUser,
		}); err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()

		// Create one borrower of "borrowed".
		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "clone-1", SourceSnapshot: "borrowed",
		}); err != nil {
			bt.Fatal(err)
		}

		// Refused tags write no ConfigMap and call no DeleteTag.
		for _, tc := range []struct {
			id   string
			code codes.Code
		}{
			{"tmpl-uid-1", codes.FailedPrecondition},
			{"pub", codes.FailedPrecondition},
			{"no-uid", codes.Internal},
		} {
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: tc.id}); status.Code(err) != tc.code {
				bt.Errorf("DeleteSnapshot(%q) = %v, want %v", tc.id, err, tc.code)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, tc.id)) != nil {
				bt.Errorf("refused DeleteSnapshot(%q) wrote a ConfigMap", tc.id)
			}
		}

		// ConfigMap write failure returns Unavailable (or Canceled) without deleting the tag.
		var failCreate atomic.Bool
		failCreate.Store(true)
		h.kube.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failCreate.Load() {
				return true, nil, errors.New("etcd down")
			}
			return false, nil, nil
		})
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "zero"}); status.Code(err) != codes.Unavailable {
			bt.Fatalf("DeleteSnapshot on store failure = %v, want Unavailable", err)
		}
		canceledCtx, cancelCall := context.WithCancel(ctx)
		cancelCall()
		if _, err := h.srv.DeleteSnapshot(canceledCtx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "zero"}); status.Code(err) != codes.Canceled {
			bt.Fatalf("DeleteSnapshot on canceled ctx = %v, want Canceled", err)
		}
		if h.ctrl.Tag(snapTestNS, "zero") == nil || h.ctrl.TagDeletes() != 0 {
			bt.Fatal("tag deleted despite store write failure")
		}
		failCreate.Store(false)

		// Mark all four snapshots deleting at t0 with zero ListActors and zero DeleteTag.
		t0 := time.Now().UTC()
		h.hook.resetListCounts()
		for _, id := range []string{"zero", "borrowed", "was-active", "sub-del"} {
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: id}); err != nil {
				bt.Fatalf("DeleteSnapshot(%q): %v", id, err)
			}
		}
		synctest.Wait()
		if h.hook.listCount(snapTestNS) != 0 || h.ctrl.TagDeletes() != 0 {
			bt.Fatalf("deferred DeleteSnapshot called ListActors=%d DeleteTag=%d, want 0/0", h.hook.listCount(snapTestNS), h.ctrl.TagDeletes())
		}

		// Second replica sees DELETING and rejects clones with zero Kubernetes API calls.
		assertNoGetOrPatch(bt, h.kube)
		h.kube.ClearActions()
		got, err := replica.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "zero"})
		if err != nil || got.GetSnapshot().GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING {
			bt.Fatalf("replica GetSnapshot(zero) = (%v, %v), want DELETING", got, err)
		}
		listResp, err := replica.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{})
		if err != nil {
			bt.Fatal(err)
		}
		for _, s := range listResp.GetSnapshots() {
			want := ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING
			if s.GetId() == "no-uid" {
				want = ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY
			}
			if s.GetStatus() != want {
				bt.Errorf("replica ListSnapshots %q status = %v, want %v", s.GetId(), s.GetStatus(), want)
			}
		}
		if _, err := replica.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "x", SourceSnapshot: "zero"}); status.Code(err) != codes.FailedPrecondition {
			bt.Errorf("replica CreateEnvironment(zero) = %v, want FailedPrecondition", err)
		}
		if _, err := replica.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{SourceSnapshot: "zero", Ids: []string{"x"}}); status.Code(err) != codes.FailedPrecondition {
			bt.Errorf("replica ForkEnvironment(zero) = %v, want FailedPrecondition", err)
		}
		if actions := h.kube.Actions(); len(actions) != 0 {
			bt.Errorf("read/clone checks made %d Kubernetes calls: %v", len(actions), actions)
		}

		// At t0+30s, repeat DeleteSnapshot(force=false) keeps t0, and mark young-ns/y1.
		time.Sleep(30 * time.Second)
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "zero"}); err != nil {
			bt.Fatalf("repeat DeleteSnapshot(zero): %v", err)
		}
		if rec, ok, _ := h.store.Get(snapTestNS, "zero"); !ok || !rec.DeletingSince.Equal(t0) {
			bt.Fatalf("repeat DeleteSnapshot moved deleting_since to %v, want %v", rec.DeletingSince, t0)
		}
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Atespace: "young-ns", Id: "y1"}); err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()

		// At t0+59s, still inside grace: 0 ListActors, 0 deletes.
		time.Sleep(29 * time.Second)
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
			bt.Fatalf("sweep at 59s = (%d, %v), want (0, nil)", n, err)
		}
		if h.hook.listCount(snapTestNS) != 0 || h.hook.listCount("young-ns") != 0 {
			bt.Fatalf("unexpected ListActors at 59s: %v", h.hook.listActorsBySpace)
		}

		// At t0+60s, fail GetTag for "sub-del" transiently: only sub-del is skipped,
		// ListActors runs once for snapTestNS and 0 times for young-ns.
		time.Sleep(time.Second)
		h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
			if req.GetTag().GetName() == "sub-del" {
				return nil, status.Error(codes.Unavailable, "transient")
			}
			return raw.GetTag(gctx, req)
		}
		n, err := h.srv.SweepSnapshots(ctx, time.Now())
		if n != 2 || err == nil || !strings.Contains(err.Error(), "sub-del") {
			bt.Fatalf("sweep at 60s = (%d, %v), want 2 deleted (zero, was-active) and sub-del error", n, err)
		}
		if h.hook.listCount(snapTestNS) != 1 || h.hook.listCount("young-ns") != 0 {
			bt.Fatalf("ListActors counts = (%d, %d), want (1, 0)", h.hook.listCount(snapTestNS), h.hook.listCount("young-ns"))
		}
		for _, id := range []string{"zero", "was-active"} {
			if h.ctrl.Tag(snapTestNS, id) != nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, id)) != nil {
				bt.Errorf("%q tag or ConfigMap remained", id)
			}
		}
		for _, id := range []string{"borrowed", "sub-del"} {
			if h.ctrl.Tag(snapTestNS, id) == nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, id)) == nil {
				bt.Errorf("%q should have stayed", id)
			}
		}
		if rec, _, _ := h.store.Get(snapTestNS, "sub-del"); rec.DeleteFailures != 0 {
			bt.Errorf("transient GetTag error incremented delete_failures to %d", rec.DeleteFailures)
		}
		h.hook.onGetTag = nil

		// Delete clone-1, advance to t0+90s so young-ns/y1 is also due, and fail
		// ListActors only in snapTestNS: snapTestNS fails closed while young-ns deletes.
		if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "clone-1"}); err != nil {
			bt.Fatal(err)
		}
		time.Sleep(30 * time.Second)
		h.hook.resetListCounts()
		h.hook.onListActors = func(lctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error) {
			if req.GetAtespace() == snapTestNS {
				return nil, status.Error(codes.Unavailable, "list down")
			}
			return raw.ListActors(lctx, req)
		}
		n, err = h.srv.SweepSnapshots(ctx, time.Now())
		if n != 1 || err == nil || !strings.Contains(err.Error(), snapTestNS) {
			bt.Fatalf("sweep with failed ListActors = (%d, %v), want 1 (y1) and error for %s", n, err, snapTestNS)
		}
		if h.ctrl.Tag("young-ns", "y1") != nil {
			bt.Error("young-ns/y1 was not deleted")
		}
		if h.ctrl.Tag(snapTestNS, "borrowed") == nil || h.ctrl.Tag(snapTestNS, "sub-del") == nil {
			bt.Error("snapTestNS deleted a tag despite ListActors failure")
		}
		h.hook.onListActors = nil

		// Server.Sweep deletes borrowed and sub-del AND sweeps orphan-rec via TagUIDs.
		h.hook.resetListCounts()
		h.srv.Sweep(ctx, time.Now())
		synctest.Wait()
		if h.hook.listCount(snapTestNS) != 1 {
			bt.Errorf("ListActors on final sweep = %d, want 1", h.hook.listCount(snapTestNS))
		}
		for _, id := range []string{"borrowed", "sub-del"} {
			if h.ctrl.Tag(snapTestNS, id) != nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, id)) != nil {
				bt.Errorf("%q remained after final sweep", id)
			}
		}
		if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "orphan-rec")) != nil {
			bt.Error("orphan-rec remained after Server.Sweep")
		}
		for _, req := range h.ctrl.DeleteTagRequests() {
			if req.GetOptions().GetUid() == "" || req.GetOptions().GetVersion() != 1 {
				bt.Errorf("DeleteTag missing precondition: %v", req)
			}
		}
		assertNoGetOrPatch(bt, h.kube)
	})
}

// TestSN16DeleteSnapshotForceDeletesWithUIDAndRemovesRecord checks SN-16:
// DeleteSnapshot(force=true) calls DeleteTag with UID and version directly,
// removes a matching-UID ConfigMap after DeleteTag succeeds (even over a late
// informer), leaves the record on DeleteTag failure, returns OK when ConfigMap
// removal fails (EM-6), never deletes a newer-UID or unreadable record, and
// still rejects golden, non-atespace, and empty-UID tags.
func TestSN16DeleteSnapshotForceDeletesWithUIDAndRemovesRecord(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		logs := captureStdLog(bt)
		ctrl := fakecontrol.New()
		seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
		hook := &snapSweepHookClient{ControlClient: ctrl.Client()}
		raw := ctrl.Client()
		kube := fake.NewSimpleClientset()
		likeTheAPIServer(kube)
		events := watch.NewFakeWithChanSize(50, false)
		kube.PrependWatchReactor("configmaps", func(k8stesting.Action) (bool, watch.Interface, error) {
			return true, events, nil
		})
		store := runSnapStore(bt, kube)
		srv := apiservice.New(ate.NewControlClient(hook), "127.0.0.1:1", "")
		srv.SnapshotStore = store
		bt.Cleanup(srv.Close)
		ctx := bt.Context()

		const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		ctrl.AddTag(makeTag(snapTestNS, "s1", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/s1"))
		if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "b1", SourceSnapshot: "s1"}); err != nil {
			bt.Fatal(err)
		}
		// Mark deleting without feeding the watch event (late informer).
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s1"}); err != nil {
			bt.Fatal(err)
		}
		if _, ok, _ := store.Get(snapTestNS, "s1"); ok {
			bt.Fatal("expected late informer to lack s1")
		}

		// Failed DeleteTag leaves the ConfigMap untouched.
		hook.onDeleteTag = func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
			return nil, status.Error(codes.Unavailable, "down")
		}
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s1", Force: true}); status.Code(err) != codes.Unavailable {
			bt.Fatalf("force delete on failed DeleteTag = %v, want Unavailable", err)
		}
		if trackerCM(kube, snapstore.ObjectName(snapTestNS, "s1")) == nil {
			bt.Fatal("ConfigMap removed when DeleteTag failed")
		}

		// Successful force=true skips ListActors, deletes tag BEFORE ConfigMap, and removes ConfigMap.
		var existedDuringDelete bool
		hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
			existedDuringDelete = trackerCM(kube, snapstore.ObjectName(snapTestNS, "s1")) != nil
			return raw.DeleteTag(dctx, req)
		}
		hook.resetListCounts()
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s1", Force: true}); err != nil {
			bt.Fatalf("force delete s1: %v", err)
		}
		hook.onDeleteTag = nil
		if !existedDuringDelete || hook.listCount(snapTestNS) != 0 {
			bt.Fatalf("existedDuringDelete=%v listCount=%d, want true and 0", existedDuringDelete, hook.listCount(snapTestNS))
		}
		if ctrl.Tag(snapTestNS, "s1") != nil || trackerCM(kube, snapstore.ObjectName(snapTestNS, "s1")) != nil {
			bt.Fatal("s1 tag or ConfigMap remained after force=true")
		}
		reqs := ctrl.DeleteTagRequests()
		if len(reqs) != 1 || reqs[0].GetOptions().GetUid() != "uid-1" || reqs[0].GetOptions().GetVersion() != 1 {
			bt.Fatalf("delete reqs = %v, want uid-1 version 1", reqs)
		}

		// ConfigMap delete failure logs and still returns OK; SweepOrphans collects it.
		ctrl.AddTag(makeTag(snapTestNS, "s2", "uid-2", "src", "tmpl-uid-1", completed, "gs://b/s2"))
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s2"}); err != nil {
			bt.Fatal(err)
		}
		events.Add(trackerCM(kube, snapstore.ObjectName(snapTestNS, "s2")))
		synctest.Wait()
		var failDel atomic.Bool
		failDel.Store(true)
		kube.PrependReactor("delete", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failDel.Load() {
				return true, nil, errors.New("kube delete failed")
			}
			return false, nil, nil
		})
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s2", Force: true}); err != nil {
			bt.Fatalf("force delete s2 with CM delete failure = %v, want nil", err)
		}
		if ctrl.Tag(snapTestNS, "s2") != nil || trackerCM(kube, snapstore.ObjectName(snapTestNS, "s2")) == nil {
			bt.Fatal("want s2 tag deleted and ConfigMap kept on delete failure")
		}
		if !strings.Contains(logs.String(), "kube delete failed") {
			bt.Errorf("logs = %q, want kube delete failure logged", logs.String())
		}
		failDel.Store(false)
		time.Sleep(envstore.OrphanGrace)
		if n, err := store.SweepOrphans(ctx, srv.TagUIDs, envstore.OrphanGrace, time.Now()); n != 1 || err != nil {
			bt.Fatalf("SweepOrphans = (%d, %v), want (1, nil)", n, err)
		}

		// ConfigMap holding a newer UID (recreated between DeleteTag and Read) stays.
		ctrl.AddTag(makeTag(snapTestNS, "s3", "uid-3-old", "src", "tmpl-uid-1", completed, "gs://b/s3"))
		if err := store.Put(ctx, snapstore.Record{
			Atespace: snapTestNS, ID: "s3", UID: "uid-3-new", Origin: snapstore.OriginUser, DeletingSince: time.Now().UTC(),
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s3", Force: true}); err != nil {
			bt.Fatalf("force delete s3: %v", err)
		}
		if cm := trackerCM(kube, snapstore.ObjectName(snapTestNS, "s3")); cm == nil || cm.Data["uid"] != "uid-3-new" {
			bt.Fatalf("newer-UID ConfigMap was disturbed: %v", cm)
		}

		// ConfigMap replaced between Read and Delete stays (precondition Conflict).
		ctrl.AddTag(makeTag(snapTestNS, "s4", "uid-4-old", "src", "tmpl-uid-1", completed, "gs://b/s4"))
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s4"}); err != nil {
			bt.Fatal(err)
		}
		var swapped atomic.Bool
		kube.PrependReactor("delete", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			del := a.(k8stesting.DeleteActionImpl)
			if del.Name == snapstore.ObjectName(snapTestNS, "s4") && swapped.CompareAndSwap(false, true) {
				newer := trackerCM(kube, del.Name)
				newer.UID = "newer-obj-uid"
				newer.ResourceVersion = "999"
				newer.Data["uid"] = "uid-4-new"
				if err := kube.Tracker().Update(configMapsGVR, newer, snapTestNS); err != nil {
					return true, nil, err
				}
			}
			return false, nil, nil
		})
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s4", Force: true}); err != nil {
			bt.Fatalf("force delete s4: %v", err)
		}
		if cm := trackerCM(kube, snapstore.ObjectName(snapTestNS, "s4")); cm == nil || cm.Data["uid"] != "uid-4-new" {
			bt.Fatalf("raced newer ConfigMap was deleted: %v", cm)
		}

		// Unreadable ConfigMap is logged and left for SweepOrphans.
		ctrl.AddTag(makeTag(snapTestNS, "s5", "uid-5", "src", "tmpl-uid-1", completed, "gs://b/s5"))
		if err := kube.Tracker().Add(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: snapstore.ObjectName(snapTestNS, "s5"), Namespace: snapTestNS,
				UID: "bad-5", ResourceVersion: "1", CreationTimestamp: metav1.Now(),
				Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: "bad"},
			},
			Data: map[string]string{"uid": "uid-5"},
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s5", Force: true}); err != nil {
			bt.Fatalf("force delete s5: %v", err)
		}
		if trackerCM(kube, snapstore.ObjectName(snapTestNS, "s5")) == nil || !strings.Contains(logs.String(), "unreadable") {
			bt.Fatalf("want unreadable s5 record kept and logged; logs=%q", logs.String())
		}

		// Golden, published, and empty-UID remain rejected with force=true.
		assertNoGetOrPatch(bt, kube)
		ctrl.AddTag(makeTag(snapTestNS, "tmpl-uid-1", "uid-g", "tmpl-uid-1", "tmpl-uid-1", completed, "gs://b/g"))
		pub := makeTag(snapTestNS, "pub", "uid-p", "src", "tmpl-uid-1", completed, "gs://b/p")
		pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
		ctrl.AddTag(pub)
		ctrl.AddTag(makeTag(snapTestNS, "no-uid", "", "src", "tmpl-uid-1", completed, "gs://b/n"))
		kube.ClearActions()
		for _, tc := range []struct {
			id   string
			code codes.Code
		}{
			{"tmpl-uid-1", codes.FailedPrecondition},
			{"pub", codes.FailedPrecondition},
			{"no-uid", codes.Internal},
		} {
			if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: tc.id, Force: true}); status.Code(err) != tc.code {
				bt.Errorf("force DeleteSnapshot(%q) = %v, want %v", tc.id, err, tc.code)
			}
		}
		if len(kube.Actions()) != 0 {
			bt.Errorf("refused force deletes touched Kubernetes: %v", kube.Actions())
		}
		assertNoGetOrPatch(bt, kube)
	})
}

// TestSN16SnapshotSweepRereadsAPIServerAndHandlesStaleUID checks SN-16 EM-F
// API-server re-reads, stale-UID tombstones, EM-14 replacement and late-write
// protection, unsynced store refusal, and corrupt informer records.
func TestSN16SnapshotSweepRereadsAPIServerAndHandlesStaleUID(t *testing.T) {
	t.Run("late_informer_reread", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctrl := fakecontrol.New()
			hook := &snapSweepHookClient{ControlClient: ctrl.Client()}
			kube := fake.NewSimpleClientset()
			likeTheAPIServer(kube)
			events := watch.NewFakeWithChanSize(20, false)
			kube.PrependWatchReactor("configmaps", func(k8stesting.Action) (bool, watch.Interface, error) {
				return true, events, nil
			})
			store := runSnapStore(bt, kube)
			srv := apiservice.New(ate.NewControlClient(hook), "127.0.0.1:1", "")
			srv.SnapshotStore = store
			bt.Cleanup(srv.Close)
			ctx := bt.Context()

			const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
			t0 := time.Now().UTC()
			for _, id := range []string{"removed", "moved", "failed"} {
				ctrl.AddTag(makeTag(snapTestNS, id, "uid-"+id, "src", "tmpl-uid-1", completed, "gs://b/"+id))
				if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: id}); err != nil {
					bt.Fatal(err)
				}
				events.Add(trackerCM(kube, snapstore.ObjectName(snapTestNS, id)))
			}
			synctest.Wait()

			// Mutate API server without notifying the informer.
			remRec, _, _ := store.Get(snapTestNS, "removed")
			if err := store.Delete(ctx, remRec); err != nil {
				bt.Fatal(err)
			}
			movRec, _, _ := store.Get(snapTestNS, "moved")
			movNext := movRec
			movNext.DeletingSince = t0.Add(30 * time.Second)
			if err := store.Update(ctx, movNext, movRec); err != nil {
				bt.Fatal(err)
			}
			failRec, _, _ := store.Get(snapTestNS, "failed")
			failNext := failRec
			failNext.DeleteFailures = 5
			failNext.DeleteFailed = true
			if err := store.Update(ctx, failNext, failRec); err != nil {
				bt.Fatal(err)
			}

			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			if n, err := srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep over late informer = (%d, %v), want (0, nil)", n, err)
			}
			if ctrl.TagDeletes() != 0 || hook.listCount(snapTestNS) != 0 {
				bt.Fatalf("late informer triggered deletes=%d lists=%d", ctrl.TagDeletes(), hook.listCount(snapTestNS))
			}

			// Repeat DeleteSnapshot(force=false) over the late informer reads the
			// API server: recreates "removed" and resets "failed".
			retryAt := time.Now().UTC()
			for _, id := range []string{"removed", "failed"} {
				if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: id}); err != nil {
					bt.Fatalf("repeat DeleteSnapshot(%q): %v", id, err)
				}
				fresh, found, err := store.Read(ctx, snapTestNS, id)
				if err != nil || !found || fresh.DeleteFailed || fresh.DeleteFailures != 0 || !fresh.DeletingSince.Equal(retryAt) {
					bt.Errorf("after repeat DeleteSnapshot(%q): (%+v, %v, %v)", id, fresh, found, err)
				}
			}
		})
	})

	t.Run("stale_uid_and_late_write", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
			now := time.Now().UTC()

			// Recreated tag with a stale tombstone for uid-old.
			h.ctrl.AddTag(makeTag(snapTestNS, "recreated", "uid-new", "src", "tmpl-uid-1", completed, "gs://b/new"))
			if err := h.store.Put(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "recreated", UID: "uid-old", Origin: snapstore.OriginUser, DeletingSince: now,
			}); err != nil {
				bt.Fatal(err)
			}
			// Gone tag with a deleting tombstone.
			if err := h.store.Put(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "gone", UID: "uid-gone", Origin: snapstore.OriginUser, DeletingSince: now,
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()

			got, err := h.srv.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "recreated"})
			if err != nil || got.GetSnapshot().GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY {
				bt.Fatalf("GetSnapshot(recreated) = (%v, %v), want READY", got, err)
			}
			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "c1", SourceSnapshot: "recreated"}); err != nil {
				bt.Fatalf("CreateEnvironment blocked by stale UID: %v", err)
			}
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{SourceSnapshot: "recreated", Ids: []string{"f1"}}); err != nil {
				bt.Fatalf("ForkEnvironment blocked by stale UID: %v", err)
			}

			// Sweep removes both stale ConfigMaps without calling DeleteTag or ListActors.
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep = (%d, %v), want (0, nil)", n, err)
			}
			if h.ctrl.TagDeletes() != 0 || h.hook.listCount(snapTestNS) != 0 {
				bt.Fatalf("stale sweep called deletes=%d lists=%d", h.ctrl.TagDeletes(), h.hook.listCount(snapTestNS))
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "recreated")) != nil ||
				trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "gone")) != nil {
				bt.Fatal("stale ConfigMaps were not removed")
			}

			// DeleteSnapshot(force=false) replaces an older-UID record when the new tag is live.
			if err := h.store.Put(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "recreated", UID: "uid-old", Origin: snapstore.OriginUser, DeletingSince: now,
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "recreated"}); err != nil {
				bt.Fatalf("DeleteSnapshot replacing older UID: %v", err)
			}
			synctest.Wait()
			if rec, ok, _ := h.store.Get(snapTestNS, "recreated"); !ok || rec.UID != "uid-new" {
				bt.Fatalf("replaced record = (%+v, %v), want uid-new", rec, ok)
			}

			// Late DeleteSnapshot(force=false) drops its write when the tag was recreated
			// (Aborted) or deleted (NotFound) before replacing the conflicting record.
			h.ctrl.AddTag(makeTag(snapTestNS, "raced", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/r1"))
			if err := h.store.Put(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "raced", UID: "uid-2", Origin: snapstore.OriginUser,
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			raw := h.ctrl.Client()
			var calls int
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				calls++
				if calls == 2 {
					h.ctrl.AddTag(makeTag(snapTestNS, "raced", "uid-2", "src", "tmpl-uid-1", completed, "gs://b/r2"))
				}
				return raw.GetTag(gctx, req)
			}
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "raced"}); status.Code(err) != codes.Aborted {
				bt.Fatalf("late DeleteSnapshot on recreated tag = %v, want Aborted", err)
			}
			if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "raced")); cm.Data["uid"] != "uid-2" || cm.Labels[snapstore.LabelState] != snapstore.StateActive {
				bt.Fatalf("late write overwrote newer record: %+v", cm)
			}

			h.ctrl.AddTag(makeTag(snapTestNS, "vanished", "uid-v1", "src", "tmpl-uid-1", completed, "gs://b/v1"))
			if err := h.store.Put(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "vanished", UID: "uid-v0", Origin: snapstore.OriginUser,
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			calls = 0
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				calls++
				if calls == 2 {
					_, _ = raw.DeleteTag(gctx, &ateapipb.DeleteTagRequest{
						Tag: &ateapipb.ObjectRef{Atespace: snapTestNS, Name: "vanished"},
					})
				}
				return raw.GetTag(gctx, req)
			}
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "vanished"}); status.Code(err) != codes.NotFound {
				bt.Fatalf("late DeleteSnapshot on deleted tag = %v, want NotFound", err)
			}
		})
	})

	t.Run("unsynced_and_corrupt_record", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
			ctrl := fakecontrol.New()
			seedSnapshotTemplate(ctrl, snapTestNS, apiservice.DefaultTemplate, "tmpl-uid-1")
			ctrl.AddTag(makeTag(snapTestNS, "s1", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/s1"))
			kube := fake.NewSimpleClientset()
			srv := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
			srv.SnapshotStore = snapstore.New(kube.CoreV1().ConfigMaps(snapTestNS), snapTestNS)
			ctx := bt.Context()

			if _, err := srv.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "s1"}); status.Code(err) != codes.Unavailable {
				bt.Errorf("unsynced GetSnapshot = %v, want Unavailable", err)
			}
			if _, err := srv.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{}); status.Code(err) != codes.Unavailable {
				bt.Errorf("unsynced ListSnapshots = %v, want Unavailable", err)
			}
			if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "c", SourceSnapshot: "s1"}); status.Code(err) != codes.Unavailable {
				bt.Errorf("unsynced CreateEnvironment = %v, want Unavailable", err)
			}
			if _, err := srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{SourceSnapshot: "s1", Ids: []string{"f"}}); status.Code(err) != codes.Unavailable {
				bt.Errorf("unsynced ForkEnvironment = %v, want Unavailable", err)
			}
			if _, err := srv.SweepSnapshots(ctx, time.Now()); err == nil {
				bt.Error("unsynced SweepSnapshots = nil, want error")
			}

			// Corrupt cached record: reads log and return READY; clones fail closed with Unavailable.
			logs := captureStdLog(bt)
			corrupt := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: snapstore.ObjectName(snapTestNS, "s1"), Namespace: snapTestNS,
					UID: "c1", ResourceVersion: "1", CreationTimestamp: metav1.Now(),
					Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateDeleting},
				},
				Data: map[string]string{"uid": "uid-1", "origin": "user", "deleting_since": "bad"},
			}
			h := newSnapHarness(bt, corrupt)
			h.ctrl.AddTag(makeTag(snapTestNS, "s1", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/s1"))
			if got, err := h.srv.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "s1"}); err != nil || got.GetSnapshot().GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY {
				bt.Errorf("corrupt GetSnapshot = (%v, %v), want READY", got, err)
			}
			if !strings.Contains(logs.String(), "ignoring unreadable snapshot store record") {
				bt.Errorf("logs = %q, want unreadable warning", logs.String())
			}
			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "c", SourceSnapshot: "s1"}); status.Code(err) != codes.Unavailable {
				bt.Errorf("corrupt CreateEnvironment = %v, want Unavailable", err)
			}
			if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{SourceSnapshot: "s1", Ids: []string{"f"}}); status.Code(err) != codes.Unavailable {
				bt.Errorf("corrupt ForkEnvironment = %v, want Unavailable", err)
			}
		})
	})
}

// TestSN16SnapshotDeleteStopsAfterFiveRefusals checks SN-16 and EM-I:
// transient errors and Aborted do not count, FailedPrecondition counts across
// replicas with a 15 s deduplication window, the 5th refusal marks
// ate-env.dev/snapshot-state=failed and logs/increments
// ate_env_api_snapshot_delete_failed_total once, failed snapshots stay
// DELETING and block clones, and a repeat DeleteSnapshot(force=false) resets
// the record with a fresh deleting_since.
func TestSN16SnapshotDeleteStopsAfterFiveRefusals(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		logs := captureStdLog(bt)
		h := newSnapHarness(bt)
		ctx := bt.Context()
		raw := h.ctrl.Client()
		metrics := telemetry.NewMetrics()
		metrics.InitAtespace(snapTestNS)
		h.srv.Metrics = metrics

		other := apiservice.New(ate.NewControlClient(h.hook), "127.0.0.1:1", "")
		other.SnapshotStore = runSnapStore(bt, h.kube)
		other.Metrics = metrics
		bt.Cleanup(other.Close)

		const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		h.ctrl.AddTag(makeTag(snapTestNS, "stuck", "uid-stuck", "src", "tmpl-uid-1", completed, "gs://b/stuck"))
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "stuck"}); err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

		var replyCode atomic.Int32
		var deleteCalls atomic.Int32
		var barrier atomic.Bool
		bothEntered := make(chan struct{}, 2)
		releaseBoth := make(chan struct{})
		h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
			deleteCalls.Add(1)
			if barrier.Load() {
				bothEntered <- struct{}{}
				<-releaseBoth
			}
			code := codes.Code(replyCode.Load())
			if code == codes.OK {
				return raw.DeleteTag(dctx, req)
			}
			return nil, status.Error(code, "injected")
		}

		// Non-refusal errors and Aborted do not count.
		for _, code := range []codes.Code{codes.Unavailable, codes.Internal, codes.ResourceExhausted, codes.Aborted} {
			replyCode.Store(int32(code))
			n, err := h.srv.SweepSnapshots(ctx, time.Now())
			if n != 0 || (code == codes.Aborted && err != nil) || (code != codes.Aborted && err == nil) {
				bt.Fatalf("code %v: sweep = (%d, %v)", code, n, err)
			}
			time.Sleep(30 * time.Second)
		}
		if rec, _, _ := h.store.Get(snapTestNS, "stuck"); rec.DeleteFailures != 0 || rec.DeleteFailed {
			bt.Fatalf("non-refusals counted: %+v", rec)
		}

		// First 4 FailedPrecondition refusals, with a deduplicated retry at +10s.
		replyCode.Store(int32(codes.FailedPrecondition))
		for i := 1; i <= 4; i++ {
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err == nil {
				bt.Fatalf("try %d: sweep = (%d, %v), want (0, err)", i, n, err)
			}
			synctest.Wait()
			if i == 1 {
				time.Sleep(10 * time.Second)
				if n, err := other.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
					bt.Fatalf("deduped try: sweep = (%d, %v), want (0, nil)", n, err)
				}
				synctest.Wait()
				time.Sleep(5 * time.Second)
			} else {
				time.Sleep(15 * time.Second)
			}
			if rec, _, _ := h.store.Get(snapTestNS, "stuck"); rec.DeleteFailures != i || rec.DeleteFailed {
				bt.Fatalf("after try %d: failures=%d failed=%v", i, rec.DeleteFailures, rec.DeleteFailed)
			}
		}
		if got := snapshotFailedTotal(bt, metrics, snapTestNS); got != 0 {
			bt.Fatalf("metric before 5th refusal = %v, want 0", got)
		}

		// Serialize the 5th-try update race with a single-winner guard (fake
		// clientset reactors run sequentially under its lock, and both replicas
		// read the same rv before hitting releaseBoth).
		var updates atomic.Int32
		h.kube.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if barrier.Load() && updates.Add(1) > 1 {
				return true, nil, apierrors.NewConflict(configMaps, "ate-snap.ate-env.stuck", errors.New("lost race"))
			}
			return false, nil, nil
		})
		barrier.Store(true)
		tick := time.Now()
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, srv := range []*apiservice.Server{h.srv, other} {
			wg.Go(func() {
				_, errs[i] = srv.SweepSnapshots(ctx, tick)
			})
		}
		<-bothEntered
		<-bothEntered
		close(releaseBoth)
		wg.Wait()
		barrier.Store(false)
		synctest.Wait()

		if errs[0] != nil || errs[1] != nil {
			bt.Fatalf("5th try errs = %v, want [nil nil]", errs)
		}
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "stuck")); cm.Labels[snapstore.LabelState] != snapstore.StateFailed || cm.Data["delete_failures"] != "5" {
			bt.Fatalf("after 5th try cm = labels=%v data=%v", cm.Labels, cm.Data)
		}
		if got := snapshotFailedTotal(bt, metrics, snapTestNS); got != 1 {
			bt.Fatalf("metric after 5th try = %v, want 1", got)
		}
		if got := strings.Count(logs.String(), "the delete sweep stops for ate-env/stuck"); got != 1 {
			bt.Errorf("stop log count = %d, want 1; logs:\n%s", got, logs.String())
		}

		// Subsequent sweeps stop trying; failed snapshot still reports DELETING and blocks clones.
		before := deleteCalls.Load()
		h.hook.resetListCounts()
		time.Sleep(time.Minute)
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
			bt.Fatalf("sweep while failed = (%d, %v), want (0, nil)", n, err)
		}
		if deleteCalls.Load() != before || h.hook.listCount(snapTestNS) != 0 {
			bt.Fatalf("sweep retried failed snapshot: deletes=%d->%d lists=%d", before, deleteCalls.Load(), h.hook.listCount(snapTestNS))
		}
		if got, err := h.srv.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: "stuck"}); err != nil || got.GetSnapshot().GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING {
			bt.Errorf("GetSnapshot(failed) = (%v, %v), want DELETING", got, err)
		}
		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "c", SourceSnapshot: "stuck"}); status.Code(err) != codes.FailedPrecondition {
			bt.Errorf("CreateEnvironment(failed) = %v, want FailedPrecondition", err)
		}

		// Repeat DeleteSnapshot(force=false) resets failed -> deleting with fresh deleting_since.
		resetAt := time.Now().UTC()
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "stuck"}); err != nil {
			bt.Fatalf("reset DeleteSnapshot: %v", err)
		}
		synctest.Wait()
		if rec, ok, _ := h.store.Get(snapTestNS, "stuck"); !ok || rec.DeleteFailed || rec.DeleteFailures != 0 || !rec.DeletingSince.Equal(resetAt) {
			bt.Fatalf("after reset = (%+v, %v), want deleting with 0 failures at %v", rec, ok, resetAt)
		}
		replyCode.Store(int32(codes.OK))
		time.Sleep(apiservice.DefaultSnapshotDeleteGrace - time.Second)
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
			bt.Fatalf("sweep at reset+59s = (%d, %v), want (0, nil)", n, err)
		}
		time.Sleep(time.Second)
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 1 || err != nil {
			bt.Fatalf("sweep at reset+60s = (%d, %v), want (1, nil)", n, err)
		}
		if h.ctrl.Tag(snapTestNS, "stuck") != nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "stuck")) != nil {
			bt.Fatal("stuck tag or ConfigMap remained after reset and sweep")
		}
	})
}

// TestSN16SnapshotSweepGuardsPromotionPendingAndVersion checks SN-16 guards
// against tags promoted to TAG_SCOPE_PUBLISHED (before sweep and between
// GetTag and DeleteTag), golden tags, PENDING->READY+clone races, and tags
// missing a positive version or UID.
func TestSN16SnapshotSweepGuardsPromotionPendingAndVersion(t *testing.T) {
	const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED

	t.Run("promoted_before_sweep_and_golden_never_deleted", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			metrics := telemetry.NewMetrics()
			h.srv.Metrics = metrics

			h.ctrl.AddTag(makeTag(snapTestNS, "snap", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/snap"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap"}); err != nil {
				bt.Fatal(err)
			}
			// Promote to PUBLISHED after marking deleting.
			pub := makeTag(snapTestNS, "snap", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/snap")
			pub.Metadata.Version = 2
			pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
			h.ctrl.AddTag(pub)

			// Hand-crafted deleting record pointing at a golden tag.
			h.ctrl.AddTag(makeTag(snapTestNS, "tmpl-uid-1", "uid-g", "tmpl-uid-1", "tmpl-uid-1", completed, "gs://b/g"))
			if err := h.store.Put(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "tmpl-uid-1", UID: "uid-g", Origin: snapstore.OriginUser, DeletingSince: time.Now().UTC(),
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			for i := 1; i <= 5; i++ {
				n, err := h.srv.SweepSnapshots(ctx, time.Now())
				if n != 0 || (i < 5 && err == nil) || (i == 5 && err != nil) {
					bt.Fatalf("try %d: sweep = (%d, %v)", i, n, err)
				}
				synctest.Wait()
				time.Sleep(15 * time.Second)
			}
			if h.ctrl.TagDeletes() != 0 || h.hook.listCount(snapTestNS) != 0 {
				bt.Fatalf("deletes=%d lists=%d, want 0/0", h.ctrl.TagDeletes(), h.hook.listCount(snapTestNS))
			}
			if got := snapshotFailedTotal(bt, metrics, snapTestNS); got != 2 {
				bt.Errorf("metric = %v, want 2 (published + golden)", got)
			}
			for _, id := range []string{"snap", "tmpl-uid-1"} {
				if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, id)); cm.Labels[snapstore.LabelState] != snapstore.StateFailed {
					bt.Errorf("%q state = %q, want failed", id, cm.Labels[snapstore.LabelState])
				}
			}
		})
	})

	t.Run("promoted_between_get_and_delete_aborts", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			h.ctrl.AddTag(makeTag(snapTestNS, "snap", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/snap"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap"}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				pub := makeTag(snapTestNS, "snap", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/snap")
				pub.Metadata.Version = 2
				pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
				h.ctrl.AddTag(pub)
				return raw.DeleteTag(dctx, req)
			}
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep = (%d, %v), want (0, nil)", n, err)
			}
			if got := h.ctrl.Tag(snapTestNS, "snap"); got.GetScope() != ateapipb.TagScope_TAG_SCOPE_PUBLISHED || got.GetMetadata().GetVersion() != 2 {
				bt.Fatalf("tag = %+v, want v2 PUBLISHED", got)
			}
			if rec, ok, _ := h.store.Get(snapTestNS, "snap"); !ok || rec.DeleteFailures != 0 {
				bt.Fatalf("record = (%+v, %v), want kept with 0 failures", rec, ok)
			}
		})
	})

	t.Run("pending_finalized_and_cloned_before_list_aborts", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			h.ctrl.AddTag(makeTag(snapTestNS, "finishing", "uid-1", "src", "tmpl-uid-1",
				ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, ""))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "finishing"}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			h.hook.onListActors = func(lctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error) {
				ready := makeTag(snapTestNS, "finishing", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/finishing")
				ready.Metadata.Version = 3
				h.ctrl.AddTag(ready)
				if _, err := raw.CreateActor(lctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
					Metadata:      &ateapipb.ResourceMetadata{Atespace: snapTestNS, Name: "clone"},
					ActorTemplate: &ateapipb.ObjectRef{Atespace: snapTestNS, Name: apiservice.DefaultTemplate},
					SourceTag:     &ateapipb.ObjectRef{Atespace: snapTestNS, Name: "finishing"},
				}}); err != nil {
					return nil, err
				}
				return raw.ListActors(lctx, req)
			}
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep = (%d, %v), want (0, nil)", n, err)
			}
			if h.ctrl.TagDeletes() != 1 || h.ctrl.Tag(snapTestNS, "finishing").GetMetadata().GetVersion() != 3 {
				bt.Fatalf("expected 1 aborted DeleteTag and surviving v3 tag")
			}
			if rec, ok, _ := h.store.Get(snapTestNS, "finishing"); !ok || rec.DeleteFailures != 0 {
				bt.Fatalf("record = (%+v, %v), want kept with 0 failures", rec, ok)
			}

			// Next sweep sees v3 and the borrowing clone, so it sends no DeleteTag.
			h.hook.onListActors = nil
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil || h.ctrl.TagDeletes() != 1 {
				bt.Fatalf("second sweep = (%d, %v, deletes=%d), want (0, nil, 1)", n, err, h.ctrl.TagDeletes())
			}
		})
	})

	t.Run("zero_version_and_empty_uid_skipped_without_delete", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			now := time.Now().UTC()

			v0 := makeTag(snapTestNS, "v0", "uid-v0", "src", "tmpl-uid-1",
				ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, "")
			v0.Metadata.Version = 0
			h.ctrl.AddTag(v0)
			h.ctrl.AddTag(makeTag(snapTestNS, "empty-uid", "", "src", "tmpl-uid-1", completed, "gs://b/e"))

			for _, tc := range []struct{ id, uid string }{{"v0", "uid-v0"}, {"empty-uid", "uid-e"}} {
				if err := h.store.Put(ctx, snapstore.Record{
					Atespace: snapTestNS, ID: tc.id, UID: tc.uid, Origin: snapstore.OriginUser, DeletingSince: now,
				}); err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			n, err := h.srv.SweepSnapshots(ctx, time.Now())
			if n != 0 || err == nil || !strings.Contains(err.Error(), "non-positive version") || !strings.Contains(err.Error(), "has no uid") {
				bt.Fatalf("sweep = (%d, %v), want errors for v0 and empty-uid", n, err)
			}
			if h.ctrl.TagDeletes() != 0 || h.hook.listCount(snapTestNS) != 0 {
				bt.Fatalf("deletes=%d lists=%d, want 0/0", h.ctrl.TagDeletes(), h.hook.listCount(snapTestNS))
			}
			for _, id := range []string{"v0", "empty-uid"} {
				if rec, ok, _ := h.store.Get(snapTestNS, id); !ok || rec.DeleteFailures != 0 {
					bt.Errorf("%q record = (%+v, %v), want kept with 0 failures", id, rec, ok)
				}
			}
		})
	})
}
