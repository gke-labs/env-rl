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
	"log"
	"math"
	"os"
	"slices"
	"strconv"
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
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/flowcontrol"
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
	listActorsOrder   []string

	onCreateActor        func(context.Context, *ateapipb.CreateActorRequest) (*ateapipb.Actor, error)
	onDeleteActor        func(context.Context, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error)
	onCreateEgressPolicy func(context.Context, *ateapipb.CreateActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error)
	onCreateTag          func(context.Context, *ateapipb.CreateTagRequest) (*ateapipb.Tag, error)
	onGetTag             func(context.Context, *ateapipb.GetTagRequest) (*ateapipb.Tag, error)
	onListActors         func(context.Context, *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error)
	onDeleteTag          func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error)
	onGetActorTemplate   func(context.Context, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error)
	onListActorTemplates func(context.Context, *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error)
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
	c.listActorsOrder = append(c.listActorsOrder, req.GetAtespace())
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

func (c *snapSweepHookClient) GetActorTemplate(ctx context.Context, req *ateapipb.GetActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	fn := c.onGetActorTemplate
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.GetActorTemplate(ctx, req, opts...)
}

func (c *snapSweepHookClient) ListActorTemplates(ctx context.Context, req *ateapipb.ListActorTemplatesRequest, opts ...grpc.CallOption) (*ateapipb.ListActorTemplatesResponse, error) {
	c.mu.Lock()
	fn := c.onListActorTemplates
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return c.ControlClient.ListActorTemplates(ctx, req, opts...)
}

func (c *snapSweepHookClient) resetListCounts() {
	c.mu.Lock()
	c.listActorsBySpace = make(map[string]int)
	c.listActorsOrder = nil
	c.mu.Unlock()
}

func (c *snapSweepHookClient) listOrder() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.listActorsOrder)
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

// ctxCheckingMaps fails Create, Update, Delete, and single-name List calls when
// ctx is already canceled or has no deadline, verifying bounded and detached
// store contexts without touching the informer's label-selected List.
type ctxCheckingMaps struct {
	corev1client.ConfigMapInterface
}

func requireBoundedLiveCtx(ctx context.Context, op string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := ctx.Deadline(); !ok {
		return fmt.Errorf("expected bounded deadline on %s", op)
	}
	return nil
}

func (m ctxCheckingMaps) Create(ctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
	if err := requireBoundedLiveCtx(ctx, "Create"); err != nil {
		return nil, err
	}
	return m.ConfigMapInterface.Create(ctx, cm, opts)
}

func (m ctxCheckingMaps) Update(ctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
	if err := requireBoundedLiveCtx(ctx, "Update"); err != nil {
		return nil, err
	}
	return m.ConfigMapInterface.Update(ctx, cm, opts)
}

func (m ctxCheckingMaps) Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error {
	if err := requireBoundedLiveCtx(ctx, "Delete"); err != nil {
		return err
	}
	return m.ConfigMapInterface.Delete(ctx, name, opts)
}

func (m ctxCheckingMaps) List(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
	if opts.FieldSelector != "" {
		if err := requireBoundedLiveCtx(ctx, "List"); err != nil {
			return nil, err
		}
	}
	return m.ConfigMapInterface.List(ctx, opts)
}

// hookConfigMaps intercepts ConfigMapInterface calls outside fake.Clientset's
// reactor lock so tests can block, cancel, or rate-limit cleanly in synctest.
type hookConfigMaps struct {
	corev1client.ConfigMapInterface
	onCreate func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error)
	onUpdate func(context.Context, *corev1.ConfigMap, metav1.UpdateOptions) (*corev1.ConfigMap, error)
	onDelete func(context.Context, string, metav1.DeleteOptions) error
	onList   func(context.Context, metav1.ListOptions) (*corev1.ConfigMapList, error)
}

func (m *hookConfigMaps) Create(ctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
	if m.onCreate != nil {
		return m.onCreate(ctx, cm, opts)
	}
	return m.ConfigMapInterface.Create(ctx, cm, opts)
}

func (m *hookConfigMaps) Update(ctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
	if m.onUpdate != nil {
		return m.onUpdate(ctx, cm, opts)
	}
	return m.ConfigMapInterface.Update(ctx, cm, opts)
}

func (m *hookConfigMaps) Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error {
	if m.onDelete != nil {
		return m.onDelete(ctx, name, opts)
	}
	return m.ConfigMapInterface.Delete(ctx, name, opts)
}

func (m *hookConfigMaps) List(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
	if m.onList != nil {
		return m.onList(ctx, opts)
	}
	return m.ConfigMapInterface.List(ctx, opts)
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
		h.kube.ClearActions()
		if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil || h.ctrl.TagDeletes() != 0 {
			bt.Fatalf("sweep with 2 borrowers = (%d, %v, deletes=%d), want kept", n, err, h.ctrl.TagDeletes())
		}
		if actions := h.kube.Actions(); len(actions) != 0 {
			bt.Fatalf("sweep of borrowed tag made %d Kubernetes calls, want 0: %v", len(actions), actions)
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

	t.Run("merges_metadata_into_existing_deleting_and_failed_records", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
				bt.Fatal(err)
			}

			// Early coalesced caller A calls DeleteSnapshot(force=false) on the
			// shared fork-* tag before sibling B finishes. Sibling B merges
			// gc_when_unreferenced and template_name while keeping tManual.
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
			chA := make(chan *ateenvv1alpha.ForkEnvironmentResponse, 1)
			errB := make(chan error, 1)
			go func() {
				r, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"a-0"}})
				if err != nil {
					bt.Errorf("caller A: %v", err)
				}
				chA <- r
			}()
			go func() {
				_, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"b-0"}})
				errB <- err
			}()
			synctest.Wait()
			close(releaseTag)
			synctest.Wait()

			tagName := (<-chA).GetSourceTag()
			tManual := time.Now().UTC()
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: tagName}); err != nil {
				bt.Fatalf("manual DeleteSnapshot: %v", err)
			}
			synctest.Wait()
			time.Sleep(10 * time.Second)
			close(releaseB)
			synctest.Wait()
			if err := <-errB; err != nil {
				bt.Fatalf("caller B: %v", err)
			}
			rec, ok, err := h.store.Get(snapTestNS, tagName)
			if err != nil || !ok || !rec.GCWhenUnreferenced || rec.TemplateName != apiservice.DefaultTemplate || !rec.DeletingSince.Equal(tManual) {
				bt.Fatalf("merged deleting record = (%+v, %v, %v), want gc=true tmpl=%q deleting_since=%v",
					rec, ok, err, apiservice.DefaultTemplate, tManual)
			}

			// Also verify merging into an existing failed record (resets state
			// and fills empty TemplateName) and an active record with a preset
			// TemplateName (keeps the preset name).
			for _, tc := range []struct {
				copyID     string
				failed     bool
				presetTmpl string
				wantTmpl   string
			}{
				{"m-failed", true, "", apiservice.DefaultTemplate},
				{"m-active", false, "preset-tmpl", "preset-tmpl"},
			} {
				h.hook.onCreateTag = func(tctx context.Context, req *ateapipb.CreateTagRequest) (*ateapipb.Tag, error) {
					tag, err := raw.CreateTag(tctx, req)
					if err != nil {
						return nil, err
					}
					seed := snapstore.Record{
						Atespace:     snapTestNS,
						ID:           tag.GetMetadata().GetName(),
						UID:          tag.GetMetadata().GetUid(),
						Origin:       snapstore.OriginFork,
						TemplateName: tc.presetTmpl,
					}
					if tc.failed {
						seed.DeletingSince = time.Now().UTC().Add(-time.Hour)
						seed.DeleteFailures = 5
						seed.LastDeleteFailure = time.Now().UTC().Add(-time.Minute)
						seed.DeleteFailed = true
					}
					if putErr := h.store.Put(tctx, seed); putErr != nil {
						return nil, putErr
					}
					return tag, nil
				}
				h.hook.onCreateActor = nil
				forkAt := time.Now().UTC()
				resp, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{tc.copyID}})
				if err != nil {
					bt.Fatalf("fork %s: %v", tc.copyID, err)
				}
				synctest.Wait()
				got, ok, err := h.store.Get(snapTestNS, resp.GetSourceTag())
				if err != nil || !ok || !got.GCWhenUnreferenced || got.TemplateName != tc.wantTmpl ||
					got.DeleteFailed || got.DeleteFailures != 0 || !got.DeletingSince.Equal(forkAt) {
					bt.Fatalf("%s record = (%+v, %v, %v), want gc=true tmpl=%q fresh deleting at %v",
						tc.copyID, got, ok, err, tc.wantTmpl, forkAt)
				}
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

		// Failed DeleteTag (including NotFound and Aborted) leaves the ConfigMap untouched.
		for _, code := range []codes.Code{codes.Unavailable, codes.NotFound, codes.Aborted} {
			hook.onDeleteTag = func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				return nil, status.Error(code, "injected")
			}
			if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s1", Force: true}); status.Code(err) != code {
				bt.Fatalf("force delete on %v = %v, want %v", code, err, code)
			}
			if trackerCM(kube, snapstore.ObjectName(snapTestNS, "s1")) == nil {
				bt.Fatalf("ConfigMap removed when DeleteTag returned %v", code)
			}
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

		// Unlabeled foreign ConfigMap stays in place with an accurate log line,
		// and SweepOrphans leaves it untouched.
		ctrl.AddTag(makeTag(snapTestNS, "s6", "uid-6", "src", "tmpl-uid-1", completed, "gs://b/s6"))
		foreignCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: snapstore.ObjectName(snapTestNS, "s6"), Namespace: snapTestNS,
				UID: "foreign-6", ResourceVersion: "1", CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
			},
			Data: map[string]string{"owner": "other"},
		}
		if err := kube.Tracker().Add(foreignCM); err != nil {
			bt.Fatal(err)
		}
		events.Add(foreignCM.DeepCopy())
		synctest.Wait()
		if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s6", Force: true}); err != nil {
			bt.Fatalf("force delete s6: %v", err)
		}
		wantLog := "DeleteSnapshot ate-env/s6: snapshot store record is unreadable and stays in place; the orphan sweep removes only labeled snapshot objects"
		if !strings.Contains(logs.String(), wantLog) {
			bt.Fatalf("logs missing %q:\n%s", wantLog, logs.String())
		}
		if n, err := store.SweepOrphans(ctx, srv.TagUIDs, envstore.OrphanGrace, time.Now()); n != 0 || err != nil {
			bt.Fatalf("SweepOrphans on unlabeled foreign = (%d, %v), want (0, nil)", n, err)
		}
		if trackerCM(kube, snapstore.ObjectName(snapTestNS, "s6")) == nil {
			bt.Fatal("unlabeled foreign s6 ConfigMap was removed")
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
			for _, id := range []string{"removed", "moved", "failed", "newer-uid"} {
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
			newerRec, _, _ := store.Get(snapTestNS, "newer-uid")
			if err := store.Replace(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "newer-uid", UID: "uid-newer-2",
				Origin: snapstore.OriginUser, DeletingSince: t0,
			}, newerRec); err != nil {
				bt.Fatal(err)
			}

			// GetTag sees 4 live eligible tags, so ListActors runs once; the
			// post-ListActors API-server Read then skips all 4 without calling
			// DeleteTag or removing the newer-UID ConfigMap.
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			if n, err := srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep over late informer = (%d, %v), want (0, nil)", n, err)
			}
			if ctrl.TagDeletes() != 0 || hook.listCount(snapTestNS) != 1 {
				bt.Fatalf("late informer triggered deletes=%d lists=%d, want 0/1", ctrl.TagDeletes(), hook.listCount(snapTestNS))
			}
			if cm := trackerCM(kube, snapstore.ObjectName(snapTestNS, "newer-uid")); cm == nil || cm.Data["uid"] != "uid-newer-2" {
				bt.Fatalf("newer-uid ConfigMap disturbed: %v", cm)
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

	t.Run("prepare_keeps_newer_uid_record_on_not_found_and_mismatch", func(t *testing.T) {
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
			for _, id := range []string{"gone-recreated", "mismatch-recreated"} {
				if err := store.Put(ctx, snapstore.Record{
					Atespace: snapTestNS, ID: id, UID: "uid-1",
					Origin: snapstore.OriginUser, DeletingSince: t0,
				}); err != nil {
					bt.Fatal(err)
				}
				events.Add(trackerCM(kube, snapstore.ObjectName(snapTestNS, id)))
			}
			synctest.Wait()

			// Replace both records with a newer due uid-3 on the API server
			// while the informer still holds uid-1.
			for _, id := range []string{"gone-recreated", "mismatch-recreated"} {
				seen, ok, err := store.Get(snapTestNS, id)
				if err != nil || !ok || seen.UID != "uid-1" {
					bt.Fatalf("Get(%q) = (%+v, %v, %v), want uid-1", id, seen, ok, err)
				}
				if err := store.Replace(ctx, snapstore.Record{
					Atespace: snapTestNS, ID: id, UID: "uid-3",
					Origin: snapstore.OriginUser, DeletingSince: t0,
				}, seen); err != nil {
					bt.Fatal(err)
				}
			}
			// Leave gone-recreated absent (GetTag returns NotFound) and give
			// mismatch-recreated live uid-2 (neither uid-1 nor uid-3).
			ctrl.AddTag(makeTag(snapTestNS, "mismatch-recreated", "uid-2", "src", "tmpl-uid-1", completed, "gs://b/m2"))

			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			if n, err := srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep = (%d, %v), want (0, nil)", n, err)
			}
			if ctrl.TagDeletes() != 0 || hook.listCount(snapTestNS) != 0 {
				bt.Fatalf("sweep triggered deletes=%d lists=%d, want 0/0", ctrl.TagDeletes(), hook.listCount(snapTestNS))
			}
			if tag := ctrl.Tag(snapTestNS, "mismatch-recreated"); tag.GetMetadata().GetUid() != "uid-2" {
				bt.Fatalf("mismatch-recreated tag = %v, want uid-2", tag)
			}
			for _, id := range []string{"gone-recreated", "mismatch-recreated"} {
				if cm := trackerCM(kube, snapstore.ObjectName(snapTestNS, id)); cm == nil || cm.Data["uid"] != "uid-3" {
					bt.Fatalf("%s ConfigMap disturbed: %v", id, cm)
				}
			}
			assertNoGetOrPatch(bt, kube)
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
			if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s1"}); err != nil {
				bt.Errorf("unsynced DeleteSnapshot(force=false) = %v, want nil via Put", err)
			}
			if trackerCM(kube, snapstore.ObjectName(snapTestNS, "s1")) == nil {
				bt.Error("unsynced DeleteSnapshot(force=false) did not write ConfigMap")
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

		// Both replicas read the same resourceVersion before hitting
		// releaseBoth; likeTheAPIServer rejects the second Update with Conflict
		// (without masking a blind Read+Update retry).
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

		// Operator-edited edge cases: delete_failures=math.MaxInt caps without
		// overflowing to a negative count, and delete_failures=0 ignores a
		// future delete_failure_time.
		old := time.Now().UTC().Add(-2 * time.Minute)
		h.ctrl.AddTag(makeTag(snapTestNS, "maxint", "uid-max", "src", "tmpl-uid-1", completed, "gs://b/max"))
		h.ctrl.AddTag(makeTag(snapTestNS, "zero-future", "uid-zf", "src", "tmpl-uid-1", completed, "gs://b/zf"))
		for _, cm := range []*corev1.ConfigMap{
			{
				ObjectMeta: metav1.ObjectMeta{
					Name: snapstore.ObjectName(snapTestNS, "maxint"), Namespace: snapTestNS,
					Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateDeleting},
				},
				Data: map[string]string{
					"uid": "uid-max", "origin": "user",
					"deleting_since":  old.Format(time.RFC3339Nano),
					"delete_failures": strconv.Itoa(math.MaxInt),
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name: snapstore.ObjectName(snapTestNS, "zero-future"), Namespace: snapTestNS,
					Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateDeleting},
				},
				Data: map[string]string{
					"uid": "uid-zf", "origin": "user",
					"deleting_since":      old.Format(time.RFC3339Nano),
					"delete_failures":     "0",
					"delete_failure_time": "2099-01-01T00:00:00Z",
				},
			},
		} {
			if _, err := h.kube.CoreV1().ConfigMaps(snapTestNS).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
				bt.Fatal(err)
			}
		}
		synctest.Wait()
		replyCode.Store(int32(codes.FailedPrecondition))
		edgeNow := time.Now().UTC()
		n, err := h.srv.SweepSnapshots(ctx, edgeNow)
		if n != 0 || err == nil || !strings.Contains(err.Error(), "zero-future") || strings.Contains(err.Error(), "maxint") {
			bt.Fatalf("edge sweep = (%d, %v), want only zero-future try-1 error", n, err)
		}
		synctest.Wait()
		if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "maxint")); cm.Labels[snapstore.LabelState] != snapstore.StateFailed || cm.Data["delete_failures"] != strconv.Itoa(math.MaxInt) {
			bt.Fatalf("maxint cm = labels=%v data=%v, want failed at MaxInt", cm.Labels, cm.Data)
		}
		if got := snapshotFailedTotal(bt, metrics, snapTestNS); got != 2 {
			bt.Fatalf("metric after maxint = %v, want 2", got)
		}
		if rec, ok, _ := h.store.Get(snapTestNS, "zero-future"); !ok || rec.DeleteFailures != 1 || !rec.LastDeleteFailure.Equal(edgeNow) || rec.DeleteFailed {
			bt.Fatalf("zero-future rec = (%+v, %v), want 1 failure at %v", rec, ok, edgeNow)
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

			// Clone checks fail closed with Unavailable when an empty-UID tag
			// hits a deleting or corrupt cached record, while allowing an
			// empty-UID tag with no cached record.
			h.ctrl.AddTag(makeTag(snapTestNS, "empty-uid-corrupt", "", "src", "tmpl-uid-1", completed, "gs://b/ec"))
			h.ctrl.AddTag(makeTag(snapTestNS, "empty-uid-clean", "", "src", "tmpl-uid-1", completed, "gs://b/ok"))
			if _, err := h.kube.CoreV1().ConfigMaps(snapTestNS).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: snapstore.ObjectName(snapTestNS, "empty-uid-corrupt"), Namespace: snapTestNS,
					Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateDeleting},
				},
				Data: map[string]string{"uid": "uid-ec", "origin": "user", "deleting_since": "bad"},
			}, metav1.CreateOptions{}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			for _, id := range []string{"empty-uid", "empty-uid-corrupt"} {
				if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "c-" + id, SourceSnapshot: id}); status.Code(err) != codes.Unavailable {
					bt.Errorf("CreateEnvironment(%q) = %v, want Unavailable", id, err)
				}
				if _, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{SourceSnapshot: id, Ids: []string{"f-" + id}}); status.Code(err) != codes.Unavailable {
					bt.Errorf("ForkEnvironment(%q) = %v, want Unavailable", id, err)
				}
			}
			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "c-clean", SourceSnapshot: "empty-uid-clean"}); err != nil {
				bt.Errorf("CreateEnvironment(empty-uid-clean) = %v, want nil", err)
			}

			// Server.Sweep (including SweepOrphans past OrphanGrace) must keep
			// both v0 and empty-uid tombstones.
			h.srv.Sweep(ctx, time.Now())
			synctest.Wait()
			for _, id := range []string{"v0", "empty-uid"} {
				if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, id)) == nil {
					bt.Errorf("Server.Sweep deleted %q tombstone", id)
				}
			}
		})
	})
}

const snapSweepTimeoutPrefix = "the snapshot sweep ran out of time"

func runSnapStoreOn(t *testing.T, maps corev1client.ConfigMapInterface) *snapstore.Store {
	t.Helper()
	store := snapstore.New(maps, snapTestNS)
	if err := store.Run(t.Context(), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return store
}

// TestSN7ForkTagRecordDoesNotBlockPastDeadline checks SN-7: a stalled
// ConfigMap.Create does not hold ForkEnvironment past the caller's deadline,
// the detached write still completes or times out cleanly within 10 s, the
// background pool caps at 64 concurrent writes, and Server.Close drains and
// cancels stalled writes within 2 s.
func TestSN7ForkTagRecordDoesNotBlockPastDeadline(t *testing.T) {
	t.Run("returns_before_deadline_and_finishes_detached", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			logs := captureStdLog(bt)
			h := newSnapHarness(bt)
			ctx := bt.Context()
			base := h.kube.CoreV1().ConfigMaps(snapTestNS)

			var mode atomic.Int32 // 1: wait for release1, 2: stall until ctx.Done
			release1 := make(chan struct{})
			var active atomic.Int32
			hm := &hookConfigMaps{
				ConfigMapInterface: base,
				onCreate: func(cctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
					active.Add(1)
					defer active.Add(-1)
					if mode.Load() == 1 {
						select {
						case <-release1:
							return base.Create(cctx, cm, opts)
						case <-cctx.Done():
							return nil, cctx.Err()
						}
					}
					<-cctx.Done()
					return nil, cctx.Err()
				},
			}
			h.store = runSnapStoreOn(bt, hm)
			h.srv.SnapshotStore = h.store

			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
				bt.Fatal(err)
			}

			// 2 s deadline: returns at 1 s (1 s margin before deadline), then
			// the detached write completes when released at t=3s.
			mode.Store(1)
			callCtx, cancelCall := context.WithTimeout(ctx, 2*time.Second)
			defer cancelCall()
			t0 := time.Now()
			resp, err := h.srv.ForkEnvironment(callCtx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"c-1"}})
			elapsed := time.Since(t0)
			if err != nil || len(resp.GetEnvironments()) != 1 || callCtx.Err() != nil {
				bt.Fatalf("ForkEnvironment = (%v, %v), ctxErr=%v, want 1 copy before deadline", resp, err, callCtx.Err())
			}
			if elapsed != time.Second {
				bt.Fatalf("elapsed = %s, want 1s (1s before 2s deadline)", elapsed)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, resp.GetSourceTag())) != nil {
				bt.Fatal("expected ConfigMap still pending while Create is stalled")
			}
			time.Sleep(2 * time.Second)
			close(release1)
			synctest.Wait()
			if active.Load() != 0 {
				bt.Fatalf("active detached writes = %d, want 0", active.Load())
			}
			if rec, ok, err := h.store.Get(snapTestNS, resp.GetSourceTag()); err != nil || !ok || !rec.GCWhenUnreferenced {
				bt.Fatalf("detached record = (%+v, %v, %v), want recorded fork tag", rec, ok, err)
			}

			// 150 ms deadline (below 1 s margin): returns immediately and the
			// stalled detached write times out at 10 s with a warning.
			mode.Store(2)
			shortCtx, cancelShort := context.WithTimeout(ctx, 150*time.Millisecond)
			defer cancelShort()
			t1 := time.Now()
			resp2, err := h.srv.ForkEnvironment(shortCtx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"c-2"}})
			if err != nil || len(resp2.GetEnvironments()) != 1 || shortCtx.Err() != nil || time.Since(t1) != 0 {
				bt.Fatalf("short ForkEnvironment = (%v, %v), ctxErr=%v, elapsed=%s", resp2, err, shortCtx.Err(), time.Since(t1))
			}
			synctest.Wait()
			if active.Load() != 1 {
				bt.Fatalf("active = %d, want 1", active.Load())
			}
			time.Sleep(10 * time.Second)
			synctest.Wait()
			if active.Load() != 0 {
				bt.Fatalf("active after 10s = %d, want 0", active.Load())
			}
			if !strings.Contains(logs.String(), resp2.GetSourceTag()) || !strings.Contains(logs.String(), "warning: recording fork tag") {
				bt.Errorf("logs missing timeout warning for %q:\n%s", resp2.GetSourceTag(), logs.String())
			}
		})
	})

	t.Run("pool_cap_and_close_drain", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			logs := captureStdLog(bt)
			h := newSnapHarness(bt)
			ctx := bt.Context()
			base := h.kube.CoreV1().ConfigMaps(snapTestNS)

			var active, total atomic.Int32
			hm := &hookConfigMaps{
				ConfigMapInterface: base,
				onCreate: func(cctx context.Context, _ *corev1.ConfigMap, _ metav1.CreateOptions) (*corev1.ConfigMap, error) {
					total.Add(1)
					active.Add(1)
					defer active.Add(-1)
					<-cctx.Done()
					return nil, cctx.Err()
				},
			}
			h.store = runSnapStoreOn(bt, hm)
			h.srv.SnapshotStore = h.store

			if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
				bt.Fatal(err)
			}
			for i := range 64 {
				cctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
				_, err := h.srv.ForkEnvironment(cctx, &ateenvv1alpha.ForkEnvironmentRequest{
					Id: "src", Ids: []string{fmt.Sprintf("p-%02d", i)},
				})
				cancel()
				if err != nil {
					bt.Fatalf("fork %d: %v", i, err)
				}
			}
			synctest.Wait()
			if active.Load() != 64 {
				bt.Fatalf("active = %d, want 64", active.Load())
			}

			cctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
			extra, err := h.srv.ForkEnvironment(cctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Ids: []string{"p-64"}})
			cancel()
			if err != nil || len(extra.GetEnvironments()) != 1 {
				bt.Fatalf("65th fork = (%v, %v), want 1 copy", extra, err)
			}
			synctest.Wait()
			if total.Load() != 64 {
				bt.Fatalf("total Create calls = %d, want capped at 64", total.Load())
			}
			if !strings.Contains(logs.String(), "64 background record writes are busy") || !strings.Contains(logs.String(), extra.GetSourceTag()) {
				bt.Errorf("logs missing busy warning for %q:\n%s", extra.GetSourceTag(), logs.String())
			}

			closeAt := time.Now()
			h.srv.Close()
			if elapsed := time.Since(closeAt); elapsed != 2*time.Second {
				bt.Fatalf("Close elapsed = %s, want 2s drain timeout", elapsed)
			}
			if active.Load() != 0 {
				bt.Fatalf("active after Close = %d, want 0", active.Load())
			}
		})
	})
}

// TestSN16SnapshotSweepBacklogFairnessAndStalledRPC checks SN-16 forward
// progress under a 1,650-tag backlog at 50 QPS / burst 100, atespace fairness
// and rotation, resilience to a stalled GetTag, prepare-phase sub-deadlines,
// and single-emission of the sweep timeout error.
func TestSN16SnapshotSweepBacklogFairnessAndStalledRPC(t *testing.T) {
	const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED

	t.Run("backlog_1650_at_50qps_and_zzz_ns", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			const count = 1650
			old := time.Now().UTC().Add(-2 * time.Minute)
			oldTS := metav1.NewTime(old)
			oldStr := old.Format(time.RFC3339Nano)

			ctrl := fakecontrol.New()
			hook := &snapSweepHookClient{ControlClient: ctrl.Client()}
			seed := make([]runtime.Object, 0, count+1)
			addDue := func(space, id string) {
				uid := "uid-" + space + "-" + id
				ctrl.AddTag(makeTag(space, id, uid, "src", "tmpl-uid-1", completed, "gs://b/"+uid))
				seed = append(seed, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: snapstore.ObjectName(space, id), Namespace: snapTestNS,
						UID: types.UID("cm-" + uid), ResourceVersion: "1", CreationTimestamp: oldTS,
						Labels: map[string]string{snapstore.LabelAtespace: space, snapstore.LabelState: snapstore.StateDeleting},
					},
					Data: map[string]string{
						"uid": uid, "origin": snapstore.OriginFork,
						"gc_when_unreferenced": "true", "deleting_since": oldStr,
					},
				})
			}
			for i := range count {
				addDue(snapTestNS, fmt.Sprintf("fork-%016d", i))
			}
			addDue("zzz-ns", "z1")

			kube := fake.NewSimpleClientset(seed...)
			likeTheAPIServer(kube)
			base := kube.CoreV1().ConfigMaps(snapTestNS)
			limiter := flowcontrol.NewTokenBucketRateLimiter(50, 100)
			var limitOn atomic.Bool
			hm := &hookConfigMaps{
				ConfigMapInterface: base,
				onList: func(lctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
					name, single := strings.CutPrefix(opts.FieldSelector, "metadata.name=")
					if !single || !limitOn.Load() {
						return base.List(lctx, opts)
					}
					if err := limiter.Wait(lctx); err != nil {
						return nil, err
					}
					timer := time.NewTimer(5 * time.Millisecond)
					defer timer.Stop()
					select {
					case <-timer.C:
					case <-lctx.Done():
						return nil, lctx.Err()
					}
					out := &corev1.ConfigMapList{}
					if cm := trackerCM(kube, name); cm != nil {
						out.Items = append(out.Items, *cm)
					}
					return out, nil
				},
				onDelete: func(dctx context.Context, name string, opts metav1.DeleteOptions) error {
					if limitOn.Load() {
						if err := limiter.Wait(dctx); err != nil {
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
			n1, err1 := srv.SweepSnapshots(sweepCtx, time.Now())
			synctest.Wait()
			if n1 < 300 {
				bt.Fatalf("tick 1 deleted = %d, want substantial progress (>= 300); err=%v", n1, err1)
			}
			if ctrl.Tag("zzz-ns", "z1") != nil || trackerCM(kube, snapstore.ObjectName("zzz-ns", "z1")) != nil {
				bt.Fatal("zzz-ns/z1 was starved on tick 1")
			}
			if got := hook.listOrder(); !slices.Equal(got, []string{snapTestNS, "zzz-ns"}) {
				bt.Fatalf("tick 1 ListActors order = %v, want [%s zzz-ns]", got, snapTestNS)
			}
			if err1 != nil && strings.Count(err1.Error(), snapSweepTimeoutPrefix) > 1 {
				bt.Fatalf("timeoutMsgCount = %d, want <= 1", strings.Count(err1.Error(), snapSweepTimeoutPrefix))
			}

			// Tick 2 continues draining the remaining backlog.
			hook.resetListCounts()
			sweepCtx2, cancel2 := context.WithTimeout(bt.Context(), envstore.SweepInterval)
			defer cancel2()
			n2, _ := srv.SweepSnapshots(sweepCtx2, time.Now())
			synctest.Wait()
			if n2 < 500 {
				bt.Fatalf("tick 2 deleted = %d, want >= 500", n2)
			}
			if hook.listCount(snapTestNS) != 1 || hook.listCount("zzz-ns") != 0 {
				bt.Fatalf("tick 2 ListActors = (%d, %d), want (1, 0)", hook.listCount(snapTestNS), hook.listCount("zzz-ns"))
			}
		})
	})

	t.Run("one_stalled_get_tag", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			for i := range 10 {
				id := fmt.Sprintf("s-%02d", i)
				h.ctrl.AddTag(makeTag(snapTestNS, id, "uid-"+id, "src", "tmpl-uid-1", completed, "gs://b/"+id))
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: id}); err != nil {
					bt.Fatal(err)
				}
			}
			h.ctrl.AddTag(makeTag("zzz-ns", "z1", "uid-z1", "src", "tmpl-uid-1", completed, "gs://b/z1"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Atespace: "zzz-ns", Id: "z1"}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				if req.GetTag().GetAtespace() == snapTestNS && req.GetTag().GetName() == "s-00" {
					<-gctx.Done()
					return nil, status.FromContextError(gctx.Err()).Err()
				}
				return raw.GetTag(gctx, req)
			}
			sweepCtx, cancel := context.WithTimeout(ctx, envstore.SweepInterval)
			defer cancel()
			n, err := h.srv.SweepSnapshots(sweepCtx, time.Now())
			if n != 10 || err == nil || !strings.Contains(err.Error(), "s-00") {
				bt.Fatalf("sweep = (%d, %v), want 10 deleted and s-00 error", n, err)
			}
			if h.ctrl.Tag(snapTestNS, "s-00") == nil || h.ctrl.Tag("zzz-ns", "z1") != nil {
				bt.Fatalf("s-00=%v z1=%v, want s-00 kept and z1 deleted", h.ctrl.Tag(snapTestNS, "s-00"), h.ctrl.Tag("zzz-ns", "z1"))
			}
			if got := h.hook.listOrder(); !slices.Equal(got, []string{snapTestNS, "zzz-ns"}) {
				bt.Fatalf("ListActors order = %v, want [%s zzz-ns]", got, snapTestNS)
			}
		})
	})

	t.Run("prepare_subdeadline_and_single_timeout_message", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			seed20 := func() (*snapHarness, context.Context) {
				h := newSnapHarness(bt)
				ctx := bt.Context()
				for i := range 20 {
					id := fmt.Sprintf("s-%02d", i)
					h.ctrl.AddTag(makeTag(snapTestNS, id, "uid-"+id, "src", "tmpl-uid-1", completed, "gs://b/"+id))
					if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: id}); err != nil {
						bt.Fatal(err)
					}
				}
				synctest.Wait()
				time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
				return h, ctx
			}

			// 4 s deadline (2 s prepare sub-deadline): 1 fast tag succeeds and
			// 16 workers stall, leaving 3 unreached. The ready tag still
			// deletes and the timeout message appears once.
			h1, ctx1 := seed20()
			raw1 := h1.ctrl.Client()
			var calls1 atomic.Int32
			h1.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				if calls1.Add(1) == 1 {
					return raw1.GetTag(gctx, req)
				}
				<-gctx.Done()
				return nil, status.FromContextError(gctx.Err()).Err()
			}
			sctx1, cancel1 := context.WithTimeout(ctx1, 4*time.Second)
			defer cancel1()
			n1, err1 := h1.srv.SweepSnapshots(sctx1, time.Now())
			if n1 != 1 || err1 == nil || h1.hook.listCount(snapTestNS) != 1 {
				bt.Fatalf("subdeadline sweep = (%d, %v, lists=%d), want 1 deleted and 1 list", n1, err1, h1.hook.listCount(snapTestNS))
			}
			if calls1.Load() >= 20 {
				bt.Fatalf("GetTag calls = %d, want < 20 (stopped at prepare sub-deadline)", calls1.Load())
			}
			if got := strings.Count(err1.Error(), snapSweepTimeoutPrefix); got != 1 {
				bt.Fatalf("timeoutMsgCount = %d, want 1; err:\n%s", got, err1)
			}

			// Cancel outer ctx while 16 workers stall and 1 tag is already
			// eligible: both acquireSweepSlot and the post-prepare check fire,
			// yet the timeout message appears once and ListActors is skipped.
			h2, ctx2 := seed20()
			raw2 := h2.ctrl.Client()
			var calls2 atomic.Int32
			h2.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				if calls2.Add(1) == 1 {
					return raw2.GetTag(gctx, req)
				}
				<-gctx.Done()
				return nil, status.FromContextError(gctx.Err()).Err()
			}
			sctx2, cancel2 := context.WithCancel(ctx2)
			defer cancel2()
			type res struct {
				n   int
				err error
			}
			done := make(chan res, 1)
			go func() {
				n, err := h2.srv.SweepSnapshots(sctx2, time.Now())
				done <- res{n, err}
			}()
			synctest.Wait()
			if calls2.Load() != 17 {
				bt.Fatalf("GetTag calls before cancel = %d, want 17", calls2.Load())
			}
			cancel2()
			r2 := <-done
			if r2.n != 0 || h2.hook.listCount(snapTestNS) != 0 || !errors.Is(r2.err, context.Canceled) {
				bt.Fatalf("canceled sweep = (%d, %v, lists=%d), want (0, Canceled, 0)", r2.n, r2.err, h2.hook.listCount(snapTestNS))
			}
			if calls2.Load() >= 20 {
				bt.Fatalf("GetTag calls after cancel = %d, want < 20", calls2.Load())
			}
			if got := strings.Count(r2.err.Error(), snapSweepTimeoutPrefix); got != 1 {
				bt.Fatalf("timeoutMsgCount = %d, want 1; err:\n%s", got, r2.err)
			}
		})
	})

	t.Run("rotates_atespaces_across_ticks", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			for _, space := range []string{"aaa-ns", "zzz-ns"} {
				seedSnapshotTemplate(h.ctrl, space, apiservice.DefaultTemplate, "tmpl-"+space)
				h.ctrl.AddTag(makeTag(space, "s1", "uid-"+space, "src", "tmpl-"+space, completed, "gs://b/"+space))
				if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Atespace: space, Id: "borrower", SourceSnapshot: "s1",
				}); err != nil {
					bt.Fatal(err)
				}
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Atespace: space, Id: "s1"}); err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			h.hook.resetListCounts()
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("tick 1 = (%d, %v)", n, err)
			}
			if got := h.hook.listOrder(); !slices.Equal(got, []string{"aaa-ns", "zzz-ns"}) {
				bt.Fatalf("tick 1 order = %v, want [aaa-ns zzz-ns]", got)
			}
			h.hook.resetListCounts()
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("tick 2 = (%d, %v)", n, err)
			}
			if got := h.hook.listOrder(); !slices.Equal(got, []string{"zzz-ns", "aaa-ns"}) {
				bt.Fatalf("tick 2 order = %v, want [zzz-ns aaa-ns]", got)
			}
		})
	})
}

// TestSN16DeleteSnapshotWriteBoundsAndConflicts checks SN-16 store write
// timeouts, DeletingSince refresh after a slow confirmDeletableTagUID,
// conflict retry-then-succeed, 3-conflict Aborted, and Put ExistsError over a
// late informer.
func TestSN16DeleteSnapshotWriteBoundsAndConflicts(t *testing.T) {
	const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED

	t.Run("stalled_create_and_slow_confirm", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			base := h.kube.CoreV1().ConfigMaps(snapTestNS)

			var stallCreate atomic.Bool
			var sawDeadline atomic.Bool
			var sawBudget atomic.Int64
			hm := &hookConfigMaps{
				ConfigMapInterface: base,
				onCreate: func(cctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
					if stallCreate.Load() {
						dl, ok := cctx.Deadline()
						sawDeadline.Store(ok)
						if ok {
							sawBudget.Store(int64(time.Until(dl)))
						}
						<-cctx.Done()
						return nil, cctx.Err()
					}
					return base.Create(cctx, cm, opts)
				},
			}
			h.store = runSnapStoreOn(bt, hm)
			h.srv.SnapshotStore = h.store

			h.ctrl.AddTag(makeTag(snapTestNS, "stall", "uid-stall", "src", "tmpl-uid-1", completed, "gs://b/stall"))
			stallCreate.Store(true)
			t0 := time.Now()
			_, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "stall"})
			if status.Code(err) != codes.Unavailable || time.Since(t0) != 10*time.Second {
				bt.Fatalf("stalled DeleteSnapshot = %v after %s, want Unavailable after 10s", err, time.Since(t0))
			}
			if !sawDeadline.Load() || time.Duration(sawBudget.Load()) != 10*time.Second {
				bt.Fatalf("Create deadline = (%v, %s), want (true, 10s)", sawDeadline.Load(), time.Duration(sawBudget.Load()))
			}
			if h.ctrl.Tag(snapTestNS, "stall") == nil || trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "stall")) != nil {
				bt.Fatal("stalled Create altered tag or wrote ConfigMap")
			}

			// Shorter caller deadline stays mapped to DeadlineExceeded.
			shortCtx, cancelShort := context.WithTimeout(ctx, 2*time.Second)
			defer cancelShort()
			_, err = h.srv.DeleteSnapshot(shortCtx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "stall"})
			if status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("short-deadline DeleteSnapshot = %v, want DeadlineExceeded", err)
			}
			stallCreate.Store(false)

			// 65 s confirmDeletableTagUID delay refreshes deleting_since right
			// before Replace so the full 60 s grace remains.
			h.ctrl.AddTag(makeTag(snapTestNS, "slow", "uid-new", "src", "tmpl-uid-1", completed, "gs://b/slow"))
			if err := h.store.Put(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "slow", UID: "uid-old", Origin: snapstore.OriginUser,
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			var getCalls int
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				getCalls++
				if getCalls == 2 {
					time.Sleep(65 * time.Second)
				}
				return raw.GetTag(gctx, req)
			}
			start := time.Now().UTC()
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "slow"}); err != nil {
				bt.Fatalf("DeleteSnapshot(slow): %v", err)
			}
			h.hook.onGetTag = nil
			synctest.Wait()
			commitAt := start.Add(65 * time.Second)
			rec, ok, err := h.store.Get(snapTestNS, "slow")
			if err != nil || !ok || !rec.DeletingSince.Equal(commitAt) {
				bt.Fatalf("slow record = (%+v, %v, %v), want deleting_since=%v", rec, ok, err, commitAt)
			}
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep at commit = (%d, %v), want (0, nil)", n, err)
			}
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace - time.Second)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("sweep at commit+59s = (%d, %v), want (0, nil)", n, err)
			}
			time.Sleep(time.Second)
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 1 || err != nil {
				bt.Fatalf("sweep at commit+60s = (%d, %v), want (1, nil)", n, err)
			}
		})
	})

	t.Run("conflict_retry_and_aborted", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			base := h.kube.CoreV1().ConfigMaps(snapTestNS)

			var conflictsLeft, updateCalls, rvSeq atomic.Int32
			rvSeq.Store(100)
			var injectAfterDelete atomic.Bool
			hm := &hookConfigMaps{
				ConfigMapInterface: base,
				onUpdate: func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
					updateCalls.Add(1)
					if conflictsLeft.Add(-1) >= 0 {
						cur := trackerCM(h.kube, cm.Name)
						cur.ResourceVersion = strconv.Itoa(int(rvSeq.Add(1)))
						if err := h.kube.Tracker().Update(configMapsGVR, cur, snapTestNS); err != nil {
							return nil, err
						}
					}
					return base.Update(uctx, cm, opts)
				},
				onDelete: func(dctx context.Context, name string, opts metav1.DeleteOptions) error {
					if err := base.Delete(dctx, name, opts); err != nil {
						return err
					}
					if injectAfterDelete.CompareAndSwap(true, false) {
						_, err := base.Create(dctx, &corev1.ConfigMap{
							ObjectMeta: metav1.ObjectMeta{
								Name: name, Namespace: snapTestNS,
								Labels: map[string]string{snapstore.LabelAtespace: snapTestNS, snapstore.LabelState: snapstore.StateActive},
							},
							Data: map[string]string{"uid": "uid-rep", "origin": snapstore.OriginUser},
						}, metav1.CreateOptions{})
						return err
					}
					return nil
				},
			}
			h.store = runSnapStoreOn(bt, hm)
			h.srv.SnapshotStore = h.store

			for _, id := range []string{"retry-ok", "abort-3"} {
				h.ctrl.AddTag(makeTag(snapTestNS, id, "uid-"+id, "src", "tmpl-uid-1", completed, "gs://b/"+id))
				if err := h.store.Put(ctx, snapstore.Record{
					Atespace: snapTestNS, ID: id, UID: "uid-" + id, Origin: snapstore.OriginUser,
				}); err != nil {
					bt.Fatal(err)
				}
			}
			h.ctrl.AddTag(makeTag(snapTestNS, "rep", "uid-rep", "src", "tmpl-uid-1", completed, "gs://b/rep"))
			if err := h.store.Put(ctx, snapstore.Record{
				Atespace: snapTestNS, ID: "rep", UID: "uid-old", Origin: snapstore.OriginUser,
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()

			// 2 conflicts then 3rd Update succeeds.
			conflictsLeft.Store(2)
			updateCalls.Store(0)
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "retry-ok"}); err != nil {
				bt.Fatalf("retry-ok DeleteSnapshot = %v, want nil", err)
			}
			if updateCalls.Load() != 3 {
				bt.Fatalf("retry-ok updates = %d, want 3", updateCalls.Load())
			}
			if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "retry-ok")); cm.Labels[snapstore.LabelState] != snapstore.StateDeleting {
				bt.Fatalf("retry-ok state = %q, want deleting", cm.Labels[snapstore.LabelState])
			}

			// 3 consecutive conflicts return Aborted and leave the record active.
			conflictsLeft.Store(3)
			updateCalls.Store(0)
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "abort-3"}); status.Code(err) != codes.Aborted {
				bt.Fatalf("abort-3 DeleteSnapshot = %v, want Aborted", err)
			}
			if updateCalls.Load() != 3 {
				bt.Fatalf("abort-3 updates = %d, want 3", updateCalls.Load())
			}
			if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "abort-3")); cm.Labels[snapstore.LabelState] != snapstore.StateActive {
				bt.Fatalf("abort-3 state = %q, want active", cm.Labels[snapstore.LabelState])
			}

			// Replace hitting ExistsError between Delete and Create retries and succeeds.
			conflictsLeft.Store(0)
			injectAfterDelete.Store(true)
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "rep"}); err != nil {
				bt.Fatalf("rep DeleteSnapshot = %v, want nil", err)
			}
			if cm := trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "rep")); cm.Data["uid"] != "uid-rep" || cm.Labels[snapstore.LabelState] != snapstore.StateDeleting {
				bt.Fatalf("rep cm = labels=%v data=%v, want deleting uid-rep", cm.Labels, cm.Data)
			}
		})
	})

	t.Run("put_exists_error_over_late_informer", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctrl := fakecontrol.New()
			kube := fake.NewSimpleClientset()
			likeTheAPIServer(kube)
			events := watch.NewFakeWithChanSize(10, false)
			kube.PrependWatchReactor("configmaps", func(k8stesting.Action) (bool, watch.Interface, error) {
				return true, events, nil
			})
			store := runSnapStore(bt, kube)
			srv := apiservice.New(ate.NewControlClient(ctrl.Client()), "127.0.0.1:1", "")
			srv.SnapshotStore = store
			bt.Cleanup(srv.Close)
			ctx := bt.Context()

			t0 := time.Now().UTC()
			for _, id := range []string{"act", "del", "old"} {
				ctrl.AddTag(makeTag(snapTestNS, id, "uid-"+id, "src", "tmpl-uid-1", completed, "gs://b/"+id))
			}
			for _, r := range []snapstore.Record{
				{Atespace: snapTestNS, ID: "act", UID: "uid-act", Origin: snapstore.OriginUser},
				{Atespace: snapTestNS, ID: "del", UID: "uid-del", Origin: snapstore.OriginUser, DeletingSince: t0},
				{Atespace: snapTestNS, ID: "old", UID: "uid-prev", Origin: snapstore.OriginUser},
			} {
				if err := store.Put(ctx, r); err != nil {
					bt.Fatal(err)
				}
			}
			time.Sleep(10 * time.Second)
			t1 := time.Now().UTC()
			for _, id := range []string{"act", "del", "old"} {
				if _, ok, _ := store.Get(snapTestNS, id); ok {
					bt.Fatalf("expected late informer to miss %q", id)
				}
				if _, err := srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: id}); err != nil {
					bt.Fatalf("DeleteSnapshot(%q): %v", id, err)
				}
			}
			for _, tc := range []struct {
				id     string
				wantAt time.Time
			}{
				{"act", t1},
				{"del", t0},
				{"old", t1},
			} {
				rec, found, err := store.Read(ctx, snapTestNS, tc.id)
				if err != nil || !found || rec.UID != "uid-"+tc.id || !rec.DeletingSince.Equal(tc.wantAt) {
					bt.Errorf("%s = (%+v, %v, %v), want uid-%s at %v", tc.id, rec, found, err, tc.id, tc.wantAt)
				}
			}
		})
	})
}

// TestSN16CloneRechecksDeletingAfterSlowStep checks SN-16 re-checks after
// useDirectTemplate in CreateEnvironment and after ListActorTemplates in
// resolveReadySnapshot, including recreated tags with a different UID.
func TestSN16CloneRechecksDeletingAfterSlowStep(t *testing.T) {
	const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED

	t.Run("create_paused_in_use_direct_template", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			tstore := envstore.NewTemplateStore(h.kube.CoreV1().ConfigMaps(snapTestNS), snapTestNS)
			if err := tstore.Run(ctx, 5*time.Second); err != nil {
				bt.Fatal(err)
			}
			if _, err := tstore.Create(ctx, envstore.TemplateRecord{
				Atespace: snapTestNS, Template: apiservice.DefaultTemplate,
				UID: "tmpl-uid-1", LastUsed: time.Now().UTC(),
			}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			h.srv.TemplateStore = tstore
			h.srv.TemplateGCIdle = time.Hour
			h.srv.TemplateGCFailedIdle = time.Hour

			runCase := func(snapID string, mutate func(), want codes.Code) {
				bt.Helper()
				h.ctrl.AddTag(makeTag(snapTestNS, snapID, "uid-1", "src", "tmpl-uid-1", completed, "gs://b/"+snapID+"-1"))
				entered := make(chan struct{}, 1)
				release := make(chan struct{})
				h.hook.onGetActorTemplate = func(gctx context.Context, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error) {
					entered <- struct{}{}
					<-release
					return raw.GetActorTemplate(gctx, req)
				}
				errCh := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "c-" + snapID, SourceSnapshot: snapID,
					})
					errCh <- err
				}()
				<-entered
				mutate()
				synctest.Wait()
				close(release)
				err := <-errCh
				h.hook.onGetActorTemplate = nil
				if status.Code(err) != want {
					bt.Fatalf("%s: CreateEnvironment = %v, want %v", snapID, err, want)
				}
				if want != codes.OK {
					if _, gerr := h.srv.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "c-" + snapID}); status.Code(gerr) != codes.NotFound {
						bt.Fatalf("%s: actor unexpectedly created (GetEnvironment=%v)", snapID, gerr)
					}
				}
			}

			// Same-UID delete during useDirectTemplate.
			runCase("same", func() {
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "same"}); err != nil {
					bt.Fatal(err)
				}
			}, codes.FailedPrecondition)

			// Force-delete, recreate as uid-2, and mark uid-2 deleting.
			runCase("recreated", func() {
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "recreated", Force: true}); err != nil {
					bt.Fatal(err)
				}
				h.ctrl.AddTag(makeTag(snapTestNS, "recreated", "uid-2", "src", "tmpl-uid-1", completed, "gs://b/recreated-2"))
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "recreated"}); err != nil {
					bt.Fatal(err)
				}
			}, codes.FailedPrecondition)

			// Recreated deleting tombstone whose tag is then removed returns NotFound.
			runCase("gone", func() {
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "gone", Force: true}); err != nil {
					bt.Fatal(err)
				}
				h.ctrl.AddTag(makeTag(snapTestNS, "gone", "uid-2", "src", "tmpl-uid-1", completed, "gs://b/gone-2"))
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "gone"}); err != nil {
					bt.Fatal(err)
				}
				if _, err := raw.DeleteTag(ctx, &ateapipb.DeleteTagRequest{Tag: &ateapipb.ObjectRef{Atespace: snapTestNS, Name: "gone"}}); err != nil {
					bt.Fatal(err)
				}
			}, codes.NotFound)

			// Replaced with a PUBLISHED tag returns NotFound.
			runCase("promoted", func() {
				if err := h.store.Put(ctx, snapstore.Record{
					Atespace: snapTestNS, ID: "promoted", UID: "uid-2",
					Origin: snapstore.OriginUser, DeletingSince: time.Now().UTC(),
				}); err != nil {
					bt.Fatal(err)
				}
				pub := makeTag(snapTestNS, "promoted", "uid-3", "src", "tmpl-uid-1", completed, "gs://b/promoted-3")
				pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
				h.ctrl.AddTag(pub)
			}, codes.NotFound)

			// Stale-UID tombstone does not block a live READY uid-1.
			runCase("stale", func() {
				if err := h.store.Put(ctx, snapstore.Record{
					Atespace: snapTestNS, ID: "stale", UID: "uid-old",
					Origin: snapstore.OriginUser, DeletingSince: time.Now().UTC(),
				}); err != nil {
					bt.Fatal(err)
				}
			}, codes.OK)
		})
	})

	t.Run("fork_paused_in_list_actor_templates", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			h.ctrl.AddTag(makeTag(snapTestNS, "s1", "uid-1", "src", "tmpl-uid-1", completed, "gs://b/s1"))

			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			h.hook.onListActorTemplates = func(lctx context.Context, req *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error) {
				entered <- struct{}{}
				<-release
				return raw.ListActorTemplates(lctx, req)
			}
			errCh := make(chan error, 1)
			go func() {
				_, err := h.srv.ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
					SourceSnapshot: "s1", Ids: []string{"f-0"},
				})
				errCh <- err
			}()
			<-entered
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s1"}); err != nil {
				bt.Fatal(err)
			}
			time.Sleep(65 * time.Second)
			synctest.Wait()
			close(release)
			if err := <-errCh; status.Code(err) != codes.FailedPrecondition {
				bt.Fatalf("ForkEnvironment = %v, want FailedPrecondition", err)
			}
			if _, err := h.srv.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "f-0"}); status.Code(err) != codes.NotFound {
				bt.Fatalf("copy f-0 unexpectedly created: %v", err)
			}
		})
	})
}

// TestSN16ServerSweepAdvancesClockAcrossPhases checks SN-16 and EM-I when
// Server.Sweep runs both Store and SnapshotStore: a 20 s SweepDeadlines
// advances the timestamp seen by SweepSnapshots and deduplicates a second
// replica's refusal at t0+20s, and recordSnapshotDeleteRefusal also clamps a
// stale buffered tick up to the wall clock.
func TestSN16ServerSweepAdvancesClockAcrossPhases(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		h := newSnapHarness(bt)
		ctx := bt.Context()
		raw := h.ctrl.Client()

		envStoreA := envstore.New(h.kube.CoreV1().ConfigMaps(snapTestNS), snapTestNS)
		if err := envStoreA.Run(ctx, 5*time.Second); err != nil {
			bt.Fatal(err)
		}
		h.srv.Store = envStoreA

		replicaB := apiservice.New(ate.NewControlClient(h.hook), "127.0.0.1:1", "")
		replicaB.SnapshotStore = runSnapStore(bt, h.kube)
		bt.Cleanup(replicaB.Close)
		synctest.Wait()

		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "exp", TimeToLive: durationpb.New(time.Minute),
		}); err != nil {
			bt.Fatal(err)
		}
		h.ctrl.AddTag(makeTag(snapTestNS, "stuck", "uid-stuck", "src", "tmpl-uid-1", completed, "gs://b/stuck"))
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "stuck"}); err != nil {
			bt.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		h.ctrl.AddTag(makeTag(snapTestNS, "mid", "uid-mid", "src", "tmpl-uid-1", completed, "gs://b/mid"))
		if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "mid"}); err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(50 * time.Second)

		h.hook.onDeleteActor = func(dctx context.Context, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			time.Sleep(20 * time.Second)
			return raw.DeleteActor(dctx, req)
		}
		h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
			if req.GetTag().GetName() == "stuck" {
				return nil, status.Error(codes.FailedPrecondition, "busy")
			}
			return raw.DeleteTag(dctx, req)
		}

		t0 := time.Now().UTC()
		h.srv.Sweep(ctx, t0)
		synctest.Wait()
		t20 := t0.Add(20 * time.Second)
		if !time.Now().UTC().Equal(t20) {
			bt.Fatalf("now = %v, want %v", time.Now().UTC(), t20)
		}
		if _, err := h.srv.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: "exp"}); status.Code(err) != codes.NotFound {
			bt.Fatalf("expired env still exists: %v", err)
		}
		if h.ctrl.Tag(snapTestNS, "mid") != nil {
			bt.Fatal("mid snapshot (due at t0+10s) was not deleted after 20s SweepDeadlines")
		}

		replicaB.Sweep(ctx, time.Now())
		synctest.Wait()
		rec, ok, err := h.store.Get(snapTestNS, "stuck")
		if err != nil || !ok || rec.DeleteFailures != 1 || !rec.LastDeleteFailure.Equal(t20) {
			bt.Fatalf("stuck = (%+v, %v, %v), want DeleteFailures=1 at %v", rec, ok, err, t20)
		}

		// A stale buffered tick passed at t0+40s still records t0+40s and
		// deduplicates an immediate sweep on replica B.
		time.Sleep(20 * time.Second)
		t40 := t0.Add(40 * time.Second)
		if n, err := h.srv.SweepSnapshots(ctx, t0); n != 0 || err == nil {
			bt.Fatalf("stale-tick sweep = (%d, %v), want (0, try-2 err)", n, err)
		}
		synctest.Wait()
		if n, err := replicaB.SweepSnapshots(ctx, t40); n != 0 || err != nil {
			bt.Fatalf("replica B dedup at t40 = (%d, %v), want (0, nil)", n, err)
		}
		if rec, ok, _ := h.store.Get(snapTestNS, "stuck"); !ok || rec.DeleteFailures != 2 || !rec.LastDeleteFailure.Equal(t40) {
			bt.Fatalf("stuck at t40 = (%+v, %v), want DeleteFailures=2 at %v", rec, ok, t40)
		}
	})
}

// TestSN16SnapshotSweepCancellationAndDetachedCleanup checks SN-16 DeleteTag
// NotFound cleanup, SweepSnapshots cancellation checks, refusal skipping on
// canceled context, and context.WithoutCancel on detached store cleanup and
// refusal updates.
func TestSN16SnapshotSweepCancellationAndDetachedCleanup(t *testing.T) {
	const completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED

	t.Run("delete_tag_not_found_and_two_replica_race", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			other := apiservice.New(ate.NewControlClient(h.hook), "127.0.0.1:1", "")
			other.SnapshotStore = runSnapStore(bt, h.kube)
			bt.Cleanup(other.Close)

			h.ctrl.AddTag(makeTag(snapTestNS, "race", "uid-race", "src", "tmpl-uid-1", completed, "gs://b/race"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "race"}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			entered := make(chan struct{}, 2)
			release := make(chan struct{})
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				entered <- struct{}{}
				<-release
				return raw.DeleteTag(dctx, req)
			}
			var wg sync.WaitGroup
			counts := make([]int, 2)
			errs := make([]error, 2)
			tick := time.Now()
			for i, srv := range []*apiservice.Server{h.srv, other} {
				wg.Go(func() {
					counts[i], errs[i] = srv.SweepSnapshots(ctx, tick)
				})
			}
			<-entered
			<-entered
			close(release)
			wg.Wait()
			if counts[0]+counts[1] != 1 || errs[0] != nil || errs[1] != nil {
				bt.Fatalf("race = counts=%v errs=%v, want sum=1 and [nil nil]", counts, errs)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "race")) != nil {
				bt.Fatal("race ConfigMap remained")
			}

			// Single-replica NotFound also deletes the ConfigMap and returns (0, nil).
			h.ctrl.AddTag(makeTag(snapTestNS, "solo", "uid-solo", "src", "tmpl-uid-1", completed, "gs://b/solo"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "solo"}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				if _, err := raw.DeleteTag(dctx, req); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.NotFound, "already deleted")
			}
			if n, err := h.srv.SweepSnapshots(ctx, time.Now()); n != 0 || err != nil {
				bt.Fatalf("solo NotFound sweep = (%d, %v), want (0, nil)", n, err)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "solo")) != nil {
				bt.Fatal("solo ConfigMap remained after DeleteTag NotFound")
			}
		})
	})

	t.Run("detached_without_cancel_cleanup_and_refusal", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			checked := ctxCheckingMaps{h.kube.CoreV1().ConfigMaps(snapTestNS)}
			var cancelOnUpdate atomic.Pointer[context.CancelFunc]
			hm := &hookConfigMaps{
				ConfigMapInterface: checked,
				onUpdate: func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
					if fn := cancelOnUpdate.Load(); fn != nil {
						(*fn)()
					}
					return checked.Update(uctx, cm, opts)
				},
			}
			h.store = runSnapStoreOn(bt, hm)
			h.srv.SnapshotStore = h.store

			// Force delete removes the ConfigMap even when caller ctx cancels
			// right as DeleteTag succeeds.
			h.ctrl.AddTag(makeTag(snapTestNS, "f1", "uid-f1", "src", "tmpl-uid-1", completed, "gs://b/f1"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "f1"}); err != nil {
				bt.Fatal(err)
			}
			callCtx, cancelCall := context.WithCancel(ctx)
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.DeleteTag(dctx, req)
				cancelCall()
				return tag, err
			}
			if _, err := h.srv.DeleteSnapshot(callCtx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "f1", Force: true}); err != nil {
				bt.Fatalf("force delete f1: %v", err)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "f1")) != nil {
				bt.Fatal("f1 ConfigMap remained when caller ctx canceled on DeleteTag")
			}

			// SweepSnapshots removes the ConfigMap even when sweep ctx cancels
			// right as DeleteTag succeeds.
			h.ctrl.AddTag(makeTag(snapTestNS, "d1", "uid-d1", "src", "tmpl-uid-1", completed, "gs://b/d1"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "d1"}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			sweepCtx1, cancelSweep1 := context.WithCancel(ctx)
			h.hook.onDeleteTag = func(dctx context.Context, req *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.DeleteTag(dctx, req)
				cancelSweep1()
				return tag, err
			}
			if n, err := h.srv.SweepSnapshots(sweepCtx1, time.Now()); n != 1 || err != nil {
				bt.Fatalf("sweep d1 = (%d, %v), want (1, nil)", n, err)
			}
			if trackerCM(h.kube, snapstore.ObjectName(snapTestNS, "d1")) != nil {
				bt.Fatal("d1 ConfigMap remained when sweep ctx canceled on DeleteTag")
			}

			// recordSnapshotDeleteRefusal finishes Update even when sweep ctx
			// cancels during the Update call.
			h.ctrl.AddTag(makeTag(snapTestNS, "r1", "uid-r1", "src", "tmpl-uid-1", completed, "gs://b/r1"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "r1"}); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)
			sweepCtx2, cancelSweep2 := context.WithCancel(ctx)
			defer cancelSweep2()
			cancelOnUpdate.Store(&cancelSweep2)
			h.hook.onDeleteTag = func(context.Context, *ateapipb.DeleteTagRequest) (*ateapipb.Tag, error) {
				return nil, status.Error(codes.FailedPrecondition, "refused")
			}
			n, err := h.srv.SweepSnapshots(sweepCtx2, time.Now())
			if n != 0 || err == nil || !strings.Contains(err.Error(), "try 1 of 5") {
				bt.Fatalf("sweep r1 = (%d, %v), want counted try 1 of 5", n, err)
			}
			synctest.Wait()
			if rec, ok, _ := h.store.Get(snapTestNS, "r1"); !ok || rec.DeleteFailures != 1 {
				bt.Fatalf("r1 = (%+v, %v), want DeleteFailures=1", rec, ok)
			}
		})
	})

	t.Run("sweep_cancellation_points_and_refusal_skip", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newSnapHarness(bt)
			ctx := bt.Context()
			raw := h.ctrl.Client()
			base := h.kube.CoreV1().ConfigMaps(snapTestNS)
			var cancelOnRead atomic.Pointer[context.CancelFunc]
			var updates atomic.Int32
			hm := &hookConfigMaps{
				ConfigMapInterface: base,
				onList: func(lctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
					out, err := base.List(lctx, opts)
					if opts.FieldSelector != "" {
						if fn := cancelOnRead.Load(); fn != nil {
							(*fn)()
						}
					}
					return out, err
				},
				onUpdate: func(uctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
					updates.Add(1)
					return base.Update(uctx, cm, opts)
				},
			}
			h.store = runSnapStoreOn(bt, hm)
			h.srv.SnapshotStore = h.store

			for _, space := range []string{"aaa-ns", "bbb-ns"} {
				h.ctrl.AddTag(makeTag(space, "s1", "uid-"+space, "src", "tmpl-uid-1", completed, "gs://b/"+space))
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Atespace: space, Id: "s1"}); err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			// 1. Pre-canceled ctx touches nothing.
			var getCalls atomic.Int32
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				getCalls.Add(1)
				return raw.GetTag(gctx, req)
			}
			preCtx, cancelPre := context.WithCancel(ctx)
			cancelPre()
			n, err := h.srv.SweepSnapshots(preCtx, time.Now())
			if n != 0 || getCalls.Load() != 0 || len(h.hook.listOrder()) != 0 || !errors.Is(err, context.Canceled) ||
				strings.Count(err.Error(), snapSweepTimeoutPrefix) != 1 {
				bt.Fatalf("pre-canceled = (%d, %v, gets=%d, lists=%v)", n, err, getCalls.Load(), h.hook.listOrder())
			}

			// 2. Canceled during GetTag skips ListActors and bbb-ns.
			getCtx, cancelGet := context.WithCancel(ctx)
			getCalls.Store(0)
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				getCalls.Add(1)
				tag, err := raw.GetTag(gctx, req)
				cancelGet()
				return tag, err
			}
			n, err = h.srv.SweepSnapshots(getCtx, time.Now())
			if n != 0 || getCalls.Load() != 1 || len(h.hook.listOrder()) != 0 || h.ctrl.TagDeletes() != 0 ||
				!errors.Is(err, context.Canceled) || strings.Count(err.Error(), snapSweepTimeoutPrefix) != 1 {
				bt.Fatalf("cancel-in-GetTag = (%d, %v, gets=%d, lists=%v)", n, err, getCalls.Load(), h.hook.listOrder())
			}

			// 3. Canceled during ListActors skips DeleteTag and the next atespace.
			h.hook.onGetTag = nil
			listCtx, cancelList := context.WithCancel(ctx)
			h.hook.onListActors = func(lctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error) {
				resp, err := raw.ListActors(lctx, req)
				cancelList()
				return resp, err
			}
			n, err = h.srv.SweepSnapshots(listCtx, time.Now())
			if n != 0 || len(h.hook.listOrder()) != 1 || h.ctrl.TagDeletes() != 0 ||
				!errors.Is(err, context.Canceled) || strings.Count(err.Error(), snapSweepTimeoutPrefix) != 1 {
				bt.Fatalf("cancel-in-ListActors = (%d, %v, lists=%v, deletes=%d)", n, err, h.hook.listOrder(), h.ctrl.TagDeletes())
			}
			h.hook.onListActors = nil

			// 4. Canceled during GetTag or Read of a PUBLISHED tag skips
			// recording a refusal.
			for _, space := range []string{"aaa-ns", "bbb-ns"} {
				if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Atespace: space, Id: "s1", Force: true}); err != nil {
					bt.Fatal(err)
				}
			}
			h.ctrl.AddTag(makeTag(snapTestNS, "pub", "uid-pub", "src", "tmpl-uid-1", completed, "gs://b/pub"))
			if _, err := h.srv.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "pub"}); err != nil {
				bt.Fatal(err)
			}
			pub := makeTag(snapTestNS, "pub", "uid-pub", "src", "tmpl-uid-1", completed, "gs://b/pub")
			pub.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
			h.ctrl.AddTag(pub)
			synctest.Wait()
			time.Sleep(apiservice.DefaultSnapshotDeleteGrace)

			pubCtx1, cancelPub1 := context.WithCancel(ctx)
			h.hook.onGetTag = func(gctx context.Context, req *ateapipb.GetTagRequest) (*ateapipb.Tag, error) {
				tag, err := raw.GetTag(gctx, req)
				cancelPub1()
				return tag, err
			}
			n, err = h.srv.SweepSnapshots(pubCtx1, time.Now())
			if n != 0 || err == nil || !strings.Contains(err.Error(), "refusing tag") || updates.Load() != 0 {
				bt.Fatalf("pub cancel-in-GetTag = (%d, %v, updates=%d)", n, err, updates.Load())
			}

			h.hook.onGetTag = nil
			pubCtx2, cancelPub2 := context.WithCancel(ctx)
			defer cancelPub2()
			cancelOnRead.Store(&cancelPub2)
			n, err = h.srv.SweepSnapshots(pubCtx2, time.Now())
			if n != 0 || err == nil || !strings.Contains(err.Error(), "refusing tag") || updates.Load() != 0 {
				bt.Fatalf("pub cancel-in-Read = (%d, %v, updates=%d)", n, err, updates.Load())
			}
			if rec, ok, _ := h.store.Get(snapTestNS, "pub"); !ok || rec.DeleteFailures != 0 {
				bt.Fatalf("pub record = (%+v, %v), want 0 failures", rec, ok)
			}
		})
	})
}
