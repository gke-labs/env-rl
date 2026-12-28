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
	"crypto/tls"
	"net"
	"strconv"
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
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// deleteHookControl runs beforeDelete once, before a DeleteActorTemplate is
// applied, i.e. after the deleting replica's in-use check (List).
type deleteHookControl struct {
	*fakecontrol.Server
	mu           sync.Mutex
	beforeDelete func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest)
	onCreate     func(req *ateapipb.CreateActorRequest)
	afterCreate  func(req *ateapipb.CreateActorRequest)
}

func (h *deleteHookControl) DeleteActorTemplate(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error) {
	h.mu.Lock()
	f := h.beforeDelete
	h.beforeDelete = nil
	h.mu.Unlock()
	if f != nil {
		f(ctx, req)
	}
	return h.Server.DeleteActorTemplate(ctx, req)
}

func (h *deleteHookControl) CreateActor(ctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
	h.mu.Lock()
	f := h.onCreate
	af := h.afterCreate
	h.mu.Unlock()
	if f != nil {
		f(req)
	}
	actor, err := h.Server.CreateActor(ctx, req)
	if err == nil && af != nil {
		af(req)
	}
	return actor, err
}

// newSharedEnvStores returns two distinct *envstore.Store instances backed by
// one shared fake Kubernetes ConfigMaps client that assigns UIDs and monotonic
// ResourceVersions, filters LabelSelector and FieldSelector, and enforces
// Update/Delete preconditions (including non-empty UID).
func newSharedEnvStores(t *testing.T, onList func()) (*envstore.Store, *envstore.Store) {
	t.Helper()
	cs := fake.NewSimpleClientset()
	var (
		mu   sync.Mutex
		next atomic.Int64
	)
	cmRes := schema.GroupResource{Resource: "configmaps"}
	cs.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		ca := action.(k8stesting.CreateAction)
		cm := ca.GetObject().(*corev1.ConfigMap).DeepCopy()
		if _, err := cs.Tracker().Get(ca.GetResource(), ca.GetNamespace(), cm.Name); err == nil {
			return true, nil, apierrors.NewAlreadyExists(cmRes, cm.Name)
		}
		v := next.Add(1)
		cm.UID = types.UID("uid-" + strconv.FormatInt(v, 10))
		cm.ResourceVersion = strconv.FormatInt(v, 10)
		if err := cs.Tracker().Add(cm); err != nil {
			return true, nil, err
		}
		return true, cm.DeepCopy(), nil
	})
	cs.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		ua := action.(k8stesting.UpdateAction)
		cm := ua.GetObject().(*corev1.ConfigMap).DeepCopy()
		curObj, err := cs.Tracker().Get(ua.GetResource(), ua.GetNamespace(), cm.Name)
		if err != nil {
			return true, nil, apierrors.NewNotFound(cmRes, cm.Name)
		}
		cur := curObj.(*corev1.ConfigMap)
		if cm.ResourceVersion == "" || cm.ResourceVersion != cur.ResourceVersion || cm.UID == "" || cm.UID != cur.UID {
			return true, nil, apierrors.NewConflict(cmRes, cm.Name, nil)
		}
		cm.UID = cur.UID
		cm.ResourceVersion = strconv.FormatInt(next.Add(1), 10)
		if err := cs.Tracker().Update(ua.GetResource(), cm, ua.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, cm.DeepCopy(), nil
	})
	cs.PrependReactor("delete", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		da := action.(k8stesting.DeleteAction)
		curObj, err := cs.Tracker().Get(da.GetResource(), da.GetNamespace(), da.GetName())
		if err != nil {
			return true, nil, apierrors.NewNotFound(cmRes, da.GetName())
		}
		cur := curObj.(*corev1.ConfigMap)
		if opts := da.GetDeleteOptions(); opts.Preconditions != nil {
			if opts.Preconditions.UID != nil && *opts.Preconditions.UID != cur.UID {
				return true, nil, apierrors.NewConflict(cmRes, da.GetName(), nil)
			}
			if opts.Preconditions.ResourceVersion != nil && *opts.Preconditions.ResourceVersion != cur.ResourceVersion {
				return true, nil, apierrors.NewConflict(cmRes, da.GetName(), nil)
			}
		}
		if err := cs.Tracker().Delete(da.GetResource(), da.GetNamespace(), da.GetName()); err != nil {
			return true, nil, err
		}
		return true, nil, nil
	})
	cs.PrependReactor("list", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if onList != nil {
			onList()
		}
		mu.Lock()
		defer mu.Unlock()
		la := action.(k8stesting.ListAction)
		obj, err := cs.Tracker().List(la.GetResource(), corev1.SchemeGroupVersion.WithKind("ConfigMap"), la.GetNamespace())
		if err != nil {
			return true, nil, err
		}
		all := obj.(*corev1.ConfigMapList)
		wantName := ""
		if fs := la.GetListRestrictions().Fields; fs != nil {
			if v, ok := fs.RequiresExactMatch("metadata.name"); ok {
				wantName = v
			}
		}
		sel := la.GetListRestrictions().Labels
		out := &corev1.ConfigMapList{}
		for _, item := range all.Items {
			if wantName != "" && item.Name != wantName {
				continue
			}
			if sel != nil && !sel.Empty() && !sel.Matches(labels.Set(item.Labels)) {
				continue
			}
			out.Items = append(out.Items, *item.DeepCopy())
		}
		return true, out, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	newStore := func() *envstore.Store {
		s := envstore.New(cs.CoreV1().ConfigMaps("ate-env"), "ate-env")
		if err := s.Run(ctx, 5*time.Second); err != nil {
			t.Fatalf("store.Run: %v", err)
		}
		return s
	}
	return newStore(), newStore()
}

func startReplicaTestCluster(t *testing.T, onList func()) (*fakecontrol.Server, *deleteHookControl, *apiservice.Server, *apiservice.Server) {
	t.Helper()
	cert := propCert(t)
	control := fakecontrol.New()
	hooks := &deleteHookControl{Server: control}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}})))
	ateapipb.RegisterControlServer(gs, hooks)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	storeA, storeB := newSharedEnvStores(t, onList)
	newReplica := func(st *envstore.Store) *apiservice.Server {
		c, err := ate.New(ate.Options{ControlAddr: lis.Addr().String(), SkipVerify: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		srv := apiservice.New(c, "127.0.0.1:1", "")
		srv.Store = st
		return srv
	}
	return control, hooks, newReplica(storeA), newReplica(storeB)
}

// AE-5 across replicas (#26): Replica B kept the failed template earlier (an
// actor used it then); that actor is gone. Replica A finds the template due
// and lists it (no users); while A holds the cross-replica recreate guard and
// deletes the template, B receives a create for "victim". With the shared
// environment store, B waits on the cross-replica guard instead of creating
// "victim" on the doomed "seeded" UID, and creates "victim" on the recreated
// template once A finishes.
func TestRecreateAcrossReplicasSparesActorCreatedAfterInUseCheck(t *testing.T) {
	var (
		bWaiting  atomic.Bool
		bPolls    atomic.Int32
		bObserved = make(chan struct{}, 1)
		control   *fakecontrol.Server
		hooks     *deleteHookControl
		replicaA  *apiservice.Server
		replicaB  *apiservice.Server
	)
	control, hooks, replicaA, replicaB = startReplicaTestCluster(t, func() {
		if bWaiting.Load() && bPolls.Add(1) >= 2 {
			select {
			case bObserved <- struct{}{}:
			default:
			}
		}
	})

	seedGuestTemplate(control, "ate-env", "default-template")
	derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = "seeded"
	derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Hour))
	derived.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(derived)

	ctx := context.Background()
	create := func(srv *apiservice.Server, id string) error {
		_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: id, RootfsImage: testRootfsImage})
		return err
	}

	// An actor uses the failed template; replica B's create sees it and
	// keeps the template.
	if _, err := replicaB.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "old", Template: &ateenvv1alpha.Template{Name: testDerivedTemplate},
	}); err != nil {
		t.Fatal(err)
	}
	control.SetState("old", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	if err := create(replicaB, "b-1"); err != nil {
		t.Fatal(err)
	}
	if d, _ := control.TemplateCalls(); d != 0 {
		t.Fatalf("replica B deleted the template while it was in use (deletes=%d)", d)
	}
	// The users go away.
	for _, id := range []string{"old", "b-1"} {
		if _, err := control.DeleteActor(ctx, &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: id}}); err != nil {
			t.Fatal(err)
		}
	}
	control.RequireTemplate = true

	// Between replica A's in-use check and its delete, replica B receives a
	// create on the failed template. Launch B concurrently so B can observe
	// A's cross-replica recreate guard and wait for A's recreate to finish.
	type victimResult struct {
		uid string
		err error
	}
	victim := make(chan victimResult, 1)
	hookRan := make(chan struct{}, 1)
	var (
		bTimedOut        atomic.Bool
		victimCreatedUID atomic.Value
		earlyCreates     atomic.Int32
	)
	hooks.mu.Lock()
	hooks.onCreate = func(req *ateapipb.CreateActorRequest) {
		if req.GetActor().GetMetadata().GetName() == "victim" {
			if bWaiting.Load() {
				earlyCreates.Add(1)
			}
			victimCreatedUID.Store(control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid())
		}
	}
	hooks.beforeDelete = func(_ context.Context, req *ateapipb.DeleteActorTemplateRequest) {
		hookRan <- struct{}{}
		bWaiting.Store(true)
		go func() {
			var r victimResult
			r.err = create(replicaB, "victim")
			if r.err == nil {
				control.SetState("victim", ateapipb.ActorState_ACTOR_STATE_RUNNING)
			}
			victim <- r
		}()
		select {
		case <-bObserved:
		case <-time.After(5 * time.Second):
			bTimedOut.Store(true)
		}
		bWaiting.Store(false)
	}
	hooks.mu.Unlock()
	if err := create(replicaA, "a-1"); err != nil {
		t.Fatalf("replica A create: %v", err)
	}
	if bTimedOut.Load() {
		t.Fatal("timed out waiting for replica B to poll the cross-replica recreate guard")
	}
	if n := earlyCreates.Load(); n != 0 {
		t.Fatalf("replica B called CreateActor %d times while replica A held the recreate guard", n)
	}
	select {
	case <-hookRan:
	default:
		t.Fatal("hook did not run: replica A never deleted the template")
	}
	var r victimResult
	select {
	case r = <-victim:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for replica B create")
	}
	if r.err != nil {
		t.Fatalf("replica B create in the window: %v", r.err)
	}
	victimOnUID, _ := victimCreatedUID.Load().(string)
	now := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid()
	if victimOnUID == "seeded" && now != "seeded" {
		t.Errorf("template %q was recreated (uid seeded -> %s) while RUNNING actor \"victim\", created by replica B on uid seeded after replica A's in-use check, used it; AE-5: recreate only when no actor a recreate harms uses it", testDerivedTemplate, now)
	}
	if victimOnUID == "seeded" || now == "seeded" || victimOnUID != now {
		t.Errorf("expected victim to land on recreated template uid: victimOnUID=%q now=%q", victimOnUID, now)
	}
}

// AE-5 across replicas (#26 comment 2): when a template failed less than
// failedTemplateRecreateAfter ago, Replica A receiving a create from another
// repository recreates it at once while Replica B receives a create for the
// current repository. The cross-replica guard prevents B from creating a
// RUNNING actor on the old UID while A deletes it.
func TestRecreateAcrossReplicasDifferentRepositorySparesActor(t *testing.T) {
	var (
		bWaiting  atomic.Bool
		bPolls    atomic.Int32
		bObserved = make(chan struct{}, 1)
	)
	control, hooks, replicaA, replicaB := startReplicaTestCluster(t, func() {
		if bWaiting.Load() && bPolls.Add(1) >= 2 {
			select {
			case bObserved <- struct{}{}:
			default:
			}
		}
	})

	_, digest, _ := strings.Cut(testRootfsImage, "@")
	altImage := "ghcr.io/example/python@" + digest
	seedGuestTemplate(control, "ate-env", "default-template")
	derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = "seeded-recent"
	// Failed 1 minute ago (< 10m), so Replica B (same repo) is NOT due,
	// while Replica A (altImage, different repo) IS due at once.
	derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Minute))
	derived.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(derived)
	control.RequireTemplate = true

	ctx := context.Background()
	type victimResult struct {
		uid string
		err error
	}
	victim := make(chan victimResult, 1)
	hookRan := make(chan struct{}, 1)
	var (
		bTimedOut        atomic.Bool
		victimCreatedUID atomic.Value
		earlyCreates     atomic.Int32
	)
	hooks.mu.Lock()
	hooks.onCreate = func(req *ateapipb.CreateActorRequest) {
		if req.GetActor().GetMetadata().GetName() == "victim" {
			if bWaiting.Load() {
				earlyCreates.Add(1)
			}
			victimCreatedUID.Store(control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid())
		}
	}
	hooks.beforeDelete = func(_ context.Context, req *ateapipb.DeleteActorTemplateRequest) {
		hookRan <- struct{}{}
		bWaiting.Store(true)
		go func() {
			var r victimResult
			_, r.err = replicaB.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "victim", RootfsImage: testRootfsImage})
			if r.err == nil {
				control.SetState("victim", ateapipb.ActorState_ACTOR_STATE_RUNNING)
			}
			victim <- r
		}()
		select {
		case <-bObserved:
		case <-time.After(5 * time.Second):
			bTimedOut.Store(true)
		}
		bWaiting.Store(false)
	}
	hooks.mu.Unlock()

	if _, err := replicaA.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "a-alt", RootfsImage: altImage}); err != nil {
		t.Fatalf("replica A create: %v", err)
	}
	if bTimedOut.Load() {
		t.Fatal("timed out waiting for replica B to poll the cross-replica recreate guard")
	}
	if n := earlyCreates.Load(); n != 0 {
		t.Fatalf("replica B called CreateActor %d times while replica A held the recreate guard", n)
	}
	select {
	case <-hookRan:
	default:
		t.Fatal("hook did not run: replica A never deleted the template")
	}
	var r victimResult
	select {
	case r = <-victim:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for replica B create")
	}
	if r.err != nil {
		t.Fatalf("replica B create: %v", r.err)
	}
	r.uid, _ = victimCreatedUID.Load().(string)
	now := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid()
	if r.uid == "seeded-recent" || now == "seeded-recent" || r.uid != now {
		t.Fatalf("victim landed on wrong uid: victim=%q now=%q (must be recreated uid)", r.uid, now)
	}
}

// AE-5 across replicas (#26 comment 2): when Replica A recreates a recently
// failed template from repo1 to repo2, repo1 is recorded in the shared
// FailedRepos map. If repo2 also fails within 10m and Replica B receives a
// create for repo1, Replica B must respect the shared backoff and not rebake
// back to repo1.
func TestRecreateAcrossReplicasAlternatingFailedReposRespectsBackoff(t *testing.T) {
	control, _, replicaA, replicaB := startReplicaTestCluster(t, nil)

	repo1Image := testRootfsImage
	_, digest, _ := strings.Cut(testRootfsImage, "@")
	repo2Image := "ghcr.io/example/python@" + digest
	seedGuestTemplate(control, "ate-env", "default-template")
	derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, repo1Image)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = "u-repo1"
	derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Minute))
	derived.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(derived)

	ctx := context.Background()
	// Replica A switches from failed repo1 to repo2 (1 delete).
	if _, err := replicaA.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "a-1", RootfsImage: repo2Image}); err != nil {
		t.Fatalf("replica A create (repo2): %v", err)
	}
	d1, _ := control.TemplateCalls()
	if d1 != 1 {
		t.Fatalf("deletes after replica A = %d, want 1", d1)
	}
	// Delete actor a-1 and mark the new repo2 template as also failed 30s ago.
	if _, err := control.DeleteActor(ctx, &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "ate-env", Name: "a-1"}}); err != nil {
		t.Fatal(err)
	}
	cur := control.Template("ate-env", testDerivedTemplate)
	cur.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-30 * time.Second))
	cur.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(cur)

	// Replica B now receives repo1 within 10m: shared FailedRepos must block
	// alternating back to repo1 (deletes stays 1).
	if _, err := replicaB.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "b-1", RootfsImage: repo1Image}); err != nil {
		t.Fatalf("replica B create (repo1): %v", err)
	}
	d2, _ := control.TemplateCalls()
	if d2 != 1 {
		t.Fatalf("replica B alternated back to recently failed repo1 (deletes=%d, want 1)", d2)
	}
}

// AE-5 across replicas (#26): when Replica B is in flight inside CreateActor
// on a failed template (holding an active cross-replica reader entry), Replica
// A's recreate sees HasReaders and keeps the template without deleting it.
func TestRecreateAcrossReplicasActiveReaderBlocksWriter(t *testing.T) {
	control, hooks, replicaA, replicaB := startReplicaTestCluster(t, nil)

	seedGuestTemplate(control, "ate-env", "default-template")
	derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = "seeded-reader"
	// Failed 1m ago so Replica B (same repo) does not recreate and registers
	// as a reader; Replica A (alt repo) IS due to recreate.
	derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Minute))
	derived.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(derived)

	inCreate := make(chan struct{})
	releaseCreate := make(chan struct{})
	hooks.mu.Lock()
	hooks.onCreate = func(req *ateapipb.CreateActorRequest) {
		if req.GetActor().GetMetadata().GetName() == "b-inflight" {
			close(inCreate)
			<-releaseCreate
		}
	}
	hooks.mu.Unlock()

	ctx := context.Background()
	bDone := make(chan error, 1)
	go func() {
		_, err := replicaB.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "b-inflight", RootfsImage: testRootfsImage})
		bDone <- err
	}()
	select {
	case <-inCreate:
	case <-time.After(5 * time.Second):
		t.Fatal("replica B did not enter CreateActor")
	}

	// While B is paused inside CreateActor (before the actor exists in
	// Substrate, so List would see 0 actors!), Replica A tries to recreate
	// via another repository. The active reader entry must stop A from deleting.
	_, digest, _ := strings.Cut(testRootfsImage, "@")
	altImage := "ghcr.io/example/python@" + digest
	if _, err := replicaA.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "a-alt", RootfsImage: altImage}); err != nil {
		close(releaseCreate)
		t.Fatalf("replica A create: %v", err)
	}
	close(releaseCreate)
	if err := <-bDone; err != nil {
		t.Fatalf("replica B create: %v", err)
	}
	if d, _ := control.TemplateCalls(); d != 0 {
		t.Fatalf("replica A deleted template while replica B held active reader (deletes=%d, want 0)", d)
	}
	if got := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid(); got != "seeded-reader" {
		t.Fatalf("template uid = %q, want seeded-reader", got)
	}
}

// AE-5 across replicas (#26): direct-name CreateEnvironment (Template.Name set,
// RootfsImage empty) targeting a failed derived template must also participate
// in the cross-replica recreate guard so Replica B waits for Replica A's delete
// instead of creating a RUNNING actor on the doomed UID.
func TestRecreateAcrossReplicasDirectNameCreateSparesActor(t *testing.T) {
	var (
		bWaiting  atomic.Bool
		bPolls    atomic.Int32
		bObserved = make(chan struct{}, 1)
	)
	control, hooks, replicaA, replicaB := startReplicaTestCluster(t, func() {
		if bWaiting.Load() && bPolls.Add(1) >= 2 {
			select {
			case bObserved <- struct{}{}:
			default:
			}
		}
	})

	seedGuestTemplate(control, "ate-env", "default-template")
	derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = "seeded-direct"
	derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Hour))
	derived.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(derived)
	control.RequireTemplate = true

	ctx := context.Background()
	type victimResult struct {
		uid string
		err error
	}
	victim := make(chan victimResult, 1)
	hookRan := make(chan struct{}, 1)
	var (
		bTimedOut        atomic.Bool
		victimCreatedUID atomic.Value
		earlyCreates     atomic.Int32
	)
	hooks.mu.Lock()
	hooks.onCreate = func(req *ateapipb.CreateActorRequest) {
		if req.GetActor().GetMetadata().GetName() == "victim-direct" {
			if bWaiting.Load() {
				earlyCreates.Add(1)
			}
			victimCreatedUID.Store(control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid())
		}
	}
	hooks.beforeDelete = func(_ context.Context, _ *ateapipb.DeleteActorTemplateRequest) {
		hookRan <- struct{}{}
		bWaiting.Store(true)
		go func() {
			var r victimResult
			_, r.err = replicaB.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id:       "victim-direct",
				Template: &ateenvv1alpha.Template{Name: testDerivedTemplate},
			})
			if r.err == nil {
				control.SetState("victim-direct", ateapipb.ActorState_ACTOR_STATE_RUNNING)
			}
			victim <- r
		}()
		select {
		case <-bObserved:
		case <-time.After(5 * time.Second):
			bTimedOut.Store(true)
		}
		bWaiting.Store(false)
	}
	hooks.mu.Unlock()

	if _, err := replicaA.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "a-1", RootfsImage: testRootfsImage}); err != nil {
		t.Fatalf("replica A create: %v", err)
	}
	select {
	case <-hookRan:
	default:
		t.Fatal("hook did not run: replica A never deleted the template")
	}
	if bTimedOut.Load() {
		t.Fatal("timed out waiting for replica B direct-name create to poll the guard")
	}
	if n := earlyCreates.Load(); n != 0 {
		t.Fatalf("replica B direct-name called CreateActor %d times while replica A held the recreate guard", n)
	}
	var r victimResult
	select {
	case r = <-victim:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for replica B direct-name create")
	}
	if r.err != nil {
		t.Fatalf("replica B direct-name create: %v", r.err)
	}
	r.uid, _ = victimCreatedUID.Load().(string)
	now := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid()
	if r.uid == "seeded-direct" || now == "seeded-direct" || r.uid != now {
		t.Fatalf("direct-name victim landed on wrong uid: victim=%q now=%q (must be recreated uid)", r.uid, now)
	}
}

// AE-5 across replicas (#26): a stale-UID reader attempting
// AcquireRecreateReader(uid="stale-u0") while Replica A holds the active write
// lock for live UID "seeded-u1" must see busy=true and MUST NOT overwrite or
// erase the active writer lock, so Replica B still waits on Replica A.
func TestRecreateAcrossReplicasStaleUIDReaderDoesNotEraseActiveWriter(t *testing.T) {
	var (
		bWaiting  atomic.Bool
		bPolls    atomic.Int32
		bObserved = make(chan struct{}, 1)
	)
	control, hooks, replicaA, replicaB := startReplicaTestCluster(t, func() {
		if bWaiting.Load() && bPolls.Add(1) >= 2 {
			select {
			case bObserved <- struct{}{}:
			default:
			}
		}
	})

	seedGuestTemplate(control, "ate-env", "default-template")
	derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = "seeded-u1"
	derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Hour))
	derived.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(derived)
	control.RequireTemplate = true

	ctx := context.Background()
	type victimResult struct {
		uid string
		err error
	}
	victim := make(chan victimResult, 1)
	hookRan := make(chan struct{}, 1)
	var (
		staleBusy        atomic.Bool
		staleErr         atomic.Value
		bTimedOut        atomic.Bool
		victimCreatedUID atomic.Value
		earlyCreates     atomic.Int32
	)
	hooks.mu.Lock()
	hooks.onCreate = func(req *ateapipb.CreateActorRequest) {
		if req.GetActor().GetMetadata().GetName() == "victim-u1" {
			if bWaiting.Load() {
				earlyCreates.Add(1)
			}
			victimCreatedUID.Store(control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid())
		}
	}
	hooks.beforeDelete = func(_ context.Context, _ *ateapipb.DeleteActorTemplateRequest) {
		hookRan <- struct{}{}
		res, err := replicaB.Store.AcquireRecreateReader(ctx, "ate-env", testDerivedTemplate, "stale-u0", "stale-reader", 90*time.Second, 10*time.Minute, time.Now())
		if err != nil {
			staleErr.Store(err)
		}
		staleBusy.Store(res.Recreating)

		bWaiting.Store(true)
		go func() {
			var r victimResult
			_, r.err = replicaB.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "victim-u1", RootfsImage: testRootfsImage})
			if r.err == nil {
				control.SetState("victim-u1", ateapipb.ActorState_ACTOR_STATE_RUNNING)
			}
			victim <- r
		}()
		select {
		case <-bObserved:
		case <-time.After(5 * time.Second):
			bTimedOut.Store(true)
		}
		bWaiting.Store(false)
	}
	hooks.mu.Unlock()

	if _, err := replicaA.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "a-u1", RootfsImage: testRootfsImage}); err != nil {
		t.Fatalf("replica A create: %v", err)
	}
	select {
	case <-hookRan:
	default:
		t.Fatal("hook did not run")
	}
	if v := staleErr.Load(); v != nil {
		t.Fatalf("stale AcquireRecreateReader error: %v", v)
	}
	if !staleBusy.Load() {
		t.Fatal("stale-UID reader did not observe busy=true against active u1 writer")
	}
	if bTimedOut.Load() {
		t.Fatal("timed out waiting for replica B to poll the intact u1 writer lock")
	}
	if n := earlyCreates.Load(); n != 0 {
		t.Fatalf("replica B called CreateActor %d times while replica A held the recreate guard", n)
	}
	var r victimResult
	select {
	case r = <-victim:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for replica B create")
	}
	if r.err != nil {
		t.Fatalf("replica B create: %v", r.err)
	}
	r.uid, _ = victimCreatedUID.Load().(string)
	now := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid()
	if r.uid == "seeded-u1" || now == "seeded-u1" || r.uid != now {
		t.Fatalf("victim landed on wrong uid after stale-UID reader: victim=%q now=%q", r.uid, now)
	}
}

// AE-5 across replicas (#26): when a replica holds the cross-replica recreate
// write lock (90 s TTL with 30 s clock-skew margin), DeleteActorTemplate must
// carry a local monotonic context deadline <= now + 60 s even when sawDeleting
// is false, providing a best-effort client-side fence before the remote lock
// expires (Substrate has no server-side fencing token).
func TestRecreateAcrossReplicasDeleteContextFencedByWriterTTL(t *testing.T) {
	control, hooks, replicaA, _ := startReplicaTestCluster(t, nil)

	seedGuestTemplate(control, "ate-env", "default-template")
	derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = "seeded-fence"
	derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Hour))
	derived.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(derived)

	var (
		hasDeadline atomic.Bool
		remainingNs atomic.Int64
	)
	hooks.mu.Lock()
	hooks.beforeDelete = func(ctx context.Context, _ *ateapipb.DeleteActorTemplateRequest) {
		if dl, ok := ctx.Deadline(); ok {
			hasDeadline.Store(true)
			remainingNs.Store(int64(time.Until(dl)))
		}
	}
	hooks.mu.Unlock()

	if _, err := replicaA.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "a-fence", RootfsImage: testRootfsImage}); err != nil {
		t.Fatalf("replica A create: %v", err)
	}
	if !hasDeadline.Load() {
		t.Fatal("DeleteActorTemplate context had no deadline; expected 60 s local monotonic fence")
	}
	rem := time.Duration(remainingNs.Load())
	if rem <= 0 || rem > 61*time.Second {
		t.Fatalf("DeleteActorTemplate deadline remaining = %v, want in (0, 61s] (90s TTL - 30s clock skew)", rem)
	}
}

// AE-5 across replicas (#26): non-GC WarmImage with s.Store configured must
// also acquire the cross-replica reader guard before creating probe actors on
// a failed derived template, waiting on Replica A's recreate instead of
// creating a probe on the doomed UID.
func TestRecreateAcrossReplicasWarmImageNonGCProtected(t *testing.T) {
	var (
		bWaiting  atomic.Bool
		bPolls    atomic.Int32
		bObserved = make(chan struct{}, 1)
	)
	control, hooks, replicaA, replicaB := startReplicaTestCluster(t, func() {
		if bWaiting.Load() && bPolls.Add(1) >= 2 {
			select {
			case bObserved <- struct{}{}:
			default:
			}
		}
	})

	seedGuestTemplate(control, "ate-env", "default-template")
	control.AddWorker(fakecontrol.Worker("ate-system", "pool-default", "node-1", map[string]string{"workload": "default-env"}, 4))
	derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, testRootfsImage)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = "seeded-warm"
	derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Minute))
	derived.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
	control.AddTemplate(derived)
	control.RequireTemplate = true

	var (
		probeCreatedUID atomic.Value
		warmErr         = make(chan error, 1)
		hookRan         = make(chan struct{}, 1)
		bTimedOut       atomic.Bool
	)
	hooks.mu.Lock()
	hooks.onCreate = func(req *ateapipb.CreateActorRequest) {
		name := req.GetActor().GetMetadata().GetName()
		if strings.HasPrefix(name, "warm-") {
			probeCreatedUID.Store(control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid())
		}
	}
	hooks.afterCreate = func(req *ateapipb.CreateActorRequest) {
		name := req.GetActor().GetMetadata().GetName()
		if strings.HasPrefix(name, "warm-") {
			control.SetState(name, ateapipb.ActorState_ACTOR_STATE_RUNNING)
		}
	}
	hooks.beforeDelete = func(_ context.Context, _ *ateapipb.DeleteActorTemplateRequest) {
		hookRan <- struct{}{}
		bWaiting.Store(true)
		go func() {
			stream := &warmTestStream{ctx: context.Background()}
			warmErr <- replicaB.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage:   testRootfsImage,
				Nodes:         1,
				ProbesPerNode: 1,
				MaxRounds:     1,
			}, stream)
		}()
		select {
		case <-bObserved:
		case <-time.After(5 * time.Second):
			bTimedOut.Store(true)
		}
	}
	hooks.mu.Unlock()

	_, digest, _ := strings.Cut(testRootfsImage, "@")
	altImage := "ghcr.io/example/python@" + digest
	if _, err := replicaA.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "a-warm", RootfsImage: altImage}); err != nil {
		t.Fatalf("replica A create: %v", err)
	}
	select {
	case <-hookRan:
	default:
		t.Fatal("hook did not run")
	}
	if bTimedOut.Load() {
		t.Fatal("timed out waiting for replica B WarmImage to observe the guard")
	}
	select {
	case err := <-warmErr:
		if err != nil {
			t.Fatalf("replica B WarmImage: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for replica B WarmImage")
	}
	now := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid()
	got, _ := probeCreatedUID.Load().(string)
	if got == "seeded-warm" || now == "seeded-warm" || got != now {
		t.Fatalf("WarmImage probe created on wrong uid: probeUID=%q now=%q", got, now)
	}
}

type warmTestStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *warmTestStream) Context() context.Context { return s.ctx }

func (s *warmTestStream) Send(*ateenvv1alpha.WarmImageEvent) error { return nil }

// AE-5 across replicas (#26): when a derived template's golden snapshot is
// still pending (non-terminal) when Replica B reads it and transitions to
// failed before Replica B finishes CreateActor, Replica B must still hold a
// cross-replica reader guard so Replica A cannot delete and recreate the
// template under B's RUNNING actor (both rootfs_image and direct-name paths).
func TestRecreateAcrossReplicasPendingToFailedTransitionSparesActor(t *testing.T) {
	for _, tc := range []struct {
		name       string
		directName bool
	}{
		{name: "rootfs_image", directName: false},
		{name: "direct_name", directName: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control, hooks, replicaA, replicaB := startReplicaTestCluster(t, nil)

			seedGuestTemplate(control, "ate-env", "default-template")
			derived, err := apiservice.DeriveImageTemplate(control.Template("ate-env", "default-template"), testDerivedTemplate, testRootfsImage)
			if err != nil {
				t.Fatal(err)
			}
			derived.Metadata.Uid = "u-pending"
			derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-time.Minute))
			// Pending golden snapshot: status has neither GoldenTag nor ErrorMessage.
			derived.Status = nil
			control.AddTemplate(derived)
			control.RequireTemplate = true

			inCreate := make(chan struct{})
			releaseCreate := make(chan struct{})
			hooks.mu.Lock()
			hooks.onCreate = func(req *ateapipb.CreateActorRequest) {
				if req.GetActor().GetMetadata().GetName() == "victim-pending" {
					close(inCreate)
					<-releaseCreate
				}
			}
			hooks.mu.Unlock()

			ctx := context.Background()
			bDone := make(chan error, 1)
			go func() {
				req := &ateenvv1alpha.CreateEnvironmentRequest{Id: "victim-pending"}
				if tc.directName {
					req.Template = &ateenvv1alpha.Template{Name: testDerivedTemplate}
				} else {
					req.RootfsImage = testRootfsImage
				}
				_, err := replicaB.CreateEnvironment(ctx, req)
				if err == nil {
					control.SetState("victim-pending", ateapipb.ActorState_ACTOR_STATE_RUNNING)
				}
				bDone <- err
			}()

			select {
			case <-inCreate:
			case <-time.After(5 * time.Second):
				t.Fatal("replica B did not enter CreateActor")
			}

			// While B is paused inside CreateActor (0 actors in Substrate),
			// transition u-pending -> failed, then run Replica A with an
			// alternate repository (immediately due to recreate). Because B
			// registered as a reader on the pending template, A must see
			// HasReaders and keep u-pending instead of deleting it.
			cur := control.Template("ate-env", testDerivedTemplate)
			cur.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: failedGolden()}
			control.AddTemplate(cur)

			_, digest, _ := strings.Cut(testRootfsImage, "@")
			altImage := "ghcr.io/example/python@" + digest
			aDone := make(chan error, 1)
			go func() {
				_, err := replicaA.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id:          "a-alt",
					RootfsImage: altImage,
				})
				aDone <- err
			}()

			select {
			case err := <-aDone:
				if err != nil {
					close(releaseCreate)
					t.Fatalf("replica A create: %v", err)
				}
			case <-time.After(10 * time.Second):
				close(releaseCreate)
				t.Fatal("timed out waiting for replica A create")
			}

			close(releaseCreate)
			if err := <-bDone; err != nil {
				t.Fatalf("replica B create: %v", err)
			}
			if d, _ := control.TemplateCalls(); d != 0 {
				t.Fatalf("replica A deleted pending->failed template while replica B held reader (deletes=%d, want 0)", d)
			}
			if got := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid(); got != "u-pending" {
				t.Fatalf("template uid = %q, want u-pending", got)
			}
		})
	}
}
