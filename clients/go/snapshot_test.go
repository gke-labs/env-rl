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

package env_test

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	env "github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/snapstore"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// snapshotStoreOn enables SnapshotStore on a fixture's ate-env-api using a
// fake Kubernetes client that stamps UID, ResourceVersion, and
// CreationTimestamp on create and increments ResourceVersion on update.
func snapshotStoreOn(t *testing.T, service *apiservice.Server) *snapstore.Store {
	t.Helper()
	kube := fake.NewSimpleClientset()
	var n atomic.Int64
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		seq := n.Add(1)
		cm.UID = types.UID(fmt.Sprintf("snap-object-%d", seq))
		cm.ResourceVersion = strconv.FormatInt(seq, 10)
		cm.CreationTimestamp = metav1.Now()
		return false, nil, nil
	})
	kube.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		cm := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		cm.ResourceVersion = strconv.FormatInt(n.Add(1), 10)
		return false, nil, nil
	})
	store := snapstore.New(kube.CoreV1().ConfigMaps("ate-env"), "ate-env")
	if err := store.Run(t.Context(), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	service.SnapshotStore = store
	t.Cleanup(service.Close)
	return store
}

// TestSN13GoSnapshotClientRPCs checks SN-13: the Go client covers
// CreateSnapshot, GetSnapshot, ListSnapshots, DeleteSnapshot,
// CreateEnvironment.SourceSnapshot, ForkEnvironment.SourceSnapshot and
// SnapshotId, keeps Client.Fork returning []*Env, and exposes
// Client.ForkWithSnapshot returning *ForkResult.
func TestSN13GoSnapshotClientRPCs(t *testing.T) {
	f := newTracingFixture(t)
	f.control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Name: "default-template", Atespace: env.DefaultAtespace, Uid: "tmpl-uid-1",
		},
	})
	c, err := env.NewClient(env.ClientOptions{Endpoint: f.addr})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	ctx := t.Context()

	info, err := c.ServerInfo(ctx)
	if err != nil {
		t.Fatalf("ServerInfo: %v", err)
	}
	if !slices.Contains(info.GetFeatures(), "snapshots") {
		t.Errorf("features = %v, want snapshots", info.GetFeatures())
	}

	src, err := c.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"})
	if err != nil {
		t.Fatalf("Create(src): %v", err)
	}

	// Nil requests and invalid names map to ErrInvalidArgument.
	if _, err := c.CreateSnapshot(ctx, nil); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("CreateSnapshot(nil) = %v, want ErrInvalidArgument", err)
	}
	if _, err := c.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{Id: "fork-bad", SourceEnvironmentId: "src"}); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("CreateSnapshot(fork-bad) = %v, want ErrInvalidArgument", err)
	}
	if _, err := c.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{Id: "no-src", SourceEnvironmentId: "missing"}); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("CreateSnapshot(missing) = %v, want ErrNotFound", err)
	}
	if _, err := c.ForkWithSnapshot(ctx, nil); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("ForkWithSnapshot(nil) = %v, want ErrInvalidArgument", err)
	}
	if err := c.DeleteSnapshot(ctx, nil); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("DeleteSnapshot(nil) = %v, want ErrInvalidArgument", err)
	}

	snap, err := c.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "snap-1", SourceEnvironmentId: "src",
	})
	if err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if snap.GetId() != "snap-1" || snap.GetStatus() != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY ||
		snap.GetOrigin() != ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER ||
		snap.GetTemplateUid() != "tmpl-uid-1" || snap.GetTemplate().GetName() != "default-template" {
		t.Errorf("snap = %+v", snap)
	}
	if _, err := c.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "snap-1", SourceEnvironmentId: "src",
	}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("duplicate CreateSnapshot = %v, want AlreadyExists", err)
	}

	got, err := c.GetSnapshot(ctx, "", "snap-1")
	if err != nil || got.GetId() != "snap-1" {
		t.Fatalf("GetSnapshot = %v, %v", got, err)
	}
	if _, err := c.GetSnapshot(ctx, "", "missing"); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("GetSnapshot(missing) = %v, want ErrNotFound", err)
	}

	// Create from snapshot.
	clone, err := c.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "clone", SourceSnapshot: "snap-1"})
	if err != nil {
		t.Fatalf("Create(SourceSnapshot): %v", err)
	}
	if clone.ID() != "clone" || clone.Atespace() != env.DefaultAtespace {
		t.Errorf("clone = %s/%s", clone.Atespace(), clone.ID())
	}

	// Backward-compatible Client.Fork and Env.Fork return []*env.Env.
	var copies []*env.Env
	copies, err = c.Fork(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "src", Count: 1, IdPrefix: "legacy"})
	if err != nil || len(copies) != 1 || copies[0].ID() != "legacy-0" {
		t.Fatalf("Fork(Id) = %v, %v", copies, err)
	}
	envCopies, err := src.Fork(ctx, 1)
	if err != nil || len(envCopies) != 1 {
		t.Fatalf("Env.Fork = %v, %v", envCopies, err)
	}
	fromSnapCopies, err := c.Fork(ctx, &ateenvv1alpha.ForkEnvironmentRequest{SourceSnapshot: "snap-1", Count: 2, IdPrefix: "fs"})
	if err != nil || len(fromSnapCopies) != 2 {
		t.Fatalf("Fork(SourceSnapshot) = %v, %v", fromSnapCopies, err)
	}

	// ForkWithSnapshot returns both Environments and SourceTag.
	named, err := c.ForkWithSnapshot(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Count: 1, IdPrefix: "nm", SnapshotId: "snap-2",
	})
	if err != nil || named.SourceTag != "snap-2" || len(named.Environments) != 1 || named.Environments[0].ID() != "nm-0" {
		t.Fatalf("ForkWithSnapshot(SnapshotId) = %+v, %v", named, err)
	}
	ephem, err := c.ForkWithSnapshot(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Count: 1, IdPrefix: "ep",
	})
	if err != nil || !strings.HasPrefix(ephem.SourceTag, "fork-") || len(ephem.Environments) != 1 {
		t.Fatalf("ForkWithSnapshot(ephemeral) = %+v, %v", ephem, err)
	}
	reused, err := c.ForkWithSnapshot(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		SourceSnapshot: "snap-1", Count: 1, IdPrefix: "ru",
	})
	if err != nil || reused.SourceTag != "snap-1" || len(reused.Environments) != 1 {
		t.Fatalf("ForkWithSnapshot(SourceSnapshot) = %+v, %v", reused, err)
	}

	// ListSnapshots (nil hides fork-*, IncludeInternal reveals them, pagination works).
	page, err := c.ListSnapshots(ctx, nil)
	if err != nil {
		t.Fatalf("ListSnapshots(nil): %v", err)
	}
	var ids []string
	for _, s := range page.GetSnapshots() {
		ids = append(ids, s.GetId())
	}
	if !slices.Equal(ids, []string{"snap-1", "snap-2"}) {
		t.Errorf("ListSnapshots(nil) = %v, want [snap-1 snap-2]", ids)
	}
	var allIDs []string
	token := ""
	for {
		p, err := c.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
			IncludeInternal: true, PageSize: 2, PageToken: token,
		})
		if err != nil {
			t.Fatalf("ListSnapshots(paged): %v", err)
		}
		for _, s := range p.GetSnapshots() {
			allIDs = append(allIDs, s.GetId())
		}
		if token = p.GetNextPageToken(); token == "" {
			break
		}
	}
	if !slices.Contains(allIDs, ephem.SourceTag) || !slices.Contains(allIDs, "snap-1") || !slices.Contains(allIDs, "snap-2") {
		t.Errorf("ListSnapshots(IncludeInternal) = %v, missing expected tags", allIDs)
	}

	// DeleteSnapshot: borrowed refuses without Force, succeeds with Force or after drain.
	if err := c.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-1"}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("DeleteSnapshot(borrowed) = %v, want ErrFailedPrecondition", err)
	}
	if err := c.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-1", Force: true}); err != nil {
		t.Fatalf("DeleteSnapshot(force): %v", err)
	}
	if err := c.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-1"}); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("DeleteSnapshot(missing) = %v, want ErrNotFound", err)
	}
	if err := named.Environments[0].Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-2"}); err != nil {
		t.Fatalf("DeleteSnapshot(unborrowed): %v", err)
	}

	// Older server without the snapshot RPCs answers codes.Unimplemented.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	oldSrv := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(oldSrv, &ateenvv1alpha.UnimplementedEnvironmentServiceServer{})
	go oldSrv.Serve(lis)
	t.Cleanup(oldSrv.Stop)
	oldClient, err := env.NewClient(env.ClientOptions{Endpoint: lis.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = oldClient.Close() })
	if _, err := oldClient.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{Id: "s", SourceEnvironmentId: "e"}); status.Code(err) != codes.Unimplemented {
		t.Errorf("old CreateSnapshot = %v, want Unimplemented", err)
	}
	if _, err := oldClient.GetSnapshot(ctx, "", "s"); status.Code(err) != codes.Unimplemented {
		t.Errorf("old GetSnapshot = %v, want Unimplemented", err)
	}
	if _, err := oldClient.ListSnapshots(ctx, nil); status.Code(err) != codes.Unimplemented {
		t.Errorf("old ListSnapshots = %v, want Unimplemented", err)
	}
	if err := oldClient.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "s"}); status.Code(err) != codes.Unimplemented {
		t.Errorf("old DeleteSnapshot = %v, want Unimplemented", err)
	}
}

// TestSN17GoSnapshotPolicyClient checks SN-17: the Go client covers snapshot
// labels, label_selector paging, time_to_live, snapshot_time_to_live,
// SetSnapshotTimeToLive, snapshot_policy feature gating, and error mapping.
func TestSN17GoSnapshotPolicyClient(t *testing.T) {
	ctx := t.Context()

	// Store off: snapshot_policy is absent and policy operations fail with
	// ErrFailedPrecondition.
	off := newTracingFixture(t)
	off.control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Name: "default-template", Atespace: env.DefaultAtespace, Uid: "tmpl-uid-1"},
	})
	offClient, err := env.NewClient(env.ClientOptions{Endpoint: off.addr})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = offClient.Close() })
	offInfo, err := offClient.ServerInfo(ctx)
	if err != nil {
		t.Fatalf("ServerInfo (off): %v", err)
	}
	if slices.Contains(offInfo.GetFeatures(), "snapshot_policy") {
		t.Errorf("features (off) = %v, want no snapshot_policy", offInfo.GetFeatures())
	}
	if _, err := offClient.SetSnapshotTimeToLive(ctx, nil); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("SetSnapshotTimeToLive(nil) = %v, want ErrInvalidArgument", err)
	}
	if _, err := offClient.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Id: "s1"}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("SetSnapshotTimeToLive (off) = %v, want ErrFailedPrecondition", err)
	}
	if _, err := offClient.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id: "s1", SourceEnvironmentId: "src", Labels: map[string]string{"run": "r1"},
	}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("CreateSnapshot(labels, off) = %v, want ErrFailedPrecondition", err)
	}
	if _, err := offClient.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
		LabelSelector: map[string]string{"run": "r1"},
	}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("ListSnapshots(selector, off) = %v, want ErrFailedPrecondition", err)
	}

	// Store on: snapshot_policy is advertised and policy RPCs work end to end.
	f := newTracingFixture(t)
	f.control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Name: "default-template", Atespace: env.DefaultAtespace, Uid: "tmpl-uid-1"},
	})
	store := snapshotStoreOn(t, f.service)
	c, err := env.NewClient(env.ClientOptions{Endpoint: f.addr})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	waitRecord := func(id string, want func(snapstore.Record, bool) bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			r, ok, err := store.Get(env.DefaultAtespace, id)
			if err != nil {
				t.Fatal(err)
			}
			if want(r, ok) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for snapshot record %q", id)
			}
		}
	}

	info, err := c.ServerInfo(ctx)
	if err != nil {
		t.Fatalf("ServerInfo (on): %v", err)
	}
	if !slices.Contains(info.GetFeatures(), "snapshot_policy") {
		t.Errorf("features (on) = %v, want snapshot_policy", info.GetFeatures())
	}
	if _, err := c.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "src"}); err != nil {
		t.Fatalf("Create(src): %v", err)
	}

	sB, err := c.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id:                  "snap-b",
		SourceEnvironmentId: "src",
		TimeToLive:          durationpb.New(30 * time.Minute),
		Labels:              map[string]string{"run": "r1", "step": "2"},
	})
	if err != nil {
		t.Fatalf("CreateSnapshot(snap-b): %v", err)
	}
	if !maps.Equal(sB.GetLabels(), map[string]string{"run": "r1", "step": "2"}) || sB.GetExpireTime() == nil {
		t.Fatalf("snap-b = %+v, want labels and expire_time", sB)
	}
	if _, err := c.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id:                  "snap-a",
		SourceEnvironmentId: "src",
		Labels:              map[string]string{"run": "r1", "step": "1"},
	}); err != nil {
		t.Fatalf("CreateSnapshot(snap-a): %v", err)
	}
	if _, err := c.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id:                  "snap-other",
		SourceEnvironmentId: "src",
		Labels:              map[string]string{"run": "r2"},
	}); err != nil {
		t.Fatalf("CreateSnapshot(snap-other): %v", err)
	}
	for _, id := range []string{"snap-a", "snap-b", "snap-other"} {
		waitRecord(id, func(_ snapstore.Record, ok bool) bool { return ok })
	}

	var matched []string
	token := ""
	for {
		p, err := c.ListSnapshots(ctx, &ateenvv1alpha.ListSnapshotsRequest{
			LabelSelector: map[string]string{"run": "r1"},
			PageSize:      1,
			PageToken:     token,
		})
		if err != nil {
			t.Fatalf("ListSnapshots(selector): %v", err)
		}
		for _, s := range p.GetSnapshots() {
			matched = append(matched, s.GetId())
		}
		if token = p.GetNextPageToken(); token == "" {
			break
		}
	}
	if !slices.Equal(matched, []string{"snap-a", "snap-b"}) {
		t.Errorf("matched = %v, want [snap-a snap-b]", matched)
	}

	// SetSnapshotTimeToLive sets, clears (keeping labels), and maps errors.
	before := time.Now()
	updated, err := c.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
		Id: "snap-a", TimeToLive: durationpb.New(2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("SetSnapshotTimeToLive(set): %v", err)
	}
	if updated.GetExpireTime() == nil || updated.GetExpireTime().AsTime().Before(before.Add(2*time.Hour)) {
		t.Errorf("updated expire_time = %v, want >= %v", updated.GetExpireTime(), before.Add(2*time.Hour))
	}
	if !maps.Equal(updated.GetLabels(), map[string]string{"run": "r1", "step": "1"}) {
		t.Errorf("updated labels = %v", updated.GetLabels())
	}
	cleared, err := c.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
		Id: "snap-a", TimeToLive: durationpb.New(0),
	})
	if err != nil {
		t.Fatalf("SetSnapshotTimeToLive(clear): %v", err)
	}
	if cleared.GetExpireTime() != nil || !maps.Equal(cleared.GetLabels(), map[string]string{"run": "r1", "step": "1"}) {
		t.Errorf("cleared = %+v, want nil expire_time and preserved labels", cleared)
	}
	if _, err := c.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
		Id: "snap-a", TimeToLive: durationpb.New(-time.Second),
	}); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("SetSnapshotTimeToLive(-1s) = %v, want ErrInvalidArgument", err)
	}
	if _, err := c.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
		Id: "missing", TimeToLive: durationpb.New(time.Minute),
	}); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("SetSnapshotTimeToLive(missing) = %v, want ErrNotFound", err)
	}
	if err := c.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{Id: "snap-other"}); err != nil {
		t.Fatalf("DeleteSnapshot(snap-other): %v", err)
	}
	waitRecord("snap-other", func(r snapstore.Record, ok bool) bool { return ok && !r.DeletingSince.IsZero() })
	if _, err := c.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{
		Id: "snap-other", TimeToLive: durationpb.New(time.Hour),
	}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("SetSnapshotTimeToLive(deleting) = %v, want ErrFailedPrecondition", err)
	}

	// Fork and ForkWithSnapshot with SnapshotTimeToLive.
	copies, err := c.Fork(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Count: 1, IdPrefix: "ft", SnapshotId: "fork-snap-a",
	})
	if copies != nil || !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("Fork(fork- prefix) = (%v, %v), want ErrInvalidArgument", copies, err)
	}
	copies, err = c.Fork(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Count: 1, IdPrefix: "ft", SnapshotId: "snap-fork-1",
		SnapshotTimeToLive: durationpb.New(time.Hour),
	})
	if err != nil || len(copies) != 1 {
		t.Fatalf("Fork(SnapshotTimeToLive) = (%v, %v)", copies, err)
	}
	res, err := c.ForkWithSnapshot(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "src", Count: 1, IdPrefix: "fw", SnapshotId: "snap-fork-2",
		SnapshotTimeToLive: durationpb.New(45 * time.Minute),
	})
	if err != nil || res.SourceTag != "snap-fork-2" || len(res.Environments) != 1 {
		t.Fatalf("ForkWithSnapshot(SnapshotTimeToLive) = (%+v, %v)", res, err)
	}
	for _, id := range []string{"snap-fork-1", "snap-fork-2"} {
		waitRecord(id, func(r snapstore.Record, ok bool) bool { return ok && !r.ExpireTime.IsZero() })
		got, err := c.GetSnapshot(ctx, "", id)
		if err != nil || got.GetExpireTime() == nil {
			t.Errorf("GetSnapshot(%s) = (%v, %v), want expire_time set", id, got, err)
		}
	}

	// Older server returns codes.Unimplemented.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	oldSrv := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(oldSrv, &ateenvv1alpha.UnimplementedEnvironmentServiceServer{})
	go oldSrv.Serve(lis)
	t.Cleanup(oldSrv.Stop)
	oldClient, err := env.NewClient(env.ClientOptions{Endpoint: lis.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = oldClient.Close() })
	if _, err := oldClient.SetSnapshotTimeToLive(ctx, &ateenvv1alpha.SetSnapshotTimeToLiveRequest{Id: "s"}); status.Code(err) != codes.Unimplemented {
		t.Errorf("old SetSnapshotTimeToLive = %v, want Unimplemented", err)
	}
}
