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
	"net"
	"slices"
	"strings"
	"testing"

	env "github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
