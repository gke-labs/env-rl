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
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

type pullCheckStub struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	checkFn   func(context.Context, *ateenvv1alpha.CheckImagePullRequest) (*ateenvv1alpha.CheckImagePullResponse, error)
	domainsFn func(context.Context, *ateenvv1alpha.ListPlacementDomainsRequest) (*ateenvv1alpha.ListPlacementDomainsResponse, error)
}

func (s *pullCheckStub) CheckImagePull(ctx context.Context, req *ateenvv1alpha.CheckImagePullRequest) (*ateenvv1alpha.CheckImagePullResponse, error) {
	if s.checkFn == nil {
		return s.UnimplementedEnvironmentServiceServer.CheckImagePull(ctx, req)
	}
	return s.checkFn(ctx, req)
}

func (s *pullCheckStub) ListPlacementDomains(ctx context.Context, req *ateenvv1alpha.ListPlacementDomainsRequest) (*ateenvv1alpha.ListPlacementDomainsResponse, error) {
	if s.domainsFn == nil {
		return s.UnimplementedEnvironmentServiceServer.ListPlacementDomains(ctx, req)
	}
	return s.domainsFn(ctx, req)
}

// TestAE37CheckImagePull checks AE-37 for the Go client: CheckImagePull
// forwards all request fields, returns every response field across OK and
// failure statuses, maps validation/setup errors to sentinels, and surfaces
// Unimplemented against an older server.
func TestAE37CheckImagePull(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	labels := map[string]string{"workload": "default-env", "ate-env/domain": "d0"}
	f.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", labels, 8))
	f.control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:       &ateapipb.ResourceMetadata{Name: "default-template", Atespace: "ate-env"},
		WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
		Containers:     []*ateapipb.Container{{Name: "guest", Image: "ubuntu@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}},
	})

	img := "us-central1-docker.pkg.dev/proj/repo/img@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	resp, err := f.client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage:    img,
		WorkerSelector: map[string]string{"ate-env/domain": "d0"},
		ProbeTimeout:   durationpb.New(30 * time.Second),
	})
	if err != nil {
		t.Fatalf("CheckImagePull(OK): %v", err)
	}
	if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
		t.Errorf("status = %v, want OK", resp.GetStatus())
	}
	if resp.GetNode() != "node-d0-1" {
		t.Errorf("node = %q, want node-d0-1", resp.GetNode())
	}
	if resp.GetDetail() != "" {
		t.Errorf("detail = %q, want empty", resp.GetDetail())
	}
	if resp.GetDuration() == nil || resp.GetDuration().AsDuration() < 0 {
		t.Errorf("duration = %v, want non-negative", resp.GetDuration())
	}
	if resp.GetUndeletedActor() != "" || resp.GetUndeletedTemplate() != "" {
		t.Errorf("undeleted = (%q, %q), want empty", resp.GetUndeletedActor(), resp.GetUndeletedTemplate())
	}

	// Nil and invalid requests wrap ErrInvalidArgument; missing template wraps ErrFailedPrecondition.
	if _, err := f.client.CheckImagePull(ctx, nil); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("CheckImagePull(nil) = %v, want ErrInvalidArgument", err)
	}
	if _, err := f.client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: "ubuntu:latest"}); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("CheckImagePull(tag) = %v, want ErrInvalidArgument", err)
	}
	if _, err := f.client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage: img,
		Template:    &ateenvv1alpha.Template{Name: "missing-base"},
	}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("CheckImagePull(missing template) = %v, want ErrFailedPrecondition", err)
	}

	// Stub verifies every request field is forwarded and failure response fields round-trip.
	var gotReq *ateenvv1alpha.CheckImagePullRequest
	stubClient := newStubClient(t, &pullCheckStub{
		checkFn: func(_ context.Context, req *ateenvv1alpha.CheckImagePullRequest) (*ateenvv1alpha.CheckImagePullResponse, error) {
			gotReq = req
			return &ateenvv1alpha.CheckImagePullResponse{
				Status:            ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED,
				Detail:            "resume: DENIED: Permission artifactregistry.repositories.downloadArtifacts denied",
				Node:              "node-x",
				Duration:          durationpb.New(1500 * time.Millisecond),
				UndeletedActor:    "pull-probe-0123456789abcdef",
				UndeletedTemplate: "pull-probe-0123456789abcdef",
			}, nil
		},
	})
	wantSel := map[string]string{"ate-env/domain": "d1"}
	denied, err := stubClient.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage:    img,
		Template:       &ateenvv1alpha.Template{Name: "custom", Atespace: "t-space"},
		Atespace:       "run-space",
		WorkerSelector: wantSel,
		ProbeTimeout:   durationpb.New(45 * time.Second),
	})
	if err != nil {
		t.Fatalf("stub CheckImagePull: %v", err)
	}
	if gotReq.GetRootfsImage() != img ||
		gotReq.GetTemplate().GetName() != "custom" ||
		gotReq.GetTemplate().GetAtespace() != "t-space" ||
		gotReq.GetAtespace() != "run-space" ||
		!maps.Equal(gotReq.GetWorkerSelector(), wantSel) ||
		gotReq.GetProbeTimeout().AsDuration() != 45*time.Second {
		t.Errorf("forwarded request = %+v", gotReq)
	}
	if denied.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED ||
		denied.GetDetail() == "" ||
		denied.GetNode() != "node-x" ||
		denied.GetDuration().AsDuration() != 1500*time.Millisecond ||
		denied.GetUndeletedActor() != "pull-probe-0123456789abcdef" ||
		denied.GetUndeletedTemplate() != "pull-probe-0123456789abcdef" {
		t.Errorf("denied response = %+v", denied)
	}

	// Older server without CheckImagePull returns codes.Unimplemented.
	oldClient := newStubClient(t, &pullCheckStub{})
	if _, err := oldClient.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: img}); status.Code(err) != codes.Unimplemented {
		t.Errorf("CheckImagePull on older server = %v, want Unimplemented", err)
	}
}

// TestPW53ClientPlacementDomainNodeCacheBytes verifies PW-53 in the Go client:
// PlacementDomain.NodeCacheBytes defaults to 0 against apiservice and older
// servers omitting tag 7, and preserves positive values from a newer server.
func TestPW53ClientPlacementDomainNodeCacheBytes(t *testing.T) {
	ctx := t.Context()

	// Real apiservice returns 0 on Substrate v1.1.0.
	f := newFixture(t)
	f.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", map[string]string{"ate-env/domain": "d0"}, 8))
	domains, err := f.client.ListPlacementDomains(ctx, nil)
	if err != nil {
		t.Fatalf("ListPlacementDomains(apiservice): %v", err)
	}
	if len(domains) != 1 || domains[0].GetNodeCacheBytes() != 0 {
		t.Fatalf("domains = %+v, want 1 domain with node_cache_bytes=0", domains)
	}

	// Stub returning both omitted (0) and positive node_cache_bytes.
	const wantBytes int64 = 192 << 30
	stubClient := newStubClient(t, &pullCheckStub{
		domainsFn: func(_ context.Context, _ *ateenvv1alpha.ListPlacementDomainsRequest) (*ateenvv1alpha.ListPlacementDomainsResponse, error) {
			return &ateenvv1alpha.ListPlacementDomainsResponse{
				Domains: []*ateenvv1alpha.PlacementDomain{
					{Name: "legacy", WorkerNamespace: "ate-system", Nodes: 2, Workers: 2, NodeSlots: 8},
					{Name: "sized", WorkerNamespace: "ate-system", Nodes: 4, Workers: 4, NodeSlots: 16, NodeCacheBytes: wantBytes},
				},
			}, nil
		},
	})
	got, err := stubClient.ListPlacementDomains(ctx, nil)
	if err != nil {
		t.Fatalf("ListPlacementDomains(stub): %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len(got) = %d, want 2", len(got))
	}
	if got[0].GetNodeCacheBytes() != 0 {
		t.Errorf("legacy domain node_cache_bytes = %d, want 0", got[0].GetNodeCacheBytes())
	}
	if got[1].GetNodeCacheBytes() != wantBytes {
		t.Errorf("sized domain node_cache_bytes = %d, want %d", got[1].GetNodeCacheBytes(), wantBytes)
	}
}
