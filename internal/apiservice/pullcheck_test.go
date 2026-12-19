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
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var pullProbeNamePattern = regexp.MustCompile(`^pull-probe-[0-9a-f]{16}$`)

// pullHookControl wraps fakecontrol.Server with per-RPC hooks for CheckImagePull tests.
type pullHookControl struct {
	*fakecontrol.Server

	mu                 sync.Mutex
	getTemplateCalls   int
	listWorkerCalls    int
	createdTemplates   []*ateapipb.ActorTemplate
	deletedTemplateReq []*ateapipb.DeleteActorTemplateRequest

	onGetTemplate    func(ctx context.Context, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onCreateTemplate func(ctx context.Context, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onDeleteTemplate func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onListWorkers    func(ctx context.Context, req *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool)
	onCreateActor    func(ctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool)
	onResumeActor    func(ctx context.Context, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool)
	onGetActor       func(ctx context.Context, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool)
	onDeleteActor    func(ctx context.Context, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error, bool)
}

func newPullHookControl() *pullHookControl {
	c := &pullHookControl{Server: fakecontrol.New()}
	c.BornSuspended = true
	return c
}

func (c *pullHookControl) GetActorTemplate(ctx context.Context, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	c.getTemplateCalls++
	fn := c.onGetTemplate
	c.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return c.Server.GetActorTemplate(ctx, req)
}

func (c *pullHookControl) CreateActorTemplate(ctx context.Context, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	c.createdTemplates = append(c.createdTemplates, proto.Clone(req.GetActorTemplate()).(*ateapipb.ActorTemplate))
	fn := c.onCreateTemplate
	c.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return c.Server.CreateActorTemplate(ctx, req)
}

func (c *pullHookControl) DeleteActorTemplate(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	c.deletedTemplateReq = append(c.deletedTemplateReq, proto.Clone(req).(*ateapipb.DeleteActorTemplateRequest))
	fn := c.onDeleteTemplate
	c.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return c.Server.DeleteActorTemplate(ctx, req)
}

func (c *pullHookControl) ListWorkers(ctx context.Context, req *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error) {
	c.mu.Lock()
	c.listWorkerCalls++
	fn := c.onListWorkers
	c.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return c.Server.ListWorkers(ctx, req)
}

func (c *pullHookControl) CreateActor(ctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
	c.mu.Lock()
	fn := c.onCreateActor
	c.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return c.Server.CreateActor(ctx, req)
}

func (c *pullHookControl) ResumeActor(ctx context.Context, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error) {
	c.mu.Lock()
	fn := c.onResumeActor
	c.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return c.Server.ResumeActor(ctx, req)
}

func (c *pullHookControl) GetActor(ctx context.Context, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error) {
	c.mu.Lock()
	fn := c.onGetActor
	c.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return c.Server.GetActor(ctx, req)
}

func (c *pullHookControl) DeleteActor(ctx context.Context, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
	c.mu.Lock()
	fn := c.onDeleteActor
	c.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return c.Server.DeleteActor(ctx, req)
}

func (c *pullHookControl) lastCreatedTemplate() *ateapipb.ActorTemplate {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.createdTemplates) == 0 {
		return nil
	}
	return c.createdTemplates[len(c.createdTemplates)-1]
}

func (c *pullHookControl) deletedTemplateRequests() []*ateapipb.DeleteActorTemplateRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*ateapipb.DeleteActorTemplateRequest, len(c.deletedTemplateReq))
	copy(out, c.deletedTemplateReq)
	return out
}

func newPullCheckEnv(t *testing.T, control *pullHookControl) (ateenvv1alpha.EnvironmentServiceClient, *apiservice.Server) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cs := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{propCert(t)}})))
	ateapipb.RegisterControlServer(cs, control)
	go cs.Serve(lis)
	t.Cleanup(cs.Stop)

	ateClient, err := ate.New(ate.Options{ControlAddr: lis.Addr().String(), SkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ateClient.Close() })

	srv := apiservice.New(ateClient, "127.0.0.1:1", "")
	t.Cleanup(srv.Close)

	es := grpc.NewServer()
	srv.Register(es)
	elis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go es.Serve(elis)
	t.Cleanup(es.Stop)

	conn, err := grpc.NewClient(elis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return ateenvv1alpha.NewEnvironmentServiceClient(conn), srv
}

func seedPullBase(control *fakecontrol.Server) {
	control.BornSuspended = true
	control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
	control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-2", d0Labels, 8))
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:       &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default-template"},
		WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
		Containers: []*ateapipb.Container{{
			Name:    "guest",
			Image:   testGuestImage,
			Command: []string{"/ko-app/ate-env-guest"},
		}},
		SnapshotConfig: &ateapipb.SnapshotConfig{
			PreferredFidelity: ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		},
		Resources: &ateapipb.ResourceRequirements{Limits: &ateapipb.Resources{CpuMillicores: 1000, MemoryBytes: 2 << 30}},
	})
}

// TestAE34CheckImagePullValidation verifies AE-34 input validation runs before
// any control-plane call (even without -authz-policy-file).
func TestAE34CheckImagePullValidation(t *testing.T) {
	control := newPullHookControl()
	seedPullBase(control.Server)
	client, _ := newPullCheckEnv(t, control)
	ctx := context.Background()
	bareDigest := "@sha256:" + strings.Repeat("a", 64)

	cases := map[string]*ateenvv1alpha.CheckImagePullRequest{
		"empty rootfs_image":      {},
		"bare @sha256":            {RootfsImage: bareDigest},
		"whitespace before @":     {RootfsImage: "   " + bareDigest},
		"tag without digest":      {RootfsImage: "docker.io/library/python:3.11"},
		"short digest":            {RootfsImage: "docker.io/library/python@sha256:abc"},
		"sha512 digest":           {RootfsImage: "docker.io/library/python@sha512:" + strings.Repeat("a", 128)},
		"zero probe_timeout":      {RootfsImage: testRootfsImage, ProbeTimeout: durationpb.New(0)},
		"negative probe_timeout":  {RootfsImage: testRootfsImage, ProbeTimeout: durationpb.New(-time.Second)},
		"above max probe_timeout": {RootfsImage: testRootfsImage, ProbeTimeout: durationpb.New(apiservice.MaxPullProbeTimeout + time.Nanosecond)},
		"invalid duration signs":  {RootfsImage: testRootfsImage, ProbeTimeout: &durationpb.Duration{Seconds: 1, Nanos: -1}},
		"invalid duration nanos":  {RootfsImage: testRootfsImage, ProbeTimeout: &durationpb.Duration{Seconds: 1, Nanos: 1_000_000_000}},
		"overflow duration secs":  {RootfsImage: testRootfsImage, ProbeTimeout: &durationpb.Duration{Seconds: 315576000001}},
		"empty selector key":      {RootfsImage: testRootfsImage, WorkerSelector: map[string]string{"": "v"}},
		"non-DNS-label atespace":  {RootfsImage: testRootfsImage, Atespace: "Team_A"},
		"non-DNS-label tmplspace": {RootfsImage: testRootfsImage, Template: &ateenvv1alpha.Template{Atespace: "a/b"}},
		"leading hyphen atespace": {RootfsImage: testRootfsImage, Atespace: "-bad"},
	}

	for name, req := range cases {
		_, err := client.CheckImagePull(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: code = %v (%v), want InvalidArgument", name, status.Code(err), err)
		}
	}

	control.mu.Lock()
	getCalls, listCalls := control.getTemplateCalls, control.listWorkerCalls
	control.mu.Unlock()
	_, tmplCreates := control.TemplateCalls()
	if getCalls != 0 || listCalls != 0 || tmplCreates != 0 || control.Creates() != 0 {
		t.Errorf("invalid requests made control-plane calls: getTemplate=%d listWorkers=%d createTemplate=%d createActor=%d",
			getCalls, listCalls, tmplCreates, control.Creates())
	}

	// MaxPullProbeTimeout itself is accepted.
	resp, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage:  testRootfsImage,
		ProbeTimeout: durationpb.New(apiservice.MaxPullProbeTimeout),
	})
	if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
		t.Errorf("MaxPullProbeTimeout boundary: resp=%v err=%v, want OK", resp, err)
	}
}

// TestAE34CheckImagePullSetupErrors verifies AE-34 error mapping for setup and
// control-plane auth failures.
func TestAE34CheckImagePullSetupErrors(t *testing.T) {
	apiservice.SetWarmTimings(t, time.Millisecond, 5*time.Millisecond, 5*time.Second)
	ctx := context.Background()

	t.Run("missing base template", func(t *testing.T) {
		control := newPullHookControl()
		client, _ := newPullCheckEnv(t, control)
		_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("missing base template: err = %v, want FailedPrecondition", err)
		}
	})

	t.Run("selector conflict", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		client, _ := newPullCheckEnv(t, control)
		_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:    testRootfsImage,
			WorkerSelector: map[string]string{"workload": "other"},
		})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("selector conflict: err = %v, want FailedPrecondition", err)
		}
	})

	t.Run("zero matching active workers", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		client, _ := newPullCheckEnv(t, control)
		_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:    testRootfsImage,
			WorkerSelector: map[string]string{"ate-env/domain": "d9"},
		})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("zero matching workers: err = %v, want FailedPrecondition", err)
		}
	})

	t.Run("DeriveImageTemplate failure", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.AddTemplate(&ateapipb.ActorTemplate{
			Metadata: &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "broken-base"},
			// No containers -> DeriveImageTemplate error.
		})
		client, _ := newPullCheckEnv(t, control)
		_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage: testRootfsImage,
			Template:    &ateenvv1alpha.Template{Name: "broken-base"},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("DeriveImageTemplate failure: err = %v, want InvalidArgument", err)
		}
	})

	t.Run("GetActorTemplate non-NotFound error propagates", func(t *testing.T) {
		for _, code := range []codes.Code{codes.PermissionDenied, codes.Unauthenticated, codes.Unavailable} {
			control := newPullHookControl()
			control.onGetTemplate = func(context.Context, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(code, "injected get template failure"), true
			}
			client, _ := newPullCheckEnv(t, control)
			_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			if status.Code(err) != code {
				t.Errorf("GetActorTemplate %v: got %v (%v)", code, status.Code(err), err)
			}
		}
	})

	t.Run("CreateActorTemplate error propagates", func(t *testing.T) {
		for _, code := range []codes.Code{codes.PermissionDenied, codes.Unauthenticated, codes.Internal, codes.InvalidArgument, codes.FailedPrecondition} {
			control := newPullHookControl()
			seedPullBase(control.Server)
			control.onCreateTemplate = func(context.Context, *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(code, "injected create template failure"), true
			}
			client, srv := newPullCheckEnv(t, control)
			_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			if status.Code(err) != code {
				t.Errorf("CreateActorTemplate %v: got %v (%v)", code, status.Code(err), err)
			}
			if srv.WarmProbesInFlight() != 0 {
				t.Errorf("CreateActorTemplate %v leaked warm slot: %d", code, srv.WarmProbesInFlight())
			}
		}
	})

	t.Run("ListWorkers non-PermissionDenied error propagates", func(t *testing.T) {
		for _, code := range []codes.Code{codes.Unauthenticated, codes.Unavailable, codes.InvalidArgument, codes.FailedPrecondition} {
			control := newPullHookControl()
			seedPullBase(control.Server)
			control.onListWorkers = func(context.Context, *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool) {
				return nil, status.Error(code, "injected list workers failure"), true
			}
			client, _ := newPullCheckEnv(t, control)
			_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			if status.Code(err) != code {
				t.Errorf("ListWorkers %v: got %v (%v)", code, status.Code(err), err)
			}
		}
	})

	t.Run("ateapi auth errors on CreateActor, Resume, and GetActor propagate and clean up", func(t *testing.T) {
		for _, code := range []codes.Code{codes.PermissionDenied, codes.Unauthenticated} {
			control := newPullHookControl()
			seedPullBase(control.Server)
			control.FailCreates(1, code, "ateapi denied create")
			client, srv := newPullCheckEnv(t, control)
			_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			if status.Code(err) != code {
				t.Errorf("CreateActor %v: got %v (%v)", code, status.Code(err), err)
			}
			if control.TemplateCount() != 1 || control.ActorCount() != 0 || srv.WarmProbesInFlight() != 0 {
				t.Errorf("CreateActor %v left resources: templates=%d actors=%d slots=%d",
					code, control.TemplateCount(), control.ActorCount(), srv.WarmProbesInFlight())
			}

			control = newPullHookControl()
			seedPullBase(control.Server)
			control.FailResumes(1, code, "ateapi denied resume")
			client, srv = newPullCheckEnv(t, control)
			_, err = client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			if status.Code(err) != code {
				t.Errorf("ResumeActor %v: got %v (%v)", code, status.Code(err), err)
			}
			if control.TemplateCount() != 1 || control.ActorCount() != 0 || srv.WarmProbesInFlight() != 0 {
				t.Errorf("ResumeActor %v left resources: templates=%d actors=%d slots=%d",
					code, control.TemplateCount(), control.ActorCount(), srv.WarmProbesInFlight())
			}

			// GetActor inside Resume-failure crash.message read.
			control = newPullHookControl()
			seedPullBase(control.Server)
			control.onResumeActor = func(context.Context, *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
				return nil, status.Error(codes.Internal, "actor crashed during resume"), true
			}
			control.onGetActor = func(context.Context, *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
				return nil, status.Error(code, "ateapi denied get"), true
			}
			client, srv = newPullCheckEnv(t, control)
			_, err = client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			if status.Code(err) != code {
				t.Errorf("GetActor (crash fallback) %v: got %v (%v)", code, status.Code(err), err)
			}
			if control.TemplateCount() != 1 || control.ActorCount() != 0 || srv.WarmProbesInFlight() != 0 {
				t.Errorf("GetActor (crash fallback) %v left resources: templates=%d actors=%d slots=%d",
					code, control.TemplateCount(), control.ActorCount(), srv.WarmProbesInFlight())
			}

			// GetActor inside waitRunning must fail fast and propagate (never stall until probe_timeout).
			control = newPullHookControl()
			seedPullBase(control.Server)
			control.PendingGets = 2
			control.onGetActor = func(context.Context, *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
				return nil, status.Error(code, "ateapi denied waitRunning get"), true
			}
			client, srv = newPullCheckEnv(t, control)
			start := time.Now()
			_, err = client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
				RootfsImage:  testRootfsImage,
				ProbeTimeout: durationpb.New(30 * time.Second),
			})
			if status.Code(err) != code {
				t.Errorf("GetActor (waitRunning) %v: got %v (%v)", code, status.Code(err), err)
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Errorf("GetActor (waitRunning) %v stalled for %v, want fast fail", code, elapsed)
			}
			if control.TemplateCount() != 1 || control.ActorCount() != 0 || srv.WarmProbesInFlight() != 0 {
				t.Errorf("GetActor (waitRunning) %v left resources: templates=%d actors=%d slots=%d",
					code, control.TemplateCount(), control.ActorCount(), srv.WarmProbesInFlight())
			}
		}
	})
}

// TestAE35CheckImagePullOK verifies the happy path, random pull-probe-<16 hex>
// naming, waitRunning on non-RUNNING or empty-node Resume, and base preservation.
func TestAE35CheckImagePullOK(t *testing.T) {
	control := newPullHookControl()
	seedPullBase(control.Server)
	baseBefore := control.Template("ate-env", "default-template")
	control.PendingGets = 2 // Resume returns RESUMING -> waitRunning polls to RUNNING.
	client, srv := newPullCheckEnv(t, control)

	resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage:    testRootfsImage,
		WorkerSelector: map[string]string{"ate-env/domain": "d0"},
	})
	if err != nil {
		t.Fatalf("CheckImagePull: %v", err)
	}
	if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
		t.Errorf("status = %v, want OK", resp.GetStatus())
	}
	if resp.GetDetail() != "" {
		t.Errorf("detail = %q, want empty on OK", resp.GetDetail())
	}
	if resp.GetNode() != "node-d0-1" {
		t.Errorf("node = %q, want node-d0-1", resp.GetNode())
	}
	if resp.GetDuration().AsDuration() <= 0 {
		t.Errorf("duration = %v, want > 0", resp.GetDuration().AsDuration())
	}
	if resp.GetUndeletedActor() != "" || resp.GetUndeletedTemplate() != "" {
		t.Errorf("leftovers = actor:%q template:%q, want empty", resp.GetUndeletedActor(), resp.GetUndeletedTemplate())
	}

	tmpl := control.lastCreatedTemplate()
	created := control.Created()
	if tmpl == nil || len(created) != 1 {
		t.Fatalf("created templates=%v actors=%v, want 1 each", tmpl, created)
	}
	probeName := tmpl.GetMetadata().GetName()
	if !pullProbeNamePattern.MatchString(probeName) || len(probeName) != 27 {
		t.Errorf("probe name = %q, want pull-probe-<16 hex> (27 chars)", probeName)
	}
	if created[0].GetMetadata().GetName() != probeName || created[0].GetActorTemplate().GetName() != probeName {
		t.Errorf("actor name/template = %s/%s, want shared %s", created[0].GetMetadata().GetName(), created[0].GetActorTemplate().GetName(), probeName)
	}
	if gotSel := created[0].GetWorkerSelector().GetMatchLabels(); len(gotSel) != 1 || gotSel["ate-env/domain"] != "d0" {
		t.Errorf("actor worker_selector = %v, want {ate-env/domain: d0}", gotSel)
	}
	if tmpl.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() != ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
		t.Errorf("golden mode = %v, want DISABLED", tmpl.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode())
	}
	if control.Gets() < 2 {
		t.Errorf("GetActor calls = %d, want waitRunning to have polled at least twice", control.Gets())
	}
	if control.ActorCount() != 0 || control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
		t.Errorf("post-call state: actors=%d templates=%d slots=%d, want 0/1/0", control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
	}
	if !proto.Equal(control.Template("ate-env", "default-template"), baseBefore) {
		t.Errorf("base template was modified")
	}

	// Resume returning RUNNING with empty node also falls through to waitRunning.
	control.PendingGets = 0
	getsBefore := control.Gets()
	control.onResumeActor = func(ctx context.Context, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
		res, err := control.Server.ResumeActor(ctx, req)
		if err != nil {
			return nil, err, true
		}
		res.Actor.Status.AssignedNode = ""
		res.Actor.Status.WorkerAssignment = nil
		return res, nil, true
	}
	resp, err = client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage:    testRootfsImage,
		WorkerSelector: map[string]string{"ate-env/domain": "d0"},
	})
	if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK || resp.GetNode() == "" {
		t.Fatalf("empty-node Resume: resp=%v err=%v, want OK with node from waitRunning", resp, err)
	}
	if control.Gets() <= getsBefore {
		t.Errorf("waitRunning did not poll when Resume returned RUNNING with empty node")
	}

	// Base template near 63-char limit still succeeds with pull-probe-<16 hex> (27 chars),
	// whereas <base>-<digest12> would exceed 63 characters.
	control.onResumeActor = nil
	longBase := "base-" + strings.Repeat("a", 55) // 60 chars
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:       &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: longBase},
		WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
		Containers:     []*ateapipb.Container{{Name: "guest", Image: testGuestImage, Command: []string{"/ko-app/ate-env-guest"}}},
	})
	resp, err = client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage: testRootfsImage,
		Template:    &ateenvv1alpha.Template{Name: longBase},
	})
	if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
		t.Fatalf("60-char base template: resp=%v err=%v, want OK", resp, err)
	}
	if gotName := control.lastCreatedTemplate().GetMetadata().GetName(); !pullProbeNamePattern.MatchString(gotName) || len(gotName) != 27 {
		t.Errorf("60-char base probe name = %q, want 27-char pull-probe-<16 hex>", gotName)
	}
}

// TestAE35CheckImagePullRetriesTemplateNotFound verifies warmRetry retries
// FailedPrecondition "actor template not found", Unavailable, and treats
// AlreadyExists after a cut-off CreateActor attempt as created.
func TestAE35CheckImagePullRetriesTemplateNotFound(t *testing.T) {
	apiservice.SetWarmTimings(t, time.Millisecond, 5*time.Millisecond, 5*time.Second)
	apiservice.SetWarmLateCreateSettle(t, 20*time.Millisecond)

	control := newPullHookControl()
	seedPullBase(control.Server)
	control.FailCreates(2, codes.FailedPrecondition, "actor template not found; ObjectRef: ate-env/pull-probe")
	control.FailResumes(1, codes.Unavailable, "api server restarting")
	client, _ := newPullCheckEnv(t, control)

	resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage: testRootfsImage,
	})
	if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
		t.Fatalf("retry template not found: resp=%v err=%v, want OK", resp, err)
	}
	if control.Creates() != 3 || control.Resumes() != 2 {
		t.Errorf("creates=%d resumes=%d, want 3 and 2", control.Creates(), control.Resumes())
	}

	// Cut-off CreateActor that stored the actor -> next attempt returns AlreadyExists -> treated as created.
	control = newPullHookControl()
	seedPullBase(control.Server)
	var firstCut atomic.Bool
	control.onCreateActor = func(ctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
		if firstCut.CompareAndSwap(false, true) {
			_, _ = control.Server.CreateActor(ctx, req)
			return nil, status.Error(codes.Unavailable, "graceful_stop after commit"), true
		}
		return nil, nil, false
	}
	client, _ = newPullCheckEnv(t, control)
	resp, err = client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage: testRootfsImage,
	})
	if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
		t.Fatalf("cut-off CreateActor -> AlreadyExists: resp=%v err=%v, want OK", resp, err)
	}
	if control.ActorCount() != 0 || control.TemplateCount() != 1 {
		t.Errorf("leftover after cut-off create: actors=%d templates=%d", control.ActorCount(), control.TemplateCount())
	}
}

// TestAE35CheckImagePullLeavesNoDerivedTemplateOrEgressPolicy verifies that
// CheckImagePull never creates <base>-<digest12> and writes no egress policy
// even when Server.DefaultEgressPolicy is configured.
func TestAE35CheckImagePullLeavesNoDerivedTemplateOrEgressPolicy(t *testing.T) {
	control := newPullHookControl()
	seedPullBase(control.Server)
	client, srv := newPullCheckEnv(t, control)
	srv.DefaultEgressPolicy = &ateenvv1alpha.EgressPolicy{
		Rules: []*ateenvv1alpha.EgressRule{{
			Protocol: &ateenvv1alpha.EgressRule_Https{Https: &ateenvv1alpha.HttpsRule{Hostnames: []string{"pypi.org"}}},
		}},
	}

	resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage: testRootfsImage,
	})
	if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
		t.Fatalf("CheckImagePull: resp=%v err=%v, want OK", resp, err)
	}
	if control.EgressPolicyCalls() != 0 {
		t.Errorf("EgressPolicyCalls = %d, want 0 (CheckImagePull must omit default egress policy)", control.EgressPolicyCalls())
	}
	if tmpl := control.Template("ate-env", testDerivedTemplate); tmpl != nil {
		t.Errorf("derived template %s was created: %v", testDerivedTemplate, tmpl)
	}
	if control.TemplateCount() != 1 {
		t.Errorf("TemplateCount = %d, want 1 (base only)", control.TemplateCount())
	}
}

// TestAE35CheckImagePullUnspecifiedFidelityAndGoldenEgressPolicy verifies that
// the ephemeral template sets GOLDEN_SNAPSHOT_MODE_DISABLED, defaults
// UNSPECIFIED PreferredFidelity (including nil SnapshotConfig) to MEMORY while
// preserving explicit fidelity, and clears GoldenEgressPolicy.
func TestAE35CheckImagePullUnspecifiedFidelityAndGoldenEgressPolicy(t *testing.T) {
	control := newPullHookControl()
	control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
	goldenPolicy := &ateapipb.EgressPolicyTemplate{
		Rules: []*ateapipb.EgressRule{{
			Https: &ateapipb.HttpsRule{Hostnames: []string{"pkg.dev"}},
		}},
	}
	mkBase := func(name string, snap *ateapipb.SnapshotConfig) *ateapipb.ActorTemplate {
		return &ateapipb.ActorTemplate{
			Metadata:           &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: name},
			WorkerSelector:     &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
			Containers:         []*ateapipb.Container{{Name: "guest", Image: testGuestImage}},
			SnapshotConfig:     snap,
			GoldenEgressPolicy: goldenPolicy,
		}
	}
	control.AddTemplate(mkBase("nil-snap", nil))
	control.AddTemplate(mkBase("unspec-snap", &ateapipb.SnapshotConfig{
		StorageLocation:      "gs://bucket/prefix",
		PreferredFidelity:    ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED,
		GoldenSnapshotConfig: &ateapipb.GoldenSnapshotConfig{Mode: ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED},
	}))
	control.AddTemplate(mkBase("rootfs-snap", &ateapipb.SnapshotConfig{
		PreferredFidelity:    ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		GoldenSnapshotConfig: &ateapipb.GoldenSnapshotConfig{Mode: ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED},
	}))
	client, _ := newPullCheckEnv(t, control)

	for _, tc := range []struct {
		base         string
		wantFidelity ateapipb.SnapshotFidelity
	}{
		{"nil-snap", ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY},
		{"unspec-snap", ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY},
		{"rootfs-snap", ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS},
	} {
		before := control.Template("ate-env", tc.base)
		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage: testRootfsImage,
			Template:    &ateenvv1alpha.Template{Name: tc.base},
		})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
			t.Fatalf("%s: resp=%v err=%v, want OK", tc.base, resp, err)
		}
		got := control.lastCreatedTemplate()
		if got.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() != ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
			t.Errorf("%s: golden mode = %v, want DISABLED", tc.base, got.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode())
		}
		if got.GetSnapshotConfig().GetPreferredFidelity() != tc.wantFidelity {
			t.Errorf("%s: preferred_fidelity = %v, want %v", tc.base, got.GetSnapshotConfig().GetPreferredFidelity(), tc.wantFidelity)
		}
		if got.GetGoldenEgressPolicy() != nil {
			t.Errorf("%s: golden_egress_policy = %v, want nil", tc.base, got.GetGoldenEgressPolicy())
		}
		if !proto.Equal(control.Template("ate-env", tc.base), before) {
			t.Errorf("%s: base template was mutated", tc.base)
		}
	}
}

// TestAE35CheckImagePullWithoutGlobalViewerRole verifies that ListWorkers
// PermissionDenied falls back to capNodes = 1 and still runs the probe.
func TestAE35CheckImagePullWithoutGlobalViewerRole(t *testing.T) {
	control := newPullHookControl()
	seedPullBase(control.Server)
	control.DenyListWorkers = true
	client, srv := newPullCheckEnv(t, control)
	srv.WarmMaxProbesPerNode = 1

	resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage: testRootfsImage,
	})
	if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK || resp.GetNode() == "" {
		t.Fatalf("without global viewer role: resp=%v err=%v, want OK with node", resp, err)
	}

	// Verify the fallback capNodes = 1 bounds concurrent probes to 1 * WarmMaxProbesPerNode (1),
	// even across distinct caller-supplied worker_selector values, and keeps warmSlotRegistry bounded.
	started := make(chan struct{})
	release := make(chan struct{})
	var first atomic.Bool
	control.onResumeActor = func(ctx context.Context, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
		if first.CompareAndSwap(false, true) {
			close(started)
			<-release
		}
		return nil, nil, false
	}
	done1 := make(chan error, 1)
	go func() {
		_, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:    testRootfsImage,
			WorkerSelector: map[string]string{"ate-env/domain": "d0"},
		})
		done1 <- err
	}()
	<-started

	// Second call with a DIFFERENT worker_selector still shares the base template's
	// warmSlots key and times out waiting for the 1-slot cap without creating a template.
	_, createsBefore := control.TemplateCalls()
	resp2, err2 := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage:    testRootfsImage,
		WorkerSelector: map[string]string{"ate-env/domain": "d1"},
		ProbeTimeout:   durationpb.New(50 * time.Millisecond),
	})
	if err2 != nil || resp2.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR {
		t.Errorf("second call with distinct selector under capNodes=1: resp=%v err=%v, want PULL_CHECK_STATUS_ERROR", resp2, err2)
	}
	_, createsAfter := control.TemplateCalls()
	if createsAfter != createsBefore {
		t.Errorf("waiting call with distinct selector created a template (%d -> %d)", createsBefore, createsAfter)
	}
	if control.MaxActors() != 1 {
		t.Errorf("MaxActors = %d, want 1 under capNodes=1 across selectors", control.MaxActors())
	}
	if got := srv.WarmSlotRegistryLen(); got != 1 {
		t.Errorf("WarmSlotRegistryLen = %d, want 1 (caller selectors must not add slot keys)", got)
	}
	close(release)
	if err := <-done1; err != nil {
		t.Errorf("first call: %v", err)
	}
	if got := srv.WarmSlotRegistryLen(); got != 1 {
		t.Errorf("post-release WarmSlotRegistryLen = %d, want 1", got)
	}
}

// TestAE35CheckImagePullCallerCancelVsProbeTimeout verifies that probe_timeout
// returns PULL_CHECK_STATUS_ERROR while caller cancellation or caller deadline
// returns status.FromContextError(ctx.Err()).Err() after running cleanup.
func TestAE35CheckImagePullCallerCancelVsProbeTimeout(t *testing.T) {
	apiservice.SetWarmTimings(t, time.Millisecond, 5*time.Millisecond, 5*time.Second)
	apiservice.SetWarmLateCreateSettle(t, 20*time.Millisecond)

	t.Run("probe_timeout expires with live caller context", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.onResumeActor = func(ctx context.Context, _ *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err(), true
		}
		client, srv := newPullCheckEnv(t, control)
		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:  testRootfsImage,
			ProbeTimeout: durationpb.New(80 * time.Millisecond),
		})
		if err != nil {
			t.Fatalf("probe_timeout: err = %v, want nil with PULL_CHECK_STATUS_ERROR", err)
		}
		if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR || resp.GetDetail() == "" {
			t.Errorf("probe_timeout: resp = %v, want ERROR with detail", resp)
		}
		if control.ActorCount() != 0 || control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("leftovers after probe_timeout: actors=%d templates=%d slots=%d",
				control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
		}
	})

	t.Run("caller cancel ends first and still cleans up", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		inResume := make(chan struct{})
		control.onResumeActor = func(ctx context.Context, _ *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
			close(inResume)
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err(), true
		}
		client, srv := newPullCheckEnv(t, control)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
				RootfsImage:  testRootfsImage,
				ProbeTimeout: durationpb.New(30 * time.Second),
			})
			done <- err
		}()
		<-inResume
		cancel()
		err := <-done
		if status.Code(err) != codes.Canceled {
			t.Errorf("caller cancel: err = %v, want Canceled", err)
		}
		for deadline := time.Now().Add(5 * time.Second); srv.WarmProbesInFlight() > 0 || control.ActorCount() > 0 || control.TemplateCount() > 1; {
			if time.Now().After(deadline) {
				t.Fatalf("cleanup did not finish after cancel: actors=%d templates=%d slots=%d",
					control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
			}
			time.Sleep(5 * time.Millisecond)
		}
	})

	t.Run("caller deadline ends first and still cleans up", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.onResumeActor = func(ctx context.Context, _ *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err(), true
		}
		client, srv := newPullCheckEnv(t, control)
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:  testRootfsImage,
			ProbeTimeout: durationpb.New(30 * time.Second),
		})
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("caller deadline: err = %v, want DeadlineExceeded", err)
		}
		for deadline := time.Now().Add(5 * time.Second); srv.WarmProbesInFlight() > 0 || control.ActorCount() > 0 || control.TemplateCount() > 1; {
			if time.Now().After(deadline) {
				t.Fatalf("cleanup did not finish after caller deadline: actors=%d templates=%d slots=%d",
					control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
			}
			time.Sleep(5 * time.Millisecond)
		}
	})

	t.Run("probe_timeout expires during CreateActor and waitRunning", func(t *testing.T) {
		// During CreateActor.
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.onCreateActor = func(ctx context.Context, _ *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err(), true
		}
		client, srv := newPullCheckEnv(t, control)
		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:  testRootfsImage,
			ProbeTimeout: durationpb.New(60 * time.Millisecond),
		})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR {
			t.Fatalf("CreateActor probe_timeout: resp=%v err=%v, want PULL_CHECK_STATUS_ERROR", resp, err)
		}
		if control.ActorCount() != 0 || control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("CreateActor timeout leftovers: actors=%d templates=%d slots=%d",
				control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
		}

		// During waitRunning.
		control = newPullHookControl()
		seedPullBase(control.Server)
		control.PendingGets = 100
		client, srv = newPullCheckEnv(t, control)
		resp, err = client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:  testRootfsImage,
			ProbeTimeout: durationpb.New(60 * time.Millisecond),
		})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR {
			t.Fatalf("waitRunning probe_timeout: resp=%v err=%v, want PULL_CHECK_STATUS_ERROR", resp, err)
		}
		if control.ActorCount() != 0 || control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("waitRunning timeout leftovers: actors=%d templates=%d slots=%d",
				control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
		}
	})

	t.Run("caller cancel while blocked in slots.acquire returns Canceled", func(t *testing.T) {
		control := newPullHookControl()
		control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
		control.AddTemplate(&ateapipb.ActorTemplate{
			Metadata:       &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default-template"},
			WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
			Containers:     []*ateapipb.Container{{Name: "guest", Image: testGuestImage}},
		})
		started := make(chan struct{})
		release := make(chan struct{})
		var first atomic.Bool
		control.onResumeActor = func(_ context.Context, _ *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
			if first.CompareAndSwap(false, true) {
				close(started)
				<-release
			}
			return nil, nil, false
		}
		client, srv := newPullCheckEnv(t, control)
		srv.WarmMaxProbesPerNode = 1
		done1 := make(chan error, 1)
		go func() {
			_, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			done1 <- err
		}()
		<-started
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := client.CheckImagePull(ctx, &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:  testRootfsImage,
			ProbeTimeout: durationpb.New(30 * time.Second),
		})
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("caller cancel in slots.acquire: err = %v, want DeadlineExceeded", err)
		}
		close(release)
		if err1 := <-done1; err1 != nil {
			t.Errorf("first call: %v", err1)
		}
		if srv.WarmProbesInFlight() != 0 {
			t.Errorf("leaked warm slot: %d", srv.WarmProbesInFlight())
		}
	})
}

// TestAE44CheckImagePullClassification verifies AE-44 classification rules,
// precedence, case sensitivity, crash.message Get fallback, CreateActor and
// ateapi auth exclusions, and 4,096-byte UTF-8 boundary truncation.
func TestAE44CheckImagePullClassification(t *testing.T) {
	apiservice.SetWarmTimings(t, time.Millisecond, 5*time.Millisecond, 5*time.Second)

	cases := []struct {
		name string
		msg  string
		want ateenvv1alpha.PullCheckStatus
	}{
		{"UNAUTHORIZED", "pull failed: UNAUTHORIZED: authentication required", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"DENIED", "pull failed: DENIED: requested access to the resource is denied", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"downloadArtifacts", "artifactregistry.repositories.downloadArtifacts denied", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"status code 401", "GET https://reg/v2: unexpected status code 401 Unauthorized", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"status code 403", "GET https://reg/v2: unexpected status code 403 Forbidden", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"HTTP 401", "registry returned HTTP 401 Unauthorized", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"HTTP 403", "registry returned HTTP 403 Forbidden", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"MANIFEST_UNKNOWN", "pull failed: MANIFEST_UNKNOWN: manifest unknown", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_NOT_FOUND},
		{"NAME_UNKNOWN", "pull failed: NAME_UNKNOWN: repository name not known", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_NOT_FOUND},
		{"status code 404", "GET https://reg/v2: unexpected status code 404 Not Found", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_NOT_FOUND},
		{"HTTP 404", "registry returned HTTP 404 Not Found", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_NOT_FOUND},
		{"DENIED beats NOT_FOUND", "UNAUTHORIZED: manifest lookup failed with MANIFEST_UNKNOWN and HTTP 404", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"downloadArtifacts beats 404", "HTTP 404 after artifactregistry.repositories.downloadArtifacts", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED},
		{"lowercase unauthorized is ERROR", "unauthorized local socket error", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
		{"lowercase denied is ERROR", "permission denied opening /tmp/foo", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
		{"lowercase manifest_unknown is ERROR", "manifest_unknown in app log", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
		{"lowercase name_unknown is ERROR", "name_unknown in app log", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
		{"status code 4010 is ERROR", "unexpected status code 4010", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
		{"HTTP 4041 is ERROR", "HTTP 4041 custom error", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
		{"myhttp 403 is ERROR", "myhttp 403 unrelated token", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
		{"HTTP 500 is ERROR", "unexpected status code 500 Internal Server Error", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
		{"generic crash is ERROR", "container exited with status 1", ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR},
	}

	control := newPullHookControl()
	seedPullBase(control.Server)
	client, _ := newPullCheckEnv(t, control)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			control.CrashResumes(1, tc.msg)
			resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			if err != nil {
				t.Fatalf("CheckImagePull: %v", err)
			}
			if resp.GetStatus() != tc.want {
				t.Errorf("msg %q: status = %v, want %v (detail=%q)", tc.msg, resp.GetStatus(), tc.want, resp.GetDetail())
			}
			if resp.GetStatus() == ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_UNSPECIFIED {
				t.Errorf("status must never be UNSPECIFIED")
			}
			if !strings.Contains(resp.GetDetail(), tc.msg) {
				t.Errorf("detail = %q, want it to include %q", resp.GetDetail(), tc.msg)
			}
		})
	}

	t.Run("crash.message read via Get on non-timeout Resume failure", func(t *testing.T) {
		c := newPullHookControl()
		seedPullBase(c.Server)
		c.onResumeActor = func(_ context.Context, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
			c.Crash(req.GetActor().GetName(), "artifactregistry.repositories.downloadArtifacts denied")
			return nil, status.Error(codes.Internal, "actor crashed during resume"), true
		}
		cl, _ := newPullCheckEnv(t, c)
		resp, err := cl.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil {
			t.Fatalf("CheckImagePull: %v", err)
		}
		if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED {
			t.Errorf("status = %v, want DENIED from crash.message (detail=%q)", resp.GetStatus(), resp.GetDetail())
		}
		if !strings.Contains(resp.GetDetail(), "downloadArtifacts") {
			t.Errorf("detail = %q, want crash.message included", resp.GetDetail())
		}
	})

	t.Run("waitRunning crash classified and preserves placed node", func(t *testing.T) {
		c := newPullHookControl()
		seedPullBase(c.Server)
		c.PendingGets = 1
		c.onGetActor = func(_ context.Context, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error, bool) {
			c.Crash(req.GetActor().GetName(), "MANIFEST_UNKNOWN: digest not found")
			return nil, nil, false
		}
		cl, _ := newPullCheckEnv(t, c)
		resp, err := cl.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil {
			t.Fatalf("CheckImagePull: %v", err)
		}
		if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_NOT_FOUND {
			t.Errorf("waitRunning crash: status = %v, want NOT_FOUND (detail=%q)", resp.GetStatus(), resp.GetDetail())
		}
		if resp.GetNode() == "" {
			t.Errorf("waitRunning crash: node = %q, want placed node preserved", resp.GetNode())
		}
	})

	t.Run("CreateActor failure never classified as DENIED or NOT_FOUND", func(t *testing.T) {
		c := newPullHookControl()
		seedPullBase(c.Server)
		c.FailCreates(1, codes.Internal, "UNAUTHORIZED: MANIFEST_UNKNOWN: HTTP 403")
		cl, _ := newPullCheckEnv(t, c)
		resp, err := cl.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil {
			t.Fatalf("CheckImagePull: %v", err)
		}
		if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR {
			t.Errorf("CreateActor error: status = %v, want ERROR (never classified)", resp.GetStatus())
		}
	})

	t.Run("ateapi PermissionDenied and Unauthenticated never classified as DENIED", func(t *testing.T) {
		for _, code := range []codes.Code{codes.PermissionDenied, codes.Unauthenticated} {
			c := newPullHookControl()
			seedPullBase(c.Server)
			c.FailResumes(1, code, "UNAUTHORIZED: HTTP 403")
			cl, _ := newPullCheckEnv(t, c)
			_, err := cl.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			if status.Code(err) != code {
				t.Errorf("ateapi %v on Resume: got %v (%v), want gRPC %v", code, status.Code(err), err, code)
			}
		}
	})

	t.Run("detail truncated to 4096 bytes on valid UTF-8 boundary", func(t *testing.T) {
		// Fill with 3-byte (€) and 4-byte (🚀) runes straddling 4,096 bytes,
		// with UNAUTHORIZED past byte 4,096 to verify classification uses full text.
		longMsg := strings.Repeat("€", 1500) + "🚀" + " UNAUTHORIZED"
		control.CrashResumes(1, longMsg)
		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil {
			t.Fatalf("CheckImagePull: %v", err)
		}
		if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED {
			t.Errorf("status = %v, want DENIED", resp.GetStatus())
		}
		if len(resp.GetDetail()) > 4096 {
			t.Errorf("len(detail) = %d, want <= 4096", len(resp.GetDetail()))
		}
		if len(resp.GetDetail()) < 4090 {
			t.Errorf("len(detail) = %d, unexpectedly short truncation", len(resp.GetDetail()))
		}
		if !utf8.ValidString(resp.GetDetail()) {
			t.Errorf("truncated detail is not valid UTF-8")
		}
	})
}

// TestAE36CheckImagePullCleansUpOnSuccessFailureAndCancel verifies AE-36:
// cleanup runs under one shared detached warmDeleteTimeout budget, deletes
// template by UID (retrying Aborted/Unavailable/ResourceExhausted and treating
// NotFound as deleted), skips actor deletion on definitive CreateActor refusal,
// never calls sweepWarmProbes, and releases the warmSlots slot.
func TestAE36CheckImagePullCleansUpOnSuccessFailureAndCancel(t *testing.T) {
	apiservice.SetWarmTimings(t, time.Millisecond, 5*time.Millisecond, 5*time.Second)

	t.Run("success deletes actor and template by UID without sweepWarmProbes", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		var capturedUID string
		control.onCreateTemplate = func(ctx context.Context, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			created, err := control.Server.CreateActorTemplate(ctx, req)
			if err == nil {
				capturedUID = created.GetMetadata().GetUid()
			}
			return created, err, true
		}
		client, srv := newPullCheckEnv(t, control)
		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
			t.Fatalf("resp=%v err=%v", resp, err)
		}
		if control.ActorCount() != 0 || control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("leftovers: actors=%d templates=%d slots=%d", control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
		}
		if control.ListCalls() != 0 {
			t.Errorf("ListActors calls = %d, want 0 (sweepWarmProbes must not be called)", control.ListCalls())
		}
		delReqs := control.deletedTemplateRequests()
		if len(delReqs) != 1 || delReqs[0].GetOptions().GetUid() != capturedUID || capturedUID == "" {
			t.Errorf("DeleteActorTemplate requests = %v, want 1 with uid %q", delReqs, capturedUID)
		}
	})

	t.Run("definitive CreateActor refusal skips actor delete and deletes template", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.FailCreates(1, codes.ResourceExhausted, "quota exceeded")
		client, srv := newPullCheckEnv(t, control)

		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR {
			t.Fatalf("resp=%v err=%v", resp, err)
		}
		if control.Deletes() != 0 {
			t.Errorf("DeleteActor calls = %d, want 0 on definitive CreateActor refusal", control.Deletes())
		}
		if control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("templates=%d slots=%d, want 1 and 0", control.TemplateCount(), srv.WarmProbesInFlight())
		}
		if resp.GetUndeletedActor() != "" || resp.GetUndeletedTemplate() != "" {
			t.Errorf("unexpected leftovers: %+v", resp)
		}
	})

	t.Run("retries transient template delete errors and treats NotFound as deleted", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.CrashResumes(1, "UNAUTHORIZED: denied")
		var attempt atomic.Int32
		control.onDeleteTemplate = func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			switch attempt.Add(1) {
			case 1:
				return nil, status.Error(codes.Aborted, "lease held"), true
			case 2:
				return nil, status.Error(codes.Unavailable, "restarting"), true
			case 3:
				return nil, status.Error(codes.ResourceExhausted, "rate limited"), true
			default:
				// Delete behind the scenes and return NotFound to prove NotFound counts as deleted.
				_, _ = control.Server.DeleteActorTemplate(ctx, req)
				return nil, status.Error(codes.NotFound, "already deleted"), true
			}
		}
		client, _ := newPullCheckEnv(t, control)
		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED {
			t.Fatalf("resp=%v err=%v", resp, err)
		}
		if resp.GetUndeletedActor() != "" || resp.GetUndeletedTemplate() != "" {
			t.Errorf("leftovers = actor:%q template:%q, want empty", resp.GetUndeletedActor(), resp.GetUndeletedTemplate())
		}
		if attempt.Load() != 4 {
			t.Errorf("DeleteActorTemplate attempts = %d, want 4", attempt.Load())
		}
	})

	t.Run("actor and template cleanup share one warmDeleteTimeout budget", func(t *testing.T) {
		const budget = 120 * time.Millisecond
		apiservice.SetWarmTimings(t, 2*time.Millisecond, 5*time.Millisecond, budget)
		control := newPullHookControl()
		seedPullBase(control.Server)
		var actorDeadline, tmplDeadline time.Time
		control.onDeleteActor = func(ctx context.Context, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error, bool) {
			actorDeadline, _ = ctx.Deadline()
			time.Sleep(40 * time.Millisecond)
			return nil, nil, false
		}
		control.onDeleteTemplate = func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			tmplDeadline, _ = ctx.Deadline()
			return nil, nil, false
		}
		client, _ := newPullCheckEnv(t, control)
		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
			t.Fatalf("resp=%v err=%v", resp, err)
		}
		if actorDeadline.IsZero() || tmplDeadline.IsZero() {
			t.Fatalf("missing cleanup deadlines: actor=%v tmpl=%v", actorDeadline, tmplDeadline)
		}
		if diff := tmplDeadline.Sub(actorDeadline); diff > 15*time.Millisecond || diff < -15*time.Millisecond {
			t.Errorf("actor deadline %v vs template deadline %v (diff %v), want one shared warmDeleteTimeout",
				actorDeadline, tmplDeadline, diff)
		}
	})

	t.Run("cut-off CreateActor runs late-create settle without sweepWarmProbes", func(t *testing.T) {
		apiservice.SetWarmTimings(t, time.Millisecond, 5*time.Millisecond, 5*time.Second)
		apiservice.SetWarmLateCreateSettle(t, 40*time.Millisecond)
		control := newPullHookControl()
		seedPullBase(control.Server)
		var capturedReq *ateapipb.CreateActorRequest
		var mu sync.Mutex
		control.onCreateActor = func(_ context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
			mu.Lock()
			capturedReq = proto.Clone(req).(*ateapipb.CreateActorRequest)
			mu.Unlock()
			return nil, status.Error(codes.Unavailable, "create cut off"), true
		}
		var delCalls atomic.Int32
		control.onDeleteActor = func(ctx context.Context, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error, bool) {
			n := delCalls.Add(1)
			if n == 1 {
				// First delete finds nothing; late commit lands before settle recheck.
				go func() {
					time.Sleep(5 * time.Millisecond)
					mu.Lock()
					creq := capturedReq
					mu.Unlock()
					if creq != nil {
						_, _ = control.Server.CreateActor(context.Background(), creq)
					}
				}()
			}
			return nil, nil, false
		}
		client, srv := newPullCheckEnv(t, control)
		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:  testRootfsImage,
			ProbeTimeout: durationpb.New(40 * time.Millisecond),
		})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR {
			t.Fatalf("cut-off CreateActor: resp=%v err=%v, want PULL_CHECK_STATUS_ERROR", resp, err)
		}
		if delCalls.Load() < 2 {
			t.Errorf("DeleteActor calls = %d, want >= 2 (late-create settle recheck)", delCalls.Load())
		}
		if control.ListCalls() != 0 {
			t.Errorf("ListActors calls = %d, want 0 (sweepWarmProbes must not be called)", control.ListCalls())
		}
		if control.ActorCount() != 0 || control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("leftovers after late-create settle: actors=%d templates=%d slots=%d",
				control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
		}
	})
}

// TestAE36CheckImagePullRecordsUndeletedResources verifies AE-36 reporting when
// actor deletion fails (keeping the template) or template deletion fails.
func TestAE36CheckImagePullRecordsUndeletedResources(t *testing.T) {
	apiservice.SetWarmTimings(t, time.Millisecond, 5*time.Millisecond, 50*time.Millisecond)

	t.Run("actor delete failure keeps template and reports both", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.KeepCrashed = true
		control.CrashResumes(1, "UNAUTHORIZED: denied")
		client, srv := newPullCheckEnv(t, control)

		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED {
			t.Fatalf("resp=%v err=%v", resp, err)
		}
		probeName := control.lastCreatedTemplate().GetMetadata().GetName()
		if resp.GetUndeletedActor() != probeName || resp.GetUndeletedTemplate() != probeName {
			t.Errorf("undeleted = (actor:%q, template:%q), want both %q",
				resp.GetUndeletedActor(), resp.GetUndeletedTemplate(), probeName)
		}
		if len(control.deletedTemplateRequests()) != 0 {
			t.Errorf("DeleteActorTemplate was called despite actor deletion failure")
		}
		if control.ActorCount() != 1 || control.TemplateCount() != 2 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("state: actors=%d templates=%d slots=%d, want 1/2/0",
				control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
		}
	})

	t.Run("template delete failure reports undeleted_template only", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.DeleteTemplateErr = status.Error(codes.FailedPrecondition, "template in use")
		client, srv := newPullCheckEnv(t, control)

		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if err != nil || resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
			t.Fatalf("resp=%v err=%v", resp, err)
		}
		probeName := control.lastCreatedTemplate().GetMetadata().GetName()
		if resp.GetUndeletedActor() != "" || resp.GetUndeletedTemplate() != probeName {
			t.Errorf("undeleted = (actor:%q, template:%q), want (\"\", %q)",
				resp.GetUndeletedActor(), resp.GetUndeletedTemplate(), probeName)
		}
		if control.ActorCount() != 0 || control.TemplateCount() != 2 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("state: actors=%d templates=%d slots=%d, want 0/2/0",
				control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
		}
	})

	t.Run("error return logs leftover actor and template names with atespace", func(t *testing.T) {
		var buf syncLogBuffer
		oldOut := log.Writer()
		log.SetOutput(&buf)
		t.Cleanup(func() { log.SetOutput(oldOut) })

		control := newPullHookControl()
		seedPullBase(control.Server)
		control.onDeleteActor = func(ctx context.Context, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error, bool) {
			return nil, status.Error(codes.FailedPrecondition, "actor stuck"), true
		}
		started := make(chan struct{})
		control.onResumeActor = func(ctx context.Context, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
			close(started)
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err(), true
		}
		client, srv := newPullCheckEnv(t, control)

		callerCtx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := client.CheckImagePull(callerCtx, &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
			errCh <- err
		}()
		<-started
		cancel()
		if err := <-errCh; status.Code(err) != codes.Canceled {
			t.Fatalf("err = %v, want Canceled", err)
		}
		waitPullSlotsReleased(t, srv)
		probeName := control.lastCreatedTemplate().GetMetadata().GetName()
		wantLine := fmt.Sprintf("in ate-env left undeleted_actor=%s undeleted_template=%s", probeName, probeName)
		if !strings.Contains(buf.String(), wantLine) {
			t.Errorf("server log missing %q:\n%s", wantLine, buf.String())
		}
	})

	t.Run("error return logs leftover template name with non-default atespace", func(t *testing.T) {
		var buf syncLogBuffer
		oldOut := log.Writer()
		log.SetOutput(&buf)
		t.Cleanup(func() { log.SetOutput(oldOut) })

		control := newPullHookControl()
		control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
		control.AddTemplate(&ateapipb.ActorTemplate{
			Metadata:       &ateapipb.ResourceMetadata{Atespace: "custom-space", Name: "default-template"},
			WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
			Containers:     []*ateapipb.Container{{Name: "guest", Image: testGuestImage}},
		})
		control.DeleteTemplateErr = status.Error(codes.FailedPrecondition, "template stuck")
		// Synchronous control-plane auth error guarantees resp == nil on return.
		control.FailResumes(1, codes.PermissionDenied, "ateapi denied resume")
		client, srv := newPullCheckEnv(t, control)

		_, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage: testRootfsImage,
			Atespace:    "custom-space",
		})
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("err = %v, want PermissionDenied", err)
		}
		waitPullSlotsReleased(t, srv)
		probeName := control.lastCreatedTemplate().GetMetadata().GetName()
		wantLine := fmt.Sprintf("in custom-space left undeleted_template=%s", probeName)
		if !strings.Contains(buf.String(), wantLine) {
			t.Errorf("server log missing %q:\n%s", wantLine, buf.String())
		}
	})
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitPullSlotsReleased(t *testing.T, srv *apiservice.Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for srv.WarmProbesInFlight() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("slots held = %d after 5s, want 0", srv.WarmProbesInFlight())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAE36CheckImagePullConcurrentCallsIsolated verifies concurrent calls use
// distinct pull-probe-<16 hex> names and never delete each other's resources.
func TestAE36CheckImagePullConcurrentCallsIsolated(t *testing.T) {
	control := newPullHookControl()
	seedPullBase(control.Server)
	client, srv := newPullCheckEnv(t, control)

	const n = 6
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
				RootfsImage: fmt.Sprintf("example.com/repo/img-%d@sha256:%064x", i, i+1),
			})
			if err != nil {
				errs <- err
				return
			}
			if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK ||
				resp.GetUndeletedActor() != "" || resp.GetUndeletedTemplate() != "" {
				errs <- fmt.Errorf("call %d: unexpected resp %v", i, resp)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	control.mu.Lock()
	seen := map[string]bool{}
	for _, tmpl := range control.createdTemplates {
		name := tmpl.GetMetadata().GetName()
		if !pullProbeNamePattern.MatchString(name) {
			t.Errorf("bad probe template name %q", name)
		}
		if seen[name] {
			t.Errorf("duplicate probe name %q across concurrent calls", name)
		}
		seen[name] = true
	}
	control.mu.Unlock()
	if len(seen) != n {
		t.Errorf("distinct probe templates = %d, want %d", len(seen), n)
	}
	if control.ActorCount() != 0 || control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
		t.Errorf("post-concurrency state: actors=%d templates=%d slots=%d, want 0/1/0",
			control.ActorCount(), control.TemplateCount(), srv.WarmProbesInFlight())
	}
}

// TestAE36CheckImagePullRespectsWarmSlots verifies CheckImagePull shares
// warmSlots on selectorKey(mergedSelector) with limit capNodes * warmMaxProbesPerNode.
func TestAE36CheckImagePullRespectsWarmSlots(t *testing.T) {
	control := newPullHookControl()
	control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:       &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default-template"},
		WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
		Containers:     []*ateapipb.Container{{Name: "guest", Image: testGuestImage}},
	})
	started := make(chan struct{})
	release := make(chan struct{})
	var first atomic.Bool
	control.onResumeActor = func(ctx context.Context, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
		if first.CompareAndSwap(false, true) {
			close(started)
			<-release
		}
		return nil, nil, false
	}
	client, srv := newPullCheckEnv(t, control)
	srv.WarmMaxProbesPerNode = 1 // 1 node * 1 probe/node = 1 slot.

	done1 := make(chan *ateenvv1alpha.CheckImagePullResponse, 1)
	err1 := make(chan error, 1)
	go func() {
		r, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:    testRootfsImage,
			WorkerSelector: map[string]string{"ate-env/domain": "d0"},
		})
		done1 <- r
		err1 <- err
	}()
	<-started

	// Second call on the same merged selector waits on warmSlots and times out
	// under its probe_timeout without creating a template or actor.
	_, createsBefore := control.TemplateCalls()
	resp2, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
		RootfsImage:    testRootfsImage,
		WorkerSelector: map[string]string{"ate-env/domain": "d0"},
		ProbeTimeout:   durationpb.New(60 * time.Millisecond),
	})
	if err != nil || resp2.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR {
		t.Fatalf("slot-wait timeout: resp=%v err=%v, want PULL_CHECK_STATUS_ERROR", resp2, err)
	}
	_, createsAfter := control.TemplateCalls()
	if createsAfter != createsBefore {
		t.Errorf("waiting call created a template while blocked on warmSlots (%d -> %d)", createsBefore, createsAfter)
	}
	if control.MaxActors() != 1 {
		t.Errorf("MaxActors = %d, want 1 under 1-slot cap", control.MaxActors())
	}

	close(release)
	if err := <-err1; err != nil {
		t.Fatalf("call 1: %v", err)
	}
	if r := <-done1; r.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
		t.Errorf("call 1 resp = %v, want OK", r)
	}
	if srv.WarmProbesInFlight() != 0 {
		t.Errorf("slots held after release = %d, want 0", srv.WarmProbesInFlight())
	}
}

// TestAE36CheckImagePullCutOffTemplateCreate verifies that when
// CreateActorTemplate is cut off with no UID yet, cleanup attempts
// DeleteActorTemplate with an empty UID and rechecks across
// warmLateCreateSettle on NotFound until a late commit is deleted or the
// settle window ends.
func TestAE36CheckImagePullCutOffTemplateCreate(t *testing.T) {
	apiservice.SetWarmTimings(t, time.Millisecond, 5*time.Millisecond, 5*time.Second)

	t.Run("Unavailable cut-off deletes stored template with empty UID", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.onCreateTemplate = func(ctx context.Context, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			_, _ = control.Server.CreateActorTemplate(ctx, req)
			return nil, status.Error(codes.Unavailable, "connection reset after commit"), true
		}
		client, srv := newPullCheckEnv(t, control)

		_, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("cut-off CreateActorTemplate: err = %v, want Unavailable", err)
		}
		delReqs := control.deletedTemplateRequests()
		if len(delReqs) != 1 {
			t.Fatalf("DeleteActorTemplate calls = %d, want 1", len(delReqs))
		}
		if uid := delReqs[0].GetOptions().GetUid(); uid != "" {
			t.Errorf("DeleteActorTemplate uid = %q, want empty on cut-off create", uid)
		}
		if control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("leftovers: templates=%d slots=%d, want 1 and 0", control.TemplateCount(), srv.WarmProbesInFlight())
		}
	})

	t.Run("Unavailable cut-off that commits after first NotFound is deleted during settle window", func(t *testing.T) {
		apiservice.SetWarmLateCreateSettle(t, 40*time.Millisecond)
		control := newPullHookControl()
		seedPullBase(control.Server)
		var savedReq *ateapipb.CreateActorTemplateRequest
		control.onCreateTemplate = func(ctx context.Context, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			savedReq = proto.Clone(req).(*ateapipb.CreateActorTemplateRequest)
			return nil, status.Error(codes.Unavailable, "connection reset before commit"), true
		}
		var deleteAttempt atomic.Int32
		control.onDeleteTemplate = func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			if deleteAttempt.Add(1) == 1 {
				// First delete sees NotFound, then the cut-off create commits late.
				resp, err := control.Server.DeleteActorTemplate(ctx, req)
				_, _ = control.Server.CreateActorTemplate(context.Background(), savedReq)
				return resp, err, true
			}
			return nil, nil, false
		}
		client, srv := newPullCheckEnv(t, control)

		_, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("late-committing cut-off CreateActorTemplate: err = %v, want Unavailable", err)
		}
		delReqs := control.deletedTemplateRequests()
		if len(delReqs) != 2 {
			t.Fatalf("DeleteActorTemplate calls = %d, want 2 (initial NotFound + settle recheck)", len(delReqs))
		}
		for i, r := range delReqs {
			if uid := r.GetOptions().GetUid(); uid != "" {
				t.Errorf("DeleteActorTemplate[%d] uid = %q, want empty on cut-off create", i, uid)
			}
		}
		if control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("leftovers: templates=%d slots=%d, want 1 and 0", control.TemplateCount(), srv.WarmProbesInFlight())
		}
	})

	t.Run("Unavailable cut-off that never commits stops after settle rechecks", func(t *testing.T) {
		apiservice.SetWarmLateCreateSettle(t, 40*time.Millisecond)
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.onCreateTemplate = func(ctx context.Context, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			return nil, status.Error(codes.Unavailable, "dropped before reaching store"), true
		}
		client, srv := newPullCheckEnv(t, control)

		_, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{RootfsImage: testRootfsImage})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("never-committed cut-off CreateActorTemplate: err = %v, want Unavailable", err)
		}
		delReqs := control.deletedTemplateRequests()
		if len(delReqs) != 3 {
			t.Fatalf("DeleteActorTemplate calls = %d, want 3 (initial NotFound + 2 settle rechecks)", len(delReqs))
		}
		for i, r := range delReqs {
			if uid := r.GetOptions().GetUid(); uid != "" {
				t.Errorf("DeleteActorTemplate[%d] uid = %q, want empty on cut-off create", i, uid)
			}
		}
		if control.TemplateCount() != 1 || srv.WarmProbesInFlight() != 0 {
			t.Errorf("leftovers: templates=%d slots=%d, want 1 and 0", control.TemplateCount(), srv.WarmProbesInFlight())
		}
	})

	t.Run("probe_timeout cut-off deletes with empty UID and records leftover on delete failure", func(t *testing.T) {
		control := newPullHookControl()
		seedPullBase(control.Server)
		control.DeleteTemplateErr = status.Error(codes.FailedPrecondition, "cannot delete")
		control.onCreateTemplate = func(ctx context.Context, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			_, _ = control.Server.CreateActorTemplate(context.Background(), req)
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err(), true
		}
		client, srv := newPullCheckEnv(t, control)

		resp, err := client.CheckImagePull(context.Background(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage:  testRootfsImage,
			ProbeTimeout: durationpb.New(60 * time.Millisecond),
		})
		if err != nil {
			t.Fatalf("probe_timeout cut-off: err = %v, want nil with ERROR response", err)
		}
		probeName := control.lastCreatedTemplate().GetMetadata().GetName()
		if resp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR ||
			resp.GetUndeletedTemplate() != probeName || resp.GetUndeletedActor() != "" {
			t.Errorf("resp = %v, want ERROR with undeleted_template=%q", resp, probeName)
		}
		delReqs := control.deletedTemplateRequests()
		if len(delReqs) != 1 || delReqs[0].GetOptions().GetUid() != "" {
			t.Errorf("DeleteActorTemplate requests = %v, want 1 with empty uid", delReqs)
		}
		if srv.WarmProbesInFlight() != 0 {
			t.Errorf("slots held = %d, want 0", srv.WarmProbesInFlight())
		}
	})
}

// TestPW53ListPlacementDomainsNodeCacheBytes verifies PW-53: on Substrate
// v1.1.0, ListPlacementDomains returns node_cache_bytes = 0 with zero
// Kubernetes API calls.
func TestPW53ListPlacementDomainsNodeCacheBytes(t *testing.T) {
	te := newFullTestEnv(t)
	if te.srv.Store != nil {
		t.Fatal("expected Store to be nil (zero Kubernetes API calls)")
	}
	seedDomains(t, te.control)
	for _, req := range []*ateenvv1alpha.ListPlacementDomainsRequest{
		{},
		{Atespace: "ate-env"},
	} {
		resp, err := te.envClient.ListPlacementDomains(context.Background(), req)
		if err != nil {
			t.Fatalf("ListPlacementDomains(%v): %v", req, err)
		}
		if len(resp.GetDomains()) == 0 {
			t.Fatalf("ListPlacementDomains(%v) returned no domains", req)
		}
		for _, d := range resp.GetDomains() {
			if d.GetNodeCacheBytes() != 0 {
				t.Errorf("domain %s: node_cache_bytes = %d, want 0 on substrate v1.1.0", d.GetName(), d.GetNodeCacheBytes())
			}
		}
	}
}
