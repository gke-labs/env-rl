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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/guest"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/fakerouter"
	"github.com/agent-substrate/env/internal/mcp"
	"github.com/agent-substrate/env/internal/unknownfields"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// fixture runs the full stack the SDK talks to: a fake Substrate control
// plane and router behind a real ate-env-api handler.
type fixture struct {
	router  *fakerouter.Router
	control *fakecontrol.Server
	service *apiservice.Server
	client  *env.Client
	guest   string // guest workdir
	apiURL  string
	calls   *callLog
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	t.Chdir(t.TempDir())

	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatalf("starting fake control plane: %v", err)
	}
	t.Cleanup(stopControl)

	router := fakerouter.New()
	router.Running = func(id string) bool {
		return control.Status(id) == ateapipb.ActorState_ACTOR_STATE_RUNNING
	}
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)

	directClient, err := ate.New(ate.Options{
		ControlAddr: controlAddr,
		RouterAddr:  routerAddr,
		SkipVerify:  true,
	})
	if err != nil {
		t.Fatalf("creating direct client: %v", err)
	}
	t.Cleanup(func() { directClient.Close() })

	service := apiservice.New(directClient, routerAddr, "")
	t.Cleanup(service.Close)

	// The interceptors ate-env-api runs, so each call the SDK makes is checked
	// for fields the server does not know, after the call log's.
	calls := newCallLog()
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(calls.unary, unknownfields.UnaryServerInterceptor()),
		grpc.ChainStreamInterceptor(calls.stream, unknownfields.StreamServerInterceptor()),
	)
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, service)
	ateenvv1alpha.RegisterProcessServiceServer(grpcServer, service)
	ateenvv1alpha.RegisterFileSystemServiceServer(grpcServer, service)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok\n")
	})
	mux.Handle("/v1alpha/envs/{id}/mcp", mcp.NewHandler(directClient))
	mux.Handle("/", grpcServer)

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	srv := httptest.NewUnstartedServer(mux)
	srv.Config.Protocols = &protocols
	srv.Config.ConnState = calls.connState
	srv.Start()
	t.Cleanup(srv.Close)

	client, err := env.NewClient(env.ClientOptions{
		Endpoint: srv.URL,
	})
	if err != nil {
		t.Fatalf("creating SDK client: %v", err)
	}
	t.Cleanup(func() { client.Close() })

	return &fixture{router: router, control: control, service: service, client: client, guest: t.TempDir(), apiURL: srv.URL, calls: calls}
}

// create makes a env whose guest handler serves from a temp dir.
func (f *fixture) create(t *testing.T, id string) *env.Env {
	t.Helper()
	return f.createWith(t, f.client, id)
}

// createWith is create through client.
func (f *fixture) createWith(t *testing.T, client *env.Client, id string) *env.Env {
	t.Helper()
	workDir := t.TempDir()
	grpcGuestServer, cleanup, err := guest.NewServer(guest.Config{
		Workspace:        workDir,
		EnableProcess:    true,
		EnableFileSystem: true,
	})
	if err != nil {
		t.Fatalf("creating guest server: %v", err)
	}
	t.Cleanup(cleanup)

	f.router.Register(id, grpcGuestServer)

	sb, err := client.Create(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
		Id: id,
		Template: &ateenvv1alpha.Template{
			Name:     "default-template",
			Atespace: "envs",
		},
	})
	if err != nil {
		t.Fatalf("creating env %q: %v", id, err)
	}
	return sb
}

func TestCreateStartsEnv(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-1")
	if sb.ID() != "sb-1" {
		t.Errorf("ID = %s, want sb-1", sb.ID())
	}
}

func TestSuspend(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-susp")
	ctx := t.Context()

	if err := sb.Suspend(ctx); err != nil {
		t.Fatalf("Suspend: %v", err)
	}

	if st := f.control.Status("sb-susp"); st != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("status = %v, want SUSPENDED", st)
	}
	if got := f.control.SuspendModes; len(got) != 1 || got[0] != ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS {
		t.Errorf("suspend modes = %v, want one SYNCHRONOUS", got)
	}
}

func TestSuspendLocal(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-local")
	ctx := t.Context()

	if err := sb.SuspendLocal(ctx); err != nil {
		t.Fatalf("SuspendLocal: %v", err)
	}
	if st := f.control.Status("sb-local"); st != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("status = %v, want SUSPENDED", st)
	}
	if got := f.control.SuspendModes; len(got) != 1 || got[0] != ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
		t.Errorf("suspend modes = %v, want one ASYNCHRONOUS", got)
	}
}

func TestDelete(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-life")
	ctx := t.Context()

	if err := sb.Delete(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestFork: Client.Fork and Env.Fork return handles to the copies the real
// handler creates (AE-12 of docs/plans/ate-env-api/acceptance-criteria.md),
// and a refused request comes back as the server's code.
func TestFork(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-src")
	ctx := t.Context()

	copies, err := f.client.Fork(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
		Id: "sb-src", Atespace: sb.Atespace(), Ids: []string{"sb-c0", "sb-c1"},
	})
	if err != nil {
		t.Fatalf("Client.Fork: %v", err)
	}
	if len(copies) != 2 || copies[0].ID() != "sb-c0" || copies[1].ID() != "sb-c1" || copies[0].Atespace() != sb.Atespace() {
		t.Fatalf("Client.Fork copies = %v, want sb-c0 and sb-c1 in %s", copies, sb.Atespace())
	}
	more, err := sb.Fork(ctx, 3)
	if err != nil {
		t.Fatalf("Env.Fork: %v", err)
	}
	if len(more) != 3 {
		t.Fatalf("Env.Fork returned %d copies, want 3", len(more))
	}
	for _, c := range append(copies, more...) {
		if _, err := c.Info(ctx); err != nil {
			t.Errorf("Info(%s): %v", c.ID(), err)
		}
	}
	if _, err := sb.Fork(ctx, 0); status.Code(err) != codes.InvalidArgument {
		t.Errorf("Env.Fork(0) = %v, want InvalidArgument", err)
	}
}

// TestList: List reads the environments of an atespace page by page through
// the real handler, with the status filter (AE-6, AE-8 and AE-9 of
// docs/plans/ate-env-api/acceptance-criteria.md) and the create time (AE-10).
func TestList(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	for _, id := range []string{"sb-a", "sb-b", "sb-c"} {
		f.create(t, id)
	}
	if err := f.client.Suspend(ctx, "envs", "sb-b"); err != nil {
		t.Fatalf("Suspend: %v", err)
	}

	var got []string
	req := &ateenvv1alpha.ListEnvironmentsRequest{Atespace: "envs", PageSize: 2}
	for pages := 0; ; pages++ {
		resp, err := f.client.List(ctx, req)
		if err != nil {
			t.Fatalf("List(token=%q): %v", req.GetPageToken(), err)
		}
		for _, e := range resp.GetEnvironments() {
			got = append(got, e.GetId())
			if e.GetCreateTime() == nil {
				t.Errorf("%s has create_time %v, want a time", e.GetId(), e.GetCreateTime())
			}
		}
		if req.PageToken = resp.GetNextPageToken(); req.PageToken == "" {
			if pages != 1 {
				t.Errorf("3 environments in pages of 2 took %d pages, want 2", pages+1)
			}
			break
		}
	}
	if want := []string{"sb-a", "sb-b", "sb-c"}; !slices.Equal(got, want) {
		t.Errorf("List read %v, want %v", got, want)
	}

	resp, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace: "envs",
		Statuses: []ateenvv1alpha.EnvironmentStatus{ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED},
	})
	if err != nil {
		t.Fatalf("List(SUSPENDED): %v", err)
	}
	if envs := resp.GetEnvironments(); len(envs) != 1 || envs[0].GetId() != "sb-b" {
		t.Errorf("List(SUSPENDED) = %v, want sb-b alone", envs)
	}

	// A nil request lists the default atespace, which has no environments.
	resp, err = f.client.List(ctx, nil)
	if err != nil {
		t.Fatalf("List(nil): %v", err)
	}
	if len(resp.GetEnvironments()) != 0 {
		t.Errorf("List(nil) = %v, want no environments in the default atespace", resp.GetEnvironments())
	}

	if _, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{PageSize: -1}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("List(page_size=-1): got %v, want InvalidArgument", err)
	}
}

// storeOn turns on the environment store of a fixture's ate-env-api, on a
// fake Kubernetes that gives each object the identity the API server gives.
func storeOn(t *testing.T, service *apiservice.Server) *envstore.Store {
	t.Helper()
	kube := fake.NewSimpleClientset()
	var n atomic.Int64
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		cm.UID, cm.ResourceVersion, cm.CreationTimestamp = types.UID(fmt.Sprintf("object-%d", n.Add(1))), "1", metav1.Now()
		return false, nil, nil
	})
	store := envstore.New(kube.CoreV1().ConfigMaps("ate-env"), "ate-env")
	if err := store.Run(t.Context(), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	service.Store = store
	return store
}

// TestTimeToLive checks the client side of EM-9, EM-10 and EM-1: a create
// with TimeToLive gives the environment a deadline that Get reports,
// SetTimeToLive moves it, counted from the call, and removes it with zero,
// and a server without the environment store refuses both with
// FailedPrecondition.
func TestTimeToLive(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()

	// The server runs without the store.
	if _, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-off", Atespace: "envs", TimeToLive: durationpb.New(time.Minute)}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("Create with TimeToLive, store off: got %v, want ErrFailedPrecondition", err)
	}
	plain := f.create(t, "sb-plain")
	if _, err := plain.SetTimeToLive(ctx, time.Minute); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("SetTimeToLive, store off: got %v, want ErrFailedPrecondition", err)
	}

	store := storeOn(t, f.service)
	informed := func(want func(envstore.Record, bool) bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			r, ok, err := store.Get("envs", "sb-ttl")
			if err != nil {
				t.Fatal(err)
			}
			if want(r, ok) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the informer did not reach the wanted state; last %+v, %v", r, ok)
			}
		}
	}

	info, err := f.client.ServerInfo(ctx)
	if err != nil || !slices.Contains(info.GetFeatures(), "time_to_live") {
		t.Fatalf("ServerInfo features = %v, %v, want time_to_live", info.GetFeatures(), err)
	}
	e, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-ttl", Atespace: "envs", TimeToLive: durationpb.New(time.Minute)})
	if err != nil {
		t.Fatalf("Create with TimeToLive: %v", err)
	}
	informed(func(_ envstore.Record, ok bool) bool { return ok })
	got, err := e.Info(ctx)
	if err != nil || got.GetExpireTime() == nil || !got.GetExpireTime().AsTime().Equal(got.GetCreateTime().AsTime().Add(time.Minute)) {
		t.Fatalf("Info: expire_time = %v, create_time = %v, %v; want the create time plus one minute", got.GetExpireTime(), got.GetCreateTime(), err)
	}

	before := time.Now()
	moved, err := f.client.SetTimeToLive(ctx, "envs", "sb-ttl", time.Hour)
	if err != nil {
		t.Fatalf("SetTimeToLive: %v", err)
	}
	if at := moved.GetExpireTime().AsTime(); moved.GetId() != "sb-ttl" || at.Before(before.Add(time.Hour)) || at.After(time.Now().Add(time.Hour)) {
		t.Errorf("SetTimeToLive = %v, want sb-ttl with a deadline one hour after the call", moved)
	}
	cleared, err := e.SetTimeToLive(ctx, 0)
	if err != nil || cleared.GetExpireTime() != nil {
		t.Errorf("SetTimeToLive(0) = %v, %v, want no expire_time", cleared, err)
	}
	informed(func(r envstore.Record, ok bool) bool { return ok && r.ExpireTime.IsZero() })
	if got, err := e.Info(ctx); err != nil || got.GetExpireTime() != nil {
		t.Errorf("Info after the deadline was removed: expire_time = %v, %v", got.GetExpireTime(), err)
	}

	if _, err := e.SetTimeToLive(ctx, -time.Second); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("SetTimeToLive(-1s): got %v, want ErrInvalidArgument", err)
	}
	if _, err := f.client.SetTimeToLive(ctx, "envs", "sb-none", time.Minute); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("SetTimeToLive of an unknown environment: got %v, want ErrNotFound", err)
	}
}

func TestLabels(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()

	// Store off: ServerInfo omits "labels", Create/List refuse labels with ErrFailedPrecondition,
	// and invalid labels still return ErrInvalidArgument.
	info, err := f.client.ServerInfo(ctx)
	if err != nil || slices.Contains(info.GetFeatures(), apiservice.FeatureLabels) {
		t.Fatalf("ServerInfo features = %v, %v, want no %q", info.GetFeatures(), err, apiservice.FeatureLabels)
	}
	if _, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:       "sb-off",
		Atespace: "envs",
		Labels:   map[string]string{"run": "r1"},
	}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("Create with Labels, store off: got %v, want ErrFailedPrecondition", err)
	}
	if _, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace:      "envs",
		LabelSelector: map[string]string{"run": "r1"},
	}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("List with LabelSelector, store off: got %v, want ErrFailedPrecondition", err)
	}
	if _, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:     "sb-bad",
		Labels: map[string]string{"": "v"},
	}); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("Create with empty label key: got %v, want ErrInvalidArgument", err)
	}
	if _, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		LabelSelector: map[string]string{strings.Repeat("k", 64): "v"},
	}); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("List with oversized label key: got %v, want ErrInvalidArgument", err)
	}

	store := storeOn(t, f.service)
	waitInformed := func(id string, want map[string]string) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			r, ok, getErr := store.Get("envs", id)
			if getErr == nil && ok && maps.Equal(r.Labels, want) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("informer did not reach labels %v for %s (last %+v, %v, %v)", want, id, r, ok, getErr)
			}
		}
	}

	info, err = f.client.ServerInfo(ctx)
	if err != nil || !slices.Contains(info.GetFeatures(), apiservice.FeatureLabels) {
		t.Fatalf("ServerInfo features = %v, %v, want %q", info.GetFeatures(), err, apiservice.FeatureLabels)
	}

	labelsA := map[string]string{"run": "r1", "stage": "train", "flag": ""}
	labelsB := map[string]string{"run": "r1", "stage": "eval"}
	labelsC := map[string]string{"run": "r1", "stage": "train"}
	labelsOther := map[string]string{"run": "r2", "stage": "train"}

	eC, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-c", Atespace: "envs", Labels: labelsC, TimeToLive: durationpb.New(time.Minute)})
	if err != nil {
		t.Fatalf("Create(sb-c): %v", err)
	}
	waitInformed("sb-c", labelsC)
	eA, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-a", Atespace: "envs", Labels: labelsA})
	if err != nil {
		t.Fatalf("Create(sb-a): %v", err)
	}
	waitInformed("sb-a", labelsA)
	if _, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-b", Atespace: "envs", Labels: labelsB}); err != nil {
		t.Fatalf("Create(sb-b): %v", err)
	}
	waitInformed("sb-b", labelsB)
	if _, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-d", Atespace: "envs", Labels: labelsOther}); err != nil {
		t.Fatalf("Create(sb-d): %v", err)
	}
	waitInformed("sb-d", labelsOther)

	// Get and Env.Info report labels.
	gotA, err := eA.Info(ctx)
	if err != nil || !maps.Equal(gotA.GetLabels(), labelsA) {
		t.Fatalf("Info(sb-a) = %v, %v, want labels %v", gotA.GetLabels(), err, labelsA)
	}
	gotGetA, err := f.client.Get(ctx, "envs", "sb-a")
	if err != nil || !maps.Equal(gotGetA.GetLabels(), labelsA) {
		t.Fatalf("Get(sb-a) = %v, %v, want labels %v", gotGetA.GetLabels(), err, labelsA)
	}

	// SetTimeToLive preserves labels.
	movedC, err := eC.SetTimeToLive(ctx, time.Hour)
	if err != nil || !maps.Equal(movedC.GetLabels(), labelsC) || movedC.GetExpireTime() == nil {
		t.Fatalf("SetTimeToLive(sb-c) = %+v, %v, want labels %v and expire_time", movedC, err, labelsC)
	}

	// List with LabelSelector filters and pages in sorted ID order.
	envIDs := func(envs []*ateenvv1alpha.Environment) []string {
		ids := make([]string, 0, len(envs))
		for _, e := range envs {
			ids = append(ids, e.GetId())
		}
		return ids
	}
	p1, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace:      "envs",
		LabelSelector: map[string]string{"run": "r1"},
		PageSize:      2,
	})
	if err != nil || !slices.Equal(envIDs(p1.GetEnvironments()), []string{"sb-a", "sb-b"}) || p1.GetNextPageToken() != "sb-b" {
		t.Fatalf("List page 1 = %v, token=%q, err=%v", envIDs(p1.GetEnvironments()), p1.GetNextPageToken(), err)
	}
	p2, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace:      "envs",
		LabelSelector: map[string]string{"run": "r1"},
		PageSize:      2,
		PageToken:     p1.GetNextPageToken(),
	})
	if err != nil || !slices.Equal(envIDs(p2.GetEnvironments()), []string{"sb-c"}) || p2.GetNextPageToken() != "" {
		t.Fatalf("List page 2 = %v, token=%q, err=%v", envIDs(p2.GetEnvironments()), p2.GetNextPageToken(), err)
	}
	multi, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace:      "envs",
		LabelSelector: map[string]string{"run": "r1", "stage": "train"},
	})
	if err != nil || !slices.Equal(envIDs(multi.GetEnvironments()), []string{"sb-a", "sb-c"}) {
		t.Fatalf("List(multi) = %v, err=%v, want [sb-a sb-c]", envIDs(multi.GetEnvironments()), err)
	}
}

// The client's DefaultAtespace is a copy of the server's (the client imports
// no internal package outside tests); the two must stay equal.
func TestDefaultAtespaceMatchesTheServer(t *testing.T) {
	if env.DefaultAtespace != ate.DefaultAtespace {
		t.Errorf("env.DefaultAtespace = %q, ate.DefaultAtespace = %q", env.DefaultAtespace, ate.DefaultAtespace)
	}
}

func TestClientServerInfo(t *testing.T) {
	f := newFixture(t)
	info, err := f.client.ServerInfo(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.GetServer() != apiservice.ServerName {
		t.Errorf("server = %q, want %q", info.GetServer(), apiservice.ServerName)
	}
	if info.GetVersion() != "dev" {
		t.Errorf("version = %q, want \"dev\" for a server without a build version", info.GetVersion())
	}
	for _, want := range []string{apiservice.FeatureRootfsImage, apiservice.FeaturePTY, apiservice.FeatureSuspendMode} {
		if !slices.Contains(info.GetFeatures(), want) {
			t.Errorf("features = %v, want %q", info.GetFeatures(), want)
		}
	}
}

// TestClientMintPortCapabilitySendsTheRPC checks that MintPortCapability
// sends the RPC and maps the server's FailedPrecondition, here for a server
// without -port-capability-key-file, and refuses a port outside 1 to 65535
// before the RPC.
func TestClientMintPortCapabilitySendsTheRPC(t *testing.T) {
	f := newFixture(t)
	_, _, err := f.client.MintPortCapability(t.Context(), "", "env1", 8000, 0)
	if !errors.Is(err, env.ErrFailedPrecondition) || !strings.Contains(err.Error(), "-port-capability-key-file") {
		t.Errorf("MintPortCapability on a server without the key file: %v, want ErrFailedPrecondition that names the flag", err)
	}
	before := f.calls.mark()
	for _, port := range []int{0, 65536, 1<<32 + 8000} {
		if _, _, err := f.client.MintPortCapability(t.Context(), "", "env1", port, 0); !errors.Is(err, env.ErrInvalidArgument) {
			t.Errorf("MintPortCapability on port %d: %v, want ErrInvalidArgument", port, err)
		}
	}
	if n := f.calls.mark() - before; n != 0 {
		t.Errorf("out of range ports sent %d RPCs, want 0", n)
	}
}

func TestCmdAndFilesystem(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-fs")
	ctx := t.Context()

	if err := sb.WriteFile(ctx, "project/hello.txt", strings.NewReader("hi there"), 0o644); err != nil {
		t.Fatal(err)
	}
	rc, err := sb.ReadFile(ctx, "project/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "hi there" {
		t.Errorf("read back %q, want %q", data, "hi there")
	}

	res, err := sb.Shell(ctx, "echo 'hi there'")
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != "hi there\n" || res.ExitCode != 0 {
		t.Errorf("cmd result = %+v, want stdout %q", res, "hi there\n")
	}
}

func TestShellStderrAndExitCode(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-stderr")
	ctx := t.Context()

	res, err := sb.Shell(ctx, "echo err-out >&2; exit 42")
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(res.Stderr) != "err-out" {
		t.Errorf("stderr = %q, want %q", res.Stderr, "err-out")
	}
	if res.ExitCode != 42 {
		t.Errorf("exit code = %d, want 42", res.ExitCode)
	}
}

func TestWriteFileAt(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-seek")
	ctx := t.Context()

	if err := sb.WriteFile(ctx, "seek.txt", strings.NewReader("hello world"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := sb.WriteFileAt(ctx, "seek.txt", 6, strings.NewReader("W"), 0o644); err != nil {
		t.Fatal(err)
	}
	rc, err := sb.ReadFile(ctx, "seek.txt")
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(rc)
	rc.Close()
	if string(data) != "hello World" {
		t.Errorf("after WriteFileAt: %q, want %q", data, "hello World")
	}
	if err := sb.WriteFileAt(ctx, "seek.txt", -1, strings.NewReader("x"), 0o644); err == nil {
		t.Error("negative offset should be rejected")
	}
}

func TestReadFileMissing(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-missing")
	ctx := t.Context()

	_, err := sb.ReadFile(ctx, "nonexistent.txt")
	if err == nil {
		t.Fatal("expected error for missing file")
	}
	if !errors.Is(err, env.ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

func TestLargeFileStreaming(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-large")
	ctx := t.Context()

	// 256 KB file across multiple stream chunks
	largeData := bytes.Repeat([]byte("0123456789abcdef"), 16*1024)
	if err := sb.WriteFile(ctx, "large.dat", bytes.NewReader(largeData), 0o644); err != nil {
		t.Fatal(err)
	}

	rc, err := sb.ReadFile(ctx, "large.dat")
	if err != nil {
		t.Fatal(err)
	}
	readBack, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(readBack) != len(largeData) {
		t.Fatalf("read %d bytes, want %d", len(readBack), len(largeData))
	}
	if !bytes.Equal(readBack, largeData) {
		t.Error("readBack content mismatch")
	}
}

func TestRunWithStdin(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-stdin")
	ctx := t.Context()

	res, err := sb.Run(ctx, env.ShellRequest{Command: "tr a-z A-Z", Stdin: []byte("shout\n")})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != "SHOUT\n" || res.ExitCode != 0 {
		t.Errorf("run result = %+v, want stdout %q", res, "SHOUT\n")
	}
}

func TestProcessInteractiveStdinAndOutput(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-proc")
	ctx := t.Context()

	proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"cat"}, Stdin: true})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := proc.Output(ctx, &ateenvv1alpha.StreamProcessOutputRequest{Follow: true})
	if err != nil {
		t.Fatal(err)
	}

	stdin, err := proc.Stdin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stdin.Write([]byte("first\n")); err != nil {
		t.Fatal(err)
	}
	out, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if string(out.GetStdout()) != "first\n" {
		t.Fatalf("first output = %v", out)
	}
	if _, err := stdin.Write([]byte("second\n")); err != nil {
		t.Fatal(err)
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}

	var rest string
	var exit *ateenvv1alpha.Process
	for {
		out, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		rest += string(out.GetStdout())
		if out.GetExit() != nil {
			exit = out.GetExit()
		}
	}
	if rest != "second\n" {
		t.Errorf("remaining output = %q", rest)
	}
	if exit == nil || exit.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED || exit.GetExitCode() != 0 {
		t.Errorf("exit = %v, want exited with 0", exit)
	}

	// The handle still resolves after exit; stdin is refused.
	info, err := sb.FindProcess(ctx, proc.ID())
	if err != nil {
		t.Fatal(err)
	}
	if info.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED || info.GetPid() == 0 || len(info.GetCommand()) != 1 {
		t.Errorf("info = %v", info)
	}
	w, err := proc.Stdin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write([]byte("late"))
	if err := w.Close(); !errors.Is(err, env.ErrProcessExited) {
		t.Errorf("stdin after exit: err = %v, want ErrProcessExited", err)
	}
}

func TestProcessSignalAndKill(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-sig")
	ctx := t.Context()

	proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sleep", "60"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.Signal(ctx, ateenvv1alpha.Signal_SIGNAL_TERM); err != nil {
		t.Fatal(err)
	}
	info, err := proc.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.GetState() != ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED || info.GetExitCode() != 143 {
		t.Errorf("after SIGTERM: %v", info)
	}
	if err := proc.Signal(ctx, ateenvv1alpha.Signal_SIGNAL_KILL); !errors.Is(err, env.ErrProcessExited) {
		t.Errorf("signal after exit: err = %v, want ErrProcessExited", err)
	}

	sleeper, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"sleep", "60"}})
	if err != nil {
		t.Fatal(err)
	}
	killed, err := sleeper.Kill(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if killed.GetExitCode() != 137 {
		t.Errorf("kill: %v", killed)
	}
	// Kill is idempotent.
	if _, err := sleeper.Kill(ctx); err != nil {
		t.Errorf("second kill: %v", err)
	}

	if _, err := sb.FindProcess(ctx, "bogus"); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("bogus process: err = %v, want ErrNotFound", err)
	}
}

func TestShellKilledByTimeout(t *testing.T) {
	f := newFixture(t)
	sb := f.create(t, "sb-timeout")

	res, err := sb.Run(t.Context(), env.ShellRequest{Command: "sleep 30", Timeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 137 {
		t.Errorf("timed out run = %+v, want exit code 137", res)
	}
}

func TestProcessTTYAndResize(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pty allocation is only supported on linux")
	}
	f := newFixture(t)
	sb := f.create(t, "sb-tty")
	ctx := t.Context()

	proc, err := sb.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{
		Command: []string{"sh", "-c", `trap 'echo "size:$(stty size)"; exit 0' WINCH; echo ready; while :; do sleep 0.05; done`},
		Tty:     &ateenvv1alpha.TTY{Rows: 25, Cols: 90},
	})
	if err != nil {
		t.Fatal(err)
	}

	stream, err := proc.Output(ctx, &ateenvv1alpha.StreamProcessOutputRequest{Follow: true})
	if err != nil {
		t.Fatal(err)
	}

	var buf strings.Builder
	for !strings.Contains(buf.String(), "ready") {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("waiting for ready: %v", err)
		}
		buf.Write(msg.GetStdout())
	}

	if err := proc.Resize(ctx, 50, 132); err != nil {
		t.Fatalf("Resize: %v", err)
	}

	var exit *ateenvv1alpha.Process
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("reading output after resize: %v", err)
		}
		buf.Write(msg.GetStdout())
		if msg.GetExit() != nil {
			exit = msg.GetExit()
		}
	}

	if !strings.Contains(buf.String(), "size:50 132") {
		t.Errorf("output = %q, want size:50 132", buf.String())
	}
	if exit == nil || exit.GetExitCode() != 0 {
		t.Errorf("exit = %v, want exit_code 0", exit)
	}
}

func TestClientAuthToken(t *testing.T) {
	t.Chdir(t.TempDir())

	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stopControl)

	router := fakerouter.New()
	router.Running = func(id string) bool {
		return control.Status(id) == ateapipb.ActorState_ACTOR_STATE_RUNNING
	}
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)

	directClient, err := ate.New(ate.Options{
		ControlAddr: controlAddr,
		RouterAddr:  routerAddr,
		SkipVerify:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { directClient.Close() })

	service := apiservice.New(directClient, routerAddr, "")
	t.Cleanup(service.Close)

	auth, err := apiservice.NewBearerAuth("top-secret")
	if err != nil {
		t.Fatal(err)
	}

	// headers records how many authorization values each RPC carried: the
	// token must arrive exactly once, on unary and streaming RPCs alike.
	var (
		mu      sync.Mutex
		headers = map[string][]int{}
	)
	record := func(ctx context.Context, method string) {
		md, _ := metadata.FromIncomingContext(ctx)
		mu.Lock()
		headers[method] = append(headers[method], len(md.Get("authorization")))
		mu.Unlock()
	}
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			record(ctx, info.FullMethod)
			return handler(ctx, req)
		}, apiservice.NewAuthenticator(auth, nil, false, nil, nil).UnaryInterceptor(), unknownfields.UnaryServerInterceptor()),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			record(ss.Context(), info.FullMethod)
			return handler(srv, ss)
		}, apiservice.NewAuthenticator(auth, nil, false, nil, nil).StreamInterceptor(), unknownfields.StreamServerInterceptor()),
	)
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcServer, service)
	ateenvv1alpha.RegisterProcessServiceServer(grpcServer, service)
	ateenvv1alpha.RegisterFileSystemServiceServer(grpcServer, service)

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	srv := httptest.NewUnstartedServer(grpcServer)
	srv.Config.Protocols = &protocols
	srv.Start()
	t.Cleanup(srv.Close)

	unauthClient, err := env.NewClient(env.ClientOptions{Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unauthClient.Close() })

	if _, err := unauthClient.Create(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-auth"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated Create: got %v, want Unauthenticated", err)
	}
	if _, err := unauthClient.ServerInfo(t.Context()); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated ServerInfo: got %v, want Unauthenticated", err)
	}

	exercise := func(t *testing.T, client *env.Client, id string) {
		mu.Lock()
		clear(headers)
		mu.Unlock()

		grpcGuestServer, cleanup, err := guest.NewServer(guest.Config{
			Workspace:        t.TempDir(),
			EnableProcess:    true,
			EnableFileSystem: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cleanup)
		router.Register(id, grpcGuestServer)

		sb, err := client.Create(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{Id: id})
		if err != nil {
			t.Fatalf("authenticated Create: %v", err)
		}
		if err := sb.WriteFile(t.Context(), "note.txt", strings.NewReader("hello"), 0o644); err != nil {
			t.Fatalf("authenticated WriteFile: %v", err)
		}
		rc, err := sb.ReadFile(t.Context(), "note.txt")
		if err != nil {
			t.Fatalf("authenticated ReadFile: %v", err)
		}
		data, err := io.ReadAll(rc)
		rc.Close()
		if err != nil || string(data) != "hello" {
			t.Fatalf("ReadFile = %q, err = %v", data, err)
		}
		res, err := sb.Run(t.Context(), env.ShellRequest{Command: "cat", Stdin: []byte("pong")})
		if err != nil || res.Stdout != "pong" {
			t.Fatalf("authenticated Run = %+v, err = %v", res, err)
		}
		if err := sb.Suspend(t.Context()); err != nil {
			t.Fatalf("authenticated Suspend: %v", err)
		}
		if err := sb.Delete(t.Context()); err != nil {
			t.Fatalf("authenticated Delete: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		for _, m := range []string{
			"/ateenv.v1alpha.EnvironmentService/CreateEnvironment",
			"/ateenv.v1alpha.FileSystemService/WriteFile",
			"/ateenv.v1alpha.FileSystemService/ReadFile",
			"/ateenv.v1alpha.ProcessService/StreamProcessOutput",
			"/ateenv.v1alpha.EnvironmentService/DeleteEnvironment",
		} {
			if len(headers[m]) == 0 {
				t.Errorf("no call to %s recorded", m)
			}
		}
		for m, counts := range headers {
			for _, n := range counts {
				if n != 1 {
					t.Errorf("%s carried %d authorization values, want 1", m, n)
				}
			}
		}
	}

	t.Run("own connection", func(t *testing.T) {
		client, err := env.NewClient(env.ClientOptions{Endpoint: srv.URL, AuthToken: "top-secret"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { client.Close() })
		exercise(t, client, "sb-auth-own")
	})

	t.Run("caller connection", func(t *testing.T) {
		conn, err := grpc.NewClient(strings.TrimPrefix(srv.URL, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		client, err := env.NewClient(env.ClientOptions{GRPCConn: conn, AuthToken: "top-secret"})
		if err != nil {
			t.Fatal(err)
		}
		exercise(t, client, "sb-auth-conn")
	})
}

// ListPlacementDomains and WarmImage reach ate-env-api's placement RPCs: the
// pools come back grouped from the fake control plane's workers, and a warm
// covers a domain's nodes through the streamed probes.
func TestPlacementDomainsAndWarmImage(t *testing.T) {
	f := newFixture(t)
	labels := map[string]string{"workload": "default-env", "ate-env/domain": "d0"}
	f.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-1", labels, 8))
	f.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-2", labels, 8))
	f.control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:       &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "default-template"},
		WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
		Containers: []*ateapipb.Container{{
			Name:        "guest",
			Image:       "registry.example/ate-env-guest@sha256:" + strings.Repeat("ab", 32),
			Command:     []string{"/ko-app/ate-env-guest"},
			WakeupProbe: &ateapipb.WakeupProbe{HttpGet: &ateapipb.HttpGetAction{Path: "/readyz", Port: 80}},
		}},
		SnapshotConfig: &ateapipb.SnapshotConfig{StorageLocation: "gs://bucket/ate-env/"},
	})

	f.control.AddWorker(fakecontrol.Worker("ate-system", "pool-other", "node-3", map[string]string{"workload": "other"}, 8))

	domains, err := f.client.ListPlacementDomains(t.Context(), nil)
	if err != nil {
		t.Fatalf("ListPlacementDomains: %v", err)
	}
	if len(domains) != 2 || domains[0].GetName() != "pool-d0" || domains[0].GetNodes() != 2 || domains[0].GetNodeSlots() != 8 || !maps.Equal(domains[0].GetSelector(), labels) {
		t.Errorf("domains = %v, want pool-d0 with 2 nodes, 8 slots and the labels, then pool-other", domains)
	}
	// With the template, only the pools its own selector matches.
	domains, err = f.client.ListPlacementDomains(t.Context(), &ateenvv1alpha.ListPlacementDomainsRequest{Template: &ateenvv1alpha.Template{Name: "default-template"}})
	if err != nil {
		t.Fatalf("ListPlacementDomains(template): %v", err)
	}
	if len(domains) != 1 || domains[0].GetName() != "pool-d0" {
		t.Errorf("domains for default-template = %v, want pool-d0 only", domains)
	}
	if _, err := f.client.ListPlacementDomains(t.Context(), &ateenvv1alpha.ListPlacementDomainsRequest{Template: &ateenvv1alpha.Template{Name: "nope"}}); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("unknown template: err = %v, want ErrNotFound", err)
	}

	var probes []*ateenvv1alpha.WarmProbe
	cov, err := f.client.WarmImage(t.Context(), &ateenvv1alpha.WarmImageRequest{
		RootfsImage:    "registry.example/task@sha256:" + strings.Repeat("cd", 32),
		WorkerSelector: map[string]string{"ate-env/domain": "d0"},
		ProbesPerNode:  1,
		RunId:          "pf-1",
	}, func(p *ateenvv1alpha.WarmProbe) { probes = append(probes, p) })
	if err != nil {
		t.Fatalf("WarmImage: %v", err)
	}
	if !cov.GetComplete() || !slices.Equal(cov.GetNodes(), []string{"node-1", "node-2"}) || cov.GetRounds() != 1 || len(probes) != 2 {
		t.Errorf("coverage = %v with %d probes, want both nodes in one round of two probes", cov, len(probes))
	}
	if f.control.ActorCount() != 0 {
		t.Errorf("%d actors left after the warm, want 0", f.control.ActorCount())
	}
	if _, err := f.client.WarmImage(t.Context(), &ateenvv1alpha.WarmImageRequest{RootfsImage: "registry.example/task:latest"}, nil); err == nil {
		t.Error("an unpinned image was accepted")
	}
}

// TestEG15GoClientEgressPolicy checks EG-15: the client sends egress_policy
// on Create, and SetEgressPolicy and GetEgressPolicy (on the Client and on
// an Env) return the policy as stored and the server's codes.
func TestEG15GoClientEgressPolicy(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	https := func(hosts ...string) *ateenvv1alpha.EgressRule {
		return &ateenvv1alpha.EgressRule{Protocol: &ateenvv1alpha.EgressRule_Https{Https: &ateenvv1alpha.HttpsRule{Hostnames: hosts}}}
	}
	withDefault := func(hosts ...string) *ateenvv1alpha.EgressPolicy {
		r := https(hosts...)
		r.GetHttps().Ports = &ateenvv1alpha.Ports{Numbers: []int32{443}}
		return &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{r}}
	}

	e, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "sb-eg", Atespace: "envs",
		EgressPolicy: &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{https("pypi.org")}},
	})
	if err != nil {
		t.Fatalf("Create with EgressPolicy: %v", err)
	}
	got, err := f.client.GetEgressPolicy(ctx, "envs", "sb-eg")
	if err != nil || !proto.Equal(got, withDefault("pypi.org")) {
		t.Errorf("GetEgressPolicy after Create = %v, %v, want %v", got, err, withDefault("pypi.org"))
	}
	set, err := e.SetEgressPolicy(ctx, &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{https("github.com")}})
	if err != nil || !proto.Equal(set.GetEgressPolicy(), withDefault("github.com")) || set.GetEnforcement() != nil {
		t.Errorf("Env.SetEgressPolicy = %v, %v, want policy %v and no enforcement", set, err, withDefault("github.com"))
	}
	if got, err := e.EgressPolicy(ctx); err != nil || !proto.Equal(got, withDefault("github.com")) {
		t.Errorf("Env.EgressPolicy = %v, %v, want %v", got, err, withDefault("github.com"))
	}

	if _, err := f.client.SetEgressPolicy(ctx, "envs", "sb-eg", &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{https("PyPI.org")}}); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("SetEgressPolicy with an invalid hostname: got %v, want ErrInvalidArgument", err)
	}
	if _, err := f.client.SetEgressPolicy(ctx, "envs", "absent", &ateenvv1alpha.EgressPolicy{}); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("SetEgressPolicy on an unknown environment: got %v, want ErrNotFound", err)
	}
	if _, err := f.client.GetEgressPolicy(ctx, "envs", "absent"); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("GetEgressPolicy on an unknown environment: got %v, want ErrNotFound", err)
	}
	plain := f.create(t, "sb-noeg")
	if got, err := plain.EgressPolicy(ctx); err != nil || len(got.GetRules()) != 0 {
		t.Errorf("EgressPolicy with no policy: got %v, %v; want empty policy and nil error", got, err)
	}
}

// TestEG44GoClientEgressPolicyWait checks EG-44: SetEgressPolicy with
// WaitForEnforcement (on the Client and on an Env) sends
// wait_for_enforcement and returns the response with the server's
// Enforcement, and the client calls no GetServerInfo.
func TestEG44GoClientEgressPolicyWait(t *testing.T) {
	f := newFixture(t)
	f.service.EgressPolicyCacheTTL = 0 // the shortest wait, the 7 second DNS floor, which the test sleeps
	ctx := t.Context()
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterNetworkServiceServer(srv, staticNetwork{})
	t.Cleanup(srv.Stop)
	f.router.Register("sb-wait", srv)
	passthrough := func(hosts ...string) *ateenvv1alpha.EgressPolicy {
		return &ateenvv1alpha.EgressPolicy{Rules: []*ateenvv1alpha.EgressRule{{Protocol: &ateenvv1alpha.EgressRule_TlsPassthrough{TlsPassthrough: &ateenvv1alpha.TlsPassthroughRule{Hostnames: hosts, Ports: &ateenvv1alpha.Ports{Numbers: []int32{443}}}}}}}
	}
	e, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-wait", Atespace: "envs", EgressPolicy: passthrough("pypi.org")})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	from := f.calls.mark()

	// A change that removes nothing from a policy written at create returns
	// after the write, with an Enforcement that probed nothing.
	resp, err := f.client.SetEgressPolicy(ctx, "envs", "sb-wait", passthrough("pypi.org", "blocked.example.com"), env.WaitForEnforcement())
	if err != nil {
		t.Fatalf("SetEgressPolicy with WaitForEnforcement adding a host: %v", err)
	}
	if got := resp.GetEgressPolicy().GetRules()[0].GetTlsPassthrough().GetHostnames(); !slices.Equal(got, []string{"pypi.org", "blocked.example.com"}) {
		t.Errorf("SetEgressPolicy stored hostnames %v, want [pypi.org blocked.example.com]", got)
	}
	if enf := resp.GetEnforcement(); enf == nil || len(enf.GetProbedHostnames()) != 0 || enf.GetWaited() == nil || enf.GetWaited().AsDuration() >= 7*time.Second {
		t.Errorf("SetEgressPolicy adding a host: Enforcement = %v, want one with no probed hostnames and a waited time under 7s", enf)
	}

	// Removing blocked.example.com probes it until NXDOMAIN, which the guest
	// answers at once, and waits for the time condition.
	start := time.Now()
	resp, err = e.SetEgressPolicy(ctx, passthrough("pypi.org"), env.WaitForEnforcement())
	if err != nil {
		t.Fatalf("Env.SetEgressPolicy with WaitForEnforcement removing a host: %v", err)
	}
	enf := resp.GetEnforcement()
	if !slices.Equal(enf.GetProbedHostnames(), []string{"blocked.example.com"}) {
		t.Errorf("Env.SetEgressPolicy removing a host: ProbedHostnames = %v, want [blocked.example.com]", enf.GetProbedHostnames())
	}
	if waited := enf.GetWaited().AsDuration(); waited < 7*time.Second || waited > time.Since(start) {
		t.Errorf("Env.SetEgressPolicy removing a host: Waited = %v, want at least 7s and at most the call's %v", waited, time.Since(start))
	}

	// A nil option is ignored instead of panicking.
	if resp, err := e.SetEgressPolicy(ctx, passthrough("pypi.org"), nil); err != nil || resp.GetEnforcement() != nil {
		t.Errorf("Env.SetEgressPolicy with nil option = %v, %v, want no error and no enforcement", resp, err)
	}

	f.calls.mu.Lock()
	defer f.calls.mu.Unlock()
	for _, c := range f.calls.calls[from:] {
		if c.method != ateenvv1alpha.EnvironmentService_SetEnvironmentEgressPolicy_FullMethodName {
			t.Errorf("the client called %s, want only SetEnvironmentEgressPolicy", c.method)
		}
	}
}

// staticNetwork is a guest NetworkService that answers nxdomain for
// "blocked.example.com" and an address for any other hostname.
type staticNetwork struct {
	ateenvv1alpha.UnimplementedNetworkServiceServer
}

func (staticNetwork) ResolveHosts(_ context.Context, req *ateenvv1alpha.ResolveHostsRequest) (*ateenvv1alpha.ResolveHostsResponse, error) {
	resp := &ateenvv1alpha.ResolveHostsResponse{}
	for _, h := range req.GetHostnames() {
		r := &ateenvv1alpha.HostResolution{Hostname: h, Result: &ateenvv1alpha.HostResolution_Addresses{Addresses: &ateenvv1alpha.Addresses{Ips: []string{"192.0.2.1"}}}}
		if h == "blocked.example.com" {
			r.Result = &ateenvv1alpha.HostResolution_Nxdomain{Nxdomain: &emptypb.Empty{}}
		}
		resp.Results = append(resp.Results, r)
	}
	return resp, nil
}

// TestEG45GoClientCheckEgress checks EG-45: CheckEgress (on the Client and
// on an Env) returns the results of CheckEnvironmentEgress, with the
// server's codes.
func TestEG45GoClientCheckEgress(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterNetworkServiceServer(srv, staticNetwork{})
	t.Cleanup(srv.Stop)
	f.router.Register("sb-check", srv)
	e, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "sb-check", Atespace: "envs"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	want := []*ateenvv1alpha.EgressHostCheck{
		{Hostname: "pypi.org", Result: &ateenvv1alpha.EgressHostCheck_Addresses{Addresses: &ateenvv1alpha.EgressHostAddresses{Ips: []string{"192.0.2.1"}}}},
		{Hostname: "blocked.example.com", Result: &ateenvv1alpha.EgressHostCheck_Nxdomain{Nxdomain: &emptypb.Empty{}}},
	}
	equal := func(got []*ateenvv1alpha.EgressHostCheck) bool {
		return slices.EqualFunc(got, want, func(a, b *ateenvv1alpha.EgressHostCheck) bool { return proto.Equal(a, b) })
	}
	if got, err := f.client.CheckEgress(ctx, "envs", "sb-check", []string{"pypi.org", "blocked.example.com"}); err != nil || !equal(got) {
		t.Errorf("CheckEgress = %v, %v, want %v", got, err, want)
	}
	if got, err := e.CheckEgress(ctx, []string{"pypi.org", "blocked.example.com"}); err != nil || !equal(got) {
		t.Errorf("Env.CheckEgress = %v, %v, want %v", got, err, want)
	}
	if got, err := e.CheckEgress(ctx, nil); err != nil || len(got) != 0 {
		t.Errorf("Env.CheckEgress with no hostnames = %v, %v, want no results", got, err)
	}

	if _, err := e.CheckEgress(ctx, []string{"*.example.com"}); !errors.Is(err, env.ErrInvalidArgument) {
		t.Errorf("CheckEgress with a wildcard: got %v, want ErrInvalidArgument", err)
	}
	if _, err := f.client.CheckEgress(ctx, "envs", "absent", []string{"pypi.org"}); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("CheckEgress on an unknown environment: got %v, want ErrNotFound", err)
	}
	old := f.create(t, "sb-check-old") // its guest serves no NetworkService
	if _, err := old.CheckEgress(ctx, []string{"pypi.org"}); !errors.Is(err, env.ErrFailedPrecondition) {
		t.Errorf("CheckEgress with a guest that predates NetworkService: got %v, want ErrFailedPrecondition", err)
	}
}

type legacyCrashEnvStub struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	env *ateenvv1alpha.Environment
}

func (s *legacyCrashEnvStub) GetEnvironment(context.Context, *ateenvv1alpha.GetEnvironmentRequest) (*ateenvv1alpha.GetEnvironmentResponse, error) {
	return &ateenvv1alpha.GetEnvironmentResponse{Environment: proto.Clone(s.env).(*ateenvv1alpha.Environment)}, nil
}

func (s *legacyCrashEnvStub) ListEnvironments(context.Context, *ateenvv1alpha.ListEnvironmentsRequest) (*ateenvv1alpha.ListEnvironmentsResponse, error) {
	return &ateenvv1alpha.ListEnvironmentsResponse{Environments: []*ateenvv1alpha.Environment{proto.Clone(s.env).(*ateenvv1alpha.Environment)}}, nil
}

func wireContainsField(b []byte, want protowire.Number) bool {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return false
		}
		b = b[n:]
		if num == want {
			return true
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return false
		}
		b = b[m:]
	}
	return false
}

// TestAE21CrashReason checks AE-21 for the Go client: Get, Env.Info, and
// paginated List expose crash_reason matching the server across crashed
// (non-empty and empty), non-crashed, and older servers that omit field 10.
func TestAE21CrashReason(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()

	for _, id := range []string{"crashed-empty", "crashed-env", "running-a", "running-b"} {
		if _, err := f.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: id}); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}
	const wantReason = "restore failed: snapshot missing\nline 2 🚀"
	f.control.Crash("crashed-env", wantReason)
	f.control.Crash("crashed-empty", "")
	f.control.MutateActor("running-a", func(a *ateapipb.Actor) {
		a.Status = &ateapipb.ActorStatus{
			State: ateapipb.ActorState_ACTOR_STATE_RUNNING,
			Crash: &ateapipb.ActorCrash{Message: "stale message"},
		}
	})

	byID := map[string]*ateenvv1alpha.Environment{}
	for _, id := range []string{"crashed-empty", "crashed-env", "running-a", "running-b"} {
		got, err := f.client.Get(ctx, "", id)
		if err != nil {
			t.Fatalf("Get(%s): %v", id, err)
		}
		info, err := f.client.Env(apiservice.DefaultAtespace, id).Info(ctx)
		if err != nil {
			t.Fatalf("Env(%s).Info: %v", id, err)
		}
		if !proto.Equal(got, info) {
			t.Errorf("Env(%s).Info = %v, Get = %v", id, info, got)
		}
		byID[id] = got
	}
	if byID["crashed-env"].GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED || byID["crashed-env"].GetCrashReason() != wantReason {
		t.Errorf("Get(crashed-env) = (%v, %q), want (CRASHED, %q)", byID["crashed-env"].GetStatus(), byID["crashed-env"].GetCrashReason(), wantReason)
	}
	if byID["crashed-empty"].GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED || byID["crashed-empty"].GetCrashReason() != "" {
		t.Errorf("Get(crashed-empty) = (%v, %q), want (CRASHED, \"\")", byID["crashed-empty"].GetStatus(), byID["crashed-empty"].GetCrashReason())
	}
	for _, id := range []string{"running-a", "running-b"} {
		if byID[id].GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING || byID[id].GetCrashReason() != "" {
			t.Errorf("Get(%s) = (%v, %q), want (RUNNING, \"\")", id, byID[id].GetStatus(), byID[id].GetCrashReason())
		}
	}

	// Paginate unfiltered List with PageSize 2 across all 4 environments.
	listedAll := map[string]*ateenvv1alpha.Environment{}
	token := ""
	pages := 0
	for {
		page, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{PageSize: 2, PageToken: token})
		if err != nil {
			t.Fatalf("List(all): %v", err)
		}
		pages++
		for _, e := range page.GetEnvironments() {
			listedAll[e.GetId()] = e
		}
		token = page.GetNextPageToken()
		if token == "" {
			break
		}
	}
	if pages < 2 || len(listedAll) != 4 {
		t.Fatalf("List(all) pages=%d count=%d, want >=2 pages and 4 envs", pages, len(listedAll))
	}
	for id, want := range byID {
		if !proto.Equal(listedAll[id], want) {
			t.Errorf("List(all) %s = %v, Get = %v", id, listedAll[id], want)
		}
	}

	// Paginate filtered List(CRASHED) with PageSize 2.
	listedCrashed := map[string]*ateenvv1alpha.Environment{}
	token = ""
	for {
		page, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
			PageSize:  2,
			PageToken: token,
			Statuses:  []ateenvv1alpha.EnvironmentStatus{ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED},
		})
		if err != nil {
			t.Fatalf("List(CRASHED): %v", err)
		}
		for _, e := range page.GetEnvironments() {
			listedCrashed[e.GetId()] = e
		}
		token = page.GetNextPageToken()
		if token == "" {
			break
		}
	}
	if len(listedCrashed) != 2 {
		t.Fatalf("List(CRASHED) returned %d envs, want 2", len(listedCrashed))
	}
	for _, id := range []string{"crashed-empty", "crashed-env"} {
		if !proto.Equal(listedCrashed[id], byID[id]) {
			t.Errorf("List(CRASHED) %s = %v, Get = %v", id, listedCrashed[id], byID[id])
		}
	}

	// Older server over real gRPC whose CRASHED Environment omits field 10 on the wire.
	legacyEnv := &ateenvv1alpha.Environment{
		Id:       "old",
		Atespace: "ate-env",
		Status:   ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED,
	}
	wire, err := proto.Marshal(legacyEnv)
	if err != nil {
		t.Fatalf("Marshal legacyEnv: %v", err)
	}
	if wireContainsField(wire, 10) {
		t.Fatalf("legacy wire bytes unexpectedly contain field 10")
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	legacyGS := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(legacyGS, &legacyCrashEnvStub{env: legacyEnv})
	go legacyGS.Serve(lis)
	t.Cleanup(legacyGS.Stop)

	legacyClient, err := env.NewClient(env.ClientOptions{Endpoint: lis.Addr().String()})
	if err != nil {
		t.Fatalf("NewClient(legacy): %v", err)
	}
	t.Cleanup(func() { legacyClient.Close() })

	legacyGot, err := legacyClient.Get(ctx, "ate-env", "old")
	if err != nil {
		t.Fatalf("legacy Get: %v", err)
	}
	if legacyGot.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED || legacyGot.GetCrashReason() != "" {
		t.Errorf("legacy Get = (%v, %q), want (CRASHED, \"\")", legacyGot.GetStatus(), legacyGot.GetCrashReason())
	}
	legacyListed, err := legacyClient.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{})
	if err != nil {
		t.Fatalf("legacy List: %v", err)
	}
	if len(legacyListed.GetEnvironments()) != 1 || !proto.Equal(legacyListed.GetEnvironments()[0], legacyGot) {
		t.Errorf("legacy List = %v, want [%v]", legacyListed.GetEnvironments(), legacyGot)
	}
}

type listStub struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	byToken map[string]*ateenvv1alpha.ListEnvironmentsResponse
}

func (s *listStub) ListEnvironments(_ context.Context, req *ateenvv1alpha.ListEnvironmentsRequest) (*ateenvv1alpha.ListEnvironmentsResponse, error) {
	return s.byToken[req.GetPageToken()], nil
}

func exactSizeListResponse(t *testing.T, targetBytes int) *ateenvv1alpha.ListEnvironmentsResponse {
	t.Helper()
	makeResp := func(reasonLen int) *ateenvv1alpha.ListEnvironmentsResponse {
		return &ateenvv1alpha.ListEnvironmentsResponse{
			Environments: []*ateenvv1alpha.Environment{{
				Id:          "exact",
				Atespace:    "ate-env",
				Status:      ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED,
				CrashReason: strings.Repeat("a", reasonLen),
			}},
		}
	}
	probe := makeResp(targetBytes)
	reasonLen := targetBytes - (proto.Size(probe) - targetBytes)
	resp := makeResp(reasonLen)
	if got := proto.Size(resp); got != targetBytes {
		t.Fatalf("exactSizeListResponse(%d) encoded %d bytes", targetBytes, got)
	}
	return resp
}

// TestAE21ListFullPageCrashedEnvironments checks AE-21: the Go client sets a
// 32 MiB gRPC max receive size so listing a full MaxListPageSize (1,000) page
// of crashed environments at field limits (> 17 MiB) works, DialOptions can
// override it in both directions, and the exact 32 MiB wire boundary holds.
func TestAE21ListFullPageCrashedEnvironments(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()

	kube := fake.NewSimpleClientset()
	var objNum atomic.Int64
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		cm.UID, cm.ResourceVersion, cm.CreationTimestamp = types.UID(fmt.Sprintf("object-%d", objNum.Add(1))), "1", metav1.Now()
		return false, nil, nil
	})
	store := envstore.New(kube.CoreV1().ConfigMaps("ate-env"), "ate-env")

	at := &timestamppb.Timestamp{Seconds: 1794441600} // 2026-11-12T00:00:00Z
	prefix := strings.Repeat("x", 4090)
	longAtespace := strings.Repeat("a", 63)
	longTemplate := strings.Repeat("t", 63)
	longNode := strings.Repeat("n", 253)
	maxLabels := make(map[string]string, 32)
	for j := range 32 {
		maxLabels[fmt.Sprintf("%s%03d", strings.Repeat("k", 60), j)] = fmt.Sprintf("%s%04d", strings.Repeat("v", 252), j)
	}
	maxSelector := make(map[string]string, 10)
	for j := range 10 {
		maxSelector[fmt.Sprintf("sel-%02d-%s", j, strings.Repeat("s", 56))] = strings.Repeat("w", 256)
	}
	idSuffix := strings.Repeat("e", 56)

	for i := range apiservice.MaxListPageSize {
		id := fmt.Sprintf("c-%04d-%s", i, idSuffix)
		created, err := f.control.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
			Metadata:      &ateapipb.ResourceMetadata{Atespace: longAtespace, Name: id},
			ActorTemplate: &ateapipb.ObjectRef{Atespace: longAtespace, Name: longTemplate},
		}})
		if err != nil {
			t.Fatalf("CreateActor(%s): %v", id, err)
		}
		reason := fmt.Sprintf("%s%06d", prefix, i)
		f.control.MutateActor(id, func(a *ateapipb.Actor) {
			a.Metadata.CreateTime, a.Metadata.UpdateTime = at, at
			a.WorkerSelector = &ateapipb.Selector{MatchLabels: maxSelector}
			a.Status = &ateapipb.ActorStatus{
				State:        ateapipb.ActorState_ACTOR_STATE_CRASHED,
				AssignedNode: longNode,
				Crash:        &ateapipb.ActorCrash{Message: reason, CrashTime: at},
			}
		})
		if err := store.Put(ctx, envstore.Record{
			Atespace: longAtespace,
			ID:       id,
			UID:      created.GetMetadata().GetUid(),
			Labels:   maxLabels,
		}); err != nil {
			t.Fatalf("store.Put(%s): %v", id, err)
		}
	}
	if err := store.Run(ctx, 5*time.Second); err != nil {
		t.Fatalf("store.Run: %v", err)
	}
	f.service.Store = store

	resp, err := f.client.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
		Atespace: longAtespace,
		PageSize: apiservice.MaxListPageSize,
	})
	if err != nil {
		t.Fatalf("List(1000 crashed environments): %v", err)
	}
	if len(resp.GetEnvironments()) != apiservice.MaxListPageSize {
		t.Fatalf("List returned %d environments, want %d", len(resp.GetEnvironments()), apiservice.MaxListPageSize)
	}
	size := proto.Size(resp)
	t.Logf("encoded 1000-env max-limit ListEnvironmentsResponse size = %d bytes (%.2f MiB)", size, float64(size)/(1<<20))
	if size <= 17<<20 {
		t.Fatalf("encoded ListEnvironmentsResponse is %d bytes, want > %d (17 MiB)", size, 17<<20)
	}
	for i, e := range resp.GetEnvironments() {
		want := fmt.Sprintf("%s%06d", prefix, i)
		if e.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED {
			t.Fatalf("env[%d].Status = %v, want CRASHED", i, e.GetStatus())
		}
		if e.GetCrashReason() != want {
			t.Fatalf("env[%d].CrashReason len=%d, want 4096 suffix %06d", i, len(e.GetCrashReason()), i)
		}
		if len(e.GetLabels()) != 32 {
			t.Fatalf("env[%d].Labels len=%d, want 32", i, len(e.GetLabels()))
		}
	}

	// Negative control / DialOptions override: 4 MiB and 16 MiB limits reject the >17 MiB page.
	for _, limit := range []int{4 << 20, 16 << 20} {
		smallClient, err := env.NewClient(env.ClientOptions{
			Endpoint:    f.apiURL,
			DialOptions: []grpc.DialOption{grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(limit))},
		})
		if err != nil {
			t.Fatalf("NewClient(%d): %v", limit, err)
		}
		_, listErr := smallClient.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{
			Atespace: longAtespace,
			PageSize: apiservice.MaxListPageSize,
		})
		_ = smallClient.Close()
		if status.Code(listErr) != codes.ResourceExhausted {
			t.Errorf("%d-byte List error = %v (code %v), want ResourceExhausted", limit, listErr, status.Code(listErr))
		}
	}

	// Exact 32 MiB wire boundary: 32 MiB succeeds by default, 32 MiB + 1 fails
	// by default with ResourceExhausted, and a 64 MiB DialOptions override succeeds.
	const maxRecv = 32 << 20
	exactResp := exactSizeListResponse(t, maxRecv)
	overResp := exactSizeListResponse(t, maxRecv+1)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	boundaryGS := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(boundaryGS, &listStub{
		byToken: map[string]*ateenvv1alpha.ListEnvironmentsResponse{
			"":     exactResp,
			"over": overResp,
		},
	})
	go boundaryGS.Serve(lis)
	t.Cleanup(boundaryGS.Stop)

	defaultClient, err := env.NewClient(env.ClientOptions{Endpoint: lis.Addr().String()})
	if err != nil {
		t.Fatalf("NewClient(default): %v", err)
	}
	t.Cleanup(func() { defaultClient.Close() })
	gotExact, err := defaultClient.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{PageSize: apiservice.MaxListPageSize})
	if err != nil {
		t.Fatalf("default client on exact 32 MiB List: %v", err)
	}
	if len(gotExact.GetEnvironments()) != 1 || gotExact.GetEnvironments()[0].GetId() != "exact" {
		t.Errorf("exact 32 MiB List returned %v, want 1 env \"exact\"", gotExact.GetEnvironments())
	}
	if _, err := defaultClient.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{PageSize: apiservice.MaxListPageSize, PageToken: "over"}); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("default client on 32 MiB + 1 List: got %v (code %v), want ResourceExhausted", err, status.Code(err))
	}

	largeClient, err := env.NewClient(env.ClientOptions{
		Endpoint:    lis.Addr().String(),
		DialOptions: []grpc.DialOption{grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64 << 20))},
	})
	if err != nil {
		t.Fatalf("NewClient(64 MiB): %v", err)
	}
	t.Cleanup(func() { largeClient.Close() })
	largeResp, err := largeClient.List(ctx, &ateenvv1alpha.ListEnvironmentsRequest{PageSize: apiservice.MaxListPageSize, PageToken: "over"})
	if err != nil {
		t.Fatalf("64 MiB List on 32 MiB + 1: %v", err)
	}
	if len(largeResp.GetEnvironments()) != 1 || largeResp.GetEnvironments()[0].GetId() != "exact" {
		t.Errorf("64 MiB List returned %v, want 1 env \"exact\"", largeResp.GetEnvironments())
	}
}
