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
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/telemetry"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func quotaImage(n int) string {
	return fmt.Sprintf("example.com/task@sha256:%012x%s", n, strings.Repeat("0", 52))
}

func wantQuotaMsg(atespace string, count, limit int) string {
	return fmt.Sprintf(
		"atespace %q has %d derived templates, the limit (--derived-templates-per-atespace) is %d; delete unused ones or turn on --template-gc-idle",
		atespace, count, limit,
	)
}

func seedDerivedIn(t *testing.T, control *fakecontrol.Server, atespace, base, image string) *ateapipb.ActorTemplate {
	t.Helper()
	name, err := ate.ImageTemplateName(base, image)
	if err != nil {
		t.Fatalf("ImageTemplateName(%q, %q): %v", base, image, err)
	}
	baseTmpl := control.Template(atespace, base)
	if baseTmpl == nil {
		t.Fatalf("missing base template %s/%s", atespace, base)
	}
	derived, err := apiservice.DeriveImageTemplate(baseTmpl, name, image)
	if err != nil {
		t.Fatalf("DeriveImageTemplate(%q): %v", name, err)
	}
	derived.Metadata.Uid = "uid-" + atespace + "-" + name
	control.AddTemplate(derived)
	return derived
}

// quotaRefused returns the value of
// ate_env_api_template_quota_refused_total{atespace}, and whether the series
// exists in m.
func quotaRefused(t *testing.T, m *telemetry.Metrics, atespace string) (float64, bool) {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != telemetry.MetricTemplateQuotaRefused {
			continue
		}
		for _, metric := range mf.GetMetric() {
			labels := metric.GetLabel()
			if len(labels) == 1 && labels[0].GetName() == "atespace" && labels[0].GetValue() == atespace {
				return metric.GetCounter().GetValue(), true
			}
		}
	}
	return 0, false
}

func assertQuotaRefusal(t *testing.T, err error, atespace string, count, limit int) {
	t.Helper()
	if got := status.Code(err); got != codes.ResourceExhausted {
		t.Fatalf("code = %v (%v), want ResourceExhausted", got, err)
	}
	if got, want := status.Convert(err).Message(), wantQuotaMsg(atespace, count, limit); got != want {
		t.Errorf("message = %q, want %q", got, want)
	}
}

func drainWarm(stream grpc.ServerStreamingClient[ateenvv1alpha.WarmImageEvent]) error {
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// quotaControlClient wraps fakecontrol's in-process ControlClient so tests can
// inject faults and steer interleavings inside testing/synctest bubbles.
type quotaControlClient struct {
	ateapipb.ControlClient

	mu              sync.Mutex
	listedAtespaces []string
	listCalls       int
	onGet           func(ctx context.Context, req *ateapipb.GetActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error)
	onList          func(ctx context.Context, req *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error)
	onCreate        func(ctx context.Context, req *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error)
	onDelete        func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error)
}

func (c *quotaControlClient) GetActorTemplate(ctx context.Context, in *ateapipb.GetActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	fn := c.onGet
	c.mu.Unlock()
	next := func() (*ateapipb.ActorTemplate, error) {
		return c.ControlClient.GetActorTemplate(ctx, in, opts...)
	}
	if fn != nil {
		return fn(ctx, in, next)
	}
	return next()
}

func (c *quotaControlClient) ListActorTemplates(ctx context.Context, in *ateapipb.ListActorTemplatesRequest, opts ...grpc.CallOption) (*ateapipb.ListActorTemplatesResponse, error) {
	c.mu.Lock()
	c.listCalls++
	c.listedAtespaces = append(c.listedAtespaces, in.GetAtespace())
	fn := c.onList
	c.mu.Unlock()
	next := func() (*ateapipb.ListActorTemplatesResponse, error) {
		return c.ControlClient.ListActorTemplates(ctx, in, opts...)
	}
	if fn != nil {
		return fn(ctx, in, next)
	}
	return next()
}

func (c *quotaControlClient) CreateActorTemplate(ctx context.Context, in *ateapipb.CreateActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	fn := c.onCreate
	c.mu.Unlock()
	next := func() (*ateapipb.ActorTemplate, error) {
		return c.ControlClient.CreateActorTemplate(ctx, in, opts...)
	}
	if fn != nil {
		return fn(ctx, in, next)
	}
	return next()
}

func (c *quotaControlClient) DeleteActorTemplate(ctx context.Context, in *ateapipb.DeleteActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	fn := c.onDelete
	c.mu.Unlock()
	next := func() (*ateapipb.ActorTemplate, error) {
		return c.ControlClient.DeleteActorTemplate(ctx, in, opts...)
	}
	if fn != nil {
		return fn(ctx, in, next)
	}
	return next()
}

func (c *quotaControlClient) setOnGet(fn func(context.Context, *ateapipb.GetActorTemplateRequest, func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error)) {
	c.mu.Lock()
	c.onGet = fn
	c.mu.Unlock()
}

func (c *quotaControlClient) setOnList(fn func(context.Context, *ateapipb.ListActorTemplatesRequest, func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error)) {
	c.mu.Lock()
	c.onList = fn
	c.mu.Unlock()
}

func (c *quotaControlClient) setOnCreate(fn func(context.Context, *ateapipb.CreateActorTemplateRequest, func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error)) {
	c.mu.Lock()
	c.onCreate = fn
	c.mu.Unlock()
}

func (c *quotaControlClient) setOnDelete(fn func(context.Context, *ateapipb.DeleteActorTemplateRequest, func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error)) {
	c.mu.Lock()
	c.onDelete = fn
	c.mu.Unlock()
}

func (c *quotaControlClient) lists() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.listCalls
}

func (c *quotaControlClient) spaces() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.listedAtespaces)
}

func newInProcessQuotaServer(t *testing.T, limit int) (*fakecontrol.Server, *quotaControlClient, *apiservice.Server, *telemetry.Metrics) {
	t.Helper()
	control := fakecontrol.New()
	hook := &quotaControlClient{ControlClient: control.Client()}
	client := ate.NewControlClient(hook)
	metrics := telemetry.NewMetrics()
	metrics.InitAtespace(apiservice.DefaultAtespace)
	srv := apiservice.New(client, "127.0.0.1:1", "")
	srv.DerivedTemplatesPerAtespace = limit
	srv.Metrics = metrics
	t.Cleanup(srv.Close)
	return control, hook, srv, metrics
}

func serveQuotaEnvClient(t *testing.T, srv *apiservice.Server) ateenvv1alpha.EnvironmentServiceClient {
	t.Helper()
	gs := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(gs, srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return ateenvv1alpha.NewEnvironmentServiceClient(conn)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestTG1NoQuotaListsNoTemplates checks TG-1: without
// --derived-templates-per-atespace (or with 0), creating a new derived
// template makes no ListActorTemplates call.
func TestTG1NoQuotaListsNoTemplates(t *testing.T) {
	for _, tc := range []struct {
		name  string
		set   bool
		limit int
	}{
		{name: "unset"},
		{name: "zero", set: true, limit: 0},
		{name: "negative_field", set: true, limit: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := newTelemetryEnv(t, false)
			if tc.set {
				te.srv.DerivedTemplatesPerAtespace = tc.limit
			}
			te.control.BornSuspended = true
			te.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
			seedGuestTemplate(te.control, "ate-env", "default-template")
			ctx := t.Context()

			if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: quotaImage(1),
			}); err != nil {
				t.Fatalf("CreateEnvironment: %v", err)
			}
			if _, err := te.envClient.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(2),
			}); err != nil {
				t.Fatalf("EnsureImageTemplate: %v", err)
			}
			stream, err := te.envClient.WarmImage(ctx, &ateenvv1alpha.WarmImageRequest{
				RootfsImage: quotaImage(3), WorkerSelector: d0Labels,
			})
			if err != nil {
				t.Fatalf("WarmImage: %v", err)
			}
			if err := drainWarm(stream); err != nil {
				t.Fatalf("WarmImage stream: %v", err)
			}

			if got := te.control.ListTemplateCalls(); got != 0 {
				t.Errorf("ListActorTemplates calls = %d, want 0", got)
			}
			if got, _ := quotaRefused(t, te.metrics, "ate-env"); got != 0 {
				t.Errorf("quota refused = %v, want 0", got)
			}
		})
	}
}

func captureSlog(t *testing.T) *syncBuffer {
	t.Helper()
	logs := &syncBuffer{}
	prevLogger := slog.Default()
	prevWriter, prevFlags, prevPrefix := log.Writer(), log.Flags(), log.Prefix()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() {
		slog.SetDefault(prevLogger)
		log.SetOutput(prevWriter)
		log.SetFlags(prevFlags)
		log.SetPrefix(prevPrefix)
	})
	return logs
}

// TestTG2QuotaRefusesNewImageAtLimit checks TG-2: at or above limit N,
// CreateEnvironment for a new derived template fails with ResourceExhausted,
// creates no template and no actor, logs the refusal, and increments
// ate_env_api_template_quota_refused_total{atespace}.
func TestTG2QuotaRefusesNewImageAtLimit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		seeded int
		limit  int
	}{
		{name: "at_limit", seeded: 2, limit: 2},
		{name: "above_limit", seeded: 2, limit: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureSlog(t)

			te := newTelemetryEnv(t, false)
			te.srv.DerivedTemplatesPerAtespace = tc.limit
			seedGuestTemplate(te.control, "ate-env", "default-template")
			for i := 1; i <= tc.seeded; i++ {
				seedDerivedIn(t, te.control, "ate-env", "default-template", quotaImage(i))
			}
			beforeCount := te.control.TemplateCount()
			img := quotaImage(99)
			wantName, err := ate.ImageTemplateName("default-template", img)
			if err != nil {
				t.Fatal(err)
			}

			_, err = te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "refused", RootfsImage: img,
			})
			assertQuotaRefusal(t, err, "ate-env", tc.seeded, tc.limit)

			if got := te.control.TemplateCount(); got != beforeCount {
				t.Errorf("TemplateCount = %d, want %d (nothing created or deleted)", got, beforeCount)
			}
			if deletes, creates := te.control.TemplateCalls(); deletes != 0 || creates != 0 {
				t.Errorf("TemplateCalls = (deletes=%d, creates=%d), want (0, 0)", deletes, creates)
			}
			if got := len(te.control.Created()); got != 0 {
				t.Errorf("created actors = %d, want 0", got)
			}
			if got, ok := quotaRefused(t, te.metrics, "ate-env"); !ok || got != 1 {
				t.Errorf("quota refused{ate-env} = (%v, %v), want (1, true)", got, ok)
			}
			if _, ok := quotaRefused(t, te.metrics, "other"); ok {
				t.Error("unexpected quota refused series for other")
			}

			logged := logs.String()
			for _, want := range []string{
				"atespace=ate-env",
				"template=" + wantName,
				"image=" + img,
				"reason=quota",
				fmt.Sprintf("count=%d", tc.seeded),
				fmt.Sprintf("limit=%d", tc.limit),
			} {
				if !strings.Contains(logged, want) {
					t.Errorf("log %q lacks %q", logged, want)
				}
			}
			if strings.Contains(logged, "image_truncated") {
				t.Errorf("log %q unexpectedly set image_truncated", logged)
			}
		})
	}

	t.Run("oversized_image_log_bounded", func(t *testing.T) {
		logs := captureSlog(t)
		control, _, srv, _ := newInProcessQuotaServer(t, 1)
		seedGuestTemplate(control, "ate-env", "default-template")
		seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(1))

		digest := strings.Repeat("9", 64)
		img := "a\nfake=1" + strings.Repeat("\x00", 10_000) + "@sha256:" + digest
		_, err := srv.EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: img,
		})
		assertQuotaRefusal(t, err, "ate-env", 1, 1)

		logged := logs.String()
		if got := strings.Count(logged, "\n"); got != 1 {
			t.Errorf("log newline count = %d, want 1", got)
		}
		if !strings.Contains(logged, `\nfake=1`) {
			t.Errorf("log lacks escaped newline: %q", logged)
		}
		if !strings.Contains(logged, "image_truncated=true") {
			t.Errorf("log lacks image_truncated=true: %q", logged)
		}
		if strings.Contains(logged, digest) {
			t.Error("log kept digest past 512-byte bound")
		}
		// 512 bytes of \x00 expand to at most 2048 quoted bytes plus fields.
		if len(logged) > 3000 {
			t.Errorf("log len = %d, want <= 3000", len(logged))
		}
	})

	t.Run("nil_metrics", func(t *testing.T) {
		control, _, srv, _ := newInProcessQuotaServer(t, 1)
		srv.Metrics = nil
		seedGuestTemplate(control, "ate-env", "default-template")
		seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(1))

		_, err := srv.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "refused", RootfsImage: quotaImage(2),
		})
		assertQuotaRefusal(t, err, "ate-env", 1, 1)
	})
}

// TestTG2QuotaCoversEnsureAndWarm checks TG-2 for EnsureImageTemplate and
// WarmImage, and verifies CheckImagePull stays outside the quota.
func TestTG2QuotaCoversEnsureAndWarm(t *testing.T) {
	t.Run("refused_at_limit", func(t *testing.T) {
		te := newTelemetryEnv(t, false)
		te.srv.DerivedTemplatesPerAtespace = 1
		te.control.BornSuspended = true
		te.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
		seedGuestTemplate(te.control, "ate-env", "default-template")
		seedDerivedIn(t, te.control, "ate-env", "default-template", quotaImage(1))
		beforeCount := te.control.TemplateCount()
		ctx := t.Context()

		_, err := te.envClient.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: quotaImage(2),
		})
		assertQuotaRefusal(t, err, "ate-env", 1, 1)
		if got, _ := quotaRefused(t, te.metrics, "ate-env"); got != 1 {
			t.Errorf("quota refused after EnsureImageTemplate = %v, want 1", got)
		}

		stream, err := te.envClient.WarmImage(ctx, &ateenvv1alpha.WarmImageRequest{
			RootfsImage: quotaImage(3), WorkerSelector: d0Labels,
		})
		if err != nil {
			t.Fatalf("WarmImage open: %v", err)
		}
		assertQuotaRefusal(t, drainWarm(stream), "ate-env", 1, 1)
		if got, _ := quotaRefused(t, te.metrics, "ate-env"); got != 2 {
			t.Errorf("quota refused after WarmImage = %v, want 2", got)
		}
		if got := te.control.TemplateCount(); got != beforeCount {
			t.Errorf("TemplateCount = %d, want %d", got, beforeCount)
		}
		if _, creates := te.control.TemplateCalls(); creates != 0 {
			t.Errorf("CreateActorTemplate calls = %d, want 0", creates)
		}
		if got := len(te.control.Created()); got != 0 {
			t.Errorf("created actors = %d, want 0", got)
		}
	})

	t.Run("check_image_pull_outside_quota_cold_cache", func(t *testing.T) {
		te := newTelemetryEnv(t, false)
		te.srv.DerivedTemplatesPerAtespace = 1
		te.control.BornSuspended = true
		te.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
		seedGuestTemplate(te.control, "ate-env", "default-template")
		seedDerivedIn(t, te.control, "ate-env", "default-template", quotaImage(1))
		beforeCount := te.control.TemplateCount()

		// CheckImagePull creates an ephemeral pull-probe-<16 hex> template
		// outside getOrCreateImageTemplate and deletes it before returning.
		pullResp, err := te.envClient.CheckImagePull(t.Context(), &ateenvv1alpha.CheckImagePullRequest{
			RootfsImage: quotaImage(4), WorkerSelector: d0Labels,
		})
		if err != nil {
			t.Fatalf("CheckImagePull at limit: %v", err)
		}
		if pullResp.GetStatus() != ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK {
			t.Errorf("CheckImagePull status = %v, want OK", pullResp.GetStatus())
		}
		if got := te.control.ListTemplateCalls(); got != 0 {
			t.Errorf("ListActorTemplates calls = %d, want 0", got)
		}
		if got, _ := quotaRefused(t, te.metrics, "ate-env"); got != 0 {
			t.Errorf("quota refused after CheckImagePull = %v, want 0", got)
		}
		if got := te.control.TemplateCount(); got != beforeCount {
			t.Errorf("TemplateCount after CheckImagePull = %d, want %d", got, beforeCount)
		}
	})

	t.Run("ensure_and_warm_raise_cached_count", func(t *testing.T) {
		te := newTelemetryEnv(t, false)
		te.srv.DerivedTemplatesPerAtespace = 2
		te.control.BornSuspended = true
		te.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
		seedGuestTemplate(te.control, "ate-env", "default-template")
		ctx := t.Context()

		if _, err := te.envClient.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: quotaImage(1),
		}); err != nil {
			t.Fatalf("EnsureImageTemplate: %v", err)
		}
		stream, err := te.envClient.WarmImage(ctx, &ateenvv1alpha.WarmImageRequest{
			RootfsImage: quotaImage(2), WorkerSelector: d0Labels,
		})
		if err != nil {
			t.Fatalf("WarmImage open: %v", err)
		}
		if err := drainWarm(stream); err != nil {
			t.Fatalf("WarmImage stream: %v", err)
		}
		_, err = te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "third", RootfsImage: quotaImage(3),
		})
		assertQuotaRefusal(t, err, "ate-env", 2, 2)
		if got := te.control.ListTemplateCalls(); got != 1 {
			t.Errorf("ListActorTemplates calls = %d, want 1", got)
		}
	})
}

// TestTG2QuotaCacheAndLocalIncrement checks TG-2's 10 s per-atespace cache:
// local creates raise the cached count without extending its expiry, a delete
// stays hidden until 10 s elapse, and the next call after expiry lists again.
func TestTG2QuotaCacheAndLocalIncrement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		control, hook, srv, metrics := newInProcessQuotaServer(t, 2)
		seedGuestTemplate(control, "ate-env", "default-template")
		ctx := context.Background()

		// t=0: miss (list #1 sees 0), create img1 -> cached 1, expires at t=10s.
		resp1, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-1", RootfsImage: quotaImage(1),
		})
		if err != nil {
			t.Fatalf("create img1: %v", err)
		}
		if got := hook.lists(); got != 1 {
			t.Fatalf("lists after img1 = %d, want 1", got)
		}

		// t=5s: hit (cached 1), create img2 -> cached 2; expiry stays t=10s.
		time.Sleep(5 * time.Second)
		if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-2", RootfsImage: quotaImage(2),
		}); err != nil {
			t.Fatalf("create img2: %v", err)
		}
		if got := hook.lists(); got != 1 {
			t.Fatalf("lists after img2 = %d, want 1", got)
		}

		// t=5s: hit (cached 2), img3 refused.
		_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-3", RootfsImage: quotaImage(3),
		})
		assertQuotaRefusal(t, err, "ate-env", 2, 2)
		if got := hook.lists(); got != 1 {
			t.Fatalf("lists after refused img3 = %d, want 1", got)
		}

		// Delete img1; at t=10s-1ns the cached count still refuses img3.
		control.RemoveTemplate("ate-env", resp1.GetEnvironment().GetTemplate().GetName())
		time.Sleep(5*time.Second - time.Nanosecond)
		_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-3", RootfsImage: quotaImage(3),
		})
		assertQuotaRefusal(t, err, "ate-env", 2, 2)
		if got := hook.lists(); got != 1 {
			t.Fatalf("lists at 10s-1ns = %d, want 1", got)
		}
		if got, _ := quotaRefused(t, metrics, "ate-env"); got != 2 {
			t.Errorf("quota refused before expiry = %v, want 2", got)
		}

		// t=10s: expired (list #2 sees 1), img3 succeeds -> cached 2.
		time.Sleep(time.Nanosecond)
		if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-3", RootfsImage: quotaImage(3),
		}); err != nil {
			t.Fatalf("create img3 at 10s: %v", err)
		}
		if got := hook.lists(); got != 2 {
			t.Fatalf("lists at 10s = %d, want 2", got)
		}

		// t=10s: hit (cached 2), img4 refused.
		_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-4", RootfsImage: quotaImage(4),
		})
		assertQuotaRefusal(t, err, "ate-env", 2, 2)
		if got := hook.lists(); got != 2 {
			t.Fatalf("lists after img4 = %d, want 2", got)
		}
		if got, _ := quotaRefused(t, metrics, "ate-env"); got != 3 {
			t.Errorf("quota refused total = %v, want 3", got)
		}
	})
}

// TestTG2QuotaPaginatesAllPages checks TG-2 and TG-3 across multiple
// ListActorTemplates pages, including a failure on a later page.
func TestTG2QuotaPaginatesAllPages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		control, hook, srv, metrics := newInProcessQuotaServer(t, 5)
		control.MaxPageSize = 2
		seedGuestTemplate(control, "ate-env", "default-template")
		for i := 1; i <= 5; i++ {
			seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(i))
		}
		deleting := seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(6))
		deleting.Metadata.DeleteTime = timestamppb.Now()
		control.AddTemplate(deleting)
		seedGuestTemplate(control, "other", "default-template")
		seedDerivedIn(t, control, "other", "default-template", quotaImage(7))
		ctx := context.Background()

		// Fail on page 2 first: no partial count cached, no refusal counted.
		hook.setOnList(func(_ context.Context, req *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
			if req.GetOptions().GetPageToken() != "" {
				return nil, status.Error(codes.Unavailable, "page 2 failed")
			}
			return next()
		})
		_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-fail", RootfsImage: quotaImage(99),
		})
		if got := status.Code(err); got != codes.Unavailable {
			t.Fatalf("page 2 error code = %v (%v), want Unavailable", got, err)
		}
		if got := hook.lists(); got != 2 {
			t.Fatalf("lists on page 2 failure = %d, want 2", got)
		}
		if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
			t.Errorf("quota refused on page 2 failure = %v, want 0", got)
		}

		// Clear the error: 7 templates in ate-env at page size 2 take 4 pages.
		hook.setOnList(nil)
		_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-refused", RootfsImage: quotaImage(99),
		})
		assertQuotaRefusal(t, err, "ate-env", 5, 5)
		if got := hook.lists(); got != 6 {
			t.Fatalf("lists after full scan = %d, want 6 (2 + 4 pages)", got)
		}

		// A second call hits the cached count of 5.
		_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-refused-2", RootfsImage: quotaImage(100),
		})
		assertQuotaRefusal(t, err, "ate-env", 5, 5)
		if got := hook.lists(); got != 6 {
			t.Errorf("lists after cached refusal = %d, want 6", got)
		}
		if got, _ := quotaRefused(t, metrics, "ate-env"); got != 2 {
			t.Errorf("quota refused = %v, want 2", got)
		}
	})
}

// TestTG2QuotaListFailureFailsLoudly checks TG-2 when ListActorTemplates
// fails: the gRPC status code propagates over the wire, nothing is created,
// the error is not cached, and the refusal metric stays unchanged.
func TestTG2QuotaListFailureFailsLoudly(t *testing.T) {
	for _, code := range []codes.Code{
		codes.Unavailable,
		codes.PermissionDenied,
		codes.DeadlineExceeded,
		codes.Canceled,
		codes.NotFound,
		codes.ResourceExhausted,
	} {
		t.Run(code.String(), func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 2)
			seedGuestTemplate(control, "ate-env", "default-template")
			envClient := serveQuotaEnvClient(t, srv)
			ctx := t.Context()

			hook.setOnList(func(context.Context, *ateapipb.ListActorTemplatesRequest, func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
				return nil, status.Errorf(code, "control plane %s", code)
			})
			_, err := envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: quotaImage(1),
			})
			if got := status.Code(err); got != code {
				t.Fatalf("code = %v (%v), want %v", got, err, code)
			}
			if _, creates := control.TemplateCalls(); creates != 0 {
				t.Errorf("CreateActorTemplate calls = %d, want 0", creates)
			}
			if got := len(control.Created()); got != 0 {
				t.Errorf("created actors = %d, want 0", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
				t.Errorf("quota refused = %v, want 0", got)
			}

			// Clearing the error makes the next call list again and succeed.
			hook.setOnList(nil)
			if _, err := envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: quotaImage(1),
			}); err != nil {
				t.Fatalf("retry after list error: %v", err)
			}
			if got := hook.lists(); got != 2 {
				t.Errorf("lists = %d, want 2", got)
			}
		})
	}
}

// TestTG2QuotaDoesNotIncrementOnCreateFailureOrAlreadyExists checks TG-2:
// only a CreateActorTemplate that succeeds raises the replica's cached count.
func TestTG2QuotaDoesNotIncrementOnCreateFailureOrAlreadyExists(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		control, hook, srv, metrics := newInProcessQuotaServer(t, 2)
		seedGuestTemplate(control, "ate-env", "default-template")
		ctx := context.Background()

		// Create img1: list #1 sees 0, cached becomes 1.
		if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: quotaImage(1),
		}); err != nil {
			t.Fatalf("img1: %v", err)
		}

		// Failed CreateActorTemplate leaves cached count at 1.
		hook.setOnCreate(func(context.Context, *ateapipb.CreateActorTemplateRequest, func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
			return nil, status.Error(codes.Unavailable, "create failed")
		})
		if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: quotaImage(2),
		}); status.Code(err) != codes.Unavailable {
			t.Fatalf("failed create err = %v, want Unavailable", err)
		}

		// AlreadyExists (same digest, another replica won) leaves cached count at 1.
		hook.setOnCreate(func(_ context.Context, _ *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
			seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(2))
			return next()
		})
		if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: quotaImage(2),
		}); err != nil {
			t.Fatalf("AlreadyExists same digest: %v", err)
		}

		// AlreadyExists (colliding digest) returns FailedPrecondition and leaves cached count at 1.
		img3 := quotaImage(3)
		img3Collide := fmt.Sprintf("example.com/task@sha256:%012x%s", 3, strings.Repeat("f", 52))
		hook.setOnCreate(func(_ context.Context, _ *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
			seedDerivedIn(t, control, "ate-env", "default-template", img3Collide)
			return next()
		})
		if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: img3,
		}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("AlreadyExists colliding digest: err = %v, want FailedPrecondition", err)
		}

		// Cached count is still 1, so img4 succeeds (cached -> 2) and img5 is refused.
		hook.setOnCreate(nil)
		if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: quotaImage(4),
		}); err != nil {
			t.Fatalf("img4: %v (cached count was incremented unexpectedly)", err)
		}
		_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: quotaImage(5),
		})
		assertQuotaRefusal(t, err, "ate-env", 2, 2)
		if got := hook.lists(); got != 1 {
			t.Errorf("lists = %d, want 1", got)
		}
		if got, _ := quotaRefused(t, metrics, "ate-env"); got != 1 {
			t.Errorf("quota refused = %v, want 1", got)
		}
	})
}

// TestTG2QuotaOrderingBeforeList checks TG-2: unpinned images, missing bases,
// unknown atespaces, and underivable bases fail before ListActorTemplates or
// any quota-refusal sample.
func TestTG2QuotaOrderingBeforeList(t *testing.T) {
	control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
	seedGuestTemplate(control, "ate-env", "default-template")
	seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(1))
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "empty-base"},
	})
	ctx := t.Context()

	cases := []struct {
		name string
		req  *ateenvv1alpha.CreateEnvironmentRequest
		want codes.Code
	}{
		{
			name: "unpinned_image",
			req:  &ateenvv1alpha.CreateEnvironmentRequest{Id: "e1", RootfsImage: "example.com/task:latest"},
			want: codes.InvalidArgument,
		},
		{
			name: "missing_base",
			req: &ateenvv1alpha.CreateEnvironmentRequest{
				Id:          "e2",
				Template:    &ateenvv1alpha.Template{Name: "missing"},
				RootfsImage: quotaImage(2),
			},
			want: codes.FailedPrecondition,
		},
		{
			name: "unknown_atespace",
			req: &ateenvv1alpha.CreateEnvironmentRequest{
				Id:          "e3",
				Atespace:    "no-such-space",
				RootfsImage: quotaImage(2),
			},
			want: codes.FailedPrecondition,
		},
		{
			name: "underivable_base",
			req: &ateenvv1alpha.CreateEnvironmentRequest{
				Id:          "e4",
				Template:    &ateenvv1alpha.Template{Name: "empty-base"},
				RootfsImage: quotaImage(2),
			},
			want: codes.InvalidArgument,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := srv.CreateEnvironment(ctx, tc.req)
			if got := status.Code(err); got != tc.want {
				t.Errorf("code = %v (%v), want %v", got, err, tc.want)
			}
		})
	}
	if got := hook.lists(); got != 0 {
		t.Errorf("ListActorTemplates calls = %d, want 0", got)
	}
	if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
		t.Errorf("quota refused{ate-env} = %v, want 0", got)
	}
	if _, ok := quotaRefused(t, metrics, "no-such-space"); ok {
		t.Error("unexpected quota refused series for no-such-space")
	}
}

// TestTG2QuotaCrossAtespaceAndTemplateDefaults checks TG-2: the quota counts
// and records the resolved atespace where the derived template is created,
// and never issues a global ListActorTemplates call.
func TestTG2QuotaCrossAtespaceAndTemplateDefaults(t *testing.T) {
	control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
	seedGuestTemplate(control, "team-a", "default-template")
	seedDerivedIn(t, control, "team-a", "default-template", quotaImage(1))
	seedGuestTemplate(control, "team-b", "default-template")
	envClient := serveQuotaEnvClient(t, srv)
	ctx := t.Context()

	// Empty request atespace falls back to template.atespace (team-a).
	_, err := envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:          "a-1",
		Template:    &ateenvv1alpha.Template{Atespace: "team-a"},
		RootfsImage: quotaImage(2),
	})
	assertQuotaRefusal(t, err, "team-a", 1, 1)

	_, err = envClient.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
		Template:    &ateenvv1alpha.Template{Atespace: "team-a"},
		RootfsImage: quotaImage(2),
	})
	assertQuotaRefusal(t, err, "team-a", 1, 1)

	stream, err := envClient.WarmImage(ctx, &ateenvv1alpha.WarmImageRequest{
		Template:    &ateenvv1alpha.Template{Atespace: "team-a"},
		RootfsImage: quotaImage(2),
	})
	if err != nil {
		t.Fatalf("WarmImage open: %v", err)
	}
	assertQuotaRefusal(t, drainWarm(stream), "team-a", 1, 1)

	// Non-empty request atespace (team-b) wins over template.atespace (team-a),
	// and derived.Metadata.Atespace stays team-b even if the base omits it.
	hook.setOnGet(func(_ context.Context, req *ateapipb.GetActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
		tmpl, err := next()
		if err == nil && req.GetActorTemplate().GetAtespace() == "team-b" && req.GetActorTemplate().GetName() == "default-template" {
			tmpl.Metadata.Atespace = ""
		}
		return tmpl, err
	})
	var createdSpace atomic.Value
	hook.setOnCreate(func(_ context.Context, req *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
		createdSpace.Store(req.GetActorTemplate().GetMetadata().GetAtespace())
		return next()
	})
	if _, err := envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:          "b-1",
		Atespace:    "team-b",
		Template:    &ateenvv1alpha.Template{Atespace: "team-a"},
		RootfsImage: quotaImage(2),
	}); err != nil {
		t.Fatalf("create in team-b: %v", err)
	}
	if got := createdSpace.Load(); got != "team-b" {
		t.Errorf("created template atespace = %v, want team-b", got)
	}
	_, err = envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:          "b-2",
		Atespace:    "team-b",
		RootfsImage: quotaImage(3),
	})
	assertQuotaRefusal(t, err, "team-b", 1, 1)

	if got, _ := quotaRefused(t, metrics, "team-a"); got != 3 {
		t.Errorf("quota refused{team-a} = %v, want 3", got)
	}
	if got, _ := quotaRefused(t, metrics, "team-b"); got != 1 {
		t.Errorf("quota refused{team-b} = %v, want 1", got)
	}
	if got, want := hook.spaces(), []string{"team-a", "team-b"}; !slices.Equal(got, want) {
		t.Errorf("listed atespaces = %q, want %q", got, want)
	}
}

// TestTG2QuotaConcurrentListAndCreate checks TG-2 concurrency: concurrent
// misses per atespace coalesce without holding a mutex across
// ListActorTemplates, an earlier-started list cannot overwrite a later-started
// refresh, overlapping lists and local creates neither drop nor double-count,
// and concurrent callers for the same image at the last slot reuse the winner.
func TestTG2QuotaConcurrentListAndCreate(t *testing.T) {
	t.Run("coalesces_concurrent_misses_and_one_cancel_keeps_siblings", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const callers = 20
			control, hook, srv, _ := newInProcessQuotaServer(t, callers)
			seedGuestTemplate(control, "ate-env", "default-template")
			seedGuestTemplate(control, "other", "default-template")

			entered := make(chan struct{})
			release := make(chan struct{})
			closeRelease := sync.OnceFunc(func() { close(release) })
			defer closeRelease()
			var mainLists atomic.Int32
			var listCtxCanceled atomic.Bool
			hook.setOnList(func(ctx context.Context, req *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
				if req.GetAtespace() == "ate-env" && mainLists.Add(1) == 1 {
					close(entered)
					<-release
					listCtxCanceled.Store(ctx.Err() != nil)
				}
				return next()
			})

			// Start caller 0 first so it owns the shared refresh, then cancel
			// it after siblings join to confirm context.WithoutCancel.
			ctx0, cancel0 := context.WithCancel(context.Background())
			defer cancel0()
			errs := make([]chan error, callers)
			errs[0] = make(chan error, 1)
			go func() {
				_, err := srv.EnsureImageTemplate(ctx0, &ateenvv1alpha.EnsureImageTemplateRequest{
					RootfsImage: quotaImage(1),
				})
				errs[0] <- err
			}()
			<-entered

			for i := 1; i < callers; i++ {
				errs[i] = make(chan error, 1)
				go func(i int) {
					_, err := srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
						RootfsImage: quotaImage(i + 1),
					})
					errs[i] <- err
				}(i)
			}
			synctest.Wait()

			// Another atespace proceeds while ate-env's list is blocked.
			if _, err := srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				Template:    &ateenvv1alpha.Template{Atespace: "other"},
				RootfsImage: quotaImage(100),
			}); err != nil {
				t.Fatalf("other atespace while ate-env blocked: %v", err)
			}

			// Canceling the leader returns Canceled without canceling the shared list.
			cancel0()
			if got := status.Code(<-errs[0]); got != codes.Canceled {
				t.Fatalf("canceled waiter code = %v, want Canceled", got)
			}
			synctest.Wait()

			closeRelease()
			for i := 1; i < callers; i++ {
				if err := <-errs[i]; err != nil {
					t.Errorf("caller %d: %v", i, err)
				}
			}
			if listCtxCanceled.Load() {
				t.Error("shared list context was canceled while siblings waited")
			}
			if got := mainLists.Load(); got != 1 {
				t.Errorf("ate-env ListActorTemplates calls = %d, want 1", got)
			}
		})
	})

	t.Run("canceling_all_waiters_cancels_and_evicts_shared_list", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, _ := newInProcessQuotaServer(t, 2)
			seedGuestTemplate(control, "ate-env", "default-template")

			entered1 := make(chan struct{})
			canceled1 := make(chan error, 1)
			var calls atomic.Int32
			hook.setOnList(func(ctx context.Context, _ *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
				if calls.Add(1) == 1 {
					close(entered1)
					<-ctx.Done()
					canceled1 <- ctx.Err()
					return nil, status.FromContextError(ctx.Err()).Err()
				}
				return next()
			})

			start := time.Now()
			ctx1, cancel1 := context.WithCancel(context.Background())
			ctx2, cancel2 := context.WithCancel(context.Background())
			defer cancel1()
			defer cancel2()
			err1, err2 := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := srv.EnsureImageTemplate(ctx1, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
				err1 <- err
			}()
			go func() {
				_, err := srv.EnsureImageTemplate(ctx2, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(2)})
				err2 <- err
			}()
			<-entered1
			synctest.Wait()

			cancel1()
			if got := status.Code(<-err1); got != codes.Canceled {
				t.Fatalf("waiter 1 code = %v, want Canceled", got)
			}
			cancel2()
			if got := status.Code(<-err2); got != codes.Canceled {
				t.Fatalf("waiter 2 code = %v, want Canceled", got)
			}
			if got := <-canceled1; !errors.Is(got, context.Canceled) {
				t.Fatalf("shared list ctx.Err() = %v, want context.Canceled", got)
			}
			if got := time.Since(start); got != 0 {
				t.Errorf("shared list canceled after %v, want immediate (0s)", got)
			}

			if _, err := srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(3),
			}); err != nil {
				t.Fatalf("caller 3 after eviction: %v", err)
			}
			if got := hook.lists(); got != 2 {
				t.Errorf("lists = %d, want 2", got)
			}
		})
	})

	t.Run("shared_refresh_times_out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedGuestTemplate(control, "ate-env", "default-template")

			hook.setOnList(func(ctx context.Context, _ *ateapipb.ListActorTemplatesRequest, _ func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			})

			start := time.Now()
			_, err := srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(1),
			})
			if got := status.Code(err); got != codes.DeadlineExceeded {
				t.Fatalf("code = %v (%v), want DeadlineExceeded", got, err)
			}
			if got := time.Since(start); got != 30*time.Second {
				t.Errorf("elapsed = %v, want 30s", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
				t.Errorf("quota refused = %v, want 0", got)
			}

			hook.setOnList(nil)
			if _, err := srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(1),
			}); err != nil {
				t.Fatalf("retry after timeout: %v", err)
			}
		})
	})

	t.Run("stale_list_does_not_overwrite_newer_refresh", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, _ := newInProcessQuotaServer(t, 3)
			seedGuestTemplate(control, "ate-env", "default-template")
			ctx := context.Background()

			var call atomic.Int32
			enteredA := make(chan struct{})
			releaseA := make(chan struct{})
			closeReleaseA := sync.OnceFunc(func() { close(releaseA) })
			defer closeReleaseA()
			hook.setOnList(func(_ context.Context, _ *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
				resp, err := next()
				if call.Add(1) == 1 {
					close(enteredA)
					<-releaseA
				}
				return resp, err
			})

			// Start A (seq 1, snapshot 0 at t=0), then cancel A so its shared
			// refresh detaches while its late reply stays in flight.
			ctxA, cancelA := context.WithCancel(ctx)
			defer cancelA()
			errA := make(chan error, 1)
			go func() {
				_, err := srv.EnsureImageTemplate(ctxA, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
				errA <- err
			}()
			<-enteredA
			cancelA()
			if got := status.Code(<-errA); got != codes.Canceled {
				t.Fatalf("A code = %v, want Canceled", got)
			}

			// While A's list is still returning, another replica creates img10,
			// B lists at t=5s (sees 1) and creates img2 (2), and C hits the
			// cache and creates img3 (3).
			time.Sleep(5 * time.Second)
			seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(10))
			if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(2)}); err != nil {
				t.Fatalf("B: %v", err)
			}
			if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(3)}); err != nil {
				t.Fatalf("C: %v", err)
			}
			if got := hook.lists(); got != 2 {
				t.Fatalf("lists while A blocked = %d, want 2", got)
			}

			// Release A with its stale snapshot of 0: B's cached count 3 and
			// t=15s expiry stay intact.
			closeReleaseA()
			synctest.Wait()

			// At t=12s (past A's t=10s, inside B's t=15s), D still hits 3.
			time.Sleep(7 * time.Second)
			_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(4)})
			assertQuotaRefusal(t, err, "ate-env", 3, 3)
			if got := hook.lists(); got != 2 {
				t.Errorf("lists after D = %d, want 2", got)
			}
		})
	})

	for _, included := range []bool{false, true} {
		name := "local_create_omitted_from_inflight_list"
		if included {
			name = "local_create_included_in_inflight_list"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				control, hook, srv, _ := newInProcessQuotaServer(t, 2)
				seedGuestTemplate(control, "ate-env", "default-template")
				ctx := context.Background()

				enteredCreateA := make(chan struct{})
				releaseCreateA := make(chan struct{})
				closeCreateA := sync.OnceFunc(func() { close(releaseCreateA) })
				defer closeCreateA()
				var creates atomic.Int32
				hook.setOnCreate(func(_ context.Context, _ *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
					if creates.Add(1) == 1 {
						close(enteredCreateA)
						<-releaseCreateA
					}
					return next()
				})

				errA := make(chan error, 1)
				go func() {
					_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
					errA <- err
				}()
				<-enteredCreateA

				// Expire A's cached count while A's CreateActorTemplate is in flight.
				time.Sleep(10 * time.Second)

				enteredListB := make(chan struct{})
				releaseListB := make(chan struct{})
				closeListB := sync.OnceFunc(func() { close(releaseListB) })
				defer closeListB()
				var lists atomic.Int32
				hook.setOnList(func(_ context.Context, _ *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
					if lists.Add(1) != 1 {
						return next()
					}
					if included {
						close(enteredListB)
						<-releaseListB
						return next()
					}
					resp, err := next()
					close(enteredListB)
					<-releaseListB
					return resp, err
				})

				errB := make(chan error, 1)
				go func() {
					_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(2)})
					errB <- err
				}()
				<-enteredListB

				// Let A finish creating img1 while B's list is in flight.
				closeCreateA()
				if err := <-errA; err != nil {
					t.Fatalf("A: %v", err)
				}

				// Release B: in both cases B must see count 1 (img1), create
				// img2 (cached -> 2), and C must be refused with count 2.
				closeListB()
				if err := <-errB; err != nil {
					t.Fatalf("B: %v", err)
				}
				_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(3)})
				assertQuotaRefusal(t, err, "ate-env", 2, 2)
				if got := hook.lists(); got != 2 {
					t.Errorf("lists = %d, want 2", got)
				}
			})
		})
	}

	t.Run("newer_list_keeps_create_recorded_after_older_list_stored", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, _ := newInProcessQuotaServer(t, 2)
			seedGuestTemplate(control, "ate-env", "default-template")
			ctx := context.Background()

			var call atomic.Int32
			enteredA, releaseA := make(chan struct{}), make(chan struct{})
			enteredB, releaseB := make(chan struct{}), make(chan struct{})
			closeA := sync.OnceFunc(func() { close(releaseA) })
			closeB := sync.OnceFunc(func() { close(releaseB) })
			defer closeA()
			defer closeB()
			hook.setOnList(func(_ context.Context, _ *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
				resp, err := next()
				switch call.Add(1) {
				case 1:
					close(enteredA)
					<-releaseA
				case 2:
					close(enteredB)
					<-releaseB
				}
				return resp, err
			})

			ctxA, cancelA := context.WithCancel(ctx)
			defer cancelA()
			errA := make(chan error, 1)
			go func() {
				_, err := srv.EnsureImageTemplate(ctxA, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
				errA <- err
			}()
			<-enteredA
			cancelA()
			<-errA

			errB := make(chan error, 1)
			go func() {
				_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(2)})
				errB <- err
			}()
			<-enteredB

			// A (seq 1) finishes first and stores 0; C hits cache and creates
			// img1 while B (seq 2) still holds a snapshot of 0.
			closeA()
			synctest.Wait()
			if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)}); err != nil {
				t.Fatalf("C: %v", err)
			}

			// B (seq 2) finishes and merges img1 -> 1, then creates img2 -> 2.
			closeB()
			if err := <-errB; err != nil {
				t.Fatalf("B: %v", err)
			}

			_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(3)})
			assertQuotaRefusal(t, err, "ate-env", 2, 2)
			if got := hook.lists(); got != 2 {
				t.Errorf("lists = %d, want 2", got)
			}
		})
	})

	for _, acrossTTL := range []bool{true, false} {
		name := "committed_create_before_list_store_across_ttl"
		if !acrossTTL {
			name = "committed_create_before_list_store_overlapping_refresh"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				control, hook, srv, _ := newInProcessQuotaServer(t, 3)
				seedGuestTemplate(control, "ate-env", "default-template")
				ctx := context.Background()

				committedA := make(chan struct{})
				releaseCreateA := make(chan struct{})
				closeCreateA := sync.OnceFunc(func() { close(releaseCreateA) })
				defer closeCreateA()
				var creates atomic.Int32
				hook.setOnCreate(func(_ context.Context, _ *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
					if creates.Add(1) == 1 {
						resp, err := next()
						close(committedA)
						<-releaseCreateA
						return resp, err
					}
					return next()
				})

				var errA, errB chan error
				if acrossTTL {
					errA = make(chan error, 1)
					go func() {
						_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
						errA <- err
					}()
					<-committedA
					time.Sleep(10 * time.Second)

					// B lists [img1] (1), stores seq 2, and creates img2 (2).
					if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(2)}); err != nil {
						t.Fatalf("B: %v", err)
					}
				} else {
					entered1, release1 := make(chan struct{}), make(chan struct{})
					entered2, release2 := make(chan struct{}), make(chan struct{})
					close1 := sync.OnceFunc(func() { close(release1) })
					close2 := sync.OnceFunc(func() { close(release2) })
					defer close1()
					defer close2()
					var lists atomic.Int32
					hook.setOnList(func(_ context.Context, _ *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
						switch lists.Add(1) {
						case 1:
							resp, err := next()
							close(entered1)
							<-release1
							return resp, err
						case 2:
							close(entered2)
							<-release2
							return next()
						}
						return next()
					})

					ctx0, cancel0 := context.WithCancel(ctx)
					defer cancel0()
					err0 := make(chan error, 1)
					go func() {
						_, err := srv.EnsureImageTemplate(ctx0, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
						err0 <- err
					}()
					<-entered1
					cancel0()
					<-err0

					errB = make(chan error, 1)
					go func() {
						_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(2)})
						errB <- err
					}()
					<-entered2

					// seq 1 stores 0; A hits cache, commits img1, and blocks before returning.
					close1()
					synctest.Wait()
					errA = make(chan error, 1)
					go func() {
						_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
						errA <- err
					}()
					<-committedA

					// seq 2 lists [img1] (1), stores, and B creates img2 (2).
					close2()
					if err := <-errB; err != nil {
						t.Fatalf("B: %v", err)
					}
				}

				// A's delayed reply finishes: img1 was already in B's list, so
				// the cached count stays 2.
				closeCreateA()
				if err := <-errA; err != nil {
					t.Fatalf("A: %v", err)
				}
				if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(3)}); err != nil {
					t.Fatalf("C at 2/3: %v (img1 double-counted)", err)
				}
				_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(4)})
				assertQuotaRefusal(t, err, "ate-env", 3, 3)
				if got := hook.lists(); got != 2 {
					t.Errorf("lists = %d, want 2", got)
				}
			})
		})
	}

	t.Run("same_image_at_last_slot_reuses_winner", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			imgB     string
			wantCode codes.Code
		}{
			{name: "matching_digest", imgB: quotaImage(1), wantCode: codes.OK},
			{
				name:     "colliding_digest",
				imgB:     fmt.Sprintf("example.com/other@sha256:%012x%s", 1, strings.Repeat("f", 52)),
				wantCode: codes.FailedPrecondition,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
					seedGuestTemplate(control, "ate-env", "default-template")
					ctx := context.Background()

					enteredBase := make(chan struct{})
					releaseBase := make(chan struct{})
					closeBase := sync.OnceFunc(func() { close(releaseBase) })
					defer closeBase()
					var baseGets atomic.Int32
					hook.setOnGet(func(_ context.Context, req *ateapipb.GetActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
						if req.GetActorTemplate().GetName() == "default-template" && baseGets.Add(1) == 1 {
							close(enteredBase)
							<-releaseBase
						}
						return next()
					})

					errB := make(chan error, 1)
					go func() {
						_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
							Id: "env-b", RootfsImage: tc.imgB,
						})
						errB <- err
					}()
					<-enteredBase

					if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-a", RootfsImage: quotaImage(1),
					}); err != nil {
						t.Fatalf("A: %v", err)
					}

					closeBase()
					if err := <-errB; status.Code(err) != tc.wantCode {
						t.Fatalf("B code = %v (%v), want %v", status.Code(err), err, tc.wantCode)
					}
					if _, creates := control.TemplateCalls(); creates != 1 {
						t.Errorf("CreateActorTemplate calls = %d, want 1", creates)
					}
					if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
						t.Errorf("quota refused = %v, want 0", got)
					}
				})
			})
		}

		t.Run("paused_in_list", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
				seedGuestTemplate(control, "ate-env", "default-template")
				ctx := context.Background()

				enteredCreateA, releaseCreateA := make(chan struct{}), make(chan struct{})
				closeCreateA := sync.OnceFunc(func() { close(releaseCreateA) })
				defer closeCreateA()
				var creates atomic.Int32
				hook.setOnCreate(func(_ context.Context, _ *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
					if creates.Add(1) == 1 {
						close(enteredCreateA)
						<-releaseCreateA
					}
					return next()
				})

				errA := make(chan error, 1)
				go func() {
					_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
					errA <- err
				}()
				<-enteredCreateA
				time.Sleep(10 * time.Second)

				enteredListB, releaseListB := make(chan struct{}), make(chan struct{})
				closeListB := sync.OnceFunc(func() { close(releaseListB) })
				defer closeListB()
				var lists atomic.Int32
				hook.setOnList(func(_ context.Context, _ *ateapipb.ListActorTemplatesRequest, next func() (*ateapipb.ListActorTemplatesResponse, error)) (*ateapipb.ListActorTemplatesResponse, error) {
					if lists.Add(1) == 1 {
						close(enteredListB)
						<-releaseListB
					}
					return next()
				})

				errB := make(chan error, 1)
				go func() {
					_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: quotaImage(1)})
					errB <- err
				}()
				<-enteredListB

				closeCreateA()
				if err := <-errA; err != nil {
					t.Fatalf("A: %v", err)
				}
				closeListB()
				if err := <-errB; err != nil {
					t.Fatalf("B: %v", err)
				}
				if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
					t.Errorf("quota refused = %v, want 0", got)
				}
			})
		})

		t.Run("reread_error_propagates_without_refusal", func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedGuestTemplate(control, "ate-env", "default-template")
			seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(1))
			img2 := quotaImage(2)
			name2, err := ate.ImageTemplateName("default-template", img2)
			if err != nil {
				t.Fatal(err)
			}
			var gets atomic.Int32
			hook.setOnGet(func(_ context.Context, req *ateapipb.GetActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				if req.GetActorTemplate().GetName() == name2 && gets.Add(1) == 2 {
					return nil, status.Error(codes.Unavailable, "reread down")
				}
				return next()
			})

			_, err = srv.EnsureImageTemplate(t.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{RootfsImage: img2})
			if got := status.Code(err); got != codes.Unavailable {
				t.Fatalf("code = %v (%v), want Unavailable", got, err)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
				t.Errorf("quota refused = %v, want 0", got)
			}
		})

		t.Run("reread_deleting_winner_waits_and_refuses_without_actor", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
				seedGuestTemplate(control, "ate-env", "default-template")
				seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(1))
				img2 := quotaImage(2)
				name2, err := ate.ImageTemplateName("default-template", img2)
				if err != nil {
					t.Fatal(err)
				}
				var gets atomic.Int32
				hook.setOnGet(func(_ context.Context, req *ateapipb.GetActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
					if req.GetActorTemplate().GetName() == name2 && gets.Add(1) == 2 {
						winner := seedDerivedIn(t, control, "ate-env", "default-template", img2)
						winner.Metadata.DeleteTime = timestamppb.New(time.Now())
						control.AddTemplate(winner)
					}
					return next()
				})

				start := time.Now()
				_, err = srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "deleting-winner", RootfsImage: img2,
				})
				if got := status.Code(err); got != codes.Unavailable || !strings.Contains(err.Error(), name2) {
					t.Fatalf("err = %v, want Unavailable naming %q", err, name2)
				}
				if elapsed := time.Since(start); elapsed < 30*time.Second {
					t.Errorf("elapsed = %v, want >= 30s (TG-8 wait)", elapsed)
				}
				if got := control.Creates(); got != 0 {
					t.Errorf("actor creates = %d, want 0", got)
				}
				if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
					t.Errorf("quota refused = %v, want 0", got)
				}
			})
		})
	})
}

// TestTG3QuotaCountsDerivedOnly checks TG-3: only derived templates of the
// atespace without delete_time count toward the quota.
func TestTG3QuotaCountsDerivedOnly(t *testing.T) {
	control, _, srv, _ := newInProcessQuotaServer(t, 2)
	seedGuestTemplate(control, "ate-env", "default-template")
	base := control.Template("ate-env", "default-template")

	// Injected base (guest image volume, no -<12 hex> suffix).
	injected, err := apiservice.DeriveImageTemplate(base, "injected-base", quotaImage(10))
	if err != nil {
		t.Fatal(err)
	}
	control.AddTemplate(injected)

	// Guest image volume with mismatched -<12 hex> suffix.
	mismatch, err := apiservice.DeriveImageTemplate(base, "default-template-ffffffffffff", quotaImage(11))
	if err != nil {
		t.Fatal(err)
	}
	control.AddTemplate(mismatch)

	// Matching -<12 hex> suffix without a guest image volume.
	noGuestName, err := ate.ImageTemplateName("default-template", quotaImage(12))
	if err != nil {
		t.Fatal(err)
	}
	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:   &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: noGuestName},
		Containers: []*ateapipb.Container{{Name: "guest", Image: quotaImage(12)}},
	})

	// Ephemeral CheckImagePull probe template (pull-probe-<16 hex>).
	probe, err := apiservice.DeriveImageTemplate(base, "pull-probe-0123456789abcdef", quotaImage(13))
	if err != nil {
		t.Fatal(err)
	}
	control.AddTemplate(probe)

	// Derived templates with delete_time set (current timestamp and zero proto).
	del1 := seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(14))
	del1.Metadata.DeleteTime = timestamppb.Now()
	control.AddTemplate(del1)
	del2 := seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(15))
	del2.Metadata.DeleteTime = &timestamppb.Timestamp{}
	control.AddTemplate(del2)

	// Live derived template in another atespace.
	seedGuestTemplate(control, "other", "default-template")
	seedDerivedIn(t, control, "other", "default-template", quotaImage(16))

	// One live derived template in ate-env.
	seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(1))

	ctx := t.Context()
	// Count is 1 < 2: one new derived template succeeds (count -> 2).
	if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "allowed", RootfsImage: quotaImage(2),
	}); err != nil {
		t.Fatalf("create at count 1/2: %v", err)
	}
	// Count is now 2 == 2: the next new derived template is refused.
	_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "refused", RootfsImage: quotaImage(3),
	})
	assertQuotaRefusal(t, err, "ate-env", 2, 2)
}

// TestTG4ExistingTemplateIsNeverRefused checks TG-4: calls on an existing
// derived template succeed at any count and make no ListActorTemplates call.
func TestTG4ExistingTemplateIsNeverRefused(t *testing.T) {
	te := newTelemetryEnv(t, false)
	te.srv.DerivedTemplatesPerAtespace = 1
	te.control.BornSuspended = true
	te.control.AddWorker(fakecontrol.Worker("ate-system", "pool-d0", "node-d0-1", d0Labels, 8))
	seedGuestTemplate(te.control, "ate-env", "default-template")
	img1 := quotaImage(1)
	d1 := seedDerivedIn(t, te.control, "ate-env", "default-template", img1)
	seedDerivedIn(t, te.control, "ate-env", "default-template", quotaImage(2))
	ctx := t.Context()

	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "same-ref", RootfsImage: img1,
	}); err != nil {
		t.Fatalf("CreateEnvironment(same ref): %v", err)
	}
	mirror := strings.Replace(img1, "example.com/task", "mirror.example/task", 1)
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "mirror-ref", RootfsImage: mirror,
	}); err != nil {
		t.Fatalf("CreateEnvironment(mirror ref): %v", err)
	}
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "direct", Template: &ateenvv1alpha.Template{Name: d1.GetMetadata().GetName()},
	}); err != nil {
		t.Fatalf("CreateEnvironment(direct): %v", err)
	}
	if _, err := te.envClient.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
		RootfsImage: img1,
	}); err != nil {
		t.Fatalf("EnsureImageTemplate: %v", err)
	}
	stream, err := te.envClient.WarmImage(ctx, &ateenvv1alpha.WarmImageRequest{
		RootfsImage: img1, WorkerSelector: d0Labels,
	})
	if err != nil {
		t.Fatalf("WarmImage open: %v", err)
	}
	if err := drainWarm(stream); err != nil {
		t.Fatalf("WarmImage stream: %v", err)
	}

	// Colliding digest on the existing name still fails with FailedPrecondition
	// without listing templates.
	collide := fmt.Sprintf("example.com/task@sha256:%012x%s", 1, strings.Repeat("f", 52))
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "collide", RootfsImage: collide,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("colliding digest err = %v, want FailedPrecondition", err)
	}

	if got := te.control.ListTemplateCalls(); got != 0 {
		t.Errorf("ListActorTemplates calls = %d, want 0", got)
	}
	if got, _ := quotaRefused(t, te.metrics, "ate-env"); got != 0 {
		t.Errorf("quota refused = %v, want 0", got)
	}
}

// TestTG5RecreateIsNotRefused checks TG-5: recreating a failed derived
// template (AE-5) succeeds at or above the limit without listing templates,
// and does not double-count in the cache.
func TestTG5RecreateIsNotRefused(t *testing.T) {
	t.Run("at_limit_cold_cache", func(t *testing.T) {
		te := newTelemetryEnv(t, false)
		te.srv.DerivedTemplatesPerAtespace = 1
		seedDerivedTemplate(t, te.control, failedGolden(), time.Hour)
		createOnDerived(t, te.envClient, "seeded")
		te.control.RequireTemplate = true

		if _, err := te.envClient.CreateEnvironment(t.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "recreated", RootfsImage: testRootfsImage,
		}); err != nil {
			t.Fatalf("CreateEnvironment: %v", err)
		}
		tmpl := te.control.Template("ate-env", testDerivedTemplate)
		if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" {
			t.Fatalf("template after recreate = %v, want a new uid", tmpl)
		}
		if deletes, creates := te.control.TemplateCalls(); deletes != 1 || creates != 1 {
			t.Errorf("TemplateCalls = (deletes=%d, creates=%d), want (1, 1)", deletes, creates)
		}
		if got := te.control.ListTemplateCalls(); got != 0 {
			t.Errorf("ListActorTemplates calls = %d, want 0", got)
		}
		if got, _ := quotaRefused(t, te.metrics, "ate-env"); got != 0 {
			t.Errorf("quota refused = %v, want 0", got)
		}
	})

	t.Run("above_limit_warm_cache", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(2))
			control.RequireTemplate = true
			ctx := context.Background()

			// Warm the cache at count 2 (above limit 1).
			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "refused", RootfsImage: quotaImage(3),
			})
			assertQuotaRefusal(t, err, "ate-env", 2, 1)

			// Recreate still succeeds without another list or refusal sample.
			if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "recreated", RootfsImage: testRootfsImage,
			}); err != nil {
				t.Fatalf("CreateEnvironment recreate: %v", err)
			}
			tmpl := control.Template("ate-env", testDerivedTemplate)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" {
				t.Fatalf("template after recreate = %v, want a new uid", tmpl)
			}
			if got := hook.lists(); got != 1 {
				t.Errorf("lists = %d, want 1", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 1 {
				t.Errorf("quota refused = %v, want 1", got)
			}
		})
	})

	t.Run("does_not_double_count_in_cache", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, _ := newInProcessQuotaServer(t, 3)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			ctx := context.Background()

			// List #1 sees 1 (the failed template); creating img2 raises cache to 2.
			if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(2),
			}); err != nil {
				t.Fatalf("img2: %v", err)
			}
			// Recreating the failed template replaces it; cache must stay 2.
			if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: testRootfsImage,
			}); err != nil {
				t.Fatalf("recreate: %v", err)
			}
			if got := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid(); got == "seeded" {
				t.Fatal("failed template was not recreated")
			}
			// img3 succeeds (cache 2 -> 3); img4 is refused with count 3.
			if _, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(3),
			}); err != nil {
				t.Fatalf("img3: %v (recreate double-counted in cache)", err)
			}
			_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(4),
			})
			assertQuotaRefusal(t, err, "ate-env", 3, 3)
			if got := hook.lists(); got != 1 {
				t.Errorf("lists = %d, want 1", got)
			}
		})
	})

	t.Run("reconciles_refresh_during_replacement_gap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			ctx := context.Background()

			enteredCreateA := make(chan struct{})
			releaseCreateA := make(chan struct{})
			closeReleaseA := sync.OnceFunc(func() { close(releaseCreateA) })
			defer closeReleaseA()
			hook.setOnCreate(func(_ context.Context, req *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				if req.GetActorTemplate().GetMetadata().GetName() == testDerivedTemplate {
					close(enteredCreateA)
					<-releaseCreateA
					return next()
				}
				return nil, status.Error(codes.Unavailable, "transient")
			})

			errA := make(chan error, 1)
			go func() {
				_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
					RootfsImage: testRootfsImage,
				})
				errA <- err
			}()
			<-enteredCreateA

			// Ensure B while A's replacement is between DeleteActorTemplate and
			// CreateActorTemplate: B's cold list sees 0 templates, then B's create fails.
			_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(2),
			})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("B code = %v (%v), want Unavailable", status.Code(err), err)
			}

			// Finish A and verify its replacement got a new UID.
			closeReleaseA()
			if err := <-errA; err != nil {
				t.Fatalf("A recreate: %v", err)
			}
			gotTmpl := control.Template("ate-env", testDerivedTemplate)
			if gotTmpl == nil || gotTmpl.GetMetadata().GetUid() == "" || gotTmpl.GetMetadata().GetUid() == "seeded" {
				t.Fatalf("template after recreate = %v, want new uid", gotTmpl)
			}

			// C on the same replica must still hit the limit with only the single list call.
			_, err = srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(3),
			})
			assertQuotaRefusal(t, err, "ate-env", 1, 1)
			if got := hook.lists(); got != 1 {
				t.Errorf("lists = %d, want 1", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 1 {
				t.Errorf("quota refused = %v, want 1", got)
			}
		})
	})

	t.Run("reconciles_already_deleting_template", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			deleting := control.Template("ate-env", testDerivedTemplate)
			// Old enough for recreateDue to resume a stuck partial delete (TG-8).
			deleting.Metadata.DeleteTime = timestamppb.New(time.Now().Add(-time.Hour))
			control.AddTemplate(deleting)
			ctx := context.Background()

			bName, err := ate.ImageTemplateName("default-template", quotaImage(2))
			if err != nil {
				t.Fatal(err)
			}
			cName, err := ate.ImageTemplateName("default-template", quotaImage(3))
			if err != nil {
				t.Fatal(err)
			}

			enteredDeleteA := make(chan struct{})
			signalDeleteA := sync.OnceFunc(func() { close(enteredDeleteA) })
			releaseDeleteA := make(chan struct{})
			closeReleaseA := sync.OnceFunc(func() { close(releaseDeleteA) })
			defer closeReleaseA()
			hook.setOnDelete(func(_ context.Context, req *ateapipb.DeleteActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				if req.GetActorTemplate().GetName() == testDerivedTemplate {
					signalDeleteA()
					<-releaseDeleteA
				}
				return next()
			})
			hook.setOnCreate(func(_ context.Context, req *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				if req.GetActorTemplate().GetMetadata().GetName() == bName {
					return nil, status.Error(codes.Unavailable, "transient")
				}
				return next()
			})

			// List #1 warms the cache at 0 because A already carries delete_time.
			_, err = srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(2),
			})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("B warm code = %v (%v), want Unavailable", status.Code(err), err)
			}
			if got := hook.lists(); got != 1 {
				t.Fatalf("lists after warm = %d, want 1", got)
			}

			// Start A's replacement and pause right after beginReplace, before
			// DeleteActorTemplate removes the old deleting row.
			errA := make(chan error, 1)
			go func() {
				_, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
					RootfsImage: testRootfsImage,
				})
				errA <- err
			}()
			<-enteredDeleteA

			// List #2 runs because beginReplace dropped list #1, stores count 0
			// with the old deleting row still present, and B's create fails.
			_, err = srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(2),
			})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("B during replace code = %v (%v), want Unavailable", status.Code(err), err)
			}
			if got := hook.lists(); got != 2 {
				t.Fatalf("lists during replace = %d, want 2 (warm + re-list after invalidate)", got)
			}

			// Finish A and verify its replacement got a new live UID.
			closeReleaseA()
			if err := <-errA; err != nil {
				t.Fatalf("A recreate: %v", err)
			}
			gotTmpl := control.Template("ate-env", testDerivedTemplate)
			if gotTmpl == nil || gotTmpl.GetMetadata().GetUid() == "" || gotTmpl.GetMetadata().GetUid() == "seeded" || gotTmpl.GetMetadata().GetDeleteTime() != nil {
				t.Fatalf("template after recreate = %v, want new live uid", gotTmpl)
			}

			// C must hit the reconciled count 1 without a third list call.
			_, err = srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(3),
			})
			assertQuotaRefusal(t, err, "ate-env", 1, 1)
			if got := control.Template("ate-env", cName); got != nil {
				t.Errorf("C template created = %v, want nil", got)
			}
			if got := hook.lists(); got != 2 {
				t.Errorf("lists = %d, want 2", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 1 {
				t.Errorf("quota refused = %v, want 1", got)
			}
		})
	})

	t.Run("reuses_concurrent_winner", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			hook.setOnCreate(func(_ context.Context, _ *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				winner := seedDerivedIn(t, control, "ate-env", "default-template", testRootfsImage)
				winner.Metadata.Uid = "winner"
				control.AddTemplate(winner)
				return next()
			})

			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "recreated", RootfsImage: testRootfsImage,
			}); err != nil {
				t.Fatalf("CreateEnvironment: %v", err)
			}
			if got := control.Template("ate-env", testDerivedTemplate).GetMetadata().GetUid(); got != "winner" {
				t.Errorf("template uid = %q, want winner", got)
			}
			if got := hook.lists(); got != 0 {
				t.Errorf("lists = %d, want 0", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 0 {
				t.Errorf("quota refused = %v, want 0", got)
			}
		})
	})

	t.Run("failed_recreate_invalidates_warm_cache", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			control.RequireTemplate = true
			ctx := context.Background()

			// Warm the cache at count 1 (limit 1).
			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "warm", RootfsImage: quotaImage(2),
			})
			assertQuotaRefusal(t, err, "ate-env", 1, 1)

			enteredCreate := make(chan struct{})
			releaseCreate := make(chan struct{})
			closeCreate := sync.OnceFunc(func() { close(releaseCreate) })
			defer closeCreate()
			var creates atomic.Int32
			hook.setOnCreate(func(_ context.Context, _ *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				if creates.Add(1) == 1 {
					close(enteredCreate)
					<-releaseCreate
					return nil, status.Error(codes.Unavailable, "transient")
				}
				return next()
			})

			errA := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "recreate-a", RootfsImage: testRootfsImage,
				})
				errA <- err
			}()
			<-enteredCreate

			// A concurrent waiter B blocks on the template lock while A's
			// recreate fails after DeleteActorTemplate succeeded.
			errB := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "recreate-b", RootfsImage: testRootfsImage,
				})
				errB <- err
			}()
			synctest.Wait()

			closeCreate()
			if err := <-errA; status.Code(err) != codes.Unavailable {
				t.Fatalf("A code = %v (%v), want Unavailable", status.Code(err), err)
			}
			if err := <-errB; err != nil {
				t.Fatalf("B after failed recreate: %v", err)
			}
			if got := hook.lists(); got != 2 {
				t.Errorf("lists = %d, want 2 (warm + re-list after invalidate)", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 1 {
				t.Errorf("quota refused = %v, want 1 (only initial warm)", got)
			}
		})
	})

	t.Run("partial_delete_invalidates_warm_cache", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			control.RequireTemplate = true
			ctx := context.Background()

			bName, err := ate.ImageTemplateName("default-template", quotaImage(2))
			if err != nil {
				t.Fatal(err)
			}
			_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "warm", RootfsImage: quotaImage(2),
			})
			assertQuotaRefusal(t, err, "ate-env", 1, 1)

			// Simulate a non-transient delete failure after Substrate already
			// set delete_time on the failed template.
			hook.setOnDelete(func(_ context.Context, _ *ateapipb.DeleteActorTemplateRequest, _ func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				tmpl := control.Template("ate-env", testDerivedTemplate)
				tmpl.Metadata.DeleteTime = timestamppb.New(time.Now())
				control.AddTemplate(tmpl)
				return nil, status.Error(codes.FailedPrecondition, "golden tag busy")
			})
			hook.setOnCreate(func(_ context.Context, req *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				if req.GetActorTemplate().GetMetadata().GetName() == bName {
					return nil, status.Error(codes.Unavailable, "transient")
				}
				return next()
			})

			errA := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "recreate-a", RootfsImage: testRootfsImage,
				})
				errA <- err
			}()
			synctest.Wait()

			// While A waits, B re-lists (list #2) because the partial delete
			// invalidated the warm cache, sees count 0, and fails its create.
			_, err = srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(2),
			})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("B during wait code = %v (%v), want Unavailable", status.Code(err), err)
			}
			if got := hook.lists(); got != 2 {
				t.Fatalf("lists during wait = %d, want 2 (warm + re-list after invalidate)", got)
			}

			// Finish deleting A inside the 10 s cache TTL while A waits.
			if _, err := control.DeleteActorTemplate(ctx, &ateapipb.DeleteActorTemplateRequest{
				ActorTemplate: &ateapipb.ObjectRef{Atespace: "ate-env", Name: testDerivedTemplate},
			}); err != nil {
				t.Fatalf("DeleteActorTemplate: %v", err)
			}
			if err := <-errA; err != nil {
				t.Fatalf("A after partial delete cleared: %v", err)
			}
			if got := hook.lists(); got != 2 {
				t.Errorf("lists after A = %d, want 2 (A skips quota check)", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 1 {
				t.Errorf("quota refused after A = %v, want 1 (only initial warm)", got)
			}

			// A's replacement raised the cached count from 0 to 1.
			_, err = srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(3),
			})
			assertQuotaRefusal(t, err, "ate-env", 1, 1)
			if got := hook.lists(); got != 2 {
				t.Errorf("lists after C = %d, want 2", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 2 {
				t.Errorf("quota refused after C = %v, want 2", got)
			}
		})
	})

	t.Run("partial_delete_above_limit_replaces_and_counts", func(t *testing.T) {
		for _, tc := range []struct {
			name              string
			refreshDuringWait bool
		}{
			{name: "cold_after_wait", refreshDuringWait: false},
			{name: "refreshed_during_wait", refreshDuringWait: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
					seedDerivedTemplate(t, control, failedGolden(), time.Hour)
					seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(2))
					control.RequireTemplate = true
					ctx := context.Background()

					// Warm the cache at count 2 (above the lowered limit of 1).
					_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "warm", RootfsImage: quotaImage(3),
					})
					assertQuotaRefusal(t, err, "ate-env", 2, 1)

					hook.setOnDelete(func(_ context.Context, _ *ateapipb.DeleteActorTemplateRequest, _ func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
						tmpl := control.Template("ate-env", testDerivedTemplate)
						tmpl.Metadata.DeleteTime = timestamppb.New(time.Now())
						control.AddTemplate(tmpl)
						return nil, status.Error(codes.FailedPrecondition, "golden tag busy")
					})

					errA := make(chan error, 1)
					go func() {
						_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
							Id: "recreate-a", RootfsImage: testRootfsImage,
						})
						errA <- err
					}()
					synctest.Wait()

					wantListsAfterA := 1
					wantRefusedAfterA := float64(1)
					if tc.refreshDuringWait {
						// An ordinary create during the wait re-lists (count 1)
						// and stays refused.
						_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
							Id: "during-wait", RootfsImage: quotaImage(3),
						})
						assertQuotaRefusal(t, err, "ate-env", 1, 1)
						wantListsAfterA = 2
						wantRefusedAfterA = 2
					}

					// Finish deleting A inside the 10 s cache TTL while A waits.
					if _, err := control.DeleteActorTemplate(ctx, &ateapipb.DeleteActorTemplateRequest{
						ActorTemplate: &ateapipb.ObjectRef{Atespace: "ate-env", Name: testDerivedTemplate},
					}); err != nil {
						t.Fatalf("DeleteActorTemplate: %v", err)
					}
					if err := <-errA; err != nil {
						t.Fatalf("A after partial delete cleared: %v", err)
					}
					gotTmpl := control.Template("ate-env", testDerivedTemplate)
					if gotTmpl == nil || gotTmpl.GetMetadata().GetUid() == "" || gotTmpl.GetMetadata().GetUid() == "seeded" || gotTmpl.GetMetadata().GetDeleteTime() != nil {
						t.Fatalf("template after recreate = %v, want new live uid", gotTmpl)
					}
					if got := hook.lists(); got != wantListsAfterA {
						t.Errorf("lists after A = %d, want %d", got, wantListsAfterA)
					}
					if got, _ := quotaRefused(t, metrics, "ate-env"); got != wantRefusedAfterA {
						t.Errorf("quota refused after A = %v, want %v", got, wantRefusedAfterA)
					}

					// An ordinary create afterward sees the replacement counted (2).
					_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "after", RootfsImage: quotaImage(4),
					})
					assertQuotaRefusal(t, err, "ate-env", 2, 1)
					if got := hook.lists(); got != 2 {
						t.Errorf("lists after ordinary create = %d, want 2", got)
					}
					if got, _ := quotaRefused(t, metrics, "ate-env"); got != wantRefusedAfterA+1 {
						t.Errorf("quota refused after ordinary create = %v, want %v", got, wantRefusedAfterA+1)
					}
				})
			})
		}
	})

	t.Run("deleting_winner_invalidates_warm_cache", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			control.RequireTemplate = true
			ctx := context.Background()

			bName, err := ate.ImageTemplateName("default-template", quotaImage(2))
			if err != nil {
				t.Fatal(err)
			}
			_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "warm", RootfsImage: quotaImage(2),
			})
			assertQuotaRefusal(t, err, "ate-env", 1, 1)

			var aCreates atomic.Int32
			hook.setOnCreate(func(_ context.Context, req *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				switch req.GetActorTemplate().GetMetadata().GetName() {
				case bName:
					return nil, status.Error(codes.Unavailable, "transient")
				case testDerivedTemplate:
					if aCreates.Add(1) == 1 {
						winner := seedDerivedIn(t, control, "ate-env", "default-template", testRootfsImage)
						winner.Metadata.Uid = "deleting-winner"
						winner.Metadata.DeleteTime = timestamppb.New(time.Now())
						control.AddTemplate(winner)
					}
				}
				return next()
			})

			errA := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "recreate-a", RootfsImage: testRootfsImage,
				})
				errA <- err
			}()
			synctest.Wait()

			// While A waits, B re-lists (list #2) because the deleting winner
			// invalidated the warm cache, sees count 0, and fails its create.
			_, err = srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(2),
			})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("B during wait code = %v (%v), want Unavailable", status.Code(err), err)
			}
			if got := hook.lists(); got != 2 {
				t.Fatalf("lists during wait = %d, want 2 (warm + re-list after invalidate)", got)
			}

			// Finish deleting the concurrent winner inside the 10 s cache TTL.
			if _, err := control.DeleteActorTemplate(ctx, &ateapipb.DeleteActorTemplateRequest{
				ActorTemplate: &ateapipb.ObjectRef{Atespace: "ate-env", Name: testDerivedTemplate},
			}); err != nil {
				t.Fatalf("DeleteActorTemplate: %v", err)
			}
			if err := <-errA; err != nil {
				t.Fatalf("A after deleting winner cleared: %v", err)
			}
			gotTmpl := control.Template("ate-env", testDerivedTemplate)
			if gotTmpl == nil || gotTmpl.GetMetadata().GetUid() == "" || gotTmpl.GetMetadata().GetUid() == "seeded" || gotTmpl.GetMetadata().GetUid() == "deleting-winner" || gotTmpl.GetMetadata().GetDeleteTime() != nil {
				t.Fatalf("template after recreate = %v, want new live uid", gotTmpl)
			}
			if got := hook.lists(); got != 2 {
				t.Errorf("lists after A = %d, want 2 (A skips quota check)", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 1 {
				t.Errorf("quota refused after A = %v, want 1 (only initial warm)", got)
			}

			// A's replacement raised the cached count from 0 to 1.
			_, err = srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: quotaImage(3),
			})
			assertQuotaRefusal(t, err, "ate-env", 1, 1)
			if got := hook.lists(); got != 2 {
				t.Errorf("lists after C = %d, want 2", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 2 {
				t.Errorf("quota refused after C = %v, want 2", got)
			}
		})
	})

	t.Run("deleting_winner_above_limit_replaces_and_counts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, hook, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(2))
			control.RequireTemplate = true
			ctx := context.Background()

			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "warm", RootfsImage: quotaImage(3),
			})
			assertQuotaRefusal(t, err, "ate-env", 2, 1)

			var aCreates atomic.Int32
			hook.setOnCreate(func(_ context.Context, req *ateapipb.CreateActorTemplateRequest, next func() (*ateapipb.ActorTemplate, error)) (*ateapipb.ActorTemplate, error) {
				if req.GetActorTemplate().GetMetadata().GetName() == testDerivedTemplate && aCreates.Add(1) == 1 {
					winner := seedDerivedIn(t, control, "ate-env", "default-template", testRootfsImage)
					winner.Metadata.Uid = "deleting-winner"
					winner.Metadata.DeleteTime = timestamppb.New(time.Now())
					control.AddTemplate(winner)
				}
				return next()
			})

			errA := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "recreate-a", RootfsImage: testRootfsImage,
				})
				errA <- err
			}()
			synctest.Wait()

			_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "during-wait", RootfsImage: quotaImage(3),
			})
			assertQuotaRefusal(t, err, "ate-env", 1, 1)

			if _, err := control.DeleteActorTemplate(ctx, &ateapipb.DeleteActorTemplateRequest{
				ActorTemplate: &ateapipb.ObjectRef{Atespace: "ate-env", Name: testDerivedTemplate},
			}); err != nil {
				t.Fatalf("DeleteActorTemplate: %v", err)
			}
			if err := <-errA; err != nil {
				t.Fatalf("A after deleting winner cleared: %v", err)
			}
			gotTmpl := control.Template("ate-env", testDerivedTemplate)
			if gotTmpl == nil || gotTmpl.GetMetadata().GetUid() == "" || gotTmpl.GetMetadata().GetUid() == "seeded" || gotTmpl.GetMetadata().GetUid() == "deleting-winner" || gotTmpl.GetMetadata().GetDeleteTime() != nil {
				t.Fatalf("template after recreate = %v, want new live uid", gotTmpl)
			}

			_, err = srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "after", RootfsImage: quotaImage(4),
			})
			assertQuotaRefusal(t, err, "ate-env", 2, 1)
			if got := hook.lists(); got != 2 {
				t.Errorf("lists = %d, want 2", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 3 {
				t.Errorf("quota refused = %v, want 3", got)
			}
		})
	})

	t.Run("skipped_recreate_wait_stays_subject_to_quota", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			control, _, srv, metrics := newInProcessQuotaServer(t, 1)
			seedDerivedTemplate(t, control, failedGolden(), time.Hour)
			seedDerivedIn(t, control, "ate-env", "default-template", quotaImage(2))
			ctx := context.Background()

			// An active actor using A makes recreateFailedImageTemplate skip
			// the delete loop and return recreateWaitOnly.
			if _, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "in-use", Template: &ateenvv1alpha.Template{Name: testDerivedTemplate},
			}); err != nil {
				t.Fatalf("seed actor: %v", err)
			}
			deleting := control.Template("ate-env", testDerivedTemplate)
			deleting.Metadata.DeleteTime = timestamppb.New(time.Now().Add(-time.Hour))
			control.AddTemplate(deleting)

			errA := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "after-wait", RootfsImage: testRootfsImage,
				})
				errA <- err
			}()
			synctest.Wait()

			if _, err := control.DeleteActorTemplate(ctx, &ateapipb.DeleteActorTemplateRequest{
				ActorTemplate: &ateapipb.ObjectRef{Atespace: "ate-env", Name: testDerivedTemplate},
			}); err != nil {
				t.Fatalf("DeleteActorTemplate: %v", err)
			}
			assertQuotaRefusal(t, <-errA, "ate-env", 1, 1)
			if got := control.Template("ate-env", testDerivedTemplate); got != nil {
				t.Errorf("template created = %v, want nil", got)
			}
			if got, _ := quotaRefused(t, metrics, "ate-env"); got != 1 {
				t.Errorf("quota refused = %v, want 1", got)
			}
		})
	})
}

// TestTG6QuotaRefusalHasNoStartFailureMark checks TG-6: quota refusals from
// CreateEnvironment, EnsureImageTemplate, and WarmImage carry no
// ate-env-start-failure trailer.
func TestTG6QuotaRefusalHasNoStartFailureMark(t *testing.T) {
	te := newTelemetryEnv(t, false)
	te.srv.DerivedTemplatesPerAtespace = 1
	seedGuestTemplate(te.control, "ate-env", "default-template")
	seedDerivedIn(t, te.control, "ate-env", "default-template", quotaImage(1))
	ctx := t.Context()

	var createTrailer metadata.MD
	_, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id: "over-quota", RootfsImage: quotaImage(2),
	}, grpc.Trailer(&createTrailer))
	assertQuotaRefusal(t, err, "ate-env", 1, 1)
	if vals := createTrailer.Get(apiservice.StartFailureKey); len(vals) != 0 {
		t.Errorf("CreateEnvironment trailer %s = %q, want absent", apiservice.StartFailureKey, vals)
	}

	var ensureTrailer metadata.MD
	_, err = te.envClient.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
		RootfsImage: quotaImage(2),
	}, grpc.Trailer(&ensureTrailer))
	assertQuotaRefusal(t, err, "ate-env", 1, 1)
	if vals := ensureTrailer.Get(apiservice.StartFailureKey); len(vals) != 0 {
		t.Errorf("EnsureImageTemplate trailer %s = %q, want absent", apiservice.StartFailureKey, vals)
	}

	stream, err := te.envClient.WarmImage(ctx, &ateenvv1alpha.WarmImageRequest{
		RootfsImage: quotaImage(2),
	})
	if err != nil {
		t.Fatalf("WarmImage open: %v", err)
	}
	assertQuotaRefusal(t, drainWarm(stream), "ate-env", 1, 1)
	if vals := stream.Trailer().Get(apiservice.StartFailureKey); len(vals) != 0 {
		t.Errorf("WarmImage trailer %s = %q, want absent", apiservice.StartFailureKey, vals)
	}
}
