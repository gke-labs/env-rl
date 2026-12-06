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
	"io"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/clients/go"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

var wantClientBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600}

func gatherMap(t *testing.T, g prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()
	fams, err := g.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	m := make(map[string]*dto.MetricFamily, len(fams))
	for _, f := range fams {
		m[f.GetName()] = f
	}
	return m
}

func histCount(mf *dto.MetricFamily, labels map[string]string) uint64 {
	if mf == nil {
		return 0
	}
	for _, m := range mf.GetMetric() {
		if len(m.GetLabel()) != len(labels) {
			continue
		}
		match := true
		for _, lp := range m.GetLabel() {
			if v, ok := labels[lp.GetName()]; !ok || v != lp.GetValue() {
				match = false
				break
			}
		}
		if match {
			return m.GetHistogram().GetSampleCount()
		}
	}
	return 0
}

func bucketBounds(m *dto.Metric) []float64 {
	var out []float64
	for _, b := range m.GetHistogram().GetBucket() {
		out = append(out, b.GetUpperBound())
	}
	return out
}

// AC-G6, AC-G10: with a prometheus.NewRegistry(), Run and Suspend produce the
// documented histogram families with the shared buckets and labels, and
// ready_to_first_command is observed once per Env.
func TestMetricsRegistererRecordsDocumentedFamiliesAndBuckets(t *testing.T) {
	f := newTracingFixture(t)
	f.serveGuest(t, "met-env")
	reg := prometheus.NewRegistry()
	c := f.client(t, env.ClientOptions{MetricsRegisterer: reg})

	ctx := t.Context()
	e, err := c.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "met-env"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := e.Shell(ctx, "echo one"); err != nil {
		t.Fatalf("first Shell: %v", err)
	}
	if _, err := e.Shell(ctx, "echo two"); err != nil {
		t.Fatalf("second Shell: %v", err)
	}
	if err := e.Suspend(ctx); err != nil {
		t.Fatalf("Suspend: %v", err)
	}

	got := gatherMap(t, reg)
	wantHelp := map[string]string{
		"ate_env_client_exec_seconds":                   "Time to run a command in an environment",
		"ate_env_client_suspend_seconds":                "Time to suspend an environment",
		"ate_env_client_ready_to_first_command_seconds": "Time from environment acquire ready until the first command begins",
		"ate_env_client_ttfi_seconds":                   "Time from the ask for a sandbox (before any slot wait) until the first command is issued",
		"ate_env_client_grade_seconds":                  "Time to execute a grading command in an environment",
		"ate_env_client_read_file_seconds":              "Time to read a file from an environment",
		"ate_env_client_write_file_seconds":             "Time to write a file into an environment",
	}
	histograms := 0
	for _, mf := range got {
		if mf.GetType() == dto.MetricType_HISTOGRAM {
			histograms++
		}
	}
	if histograms != len(wantHelp) {
		t.Fatalf("gathered %d histogram families (%v), want %d", histograms, got, len(wantHelp))
	}
	for name, help := range wantHelp {
		mf, ok := got[name]
		if !ok {
			t.Errorf("missing family %s", name)
			continue
		}
		if mf.GetType() != dto.MetricType_HISTOGRAM {
			t.Errorf("%s type = %v, want HISTOGRAM", name, mf.GetType())
		}
		if mf.GetHelp() != help {
			t.Errorf("%s help = %q, want %q", name, mf.GetHelp(), help)
		}
		for _, m := range mf.GetMetric() {
			if b := bucketBounds(m); !slices.Equal(b, wantClientBuckets) {
				t.Errorf("%s buckets = %v, want %v", name, b, wantClientBuckets)
			}
		}
	}

	if n := histCount(got["ate_env_client_exec_seconds"], map[string]string{"status": "ok"}); n != 2 {
		t.Errorf("exec_seconds{status=ok} count = %d, want 2", n)
	}
	if n := histCount(got["ate_env_client_suspend_seconds"], map[string]string{"status": "ok"}); n != 1 {
		t.Errorf("suspend_seconds{status=ok} count = %d, want 1", n)
	}
	if n := histCount(got["ate_env_client_ready_to_first_command_seconds"], map[string]string{"status": "ok", "source": "direct"}); n != 1 {
		t.Errorf("ready_to_first_command{status=ok,source=direct} count = %d, want 1", n)
	}
}

// AC-G6: without MetricsRegisterer nothing is registered on a private or the
// default registry.
func TestMetricsOffWithoutRegisterer(t *testing.T) {
	f := newTracingFixture(t)
	f.serveGuest(t, "no-metrics")
	c := f.client(t, env.ClientOptions{})
	exercise(t, c, "no-metrics")

	for name := range gatherMap(t, prometheus.DefaultGatherer) {
		if strings.HasPrefix(name, "ate_env_client_") {
			t.Errorf("default gatherer has %s when MetricsRegisterer is nil", name)
		}
	}
}

func TestMetricsStatusLabelsOkErrorAndCancelled(t *testing.T) {
	f := newTracingFixture(t)
	f.serveGuest(t, "status-env")
	reg := prometheus.NewRegistry()
	c := f.client(t, env.ClientOptions{MetricsRegisterer: reg})
	env.SetPollBoundsForTest(c, 5*time.Millisecond, 10*time.Millisecond)

	ctx := t.Context()
	e, err := c.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "status-env"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	// Non-zero command exit still completed execution, so status is "ok", as in Python.
	if resp, err := e.Shell(ctx, "exit 7"); err != nil || resp.ExitCode != 7 {
		t.Fatalf("nonzero Shell: %v %+v", err, resp)
	}
	// Cancelled Run (polled and streamed).
	cctx, cancel := context.WithCancel(ctx)
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	if _, err := e.Run(cctx, env.ShellRequest{Command: "sleep 30", Poll: true}); err == nil {
		t.Fatal("cancelled polled Run succeeded")
	}
	srunCtx, srunCancel := context.WithCancel(ctx)
	go func() {
		time.Sleep(30 * time.Millisecond)
		srunCancel()
	}()
	if _, err := e.Run(srunCtx, env.ShellRequest{Command: "sleep 30", Poll: false}); err == nil {
		t.Fatal("cancelled streamed Run succeeded")
	}
	// Failed Run on a missing environment.
	if _, err := c.Env("", "missing-env").Shell(ctx, "echo hi"); err == nil {
		t.Fatal("missing env Shell succeeded")
	}
	// Failed Suspend on a missing environment, and cancelled Suspend.
	if err := c.Suspend(ctx, "", "missing-env"); err == nil {
		t.Fatal("missing env Suspend succeeded")
	}
	sctx, scancel := context.WithCancel(ctx)
	scancel()
	if err := e.Suspend(sctx); err == nil {
		t.Fatal("cancelled Suspend succeeded")
	}
	if err := e.SuspendLocal(ctx); err != nil {
		t.Fatalf("SuspendLocal: %v", err)
	}

	got := gatherMap(t, reg)
	if n := histCount(got["ate_env_client_exec_seconds"], map[string]string{"status": "ok"}); n != 1 {
		t.Errorf("exec ok = %d, want 1", n)
	}
	if n := histCount(got["ate_env_client_exec_seconds"], map[string]string{"status": "cancelled"}); n != 2 {
		t.Errorf("exec cancelled = %d, want 2", n)
	}
	if n := histCount(got["ate_env_client_exec_seconds"], map[string]string{"status": "error"}); n != 1 {
		t.Errorf("exec error = %d, want 1", n)
	}
	if n := histCount(got["ate_env_client_suspend_seconds"], map[string]string{"status": "ok"}); n != 1 {
		t.Errorf("suspend ok = %d, want 1", n)
	}
	if n := histCount(got["ate_env_client_suspend_seconds"], map[string]string{"status": "error"}); n != 1 {
		t.Errorf("suspend error = %d, want 1", n)
	}
	if n := histCount(got["ate_env_client_suspend_seconds"], map[string]string{"status": "cancelled"}); n != 1 {
		t.Errorf("suspend cancelled = %d, want 1", n)
	}
}

// D7 / Risk 2: two Clients sharing one registry reuse the collectors; a
// conflicting collector type or label set returns an error from NewClient.
func TestMetricsIdempotentRegistrationAndConflictErrors(t *testing.T) {
	f := newTracingFixture(t)
	f.serveGuest(t, "shared-1")
	f.serveGuest(t, "shared-2")
	reg := prometheus.NewRegistry()

	c1 := f.client(t, env.ClientOptions{MetricsRegisterer: reg})
	c2 := f.client(t, env.ClientOptions{MetricsRegisterer: reg})

	ctx := t.Context()
	e1, err := c1.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "shared-1"})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := c2.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "shared-2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e1.Shell(ctx, "true"); err != nil {
		t.Fatal(err)
	}
	if _, err := e2.Shell(ctx, "true"); err != nil {
		t.Fatal(err)
	}
	got := gatherMap(t, reg)
	if n := histCount(got["ate_env_client_exec_seconds"], map[string]string{"status": "ok"}); n != 2 {
		t.Errorf("shared exec ok = %d, want 2", n)
	}
	if n := histCount(got["ate_env_client_ready_to_first_command_seconds"], map[string]string{"status": "ok", "source": "direct"}); n != 2 {
		t.Errorf("shared ready_to_first_command = %d, want 2 (once per Env)", n)
	}

	// Wrong collector type with identical descriptor (same name and labels).
	badTypeReg := prometheus.NewRegistry()
	badTypeReg.MustRegister(prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ate_env_client_exec_seconds",
		Help: "Time to run a command in an environment",
	}, []string{"status"}))
	if _, err := env.NewClient(env.ClientOptions{Endpoint: f.addr, MetricsRegisterer: badTypeReg}); err == nil {
		t.Error("NewClient succeeded when ate_env_client_exec_seconds was registered as CounterVec")
	}

	// Conflicting variable labels on the same metric name.
	badLabelReg := prometheus.NewRegistry()
	badLabelReg.MustRegister(prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "ate_env_client_exec_seconds",
		Help: "other",
	}, []string{"wrong_label"}))
	if _, err := env.NewClient(env.ClientOptions{Endpoint: f.addr, MetricsRegisterer: badLabelReg}); err == nil {
		t.Error("NewClient succeeded when ate_env_client_exec_seconds had conflicting labels")
	}

	// Reversed variable label order (same sorted label set in prometheus.Desc).
	swappedOrderReg := prometheus.NewRegistry()
	swappedOrderReg.MustRegister(prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ate_env_client_ready_to_first_command_seconds",
		Help:    "Time from environment acquire ready until the first command begins",
		Buckets: wantClientBuckets,
	}, []string{"source", "status"}))
	if _, err := env.NewClient(env.ClientOptions{Endpoint: f.addr, MetricsRegisterer: swappedOrderReg}); err == nil {
		t.Error("NewClient succeeded when ready_to_first_command had reversed label order")
	}

	// Different histogram buckets on an existing HistogramVec, and rollback of earlier registrations.
	badBucketsReg := prometheus.NewRegistry()
	badBucketsReg.MustRegister(prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ate_env_client_suspend_seconds",
		Help:    "Time to suspend an environment",
		Buckets: []float64{1.0},
	}, []string{"status"}))
	if _, err := env.NewClient(env.ClientOptions{Endpoint: f.addr, MetricsRegisterer: badBucketsReg}); err == nil {
		t.Error("NewClient succeeded when suspend_seconds had different buckets")
	}
	// Earlier exec_seconds registration must have been rolled back on failure.
	probeExec := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ate_env_client_exec_seconds",
		Help:    "Time to run a command in an environment",
		Buckets: wantClientBuckets,
	}, []string{"status"})
	if err := badBucketsReg.Register(probeExec); err != nil {
		t.Errorf("exec_seconds remained registered after failed NewClient: %v", err)
	}

	// An empty pre-registered HistogramVec is bucket-probed with documented
	// label values ("ok", and "ok"/"direct") and keeps the pre-created series.
	// The max and min gauges have no series before an observation.
	emptyPreReg := prometheus.NewRegistry()
	emptyPreReg.MustRegister(prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ate_env_client_exec_seconds",
		Help:    "Time to run a command in an environment",
		Buckets: wantClientBuckets,
	}, []string{"status"}))
	cPre := f.client(t, env.ClientOptions{MetricsRegisterer: emptyPreReg})
	_ = cPre
	preGot := gatherMap(t, emptyPreReg)
	if len(preGot) != 7 {
		t.Fatalf("pre-created families = %d (%v), want 7", len(preGot), preGot)
	}
	for name, mf := range preGot {
		if len(mf.GetMetric()) != 1 {
			t.Errorf("%s pre-created %d series, want 1", name, len(mf.GetMetric()))
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "status" && lp.GetValue() != "ok" {
					t.Errorf("%s pre-created status=%q, want ok", name, lp.GetValue())
				}
				if lp.GetName() == "source" && lp.GetValue() != "direct" {
					t.Errorf("%s pre-created source=%q, want direct", name, lp.GetValue())
				}
			}
		}
	}
}

type failOnceSuspendReg struct {
	*prometheus.Registry
	execOnce    sync.Once
	execReady   chan struct{}
	suspendCall atomic.Int32
}

func (r *failOnceSuspendReg) Register(c prometheus.Collector) error {
	ch := make(chan *prometheus.Desc)
	go func() {
		c.Describe(ch)
		close(ch)
	}()
	var descs []string
	for d := range ch {
		descs = append(descs, d.String())
	}
	desc := strings.Join(descs, "\n")
	if strings.Contains(desc, `"ate_env_client_suspend_seconds"`) && r.suspendCall.Add(1) == 1 {
		time.Sleep(15 * time.Millisecond)
		return errors.New("injected suspend registration failure")
	}
	err := r.Registry.Register(c)
	if strings.Contains(desc, `"ate_env_client_exec_seconds"`) {
		r.execOnce.Do(func() { close(r.execReady) })
	}
	return err
}

func TestMetricsConcurrentRegistrationRollbackDoesNotOrphanLiveClient(t *testing.T) {
	f := newTracingFixture(t)
	f.serveGuest(t, "race-reg")
	reg := &failOnceSuspendReg{
		Registry:  prometheus.NewRegistry(),
		execReady: make(chan struct{}),
	}

	var wg sync.WaitGroup
	var errA, errB error
	var cB *env.Client
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, errA = env.NewClient(env.ClientOptions{Endpoint: f.addr, MetricsRegisterer: reg})
	}()
	go func() {
		defer wg.Done()
		<-reg.execReady
		cB, errB = env.NewClient(env.ClientOptions{Endpoint: f.addr, MetricsRegisterer: reg})
	}()
	wg.Wait()
	if errA == nil {
		t.Fatal("first NewClient succeeded despite injected suspend registration failure")
	}
	if errB != nil {
		t.Fatalf("second NewClient failed: %v", errB)
	}
	t.Cleanup(func() { _ = cB.Close() })

	ctx := t.Context()
	e, err := cB.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "race-reg"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Shell(ctx, "true"); err != nil {
		t.Fatal(err)
	}
	got := gatherMap(t, reg.Registry)
	if n := histCount(got["ate_env_client_exec_seconds"], map[string]string{"status": "ok"}); n != 1 {
		t.Errorf("exec_seconds{status=ok} after concurrent rollback = %d, want 1", n)
	}
}

func TestMetricsFirstCommandOnceUnderConcurrentStartProcessAndRun(t *testing.T) {
	f := newTracingFixture(t)
	f.serveGuest(t, "conc-first")
	reg := prometheus.NewRegistry()
	rec := tracetest.NewSpanRecorder()
	c := f.client(t, env.ClientOptions{
		MetricsRegisterer: reg,
		TracerProvider:    sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)),
	})

	ctx := t.Context()
	e, err := c.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "conc-first"})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				p, err := e.StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
				if err != nil {
					t.Errorf("StartProcess: %v", err)
					return
				}
				if _, err := p.Wait(ctx); err != nil {
					t.Errorf("Wait: %v", err)
				}
			} else if _, err := e.Shell(ctx, "true"); err != nil {
				t.Errorf("Shell: %v", err)
			}
		}(i)
	}
	wg.Wait()

	got := gatherMap(t, reg)
	if n := histCount(got["ate_env_client_exec_seconds"], map[string]string{"status": "ok"}); n != 4 {
		t.Errorf("exec_seconds{status=ok} count = %d, want 4 (Shell only; StartProcess+Wait do not observe exec)", n)
	}
	if n := histCount(got["ate_env_client_ready_to_first_command_seconds"], map[string]string{"status": "ok", "source": "direct"}); n != 1 {
		t.Errorf("ready_to_first_command count = %d, want 1", n)
	}

	prefix := env.DefaultTraceServiceName + "."
	var cmdSpans []sdktrace.ReadOnlySpan
	var firstSpan sdktrace.ReadOnlySpan
	firstCount := 0
	for _, s := range rec.Ended() {
		if s.Name() != prefix+"exec" && s.Name() != prefix+"start_process" {
			continue
		}
		cmdSpans = append(cmdSpans, s)
		if v, ok := attrs(s)[env.AttrFirstCommand]; ok && v.AsBool() {
			firstCount++
			firstSpan = s
		}
	}
	if len(cmdSpans) != 8 {
		t.Fatalf("got %d command spans, want 8", len(cmdSpans))
	}
	if firstCount != 1 {
		t.Fatalf("got %d spans with ate_env.first_command=true, want 1", firstCount)
	}
	for _, s := range cmdSpans {
		if s.StartTime().Before(firstSpan.StartTime()) {
			t.Errorf("span %s started at %v before first_command span at %v", s.Name(), s.StartTime(), firstSpan.StartTime())
		}
	}
}

// gaugeValue returns the value of the series of mf with labels, and whether
// there is one.
func gaugeValue(mf *dto.MetricFamily, labels map[string]string) (float64, bool) {
	for _, m := range mf.GetMetric() {
		if len(m.GetLabel()) != len(labels) {
			continue
		}
		match := true
		for _, lp := range m.GetLabel() {
			if v, ok := labels[lp.GetName()]; !ok || v != lp.GetValue() {
				match = false
			}
		}
		if match {
			return m.GetGauge().GetValue(), true
		}
	}
	return 0, false
}

// AC-G10: the first command of an Env from Create or Fork observes ttfi, and
// one from Client.Env does not; Run with Phase "grade" observes grade (an
// error or a timeout as status="error"), Run without it does not; ReadFile
// and WriteFile observe read_file and write_file.
func TestMetricsTTFIGradeAndFileFamilies(t *testing.T) {
	f := newTracingFixture(t)
	f.serveGuest(t, "fam-env")
	f.serveGuest(t, "fam-copy")
	reg := prometheus.NewRegistry()
	c := f.client(t, env.ClientOptions{MetricsRegisterer: reg})

	ctx := t.Context()
	e, err := c.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "fam-env"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := e.Shell(ctx, "true"); err != nil {
		t.Fatalf("Shell: %v", err)
	}
	if _, err := e.Run(ctx, env.ShellRequest{Command: "exit 1", Phase: "grade"}); err != nil {
		t.Fatalf("grade Run: %v", err)
	}
	if resp, err := e.Run(ctx, env.ShellRequest{Command: "sleep 10", Timeout: 200 * time.Millisecond, Phase: "grade"}); err != nil || !resp.TimedOut {
		t.Fatalf("timed-out grade Run: %v %+v", err, resp)
	}
	if err := e.WriteFile(ctx, "a.txt", strings.NewReader("hello"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := e.WriteFileAt(ctx, "a.txt", 1, strings.NewReader("E"), 0o644); err != nil {
		t.Fatalf("WriteFileAt: %v", err)
	}
	rc, err := e.ReadFile(ctx, "a.txt")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if b, err := io.ReadAll(rc); err != nil || string(b) != "hEllo" {
		t.Fatalf("ReadFile content %q, %v", b, err)
	}
	if n := histCount(gatherMap(t, reg)["ate_env_client_read_file_seconds"], map[string]string{"status": "ok", "source": "direct"}); n != 1 {
		t.Errorf("read_file{ok} at EOF, before Close = %d, want 1", n)
	}
	_ = rc.Close()
	if _, err := e.ReadFile(ctx, "missing.txt"); err == nil {
		t.Fatal("ReadFile of a missing file succeeded")
	}

	copies, err := c.Fork(ctx, &ateenvv1alpha.ForkEnvironmentRequest{Id: "fam-env", Atespace: e.Atespace(), Ids: []string{"fam-copy"}})
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if _, err := copies[0].Shell(ctx, "true"); err != nil {
		t.Fatalf("Shell on the copy: %v", err)
	}
	// A handle from Client.Env: ready_to_first_command, no ttfi. Its Run
	// fails, which grade records as an error.
	if _, err := c.Env("", "fam-missing").Run(ctx, env.ShellRequest{Command: "true", Phase: "grade"}); err == nil {
		t.Fatal("Run on a missing environment succeeded")
	}

	got := gatherMap(t, reg)
	ok, failed := map[string]string{"status": "ok", "source": "direct"}, map[string]string{"status": "error", "source": "direct"}
	for _, c := range []struct {
		family string
		labels map[string]string
		want   uint64
	}{
		{"ate_env_client_ttfi_seconds", ok, 2},
		{"ate_env_client_ready_to_first_command_seconds", ok, 3},
		{"ate_env_client_grade_seconds", ok, 1},
		{"ate_env_client_grade_seconds", failed, 2},
		{"ate_env_client_exec_seconds", map[string]string{"status": "ok"}, 4},
		{"ate_env_client_write_file_seconds", ok, 2},
		{"ate_env_client_read_file_seconds", ok, 1},
		{"ate_env_client_read_file_seconds", failed, 1},
	} {
		if n := histCount(got[c.family], c.labels); n != c.want {
			t.Errorf("%s%v count = %d, want %d", c.family, c.labels, n, c.want)
		}
	}
}

// AC-G10: each histogram has <family>_max_seconds and <family>_min_seconds
// gauges, with its labels, holding its largest and smallest observation,
// shared by two Clients on one registerer.
func TestMetricsMaxMinGauges(t *testing.T) {
	f := newTracingFixture(t)
	f.serveGuest(t, "ext-1")
	f.serveGuest(t, "ext-2")
	reg := prometheus.NewRegistry()
	c1 := f.client(t, env.ClientOptions{MetricsRegisterer: reg})
	c2 := f.client(t, env.ClientOptions{MetricsRegisterer: reg})

	ctx := t.Context()
	for _, run := range []struct {
		c   *env.Client
		id  string
		cmd string
	}{{c1, "ext-1", "true"}, {c2, "ext-2", "sleep 0.1"}} {
		e, err := run.c.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: run.id})
		if err != nil {
			t.Fatalf("Create %s: %v", run.id, err)
		}
		if _, err := e.Shell(ctx, run.cmd); err != nil {
			t.Fatalf("Shell %s: %v", run.id, err)
		}
	}

	got := gatherMap(t, reg)
	statusOK := map[string]string{"status": "ok"}
	for name, help := range map[string]string{
		"ate_env_client_exec_max_seconds": "Time to run a command in an environment (largest observation)",
		"ate_env_client_exec_min_seconds": "Time to run a command in an environment (smallest observation)",
	} {
		mf := got[name]
		if mf.GetType() != dto.MetricType_GAUGE || mf.GetHelp() != help {
			t.Errorf("%s type %v help %q, want GAUGE %q", name, mf.GetType(), mf.GetHelp(), help)
		}
	}
	mx, okMax := gaugeValue(got["ate_env_client_exec_max_seconds"], statusOK)
	mn, okMin := gaugeValue(got["ate_env_client_exec_min_seconds"], statusOK)
	if !okMax || !okMin {
		t.Fatalf("exec max/min{status=ok} missing: %v %v", got["ate_env_client_exec_max_seconds"], got["ate_env_client_exec_min_seconds"])
	}
	var sum float64
	for _, m := range got["ate_env_client_exec_seconds"].GetMetric() {
		sum += m.GetHistogram().GetSampleSum()
	}
	// Two observations, one per Client: their max and min add up to the
	// histogram's sum only if both Clients updated the same gauges.
	if mx < mn || mx < 0.1 || math.Abs(mx+mn-sum) > 1e-9 {
		t.Errorf("exec max %v, min %v, histogram sum %v: want max >= 0.1 and max+min == sum", mx, mn, sum)
	}
	withSource := map[string]string{"status": "ok", "source": "direct"}
	for _, name := range []string{"ate_env_client_ttfi_max_seconds", "ate_env_client_ready_to_first_command_min_seconds"} {
		if _, ok := gaugeValue(got[name], withSource); !ok {
			t.Errorf("%s{status=ok,source=direct} missing", name)
		}
	}
}
