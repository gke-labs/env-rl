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

package env

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// Metric family names, help strings, label keys and buckets shared with
// clients/python/src/ate_env_rl/telemetry/metrics.py.
const (
	metricExecSeconds                = "ate_env_client_exec_seconds"
	metricSuspendSeconds             = "ate_env_client_suspend_seconds"
	metricReadyToFirstCommandSeconds = "ate_env_client_ready_to_first_command_seconds"
	metricTTFISeconds                = "ate_env_client_ttfi_seconds"
	metricGradeSeconds               = "ate_env_client_grade_seconds"
	metricReadFileSeconds            = "ate_env_client_read_file_seconds"
	metricWriteFileSeconds           = "ate_env_client_write_file_seconds"

	helpExecSeconds                = "Time to run a command in an environment"
	helpSuspendSeconds             = "Time to suspend an environment"
	helpReadyToFirstCommandSeconds = "Time from environment acquire ready until the first command begins"
	helpTTFISeconds                = "Time from the ask for a sandbox (before any slot wait) until the first command is issued"
	helpGradeSeconds               = "Time to execute a grading command in an environment"
	helpReadFileSeconds            = "Time to read a file from an environment"
	helpWriteFileSeconds           = "Time to write a file into an environment"

	metricSourceDirect = "direct"

	// phaseGrade is the ShellRequest.Phase that Run also records in
	// ate_env_client_grade_seconds.
	phaseGrade = "grade"
)

// secondsBuckets is the client latency bucket list (10 ms to 10 min), the same
// as SEC_BUCKETS in the Python client (proto/testdata/client-parity). The
// server's internal/telemetry.SecondsBuckets starts at 50 ms.
var secondsBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600}

// clientMetrics holds the client's optional Prometheus families. A zero
// value (MetricsRegisterer == nil) records nothing.
type clientMetrics struct {
	exec                *family
	suspend             *family
	readyToFirstCommand *family
	ttfi                *family
	grade               *family
	readFile            *family
	writeFile           *family
}

// family is one histogram and its max and min gauges.
type family struct {
	hist *prometheus.HistogramVec
	ext  *extremes
}

// observe records d in the histogram and the gauges; a nil family records
// nothing.
func (f *family) observe(d time.Duration, labels ...string) {
	if f == nil {
		return
	}
	s := max(0, d.Seconds())
	f.hist.WithLabelValues(labels...).Observe(s)
	f.ext.observe(s, labels)
}

// extremes keeps the largest and smallest observation of a histogram family
// per label set in the gauges <family>_max_seconds and <family>_min_seconds,
// as _observe_extremes in metrics.py does. A histogram holds counts per
// bucket only. One collector holds both gauges and their values, so Clients
// that share a registerer share them.
type extremes struct {
	maxDesc, minDesc *prometheus.Desc
	mu               sync.Mutex
	values           map[string]*extremeValues
}

type extremeValues struct {
	labels   []string
	max, min float64
}

func newExtremes(name, help string, labels []string) *extremes {
	base := strings.TrimSuffix(name, "_seconds")
	return &extremes{
		maxDesc: prometheus.NewDesc(base+"_max_seconds", help+" (largest observation)", labels, nil),
		minDesc: prometheus.NewDesc(base+"_min_seconds", help+" (smallest observation)", labels, nil),
		values:  make(map[string]*extremeValues),
	}
}

func (x *extremes) Describe(ch chan<- *prometheus.Desc) {
	ch <- x.maxDesc
	ch <- x.minDesc
}

func (x *extremes) Collect(ch chan<- prometheus.Metric) {
	x.mu.Lock()
	snapshot := make([]extremeValues, 0, len(x.values))
	for _, v := range x.values {
		snapshot = append(snapshot, *v)
	}
	x.mu.Unlock()
	for _, v := range snapshot {
		ch <- prometheus.MustNewConstMetric(x.maxDesc, prometheus.GaugeValue, v.max, v.labels...)
		ch <- prometheus.MustNewConstMetric(x.minDesc, prometheus.GaugeValue, v.min, v.labels...)
	}
}

func (x *extremes) observe(s float64, labels []string) {
	key := strings.Join(labels, "\xff")
	x.mu.Lock()
	defer x.mu.Unlock()
	v, ok := x.values[key]
	if !ok {
		x.values[key] = &extremeValues{labels: slices.Clone(labels), max: s, min: s}
		return
	}
	v.max = max(v.max, s)
	v.min = min(v.min, s)
}

// metricsRegisterMu serializes collector registration and rollback so a
// concurrent NewClient cannot reuse a collector that a failing NewClient is
// about to unregister.
var metricsRegisterMu sync.Mutex

func newClientMetrics(reg prometheus.Registerer) (clientMetrics, error) {
	if reg == nil {
		return clientMetrics{}, nil
	}
	metricsRegisterMu.Lock()
	defer metricsRegisterMu.Unlock()

	var added []prometheus.Collector
	rollback := func() {
		for _, col := range added {
			reg.Unregister(col)
		}
	}
	regFamily := func(name, help string, labels, initValues []string) (*family, error) {
		h, created, err := registerHistogramVec(reg, name, help, labels, initValues)
		if err != nil {
			rollback()
			return nil, err
		}
		if created {
			added = append(added, h)
		}
		x, created, err := registerExtremes(reg, name, help, labels)
		if err != nil {
			rollback()
			return nil, err
		}
		if created {
			added = append(added, x)
		}
		return &family{hist: h, ext: x}, nil
	}

	status, statusSource := []string{"status"}, []string{"status", "source"}
	okInit, okDirectInit := []string{"ok"}, []string{"ok", metricSourceDirect}
	var m clientMetrics
	for _, f := range []struct {
		dst          **family
		name, help   string
		labels, init []string
	}{
		{&m.exec, metricExecSeconds, helpExecSeconds, status, okInit},
		{&m.suspend, metricSuspendSeconds, helpSuspendSeconds, status, okInit},
		{&m.readyToFirstCommand, metricReadyToFirstCommandSeconds, helpReadyToFirstCommandSeconds, statusSource, okDirectInit},
		{&m.ttfi, metricTTFISeconds, helpTTFISeconds, statusSource, okDirectInit},
		{&m.grade, metricGradeSeconds, helpGradeSeconds, statusSource, okDirectInit},
		{&m.readFile, metricReadFileSeconds, helpReadFileSeconds, statusSource, okDirectInit},
		{&m.writeFile, metricWriteFileSeconds, helpWriteFileSeconds, statusSource, okDirectInit},
	} {
		fam, err := regFamily(f.name, f.help, f.labels, f.init)
		if err != nil {
			return clientMetrics{}, err
		}
		*f.dst = fam
	}
	return m, nil
}

// registerExtremes registers the max and min gauges of the histogram name
// on reg, reusing the client's existing collector only when both
// descriptors (name, help, variable labels and their order) match.
func registerExtremes(reg prometheus.Registerer, name, help string, labels []string) (*extremes, bool, error) {
	x := newExtremes(name, help, labels)
	if err := reg.Register(x); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*extremes)
			if !ok {
				return nil, false, fmt.Errorf("env: max and min gauges of %s already registered as %T", name, are.ExistingCollector)
			}
			if existing.maxDesc.String() != x.maxDesc.String() || existing.minDesc.String() != x.minDesc.String() {
				return nil, false, fmt.Errorf("env: max and min gauges of %s already registered with descriptors %s and %s, want %s and %s",
					name, existing.maxDesc, existing.minDesc, x.maxDesc, x.minDesc)
			}
			return existing, false, nil
		}
		return nil, false, fmt.Errorf("env: registering max and min gauges of %s: %w", name, err)
	}
	return x, true, nil
}

// registerHistogramVec registers a HistogramVec on reg, reusing an existing
// HistogramVec only when its descriptor (including variable-label order) and
// bucket upper bounds match. Newly created and verified collectors pre-create
// their default ("ok") series.
func registerHistogramVec(reg prometheus.Registerer, name, help string, labels, initValues []string) (*prometheus.HistogramVec, bool, error) {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    name,
		Help:    help,
		Buckets: slices.Clone(secondsBuckets),
	}, labels)
	h.WithLabelValues(initValues...)
	if err := reg.Register(h); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			existing, ok := are.ExistingCollector.(*prometheus.HistogramVec)
			if !ok {
				return nil, false, fmt.Errorf("env: metric %s already registered as %T, want *prometheus.HistogramVec", name, are.ExistingCollector)
			}
			if err := verifyExistingHistogramVec(existing, h, name, initValues); err != nil {
				return nil, false, err
			}
			return existing, false, nil
		}
		return nil, false, fmt.Errorf("env: registering metric %s: %w", name, err)
	}
	return h, true, nil
}

func verifyExistingHistogramVec(existing, want *prometheus.HistogramVec, name string, initValues []string) error {
	if gotDesc, wantDesc := descString(existing), descString(want); gotDesc != wantDesc {
		return fmt.Errorf("env: metric %s already registered with descriptor %s, want %s", name, gotDesc, wantDesc)
	}
	bounds, err := histogramVecBounds(existing, initValues)
	if err != nil {
		return fmt.Errorf("env: inspecting existing metric %s: %w", name, err)
	}
	if !slices.Equal(bounds, secondsBuckets) {
		return fmt.Errorf("env: metric %s already registered with buckets %v, want %v", name, bounds, secondsBuckets)
	}
	return nil
}

func descString(c prometheus.Collector) string {
	ch := make(chan *prometheus.Desc, 1)
	go func() {
		c.Describe(ch)
		close(ch)
	}()
	var out string
	for d := range ch {
		if out == "" {
			out = d.String()
		}
	}
	return out
}

func histogramVecBounds(hv *prometheus.HistogramVec, initValues []string) ([]float64, error) {
	ch := make(chan prometheus.Metric, 1)
	go func() {
		hv.Collect(ch)
		close(ch)
	}()
	var sample prometheus.Metric
	for m := range ch {
		if sample == nil {
			sample = m
		}
	}
	if sample == nil {
		obs, err := hv.GetMetricWithLabelValues(initValues...)
		if err != nil {
			return nil, err
		}
		m, ok := obs.(prometheus.Metric)
		if !ok {
			return nil, fmt.Errorf("observer %T does not implement prometheus.Metric", obs)
		}
		sample = m
	}
	var dm dto.Metric
	if err := sample.Write(&dm); err != nil {
		return nil, err
	}
	var bounds []float64
	for _, b := range dm.GetHistogram().GetBucket() {
		bounds = append(bounds, b.GetUpperBound())
	}
	return bounds, nil
}

func (m clientMetrics) observeExec(ctx context.Context, d time.Duration, err error) {
	m.exec.observe(d, metricStatus(ctx, err))
}

func (m clientMetrics) observeSuspend(ctx context.Context, d time.Duration, err error) {
	m.suspend.observe(d, metricStatus(ctx, err))
}

// observeDirect records d in f with source="direct" and status "error" when
// failed, else "ok". Like the Python client's sub-phase families, it never
// records "cancelled".
func observeDirect(f *family, d time.Duration, failed bool) {
	status := "ok"
	if failed {
		status = "error"
	}
	f.observe(d, status, metricSourceDirect)
}

// metricStatus maps an operation's outcome to "ok", "cancelled" or "error",
// matching ate_env_rl.telemetry.metrics.status_of.
func metricStatus(ctx context.Context, err error) string {
	if err == nil {
		return "ok"
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return "cancelled"
	}
	return "error"
}
