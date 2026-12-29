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

package telemetry

import (
	"context"
	"log"
	"net/http"
	"runtime/debug"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// Metric family names served by ate-env-api.
const (
	MetricRequestsTotal              = "ate_env_api_requests_total"
	MetricRequestDurationSeconds     = "ate_env_api_request_duration_seconds"
	MetricCreateToReadySeconds       = "ate_env_api_create_to_ready_seconds"
	MetricWakeWaitSeconds            = "ate_env_api_wake_wait_seconds"
	MetricEnvironments               = "ate_env_api_environments"
	MetricBuildInfo                  = "ate_env_api_build_info"
	MetricDeadlineDeleteFailed       = "ate_env_api_deadline_delete_failed_total"
	MetricSnapshotDeleteFailed       = "ate_env_api_snapshot_delete_failed_total"
	MetricTemplateQuotaRefused       = "ate_env_api_template_quota_refused_total"
	MetricTemplateGCDeleted          = "ate_env_api_template_gc_deleted_total"
	MetricTemplateGCDeleteFailed     = "ate_env_api_template_gc_delete_failed_total"
	MetricTemplateGCSweepFailed      = "ate_env_api_template_gc_sweep_failed_total"
	MetricTemplateLastUseWriteFailed = "ate_env_api_template_last_use_write_failed_total"
)

// Values of the outcome label of ate_env_api_wake_wait_seconds.
const (
	WakeOutcomeWoke    = "woke"
	WakeOutcomeTimeout = "timeout"
	WakeOutcomeError   = "error"
)

// Values of the status label of ate_env_api_create_to_ready_seconds.
const (
	// ReadyStatusOK: the environment's guest answered its first request.
	ReadyStatusOK = "ok"
	// ReadyStatusError: CreateEnvironment itself failed.
	ReadyStatusError = "error"
	// ReadyStatusCrashed: the environment crashed before its guest answered.
	ReadyStatusCrashed = "crashed"
	// ReadyStatusDeleted: the environment was deleted before its guest answered.
	ReadyStatusDeleted = "deleted"
)

// Values of the reason label of ate_env_api_template_gc_deleted_total.
const (
	TemplateGCReasonIdle   = "idle"
	TemplateGCReasonFailed = "failed"
	TemplateGCReasonStuck  = "stuck"
)

// Values of the step label of ate_env_api_template_gc_sweep_failed_total.
const (
	TemplateGCStepList       = "list"
	TemplateGCStepPermission = "permission"
	TemplateGCStepStore      = "store"
	TemplateGCStepDelete     = "delete"
)

// RequestedAtHeader is the gRPC metadata key a client may set on
// CreateEnvironment to the time it decided to create the environment, in RFC
// 3339 with nanoseconds. ate-env-api starts create_to_ready there when the
// header is present and parses, and at its own receipt time otherwise.
const RequestedAtHeader = "x-ate-env-requested-at"

// SecondsBuckets is the one bucket set every ate-env latency histogram uses,
// from 50 ms to 10 min.
var SecondsBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600}

// Metric types, as Definition.Type.
const (
	TypeCounter   = "counter"
	TypeGauge     = "gauge"
	TypeHistogram = "histogram"
)

// Definition describes one metric family. Definitions is the single source
// for both the collectors NewMetrics registers and docs/metrics.md (see
// hack/metrics-docs).
type Definition struct {
	Name    string
	Type    string
	Help    string
	Labels  []string
	Buckets []float64 // histograms only
}

// Definitions lists the families ate-env-api serves, in documentation order.
var Definitions = []Definition{
	{
		Name:   MetricRequestsTotal,
		Type:   TypeCounter,
		Help:   "gRPC requests handled, by full method name (/package.Service/Method) and status code.",
		Labels: []string{"method", "code"},
	},
	{
		Name:    MetricRequestDurationSeconds,
		Type:    TypeHistogram,
		Help:    "gRPC request latency in seconds, from the server receiving the call to the handler returning (streams: until the stream ends), by full method name and status code.",
		Labels:  []string{"method", "code"},
		Buckets: SecondsBuckets,
	},
	{
		Name: MetricCreateToReadySeconds,
		Type: TypeHistogram,
		Help: "Seconds from an environment's creation request to its guest answering the first request routed through this replica (a guest RPC, or a port-proxy CONNECT the router accepts). " +
			"The start is the client's x-ate-env-requested-at header on CreateEnvironment when present, else the receipt of the call. " +
			"status is ok (guest answered), error (CreateEnvironment failed), crashed (crashed before answering) or deleted (deleted before answering).",
		Labels:  []string{"atespace", "status"},
		Buckets: SecondsBuckets,
	},
	{
		Name: MetricWakeWaitSeconds,
		Type: TypeHistogram,
		Help: "Seconds a proxied guest call (process or file RPC), or a port-proxy request held with X-Env-Wake-Wait, spent waiting for a suspended or still-starting environment to answer, observed only when the first probe found the guest unreachable. " +
			"outcome is woke, timeout (wake or running budget spent) or error (crashed, deleted, control-plane error, caller gone or port-proxy hold ended).",
		Labels:  []string{"outcome"},
		Buckets: SecondsBuckets,
	},
	{
		Name: MetricEnvironments,
		Type: TypeGauge,
		Help: "Environments by atespace and state, read from the Substrate control plane (ListActors) at scrape time, cached for --metrics-environments-ttl (default 60 s). " +
			"Every ate-env-api replica reports the same totals; aggregate with max, not sum.",
		Labels: []string{"atespace", "state"},
	},
	{
		Name:   MetricBuildInfo,
		Type:   TypeGauge,
		Help:   "Always 1; the labels carry the ate-env-api build's module version and VCS commit.",
		Labels: []string{"version", "commit"},
	},
	{
		Name: MetricDeadlineDeleteFailed,
		Type: TypeCounter,
		Help: "Times the deadline sweep stopped trying to delete an environment: Substrate refused the delete by deadline 5 times. " +
			"The environment is not deleted (Substrate can leave it in DELETING), and its object in the environment store carries the label ate-env.dev/deadline=failed. " +
			"Counted once each time an environment is given up, by the replica that wrote the mark; aggregate with sum. Stays 0 without --environment-store=configmaps.",
		Labels: []string{"atespace"},
	},
	{
		Name: MetricSnapshotDeleteFailed,
		Type: TypeCounter,
		Help: "Times the snapshot delete sweep stopped trying to delete a snapshot after 5 counted refusals (Substrate returned FailedPrecondition on DeleteTag, or the tag is a golden tag or has a scope other than TAG_SCOPE_ATESPACE; refusals less than 15 s apart count once on the clock of the replica that records each refusal). " +
			"The snapshot stays in place (Substrate can leave metadata.delete_time set, and ate-env-api reports SNAPSHOT_STATUS_DELETING), and its object in the snapshot store carries the label ate-env.dev/snapshot-state=failed. " +
			"Counted once each time a snapshot is given up, by the replica that wrote the mark; aggregate with sum. Stays 0 without --environment-store=configmaps.",
		Labels: []string{"atespace"},
	},
	{
		Name: MetricTemplateQuotaRefused,
		Type: TypeCounter,
		Help: "Calls (CreateEnvironment, EnsureImageTemplate or WarmImage) refused with ResourceExhausted because the atespace already held at least --derived-templates-per-atespace derived ActorTemplates without delete_time. " +
			"Counted once per refused call, by the replica that refused it; aggregate with sum. Stays 0 when --derived-templates-per-atespace is 0 (the default).",
		Labels: []string{"atespace"},
	},
	{
		Name: MetricTemplateGCDeleted,
		Type: TypeCounter,
		Help: "Derived ActorTemplates deleted by the template GC sweep, or logged as would-be deletes when dry_run is true (--template-gc-dry-run). " +
			"reason is idle (ready or golden snapshots disabled, past --template-gc-idle), failed (golden snapshot error, past --template-gc-failed-idle) or stuck (still baking past --template-gc-failed-idle); a resumed delete with delete_time set ignores idle-age thresholds and uses failed (error set), stuck (still baking with a valid create_time older than --template-gc-failed-idle) or idle otherwise. " +
			"dry_run is true or false. With dry_run=false, counted once per deleted template; with dry_run=true, counted once per sweep on each replica that marks and clears the template. Aggregate with sum. Stays 0 when --template-gc-idle is 0 (the default).",
		Labels: []string{"atespace", "reason", "dry_run"},
	},
	{
		Name: MetricTemplateGCDeleteFailed,
		Type: TypeCounter,
		Help: "Times the template GC sweep stopped trying to delete a derived ActorTemplate after 5 counted failures (FailedPrecondition or a 60 s DeleteActorTemplate timeout, counting failures less than 15 s apart once on the clock of the replica that records each failure, so clock skew between replicas can count two close failures twice). " +
			"The template stays in place and its record in the environment store carries gc=failed until an operator deletes the template or the record. " +
			"Counted once per given-up template, by the replica that wrote the mark; aggregate with sum. Stays 0 when --template-gc-idle is 0 (the default).",
		Labels: []string{"atespace"},
	},
	{
		Name: MetricTemplateGCSweepFailed,
		Type: TypeCounter,
		Help: "Failed steps in the template GC sweep, by step: list (a Substrate list or pre-delete template read failed or returned incomplete metadata), permission (Substrate returned PermissionDenied), store (a Kubernetes template store sync wait, read, write, renewal or delete failed, an epoch update took 2 m or more, or a pre-delete mark or epoch freshness check exceeded its bound) or delete (DeleteActorTemplate timed out or failed with another non-refusal error, or the read after Aborted failed). " +
			"Aggregate with sum. Stays 0 when --template-gc-idle is 0 (the default).",
		Labels: []string{"step"},
	},
	{
		Name: MetricTemplateLastUseWriteFailed,
		Type: TypeCounter,
		Help: "Times a write of a derived template's last_used record failed and the call went on because the existing unmarked record of the same template uid had an effective last use at most T/4 old (T = min(idle, failed-idle)). " +
			"Failed writes that refuse the call with Unavailable are excluded. " +
			"Counted once per such use, by the replica whose write failed; aggregate with sum. Stays 0 when template GC is off.",
	},
}

// Version and Commit override the build_info labels; set them with
// -ldflags "-X github.com/agent-substrate/env/internal/telemetry.Version=...".
// Empty means the module version and vcs.revision Go embeds in the binary.
var (
	Version string
	Commit  string
)

// BuildVersion returns the version and commit for build_info.
func BuildVersion() (version, commit string) {
	version, commit = Version, Commit
	if bi, ok := debug.ReadBuildInfo(); ok {
		if version == "" {
			version = bi.Main.Version
		}
		if commit == "" {
			for _, s := range bi.Settings {
				if s.Key == "vcs.revision" {
					commit = s.Value
				}
			}
		}
	}
	if version == "" {
		version = "unknown"
	}
	if commit == "" {
		commit = "unknown"
	}
	return version, commit
}

// EnvironmentCount is one sample of ate_env_api_environments.
type EnvironmentCount struct {
	Atespace string
	State    string
	Count    int
}

// EnvironmentSource returns the current environment counts. It is called at
// most once per cache TTL (SetEnvironmentsCacheTTL), on scrape.
type EnvironmentSource func(ctx context.Context) ([]EnvironmentCount, error)

// DefaultEnvironmentsCacheTTL is how long ate_env_api_environments serves a
// read before the next scrape reads the source again. It is longer than a
// usual scrape interval, so most scrapes are served from the cache.
const DefaultEnvironmentsCacheTTL = 60 * time.Second

const environmentsTimeout = 5 * time.Second

// Metrics holds the ate-env-api collectors on a private registry. A nil
// *Metrics is valid and records nothing, so callers need no checks when
// metrics are disabled.
type Metrics struct {
	registry             *prometheus.Registry
	requests             *prometheus.CounterVec
	duration             *prometheus.HistogramVec
	createToReady        *prometheus.HistogramVec
	wakeWait             *prometheus.HistogramVec
	buildInfo            *prometheus.GaugeVec
	environments         *environmentsCollector
	deadlineFail         *prometheus.CounterVec
	snapshotFail         *prometheus.CounterVec
	templateQuotaRefused *prometheus.CounterVec
	templateGCDeleted    *prometheus.CounterVec
	templateGCDeleteFail *prometheus.CounterVec
	templateGCSweepFail  *prometheus.CounterVec
	templateLastUseFail  prometheus.Counter
}

func definition(name string) Definition {
	for _, d := range Definitions {
		if d.Name == name {
			return d
		}
	}
	panic("telemetry: no definition for " + name)
}

func newHistogram(name string) *prometheus.HistogramVec {
	d := definition(name)
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: d.Name, Help: d.Help, Buckets: d.Buckets}, d.Labels)
}

// NewMetrics creates the ate-env-api families on a new private registry and
// sets build_info from BuildVersion. Only the documented families are
// registered.
func NewMetrics() *Metrics {
	reqDef := definition(MetricRequestsTotal)
	biDef := definition(MetricBuildInfo)
	envDef := definition(MetricEnvironments)
	dfDef := definition(MetricDeadlineDeleteFailed)
	sfDef := definition(MetricSnapshotDeleteFailed)
	tqrDef := definition(MetricTemplateQuotaRefused)
	tgdDef := definition(MetricTemplateGCDeleted)
	tgdfDef := definition(MetricTemplateGCDeleteFailed)
	tgsfDef := definition(MetricTemplateGCSweepFailed)
	tluDef := definition(MetricTemplateLastUseWriteFailed)
	m := &Metrics{
		registry:             prometheus.NewRegistry(),
		requests:             prometheus.NewCounterVec(prometheus.CounterOpts{Name: reqDef.Name, Help: reqDef.Help}, reqDef.Labels),
		duration:             newHistogram(MetricRequestDurationSeconds),
		createToReady:        newHistogram(MetricCreateToReadySeconds),
		wakeWait:             newHistogram(MetricWakeWaitSeconds),
		buildInfo:            prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: biDef.Name, Help: biDef.Help}, biDef.Labels),
		deadlineFail:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: dfDef.Name, Help: dfDef.Help}, dfDef.Labels),
		snapshotFail:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: sfDef.Name, Help: sfDef.Help}, sfDef.Labels),
		templateQuotaRefused: prometheus.NewCounterVec(prometheus.CounterOpts{Name: tqrDef.Name, Help: tqrDef.Help}, tqrDef.Labels),
		templateGCDeleted:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: tgdDef.Name, Help: tgdDef.Help}, tgdDef.Labels),
		templateGCDeleteFail: prometheus.NewCounterVec(prometheus.CounterOpts{Name: tgdfDef.Name, Help: tgdfDef.Help}, tgdfDef.Labels),
		templateGCSweepFail:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: tgsfDef.Name, Help: tgsfDef.Help}, tgsfDef.Labels),
		templateLastUseFail:  prometheus.NewCounter(prometheus.CounterOpts{Name: tluDef.Name, Help: tluDef.Help}),
		environments: &environmentsCollector{
			desc: prometheus.NewDesc(envDef.Name, envDef.Help, envDef.Labels, nil),
		},
	}
	m.registry.MustRegister(
		m.requests, m.duration, m.createToReady, m.wakeWait, m.buildInfo, m.environments,
		m.deadlineFail, m.snapshotFail, m.templateQuotaRefused,
		m.templateGCDeleted, m.templateGCDeleteFail, m.templateGCSweepFail,
		m.templateLastUseFail,
	)
	for _, o := range []string{WakeOutcomeWoke, WakeOutcomeTimeout, WakeOutcomeError} {
		m.wakeWait.WithLabelValues(o)
	}
	for _, step := range []string{TemplateGCStepList, TemplateGCStepPermission, TemplateGCStepStore, TemplateGCStepDelete} {
		m.templateGCSweepFail.WithLabelValues(step)
	}
	m.buildInfo.WithLabelValues(BuildVersion()).Set(1)
	return m
}

// Registry returns the private registry, for tests and for Handler.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

// Handler serves the registry in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// InitMethods creates the request series of every method in info with code
// OK, so the request families are visible on /metrics before the first call.
// Pass grpc.Server.GetServiceInfo().
func (m *Metrics) InitMethods(info map[string]grpc.ServiceInfo) {
	if m == nil {
		return
	}
	for svc, si := range info {
		for _, mi := range si.Methods {
			method := "/" + svc + "/" + mi.Name
			m.requests.WithLabelValues(method, "OK")
			m.duration.WithLabelValues(method, "OK")
		}
	}
}

// InitAtespace creates the create_to_ready series of atespace for every
// status, plus its deadline_delete_failed, snapshot_delete_failed,
// template_quota_refused, template_gc_deleted, and template_gc_delete_failed
// series, so the families are visible before the first sample.
func (m *Metrics) InitAtespace(atespace string) {
	if m == nil {
		return
	}
	for _, s := range []string{ReadyStatusOK, ReadyStatusError, ReadyStatusCrashed, ReadyStatusDeleted} {
		m.createToReady.WithLabelValues(atespace, s)
	}
	m.deadlineFail.WithLabelValues(atespace)
	m.snapshotFail.WithLabelValues(atespace)
	m.templateQuotaRefused.WithLabelValues(atespace)
	for _, reason := range []string{TemplateGCReasonIdle, TemplateGCReasonFailed, TemplateGCReasonStuck} {
		for _, dryRun := range []string{"false", "true"} {
			m.templateGCDeleted.WithLabelValues(atespace, reason, dryRun)
		}
	}
	m.templateGCDeleteFail.WithLabelValues(atespace)
}

// ObserveCreateToReady records one create_to_ready sample.
func (m *Metrics) ObserveCreateToReady(atespace, status string, d time.Duration) {
	if m == nil {
		return
	}
	m.createToReady.WithLabelValues(atespace, status).Observe(d.Seconds())
}

// CountDeadlineDeleteFailed counts one environment of atespace whose delete
// by deadline the sweep gave up.
func (m *Metrics) CountDeadlineDeleteFailed(atespace string) {
	if m == nil {
		return
	}
	m.deadlineFail.WithLabelValues(atespace).Inc()
}

// CountSnapshotDeleteFailed counts one snapshot of atespace whose deferred
// delete the sweep gave up after 5 counted refusals.
func (m *Metrics) CountSnapshotDeleteFailed(atespace string) {
	if m == nil {
		return
	}
	m.snapshotFail.WithLabelValues(atespace).Inc()
}

// CountTemplateQuotaRefused counts one call in atespace refused by the
// derived-template quota.
func (m *Metrics) CountTemplateQuotaRefused(atespace string) {
	if m == nil {
		return
	}
	m.templateQuotaRefused.WithLabelValues(atespace).Inc()
}

// CountTemplateGCDeleted counts one derived template in atespace deleted by
// the template GC sweep, or logged as a would-be delete when dryRun is true.
func (m *Metrics) CountTemplateGCDeleted(atespace, reason string, dryRun bool) {
	if m == nil {
		return
	}
	m.templateGCDeleted.WithLabelValues(atespace, reason, strconv.FormatBool(dryRun)).Inc()
}

// CountTemplateGCDeleteFailed counts one derived template in atespace whose
// delete the template GC sweep gave up after 5 counted failures.
func (m *Metrics) CountTemplateGCDeleteFailed(atespace string) {
	if m == nil {
		return
	}
	m.templateGCDeleteFail.WithLabelValues(atespace).Inc()
}

// CountTemplateGCSweepFailed counts one failed step of the template GC sweep.
func (m *Metrics) CountTemplateGCSweepFailed(step string) {
	if m == nil {
		return
	}
	m.templateGCSweepFail.WithLabelValues(step).Inc()
}

// CountTemplateLastUseWriteFailed counts one failed write of a derived
// template's last_used record where the call continued on a young record.
func (m *Metrics) CountTemplateLastUseWriteFailed() {
	if m == nil {
		return
	}
	m.templateLastUseFail.Inc()
}

// ObserveWakeWait records one wake wait with outcome.
func (m *Metrics) ObserveWakeWait(outcome string, d time.Duration) {
	if m == nil {
		return
	}
	m.wakeWait.WithLabelValues(outcome).Observe(d.Seconds())
}

// SetEnvironmentSource sets where ate_env_api_environments reads its counts.
// Without a source the family has no samples.
func (m *Metrics) SetEnvironmentSource(src EnvironmentSource) {
	if m == nil {
		return
	}
	m.environments.mu.Lock()
	defer m.environments.mu.Unlock()
	m.environments.source = src
	m.environments.fetched = time.Time{}
}

// SetEnvironmentsCacheTTL sets how long ate_env_api_environments serves a
// read of its source; zero or less means DefaultEnvironmentsCacheTTL.
func (m *Metrics) SetEnvironmentsCacheTTL(ttl time.Duration) {
	if m == nil {
		return
	}
	m.environments.mu.Lock()
	defer m.environments.mu.Unlock()
	m.environments.ttl = ttl
}

func (m *Metrics) observeRequest(method string, err error, d time.Duration) {
	if m == nil {
		return
	}
	code := status.Code(err).String()
	m.requests.WithLabelValues(method, code).Inc()
	m.duration.WithLabelValues(method, code).Observe(d.Seconds())
}

// UnaryServerInterceptor counts and times unary calls. The method label is
// the registered full method name, so it is bounded by the served services.
func (m *Metrics) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		m.observeRequest(info.FullMethod, err, time.Since(start))
		return resp, err
	}
}

// StreamServerInterceptor counts and times streaming calls, until the
// handler returns.
func (m *Metrics) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		m.observeRequest(info.FullMethod, err, time.Since(start))
		return err
	}
}

// environmentsCollector reads environment counts from its source on
// scrape, at most once per TTL, and serves the last good answer in between.
// A failed read keeps the previous answer and is logged. The read runs
// outside the lock, and only one scrape reads at a time: concurrent scrapes
// serve the last answer instead of waiting for the read.
type environmentsCollector struct {
	desc *prometheus.Desc

	mu         sync.Mutex
	source     EnvironmentSource
	ttl        time.Duration
	fetched    time.Time
	refreshing bool
	counts     []EnvironmentCount
}

func (c *environmentsCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *environmentsCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	src := c.source
	ttl := c.ttl
	if ttl <= 0 {
		ttl = DefaultEnvironmentsCacheTTL
	}
	refresh := src != nil && !c.refreshing && time.Since(c.fetched) >= ttl
	if refresh {
		c.refreshing = true
	}
	c.mu.Unlock()

	if refresh {
		c.refresh(src)
	}

	c.mu.Lock()
	counts := c.counts
	c.mu.Unlock()
	for _, e := range counts {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(e.Count), e.Atespace, e.State)
	}
}

// refresh reads src without holding the lock, then swaps in the answer.
func (c *environmentsCollector) refresh(src EnvironmentSource) {
	// Untraced: a scrape every few seconds must not start a root trace per
	// control-plane read.
	ctx, cancel := context.WithTimeout(Untraced(context.Background()), environmentsTimeout)
	counts, err := src(ctx)
	cancel()
	if err != nil {
		log.Printf("metrics: reading environment counts: %v", err)
	} else {
		sort.Slice(counts, func(i, j int) bool {
			if counts[i].Atespace != counts[j].Atespace {
				return counts[i].Atespace < counts[j].Atespace
			}
			return counts[i].State < counts[j].State
		})
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		c.counts = counts
	}
	c.fetched = time.Now()
	c.refreshing = false
}

// The families ate-env-guest serves.
const (
	MetricGuestProcessDurationSeconds     = "ate_env_guest_process_duration_seconds"
	MetricGuestProcessOutputDetachedTotal = "ate_env_guest_process_output_detached_total"
)

// GuestDefinitions lists the families ate-env-guest serves with
// --enable-metrics, in documentation order.
var GuestDefinitions = []Definition{
	{
		Name: MetricGuestProcessDurationSeconds,
		Type: TypeHistogram,
		Help: "Seconds from a process starting in the environment to its exit, by exit_class: zero, nonzero, signal (killed by a signal) or timeout (killed by the process timeout). " +
			"The command is never a label.",
		Labels:  []string{"exit_class"},
		Buckets: SecondsBuckets,
	},
	{
		Name: MetricGuestProcessOutputDetachedTotal,
		Type: TypeCounter,
		Help: "Output streams (stdout and stderr count separately) that had not reached end of file when the guest reported the exit of their process, for a process started without a PTY. " +
			"The guest drops what is written to such a stream later, so the output of the command can lack its end. " +
			"reason is grace (the stream was still open at the end of the output grace, 250 ms unless --output-exit-grace sets another one, which a descendant of the process causes when it holds the stream), timeout (the stream was still open when the command timeout expired while waiting for output EOF under wait_for_output_eof=true), or drain_limit (the read of the stream at the exit copied its limit of 1 MiB and stopped). " +
			"A stream that a descendant holds and never writes to counts too. The guest logs each one with the process id. The command is never a label.",
		Labels: []string{"reason"},
	},
}

// GuestMetrics holds the ate-env-guest collectors on a private registry. A
// nil *GuestMetrics records nothing.
type GuestMetrics struct {
	registry        *prometheus.Registry
	processDuration *prometheus.HistogramVec
	outputDetached  *prometheus.CounterVec
}

// NewGuestMetrics creates the ate-env-guest families on a new private
// registry, with a series per exit class and per reason so all show before
// the first exit.
func NewGuestMetrics() *GuestMetrics {
	d, o := GuestDefinitions[0], GuestDefinitions[1]
	m := &GuestMetrics{
		registry:        prometheus.NewRegistry(),
		processDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: d.Name, Help: d.Help, Buckets: d.Buckets}, d.Labels),
		outputDetached:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: o.Name, Help: o.Help}, o.Labels),
	}
	m.registry.MustRegister(m.processDuration, m.outputDetached)
	// The exit classes of guest/process (ExitClassZero and siblings).
	for _, c := range []string{"zero", "nonzero", "signal", "timeout"} {
		m.processDuration.WithLabelValues(c)
	}
	// The reasons of guest/process (OutputDetachGrace and siblings).
	for _, r := range []string{"grace", "timeout", "drain_limit"} {
		m.outputDetached.WithLabelValues(r)
	}
	return m
}

// Registry returns the private registry.
func (m *GuestMetrics) Registry() *prometheus.Registry { return m.registry }

// Handler serves the registry in the Prometheus exposition format.
func (m *GuestMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ObserveProcess records one process exit; it fits guest.Config.OnProcessExit.
func (m *GuestMetrics) ObserveProcess(d time.Duration, exitClass string) {
	if m == nil {
		return
	}
	m.processDuration.WithLabelValues(exitClass).Observe(d.Seconds())
}

// CountOutputDetached records one output stream that the guest left before
// its end of file; it fits guest.Config.OnProcessOutputDetached.
func (m *GuestMetrics) CountOutputDetached(reason string) {
	if m == nil {
		return
	}
	m.outputDetached.WithLabelValues(reason).Inc()
}

// MetricReporterPollDurationSeconds is the one family ate-env-reporter serves.
const MetricReporterPollDurationSeconds = "ate_env_reporter_poll_duration_seconds"

// Values of the status label of ate_env_reporter_poll_duration_seconds.
const (
	PollStatusOK    = "ok"
	PollStatusError = "error"
)

// ReporterDefinitions lists the families ate-env-reporter serves with
// -metrics-listen-addr, in documentation order.
var ReporterDefinitions = []Definition{
	{
		Name: MetricReporterPollDurationSeconds,
		Type: TypeHistogram,
		Help: "Seconds one reporter tick took: the control-plane and Kubernetes reads, the encoding and the snapshot writes. " +
			"status is ok (the tick wrote its snapshot) or error (the tick failed, or ran past its 60 s limit). " +
			"A tick that shutdown cuts short is not observed.",
		Labels:  []string{"status"},
		Buckets: SecondsBuckets,
	},
}

// ReporterMetrics holds the ate-env-reporter collectors on a private
// registry. A nil *ReporterMetrics records nothing.
type ReporterMetrics struct {
	registry     *prometheus.Registry
	pollDuration *prometheus.HistogramVec
}

// NewReporterMetrics creates the ate-env-reporter family on a new private
// registry, with both status series so they show before the first tick ends.
func NewReporterMetrics() *ReporterMetrics {
	d := ReporterDefinitions[0]
	m := &ReporterMetrics{
		registry:     prometheus.NewRegistry(),
		pollDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: d.Name, Help: d.Help, Buckets: d.Buckets}, d.Labels),
	}
	m.registry.MustRegister(m.pollDuration)
	for _, s := range []string{PollStatusOK, PollStatusError} {
		m.pollDuration.WithLabelValues(s)
	}
	return m
}

// Registry returns the private registry.
func (m *ReporterMetrics) Registry() *prometheus.Registry { return m.registry }

// Handler serves the registry in the Prometheus exposition format.
func (m *ReporterMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ObservePoll records one tick that took d and failed with err, or
// succeeded when err is nil; it fits reporter.Config.OnTick.
func (m *ReporterMetrics) ObservePoll(d time.Duration, err error) {
	if m == nil {
		return
	}
	status := PollStatusOK
	if err != nil {
		status = PollStatusError
	}
	m.pollDuration.WithLabelValues(status).Observe(d.Seconds())
}
