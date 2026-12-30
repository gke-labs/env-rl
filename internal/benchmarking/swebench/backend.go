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

package swebench

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"time"

	env "github.com/gke-labs/env-rl/clients/go"
	"github.com/gke-labs/env-rl/internal/apiservice"
	"github.com/gke-labs/env-rl/internal/benchmarking/schema"
	"github.com/gke-labs/env-rl/internal/routertls"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"sync"
)

// Result is what a Run step returned.
type Result struct {
	ExitCode int
	Stdout   string
	Stderr   string
	// TimedOut reports that the sandbox killed the command at its
	// timeout. The SDK drivers set it from env.ShellResponse.TimedOut; nil
	// means the driver cannot tell (agent-sandbox), and the loader infers
	// it from the exit code.
	TimedOut *bool
}

// Sandbox is the subset of an environment the loader drives.
type Sandbox interface {
	Run(ctx context.Context, command string, timeout time.Duration) (Result, error)
	WriteFile(ctx context.Context, path string, content []byte, mode fs.FileMode) error
	Suspend(ctx context.Context) error
	Delete(ctx context.Context) error
}

// FileReader is an optional interface implemented by Sandboxes that can read a
// file directly from the guest filesystem (replaying traced read_file ops).
type FileReader interface {
	ReadFile(ctx context.Context, path string) ([]byte, error)
}

// ReadFileCapability is an optional interface implemented by Backends whose
// Sandboxes implement FileReader. Backends that do not advertise true are
// refused before a run starts when any trajectory contains Step.Read actions.
type ReadFileCapability interface {
	SupportsReadFile() bool
}

// SupportsReadFile reports that EnvBackend sandboxes implement FileReader.
func (*EnvBackend) SupportsReadFile() bool { return true }

// ModeSuspender is an optional interface implemented by Sandboxes that can
// choose between synchronous and asynchronous checkpoint durability.
type ModeSuspender interface {
	SuspendWithMode(ctx context.Context, async bool) error
}

// AsyncSuspender is an optional interface implemented by Sandboxes that
// support a local suspend: the call returns once the snapshot is on the node
// and the upload goes on in the background (SUSPEND_MODE_LOCAL through
// ate-env-api, DURABILITY_MODE_ASYNCHRONOUS with direct Substrate access).
type AsyncSuspender interface {
	SuspendAsync(ctx context.Context) error
}

// SandboxForker is an optional interface implemented by Sandboxes that can
// fork a new Sandbox from their latest checkpoint.
type SandboxForker interface {
	Fork(ctx context.Context, newID string) (Sandbox, error)
}

// ForkBackend is an optional interface implemented by Backends that can fork a
// new Sandbox from an existing suspended environment ID.
type ForkBackend interface {
	Fork(ctx context.Context, fromID, newID string) (Sandbox, error)
}

// Prewarmer is an optional interface implemented by Backends that can prewarm
// image templates or warm pools ahead of a training step.
type Prewarmer interface {
	Prewarm(ctx context.Context, images []string) error
}

// GoldenState is the state of a derived template's golden snapshot as the
// pre-flight sees it: none while the template does not exist, pending while
// it bakes, ready once tagged, failed when the bake gave up.
type GoldenState string

const (
	GoldenNone    GoldenState = "none"
	GoldenPending GoldenState = "pending"
	GoldenReady   GoldenState = "ready"
	GoldenFailed  GoldenState = "failed"
)

// ImageState is what ate-env-api reports for a rootfs image: its derived
// template and that template's golden snapshot.
type ImageState struct {
	Template string
	Exists   bool
	Golden   GoldenState
	Tag      string
	Error    string
}

// CreateOptions are the per-environment choices of a create beyond its id
// and image. Create passes none; CreateWith takes them.
type CreateOptions struct {
	// WorkerSelector is the labels the environment's worker pool must carry;
	// Substrate ANDs it with the template's own selector.
	WorkerSelector map[string]string
}

// ImageWarmer is the optional interface the pre-flight needs from a
// backend: the derived template per image and ate-env-api's WarmImage,
// which puts one image on every node of one placement domain.
type ImageWarmer interface {
	// EnsureImageTemplate creates the derived template when it is missing,
	// which starts its golden bake, and reports it; no environment is created.
	EnsureImageTemplate(ctx context.Context, image string) (ImageState, error)
	// ImageStatus reports the derived template without creating anything.
	ImageStatus(ctx context.Context, image string) (ImageState, error)
	// WarmImage runs ate-env-api's WarmImage for one (image, domain): the
	// server creates probe environments with the worker selector, holds each
	// until it runs, reads its node, deletes the probes and repeats until
	// every node ran the image or the rounds are spent. onProbe sees each
	// probe as the stream reports it; the coverage comes with the stream's
	// end. The call lasts for the rounds.
	WarmImage(ctx context.Context, image string, opts WarmOptions, onProbe func(WarmProbe)) (WarmCoverage, error)
}

// ProbePinner lets the experimental preflight path manage probe lifetimes
// outside WarmImage. Support for local suspend does not imply cache pinning.
type ProbePinner interface {
	// CheckSuspendLocal fails fast when the server does not support
	// SUSPEND_MODE_LOCAL.
	CheckSuspendLocal(ctx context.Context) error
	// CreateProbe creates a probe environment, wakes it onto a worker node so
	// its layers and golden snapshot are loaded on that node, and returns the
	// node name along with the live Sandbox handle (which must implement
	// AsyncSuspender or ModeSuspender).
	CreateProbe(ctx context.Context, id, image string, opts CreateOptions) (node string, sb Sandbox, err error)
	// Delete removes a probe environment by ID.
	Delete(ctx context.Context, id string) error
}

// WarmOptions shape one WarmImage call. A zero knob takes the server's
// default (2 probes per node, 3 rounds, a 10 minute probe timeout).
type WarmOptions struct {
	// WorkerSelector is the domain's per-environment worker selector; Nodes
	// is the domain's node count (0 lets the server count the matching
	// workers' nodes, which takes the global viewer role).
	WorkerSelector map[string]string
	Nodes          int
	ProbesPerNode  int
	MaxRounds      int
	// ProbeTimeout bounds one probe on the server: create, resume and node
	// read. The delete has the server's own bound, 60 s.
	ProbeTimeout time.Duration
	// RunID prefixes the probe names, <run>-<round>-<slot>; at most 20
	// characters of [a-z0-9-].
	RunID string
}

// WarmProbe is one probe of a WarmImage call as the server reports it:
// its name, the node it ran on ("" when it did not), its round, how long it
// took, and its error when it failed.
type WarmProbe struct {
	ID       string
	Node     string
	Round    int
	Duration time.Duration
	Error    string
}

// WarmCoverage is what one WarmImage call covered: the nodes that ran the
// image, the count wanted, the probes started and failed, the rounds, and
// the probes the server could not delete (they hold a slot until swept).
// Waited is the time the rounds waited for probe slots held by other
// WarmImage calls on the same selector.
type WarmCoverage struct {
	Nodes           []string
	Wanted          int
	Probes          int
	Failed          int
	Rounds          int
	Complete        bool
	Error           string
	UndeletedProbes []string
	Waited          time.Duration
}

// Backend creates sandboxes. The loader is written against this interface so
// tests run it against an in-memory fake and a second SDK or backend can be
// compared with the same workload.
type Backend interface {
	Create(ctx context.Context, id, image string) (Sandbox, error)
	// Delete removes an environment by name without a Sandbox handle, for
	// one whose create call failed on the client side but may have
	// succeeded on the server.
	Delete(ctx context.Context, id string) error
}

// Adopter is an optional interface for a Backend that can return a Sandbox for
// an environment that already exists, so a step-loop run can start on the
// parked fleet a previous run left behind with -keep. Adopt returns a NotFound
// error when there is no such environment.
type Adopter interface {
	Adopt(ctx context.Context, id string) (Sandbox, error)
}

// Snapshotter is an optional interface for a Backend that can save an
// environment as a named snapshot, create environments seeded from it, and
// delete the snapshot without forcing past live borrowers.
type Snapshotter interface {
	// CreateSnapshot saves envID's state as snapshotID and leaves envID
	// suspended until its next call.
	CreateSnapshot(ctx context.Context, envID, snapshotID string) error
	// CreateFromSnapshot creates id seeded from snapshotID. image selects the
	// placement worker selector and is omitted from the create request.
	CreateFromSnapshot(ctx context.Context, id, snapshotID, image string) (Sandbox, error)
	// DeleteSnapshot deletes snapshotID with force=false so the server refuses
	// while any environment still borrows it.
	DeleteSnapshot(ctx context.Context, snapshotID string) error
}

// EnvBackendOption configures an EnvBackend.
type EnvBackendOption func(*EnvBackend)

// WithTLSConfig sets the TLS configuration of the client of an https://
// endpoint (env.ClientOptions.TLSConfig).
func WithTLSConfig(cfg *tls.Config) EnvBackendOption {
	return func(b *EnvBackend) { b.tlsConfig = cfg }
}

// WithAuthTokenFile sends the trimmed content of path as the bearer token
// and reads it again when the file changes (env.ClientOptions.AuthTokenFile).
// With a non-empty authToken it is an error at construction.
func WithAuthTokenFile(path string) EnvBackendOption {
	return func(b *EnvBackend) { b.authTokenFile = path }
}

// The usage of -tls-ca-file and -tls-server-name, the TLS flags of the
// client of ate-env-api in swebench-loader and bench prewarm.
const (
	TLSCAFileUsage     = "PEM trust bundle that signs the certificate of an https:// -endpoint (ate-env-api), instead of the system roots."
	TLSServerNameUsage = "Name the certificate of an https:// -endpoint (ate-env-api) must hold, instead of its host."
)

// APITLSConfig returns the TLS configuration of the client of ate-env-api
// from -tls-ca-file and -tls-server-name, or nil when neither is set. The
// flags need an https:// endpoint.
func APITLSConfig(caFile, serverName, endpoint string) (*tls.Config, error) {
	if caFile == "" && serverName == "" {
		return nil, nil
	}
	if !strings.HasPrefix(endpoint, "https://") {
		return nil, fmt.Errorf("-tls-ca-file and -tls-server-name need an https:// -endpoint, got %q", endpoint)
	}
	cfg, err := routertls.APIClientConfig(caFile, serverName, "")
	if err != nil {
		return nil, fmt.Errorf("-tls-ca-file: %w", err)
	}
	return cfg, nil
}

// WithPlacement makes Create steer each image's environments into the
// domains an image placement plan assigns it: the per-environment worker
// selector of one of the image's domains, round-robin per image. Images the
// plan does not place get no selector.
func WithPlacement(plan *schema.ImagePlacement) EnvBackendOption {
	return func(b *EnvBackend) {
		b.placement = plan
		b.placeNext = map[string]int{}
	}
}

// EnvBackend is the Backend over the ate-env API through the Go SDK.
//
// Its client holds several connections and hands them out round-robin per
// environment (env.ClientOptions.Connections): a Kubernetes Service
// balances per connection, so one connection would put every task on one
// API replica, and gRPC caps the concurrent streams on a connection.
type EnvBackend struct {
	client        *env.Client
	atespace      string
	baseTemplate  string
	deletes       deleteLimits
	wakeBackoff   time.Duration
	tlsConfig     *tls.Config
	authTokenFile string

	placement *schema.ImagePlacement
	placeMu   sync.Mutex
	placeNext map[string]int
}

// selectorFor is the worker selector Create sends for image under the
// placement plan: the next of the image's domains, round-robin; nil without
// a plan or for an image the plan does not place.
func (b *EnvBackend) selectorFor(image string) map[string]string {
	if b.placement == nil {
		return nil
	}
	entry := b.placement.Entry(image)
	if entry == nil || len(entry.Domains) == 0 {
		return nil
	}
	b.placeMu.Lock()
	i := b.placeNext[image]
	b.placeNext[image] = i + 1
	b.placeMu.Unlock()
	d := b.placement.Domain(entry.Domains[i%len(entry.Domains)])
	if d == nil {
		return nil
	}
	// A copy: the request keeps it, and the plan's map is shared by every create.
	return maps.Clone(d.Selector)
}

// DomainFor names the placement domain replay k of image goes to: the k-th
// of the image's domains, wrapping; "" without a plan, for an image the
// plan does not place, or for a negative k.
func (b *EnvBackend) DomainFor(image string, k int) string {
	if b.placement == nil || k < 0 {
		return ""
	}
	entry := b.placement.Entry(image)
	if entry == nil || len(entry.Domains) == 0 {
		return ""
	}
	return entry.Domains[k%len(entry.Domains)]
}

// CreateInDomain creates the environment with the worker selector of the
// named placement domain, which must be one of the domains the plan puts
// image in.
func (b *EnvBackend) CreateInDomain(ctx context.Context, id, image, domain string) (Sandbox, error) {
	var d *schema.PlacementDomain
	var entry *schema.ImagePlacementEntry
	if b.placement != nil {
		d = b.placement.Domain(domain)
		entry = b.placement.Entry(image)
	}
	if d == nil {
		return nil, fmt.Errorf("create %s: the placement plan has no domain %q", id, domain)
	}
	if entry == nil || !slices.Contains(entry.Domains, domain) {
		return nil, fmt.Errorf("create %s: the placement plan does not put %s in domain %q", id, image, domain)
	}
	return b.CreateWith(ctx, id, image, CreateOptions{WorkerSelector: maps.Clone(d.Selector)})
}

// DefaultDeleteRate is the loader's default cap on the environment deletes an
// ate-env-api backend issues per second, across all its connections. A
// delete removes the environment's snapshots from the bucket, and the bucket
// rate-limits deletes: a cleanup of 37,000 environments at about 1,850
// deletes per second lost 15,031 of them to GCS 429s. 200 per second clears
// that cleanup in about three minutes, inside the loader's ten-minute cleanup
// budget, and leaves room under the bucket's limit for Substrate's own
// snapshot traffic.
const DefaultDeleteRate = 200

// WithDeleteRate caps the environment deletes the backend issues at perSecond
// across all its connections, with a burst of one second's worth; 0 removes
// the cap. See DefaultDeleteRate.
func WithDeleteRate(perSecond float64) EnvBackendOption {
	return func(b *EnvBackend) {
		if perSecond <= 0 {
			b.deletes.limiter = nil
			return
		}
		b.deletes.limiter = rate.NewLimiter(rate.Limit(perSecond), max(1, int(perSecond)))
	}
}

// deleteLimits is how an EnvBackend paces and retries its deletes. The zero
// value neither paces nor retries.
type deleteLimits struct {
	limiter *rate.Limiter // nil: no cap
	// budget bounds the retries of one delete; minWait is the first pause
	// between attempts, doubling up to maxWait.
	budget, minWait, maxWait time.Duration
}

const (
	deleteRetryBudget = 2 * time.Minute
	deleteBackoffMin  = time.Second
	deleteBackoffMax  = 30 * time.Second
	// probeCreateAttemptTimeout matches WarmImage's per-attempt create deadline
	// so a hung CreateEnvironment call fails and retries instead of consuming
	// the full ProbeTimeout.
	probeCreateAttemptTimeout = 30 * time.Second
)

func defaultDeleteLimits() deleteLimits {
	return deleteLimits{budget: deleteRetryBudget, minWait: deleteBackoffMin, maxWait: deleteBackoffMax}
}

// do runs one delete under the cap and retries it on the errors a
// rate-limited bucket surfaces (isRetryableDelete) until the budget or ctx
// ends. The budget starts with the first attempt, after the cap's queue. A
// NotFound after a retry is success: an earlier attempt deleted the
// environment and its answer was lost. A NotFound on the first attempt is
// returned as it is, so a caller still learns of a name that was never there.
func (l deleteLimits) do(ctx context.Context, del func(context.Context) error) error {
	var deadline time.Time
	wait := l.minWait
	for attempt := 0; ; attempt++ {
		if l.limiter != nil {
			if err := l.limiter.Wait(ctx); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return fmt.Errorf("delete rate cap: %w", err)
			}
		}
		if attempt == 0 {
			deadline = time.Now().Add(l.budget)
		}
		err := del(ctx)
		if err == nil || (attempt > 0 && isNotFound(err)) {
			return nil
		}
		if l.budget <= 0 || !isRetryableDelete(err) || ctx.Err() != nil || time.Now().Add(wait).After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}
		wait = min(wait*2, l.maxWait)
	}
}

// isRetryableDelete reports whether a failed delete is worth another try:
// the codes isTransient retries, ResourceExhausted, and a message that
// carries the bucket's own rate-limit error under another code. Permanent TLS
// errors on Unavailable (x509 verification, plaintext endpoint over https://,
// or a rejected client certificate) are not retried, while transient TLS
// handshake failures (EOF, connection reset, deadline) still retry. Where each
// comes from: Substrate's DeleteActor returns the delete workflow's joined
// errors uncoded, the snapshot release among them, and ate-env-api's
// toGRPCError maps an uncoded or Unknown error to Internal, which
// isTransient covers; a coded error ate-env-api passes through unchanged,
// which is where a ResourceExhausted arrives. The message carries the
// environment id too, so a bare "429" is not matched: a run id such as
// swe-1794290000 contains one.
func isRetryableDelete(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	msg := st.Message()
	if st.Code() == codes.Unavailable &&
		(strings.Contains(msg, "x509:") ||
			strings.Contains(msg, "tls: first record does not look like a TLS handshake") ||
			routertls.RejectedCertificate(err)) {
		return false
	}
	if st.Code() == codes.ResourceExhausted || isTransient(err) {
		return true
	}
	return strings.Contains(msg, "Error 429") || strings.Contains(msg, "rateLimitExceeded")
}

// NewEnvBackend dials the ate-env API over connections connections (at
// least one). Environments are created in atespace from baseTemplate with
// the task image as rootfs; the API derives and bakes one template per
// distinct image on first use. A non-empty authToken is sent as the bearer
// token on each call, for an ate-env-api that runs with -auth-token-file.
// WithAuthTokenFile sends a token file instead. An https:// endpoint dials
// TLS (WithTLSConfig).
// Deletes retry the errors a rate-limited bucket surfaces and, with
// WithDeleteRate, are capped per second.
func NewEnvBackend(endpoint, atespace, baseTemplate string, connections int, authToken string, opts ...EnvBackendOption) (*EnvBackend, error) {
	if connections < 1 {
		connections = 1
	}
	b := &EnvBackend{atespace: atespace, baseTemplate: baseTemplate, deletes: defaultDeleteLimits()}
	for _, opt := range opts {
		opt(b)
	}
	c, err := env.NewClient(env.ClientOptions{Endpoint: endpoint, AuthToken: authToken, AuthTokenFile: b.authTokenFile, Connections: connections, TLSConfig: b.tlsConfig})
	if err != nil {
		return nil, err
	}
	b.client = c
	return b, nil
}

// Close releases the API connections.
func (b *EnvBackend) Close() error { return b.client.Close() }

// Delete implements Backend, under the backend's delete cap and retries.
func (b *EnvBackend) Delete(ctx context.Context, id string) error {
	return b.deletes.do(ctx, func(ctx context.Context) error {
		return b.client.Delete(ctx, b.atespace, id)
	})
}

// SuspendWithMode suspends the environment with id via the ate-env API:
// durably (the call returns once the snapshot is in object storage) or, with
// async, locally (SuspendLocal: the call returns once the snapshot is on the
// node and the upload goes on in the background).
func (b *EnvBackend) SuspendWithMode(ctx context.Context, id string, async bool) error {
	if async {
		return b.client.SuspendLocal(ctx, b.atespace, id)
	}
	return b.client.Suspend(ctx, b.atespace, id)
}

// CheckSuspendLocal fails when the ate-env-api does not serve the suspend
// mode SuspendLocal sends (the suspend_mode feature of GetServerInfo), so a
// run that parks with suspend-async stops before it starts instead of failing
// every suspend with InvalidArgument.
func (b *EnvBackend) CheckSuspendLocal(ctx context.Context) error {
	return b.checkSuspendLocal(ctx, "-park suspend-async", "use -park suspend")
}

func (b *EnvBackend) checkSuspendLocal(ctx context.Context, callerFlag, fallbackHint string) error {
	info, err := b.client.ServerInfo(ctx)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			return fmt.Errorf("this ate-env-api predates GetServerInfo and cannot suspend locally; %s: %w", fallbackHint, err)
		}
		return fmt.Errorf("checking the ate-env-api for suspend modes: %w", err)
	}
	if !slices.Contains(info.GetFeatures(), apiservice.FeatureSuspendMode) {
		return fmt.Errorf("ate-env-api %s %s does not serve %s, which %s needs; %s or upgrade it", info.GetServer(), info.GetVersion(), apiservice.FeatureSuspendMode, callerFlag, fallbackHint)
	}
	return nil
}

// CheckSnapshots fails when the ate-env-api does not serve the snapshots
// feature of GetServerInfo, so a run with -snapshot-after-setup stops before
// creating any environment.
func (b *EnvBackend) CheckSnapshots(ctx context.Context) error {
	info, err := b.client.ServerInfo(ctx)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			return fmt.Errorf("this ate-env-api predates GetServerInfo and cannot serve snapshots; omit -snapshot-after-setup or upgrade it: %w", err)
		}
		return fmt.Errorf("checking the ate-env-api for snapshots: %w", err)
	}
	if !slices.Contains(info.GetFeatures(), apiservice.FeatureSnapshots) {
		return fmt.Errorf("ate-env-api %s %s does not serve %s, which -snapshot-after-setup needs; omit -snapshot-after-setup or upgrade it", info.GetServer(), info.GetVersion(), apiservice.FeatureSnapshots)
	}
	return nil
}

// Prewarm ensures derived ActorTemplates exist for each image by creating and
// immediately deleting a probe environment per image.
func (b *EnvBackend) Prewarm(ctx context.Context, images []string) error {
	for i, img := range images {
		id := fmt.Sprintf("prewarm-%d-%d", time.Now().UnixNano()%1_000_000, i)
		sb, err := b.Create(ctx, id, img)
		if err != nil {
			_ = b.Delete(ctx, id)
			return fmt.Errorf("prewarm %s: %w", img, err)
		}
		if err := sb.Delete(ctx); err != nil {
			return fmt.Errorf("prewarm cleanup %s: %w", id, err)
		}
	}
	return nil
}

// Create implements Backend. The environment keeps the connection it was
// created on for the rest of its life. With a placement plan (WithPlacement)
// it lands in one of the image's domains.
func (b *EnvBackend) Create(ctx context.Context, id, image string) (Sandbox, error) {
	return b.CreateWith(ctx, id, image, CreateOptions{WorkerSelector: b.selectorFor(image)})
}

// CreateWith is Create with options.
func (b *EnvBackend) CreateWith(ctx context.Context, id, image string, opts CreateOptions) (Sandbox, error) {
	e, err := b.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:             id,
		Atespace:       b.atespace,
		Template:       &ateenvv1alpha.Template{Name: b.baseTemplate, Atespace: b.atespace},
		RootfsImage:    image,
		WorkerSelector: opts.WorkerSelector,
	})
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", id, err)
	}
	return envSandbox{e: e, deletes: b.deletes}, nil
}

const preflightWakeProbeProcessID = "preflight-wake-probe"

func (b *EnvBackend) probeBackoff() time.Duration {
	if b.wakeBackoff > 0 {
		return b.wakeBackoff
	}
	return DefaultWakeBackoff
}

// probeCreateRetryable matches WarmImage's transient create retry classes
// (PW-10): Unavailable, DeadlineExceeded, and FailedPrecondition while a newly
// derived template is still propagating.
func probeCreateRetryable(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	case codes.FailedPrecondition:
		msg := strings.ToLower(st.Message())
		return strings.Contains(msg, "template") && strings.Contains(msg, "not found")
	}
	return false
}

func (b *EnvBackend) probeInfo(ctx context.Context, e *env.Env) (*ateenvv1alpha.Environment, error) {
	wait := b.probeBackoff()
	maxWait := 5 * wait
	for {
		info, err := e.Info(ctx)
		if err == nil || !isTransient(err) || ctx.Err() != nil {
			return info, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(wait):
		}
		wait = min(wait*2, maxWait)
	}
}

// wakeProbe wakes the environment through ate-env-api's GetProcess path (the
// same probe ensureAwake uses, without depending on sh inside the container),
// retrying transient wake errors until ctx expires.
func (b *EnvBackend) wakeProbe(ctx context.Context, e *env.Env) error {
	wait := b.probeBackoff()
	maxWait := 5 * wait
	for {
		_, err := e.FindProcess(ctx, preflightWakeProbeProcessID)
		if err == nil || (errors.Is(err, env.ErrNotFound) && !env.Retryable(err)) {
			return nil
		}
		if !isTransient(err) || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}
		wait = min(wait*2, maxWait)
	}
}

// CreateProbe implements ProbePinner: it creates the probe environment with
// opts (retrying transient create errors), ensures it is RUNNING on a node
// (waking it via GetProcess without requiring a shell inside the image), and
// returns the node name and Sandbox handle.
func (b *EnvBackend) CreateProbe(ctx context.Context, id, image string, opts CreateOptions) (string, Sandbox, error) {
	req := &ateenvv1alpha.CreateEnvironmentRequest{
		Id:             id,
		Atespace:       b.atespace,
		Template:       &ateenvv1alpha.Template{Name: b.baseTemplate, Atespace: b.atespace},
		RootfsImage:    image,
		WorkerSelector: opts.WorkerSelector,
	}
	var e *env.Env
	var err error
	cut := false
	wait := b.probeBackoff()
	maxWait := 5 * wait
	for {
		actx, acancel := context.WithTimeout(ctx, probeCreateAttemptTimeout)
		e, err = b.client.Create(actx, req)
		acancel()
		if err == nil {
			break
		}
		if cut && status.Code(err) == codes.AlreadyExists {
			e = b.client.Env(b.atespace, id)
			err = nil
			break
		}
		cut = cut || probeCreateOutcomeUnknown(err)
		if !probeCreateRetryable(err) || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
			wait = min(wait*2, maxWait)
			continue
		}
		break
	}
	if err != nil {
		if cut {
			return "", envSandbox{e: b.client.Env(b.atespace, id), deletes: b.deletes, cutOff: true}, cutOffCreateError{err: fmt.Errorf("create %s: %w", id, err)}
		}
		return "", nil, fmt.Errorf("create %s: %w", id, err)
	}
	sb := envSandbox{e: e, deletes: b.deletes, cutOff: cut}
	info, err := b.probeInfo(ctx, e)
	if err != nil {
		return "", sb, fmt.Errorf("info %s: %w", id, err)
	}
	if info.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING || info.GetNode() == "" {
		if err := b.wakeProbe(ctx, e); err != nil {
			return "", sb, fmt.Errorf("wake %s: %w", id, err)
		}
		info, err = b.probeInfo(ctx, e)
		if err != nil {
			return "", sb, fmt.Errorf("info %s after wake: %w", id, err)
		}
	}
	if info.GetStatus() != ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING {
		return "", sb, fmt.Errorf("probe %s status %s after wake (want RUNNING)", id, info.GetStatus())
	}
	node := info.GetNode()
	if node == "" {
		return "", sb, fmt.Errorf("probe %s reported no node after wake", id)
	}
	return node, sb, nil
}

// Adopt implements Adopter. It checks that the environment exists via
// GetEnvironment and returns a handle carrying the backend's delete limits.
func (b *EnvBackend) Adopt(ctx context.Context, id string) (Sandbox, error) {
	if _, err := b.client.Get(ctx, b.atespace, id); err != nil {
		return nil, fmt.Errorf("get %s: %w", id, err)
	}
	return envSandbox{e: b.client.Env(b.atespace, id), deletes: b.deletes}, nil
}

// CreateSnapshot implements Snapshotter via CreateSnapshot in the backend's
// atespace.
func (b *EnvBackend) CreateSnapshot(ctx context.Context, envID, snapshotID string) error {
	_, err := b.client.CreateSnapshot(ctx, &ateenvv1alpha.CreateSnapshotRequest{
		Id:                  snapshotID,
		Atespace:            b.atespace,
		SourceEnvironmentId: envID,
	})
	if err != nil {
		return fmt.Errorf("create snapshot %s from %s: %w", snapshotID, envID, err)
	}
	return nil
}

// CreateFromSnapshot implements Snapshotter. It sends SourceSnapshot, Atespace,
// and the placement plan's WorkerSelector for image, omitting Template and
// RootfsImage because they are exclusive with SourceSnapshot.
func (b *EnvBackend) CreateFromSnapshot(ctx context.Context, id, snapshotID, image string) (Sandbox, error) {
	e, err := b.client.Create(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
		Id:             id,
		Atespace:       b.atespace,
		SourceSnapshot: snapshotID,
		WorkerSelector: b.selectorFor(image),
	})
	if err != nil {
		return nil, fmt.Errorf("create %s from snapshot %s: %w", id, snapshotID, err)
	}
	return envSandbox{e: e, deletes: b.deletes}, nil
}

// DeleteSnapshot implements Snapshotter with force=false, under the backend's
// delete cap and retries. It preserves NotFound when no earlier attempt ended
// with an unknown outcome (for example after ResourceExhausted), and returns
// nil when NotFound follows a cut-off attempt whose delete may have succeeded.
func (b *EnvBackend) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	var (
		sawUnknown   bool
		lastNotFound error
	)
	err := b.deletes.do(ctx, func(ctx context.Context) error {
		lastNotFound = nil
		derr := b.client.DeleteSnapshot(ctx, &ateenvv1alpha.DeleteSnapshotRequest{
			Id:       snapshotID,
			Atespace: b.atespace,
			Force:    false,
		})
		if isNotFound(derr) {
			lastNotFound = derr
		} else if snapshotOutcomeUnknown(derr) {
			sawUnknown = true
		}
		return derr
	})
	if err == nil && lastNotFound != nil && !sawUnknown {
		err = lastNotFound
	}
	if err != nil {
		return fmt.Errorf("delete snapshot %s: %w", snapshotID, err)
	}
	return nil
}

// WarmImage implements ImageWarmer over ate-env-api's WarmImage, with the
// backend's base template and atespace.
func (b *EnvBackend) WarmImage(ctx context.Context, image string, opts WarmOptions, onProbe func(WarmProbe)) (WarmCoverage, error) {
	req := &ateenvv1alpha.WarmImageRequest{
		RootfsImage:    image,
		Template:       &ateenvv1alpha.Template{Name: b.baseTemplate, Atespace: b.atespace},
		Atespace:       b.atespace,
		WorkerSelector: opts.WorkerSelector,
		Nodes:          int32(opts.Nodes),
		ProbesPerNode:  int32(opts.ProbesPerNode),
		MaxRounds:      int32(opts.MaxRounds),
		RunId:          opts.RunID,
	}
	if opts.ProbeTimeout > 0 {
		req.ProbeTimeout = durationpb.New(opts.ProbeTimeout)
	}
	cov, err := b.client.WarmImage(ctx, req, func(p *ateenvv1alpha.WarmProbe) {
		if onProbe != nil {
			onProbe(WarmProbe{ID: p.GetId(), Node: p.GetNode(), Round: int(p.GetRound()), Duration: p.GetDuration().AsDuration(), Error: p.GetError()})
		}
	})
	if err != nil {
		return WarmCoverage{}, fmt.Errorf("warm image %s: %w", image, err)
	}
	return WarmCoverage{
		Nodes:           append([]string{}, cov.GetNodes()...),
		Wanted:          int(cov.GetWanted()),
		Probes:          int(cov.GetProbes()),
		Failed:          int(cov.GetFailed()),
		Rounds:          int(cov.GetRounds()),
		Complete:        cov.GetComplete(),
		Error:           cov.GetError(),
		UndeletedProbes: append([]string{}, cov.GetUndeletedProbes()...),
		Waited:          cov.GetWaited().AsDuration(),
	}, nil
}

// EnsureImageTemplate implements ImageWarmer.
func (b *EnvBackend) EnsureImageTemplate(ctx context.Context, image string) (ImageState, error) {
	st, err := b.client.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
		RootfsImage: image,
		Template:    &ateenvv1alpha.Template{Name: b.baseTemplate, Atespace: b.atespace},
		Atespace:    b.atespace,
	})
	if err != nil {
		return ImageState{}, fmt.Errorf("ensure image template %s: %w", image, err)
	}
	return imageStateFrom(st), nil
}

// ImageStatus implements ImageWarmer.
func (b *EnvBackend) ImageStatus(ctx context.Context, image string) (ImageState, error) {
	st, err := b.client.ImageStatus(ctx, &ateenvv1alpha.GetImageStatusRequest{
		RootfsImage: image,
		Template:    &ateenvv1alpha.Template{Name: b.baseTemplate, Atespace: b.atespace},
		Atespace:    b.atespace,
	})
	if err != nil {
		return ImageState{}, fmt.Errorf("image status %s: %w", image, err)
	}
	return imageStateFrom(st), nil
}

func imageStateFrom(st *ateenvv1alpha.ImageStatus) ImageState {
	out := ImageState{
		Template: st.GetTemplate().GetName(),
		Exists:   st.GetTemplateExists(),
		Tag:      st.GetGoldenTag(),
		Error:    st.GetGoldenError(),
	}
	switch st.GetGolden() {
	case ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_PENDING:
		out.Golden = GoldenPending
	case ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_READY:
		out.Golden = GoldenReady
	case ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_FAILED:
		out.Golden = GoldenFailed
	default:
		out.Golden = GoldenNone
	}
	return out
}

type envSandbox struct {
	e       *env.Env
	deletes deleteLimits
	cutOff  bool
}

func (s envSandbox) wasCutOff() bool { return s.cutOff }

// Run starts the command, polls until it exits and then reads its output
// (env.ShellRequest.Poll). The SDK's streaming Run holds one request open
// through the router for the whole command, and the router's route timeout
// (five minutes by default) cuts it off; SWE-bench test runs take up to
// twelve minutes. If Run returns before the process has exited, the SDK
// kills the process, so a retry of the same command never runs beside the
// first copy.
func (s envSandbox) Run(ctx context.Context, command string, timeout time.Duration) (Result, error) {
	res, err := s.e.Run(ctx, env.ShellRequest{Command: command, Timeout: timeout, Poll: true})
	if err != nil {
		return Result{}, err
	}
	return Result{ExitCode: res.ExitCode, Stdout: res.Stdout, Stderr: res.Stderr, TimedOut: &res.TimedOut}, nil
}

func (s envSandbox) WriteFile(ctx context.Context, path string, content []byte, mode fs.FileMode) error {
	return s.e.WriteFile(ctx, path, bytes.NewReader(content), mode)
}

func (s envSandbox) ReadFile(ctx context.Context, path string) ([]byte, error) {
	rc, err := s.e.ReadFile(ctx, path)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

// Suspend parks durably: the call returns once the snapshot is in object
// storage.
func (s envSandbox) Suspend(ctx context.Context) error { return s.e.Suspend(ctx) }

// SuspendAsync parks locally (SuspendLocal): the call returns once the
// snapshot is on the node, and the upload goes on in the background.
func (s envSandbox) SuspendAsync(ctx context.Context) error { return s.e.SuspendLocal(ctx) }

// SuspendWithMode parks durably, or locally with async; see Suspend and
// SuspendAsync.
func (s envSandbox) SuspendWithMode(ctx context.Context, async bool) error {
	if async {
		return s.e.SuspendLocal(ctx)
	}
	return s.e.Suspend(ctx)
}

func (s envSandbox) Delete(ctx context.Context) error { return s.deletes.do(ctx, s.e.Delete) }
