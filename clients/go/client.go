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

// Package env is the Go SDK for the environment service. It talks to the
// ate-env-api service, which bridges to the Substrate
// control plane and router; `ate-env manifest` runs that service
// in-cluster.
package env

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// DefaultAtespace is the atespace ate-env-api uses for an environment when
// a request names none, and the one Client.Env uses for an empty atespace.
// It is the same string as the server's default (internal/ate's
// DefaultAtespace and the Python client's DEFAULT_ATESPACE); the client
// keeps its own copy so that importing it pulls in no Substrate package.
const DefaultAtespace = "ate-env"

// ClientOptions configures a Client.
type ClientOptions struct {
	// Endpoint is the address or base URL of the ate-env-api service, e.g.
	// "https://ate-env-api.ate-env.svc:7777", "http://localhost:7777" or
	// "localhost:7777". Accepted schemes are lowercase http:// and https://,
	// and any gRPC resolver scheme registered via
	// google.golang.org/grpc/resolver (such as dns:///, passthrough:/// or
	// unix:///, matched case-insensitively). A resolver supplied only via
	// grpc.WithResolvers in DialOptions is outside the global registry:
	// prefix its target with http:// for plaintext or https:// for TLS. An
	// endpoint with another scheme or an empty target fails NewClient. An
	// https:// endpoint dials TLS, with the system roots unless TLSConfig
	// sets others. An http:// endpoint, a bare host:port or a gRPC resolver
	// target dials plaintext. Required if GRPCConn is nil.
	Endpoint string

	// TLSConfig sets the roots, the expected server name and a client
	// certificate (Certificates or GetClientCertificate) of the TLS
	// connection to an https:// endpoint. The client copies it. With an
	// http:// endpoint, a bare host:port or GRPCConn, it is an error.
	// grpc.WithTransportCredentials in DialOptions still replaces it.
	TLSConfig *tls.Config

	// GRPCConn overrides the grpc.ClientConn used for ate-env-api RPCs.
	// Connections above one and DialOptions are errors with it.
	GRPCConn *grpc.ClientConn

	// AuthToken, if non-empty, is sent as an "Authorization: Bearer <token>"
	// metadata header on every RPC, matching the Python client's auth_token.
	// On the client's own connection it is a per-RPC credential: it is
	// attached alongside any caller-supplied authorization header on the
	// context, placing the client token first (which ate-env-api reads).
	// With GRPCConn, each call attaches it unless the outgoing context
	// already carries an authorization header. Setting both AuthToken and
	// AuthTokenFile is an error at construction.
	AuthToken string

	// AuthTokenFile, if non-empty, names a file whose trimmed printable-ASCII
	// content is sent as an "Authorization: Bearer <token>" metadata header
	// on every RPC, matching the Python client's auth_token_file. On dialed
	// connections it is a per-RPC credential (sent before any caller-supplied
	// authorization metadata on the context); with GRPCConn, an existing
	// authorization header on the outgoing context takes precedence.
	// NewClient reads the file at construction (a missing, unreadable, empty,
	// or control/non-ASCII file fails NewClient), and later RPCs read it
	// again when its stat changes (another file in its place, a new
	// modification time or size), so rotated tokens such as
	// kubelet-projected ServiceAccount tokens take effect without recreating
	// the client. An in-place rewrite that keeps both the size and the
	// modification time is missed; writers should replace the file
	// atomically rather than truncating in place. If a reload fails, the
	// cached token is cleared and the call fails locally (gRPC
	// Unauthenticated wrapping the file error on a dialed connection, or the
	// file error directly on GRPCConn). Setting both AuthToken and
	// AuthTokenFile is an error at construction.
	AuthTokenFile string

	// TracerProvider, when set, makes the client emit OpenTelemetry spans
	// named "<TraceServiceName>.<operation>" (create_environment,
	// get_environment, list_environments, suspend_environment,
	// delete_environment, set_environment_time_to_live, fork_environment,
	// create_snapshot, get_snapshot, list_snapshots, delete_snapshot,
	// set_snapshot_time_to_live,
	// set_environment_egress_policy, get_environment_egress_policy,
	// check_environment_egress, probe_environment, get_server_info,
	// get_image_status, ensure_image_template, list_placement_domains,
	// warm_image, check_image_pull, mint_port_capability, start_process,
	// exec, attach (Go-only), read_file, write_file) with ate.* / ate_env.*
	// attributes, the same as the Python
	// client's, and send their W3C trace context to ate-env-api so its spans
	// join the same trace. Nil means no spans; the client never creates an
	// exporter itself (see NewTracerProvider). With GRPCConn set, the client
	// puts the trace context into each call's metadata instead of adding the
	// otelgrpc handler to a connection it does not own.
	TracerProvider trace.TracerProvider

	// TraceServiceName prefixes span names and names the instrumentation
	// scope. Empty means DefaultTraceServiceName.
	TraceServiceName string

	// MetricsRegisterer, when set, registers the client's Prometheus
	// histograms on it, the families the Python client records:
	// ate_env_client_exec_seconds{status},
	// ate_env_client_suspend_seconds{status}, and, with source="direct",
	// ate_env_client_{ready_to_first_command,ttfi,grade,read_file,write_file}_seconds{status,source}.
	// Each histogram has two gauges with its labels,
	// ate_env_client_<op>_max_seconds and ate_env_client_<op>_min_seconds,
	// holding its largest and smallest observation. Env.Run and Env.Shell
	// observe ate_env_client_exec_seconds (a non-zero exit code still counts
	// as status="ok"); Env.StartProcess, Process.Wait and Process.Attach do
	// not. The first
	// Run or StartProcess of an Env observes ready_to_first_command, and
	// ttfi (from the Create or Fork call) on an Env that Create or Fork
	// returned. Run with ShellRequest.Phase "grade" also observes
	// ate_env_client_grade_seconds, with status="error" on an error or a
	// timeout. ReadFile observes read_file once the reader ends (EOF, an
	// error or Close), WriteFile and WriteFileAt observe write_file. Those
	// four families record status "ok" or "error". Registration
	// is idempotent per registry, so two Clients sharing one registerer
	// share the collectors; NewClient returns an error if a conflicting
	// collector (another type, label set or order, or bucket list) is
	// already registered under one of those names. Nil registers nothing
	// and touches no global registry.
	MetricsRegisterer prometheus.Registerer

	// Connections is how many connections the client dials to Endpoint,
	// each its own grpc.ClientConn and TCP connection; 0 and 1 mean one.
	// The client sets no load-balancing policy (grpc-go's default,
	// pick_first, opens one subchannel per ClientConn). Create and Env hand
	// them out round robin, and an Env sends every call on the one it got,
	// so one environment's streams share a connection. The other Client
	// methods round robin call by call, on a counter of their own. A
	// Kubernetes Service balances per connection, and a connection caps its
	// concurrent streams, so use at least as many as ate-env-api has
	// replicas when many environments are in flight. More than one is an
	// error with GRPCConn.
	Connections int

	// DialOptions are added to every connection the client dials, after
	// its own (the transport credentials of the endpoint's scheme, the
	// bearer token, the trace handler, 32 MiB max receive message size),
	// thus an option that sets one value replaces the client's:
	// grpc.WithTransportCredentials replaces the client's credentials,
	// while grpc.WithCredentialsBundle is an error alongside them. Use
	// them for keepalive, window sizes or the maximum message size, as the
	// Python client's channel_options. An error with GRPCConn, which the
	// caller dials itself.
	DialOptions []grpc.DialOption
}

// Client manages environments against an ate-env-api endpoint over gRPC.
type Client struct {
	endpoint string
	opts     ClientOptions
	conns    []*conn
	// nextEnv picks the connection of a new Env, nextCall that of a
	// Client call, so neither skews the other's round robin.
	nextEnv, nextCall atomic.Uint64
	tracer            clientTracer
	metrics           clientMetrics
	// pollMin and pollMax override the polling bounds of ShellRequest.Poll
	// and the backoff of an output reopen in tests (SetPollBoundsForTest);
	// zero uses the defaults.
	pollMin, pollMax time.Duration
	// outputWindow overrides how long a follow stream stays open before
	// the client reopens it, and the age at which a Process.Attach input
	// stream rotates before the next read, in tests
	// (SetOutputWindowForTest); zero uses defaultOutputWindow.
	outputWindow time.Duration
}

// pollBounds returns the first and the largest wait between the polls of
// ShellRequest.Poll, also the bounds of the backoff before an output
// reopen.
func (c *Client) pollBounds() (time.Duration, time.Duration) {
	pMin, pMax := c.pollMin, c.pollMax
	if pMin <= 0 {
		pMin = defaultPollMin
	}
	if pMax <= 0 {
		pMax = defaultPollMax
	}
	return pMin, pMax
}

// conn is one connection of a Client and the service clients on it.
type conn struct {
	cc         *grpc.ClientConn
	env        ateenvv1alpha.EnvironmentServiceClient
	process    ateenvv1alpha.ProcessServiceClient
	filesystem ateenvv1alpha.FileSystemServiceClient
}

func newConn(cc *grpc.ClientConn, auth *bearerCredentials) *conn {
	var base grpc.ClientConnInterface = cc
	if auth != nil {
		base = authConn{ClientConnInterface: cc, auth: auth}
	}
	return &conn{
		cc:  cc,
		env: ateenvv1alpha.NewEnvironmentServiceClient(base),
		// Guest calls read their trailer for a start failure (see
		// StartError).
		process:    ateenvv1alpha.NewProcessServiceClient(trailerConn{base}),
		filesystem: ateenvv1alpha.NewFileSystemServiceClient(trailerConn{base}),
	}
}

const maxClientRecvBytes = 32 << 20

// NewClient returns a Client targeting endpoint.
func NewClient(opts ClientOptions) (*Client, error) {
	if opts.Endpoint == "" && opts.GRPCConn == nil {
		return nil, errors.New("env: ClientOptions.Endpoint is required")
	}
	if opts.Connections < 0 {
		return nil, fmt.Errorf("env: ClientOptions.Connections is %d, want 0 or more", opts.Connections)
	}
	if opts.GRPCConn != nil && opts.Connections > 1 {
		return nil, errors.New("env: ClientOptions.Connections above one cannot be set with GRPCConn")
	}
	if opts.GRPCConn != nil && len(opts.DialOptions) > 0 {
		return nil, errors.New("env: ClientOptions.DialOptions cannot be set with GRPCConn")
	}
	if opts.GRPCConn != nil && opts.TLSConfig != nil {
		return nil, errors.New("env: ClientOptions.TLSConfig cannot be set with GRPCConn")
	}
	if opts.AuthToken != "" && opts.AuthTokenFile != "" {
		return nil, errors.New("env: ClientOptions.AuthToken and ClientOptions.AuthTokenFile cannot be set together")
	}
	var (
		useTLS   bool
		target   string
		endpoint = opts.Endpoint
	)
	if opts.GRPCConn == nil {
		if scheme, _, ok := strings.Cut(opts.Endpoint, "://"); ok {
			lower := strings.ToLower(scheme)
			if scheme != "http" && scheme != "https" && (lower == "http" || lower == "https" || resolver.Get(lower) == nil) {
				return nil, fmt.Errorf("env: endpoint %q has unsupported scheme %q (use http://, https://, host:port, or a registered gRPC resolver scheme)", opts.Endpoint, scheme)
			}
		}
		switch {
		case strings.HasPrefix(opts.Endpoint, "https://"):
			useTLS = true
			target = strings.TrimRight(strings.TrimPrefix(opts.Endpoint, "https://"), "/")
			endpoint = "https://" + target
		case strings.HasPrefix(opts.Endpoint, "http://"):
			target = strings.TrimRight(strings.TrimPrefix(opts.Endpoint, "http://"), "/")
			endpoint = "http://" + target
		default:
			target = strings.TrimRight(opts.Endpoint, "/")
			endpoint = "http://" + target
		}
		if target == "" {
			return nil, fmt.Errorf("env: endpoint %q has an empty target", opts.Endpoint)
		}
	}
	if opts.TLSConfig != nil && !useTLS {
		return nil, fmt.Errorf("env: ClientOptions.TLSConfig needs an https:// endpoint, got %q", opts.Endpoint)
	}

	var auth *bearerCredentials
	switch {
	case opts.AuthToken != "":
		auth = &bearerCredentials{token: opts.AuthToken}
	case opts.AuthTokenFile != "":
		var err error
		auth, err = newFileBearerCredentials(opts.AuthTokenFile)
		if err != nil {
			return nil, fmt.Errorf("env: %w", err)
		}
	}

	c := &Client{
		endpoint: endpoint,
		opts:     opts,
		tracer:   newClientTracer(opts),
	}
	if opts.GRPCConn != nil {
		c.conns = []*conn{newConn(opts.GRPCConn, auth)}
	} else {
		transport := insecure.NewCredentials()
		if useTLS {
			// NewTLS copies the config; nil means the system roots and the
			// host of the endpoint as the server name.
			transport = credentials.NewTLS(opts.TLSConfig)
		}
		dialOpts := []grpc.DialOption{
			grpc.WithTransportCredentials(transport),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxClientRecvBytes)),
		}
		if auth != nil {
			dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(auth))
		}
		if opts.TracerProvider != nil {
			dialOpts = append(dialOpts, grpc.WithStatsHandler(otelgrpc.NewClientHandler(
				otelgrpc.WithTracerProvider(opts.TracerProvider),
				otelgrpc.WithPropagators(tracePropagator))))
		}
		dialOpts = append(dialOpts, opts.DialOptions...)
		for range max(opts.Connections, 1) {
			cc, err := grpc.NewClient(target, dialOpts...)
			if err != nil {
				_ = c.Close()
				return nil, fmt.Errorf("env: connecting to gRPC %s: %w", target, err)
			}
			c.conns = append(c.conns, newConn(cc, nil))
		}
	}
	metrics, err := newClientMetrics(opts.MetricsRegisterer)
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	c.metrics = metrics
	return c, nil
}

// pick returns the next connection for a Client call, round robin.
func (c *Client) pick() *conn { return c.next(&c.nextCall) }

// pickEnv returns the connection for a new Env, round robin.
func (c *Client) pickEnv() *conn { return c.next(&c.nextEnv) }

func (c *Client) next(counter *atomic.Uint64) *conn {
	if len(c.conns) == 1 {
		return c.conns[0]
	}
	return c.conns[(counter.Add(1)-1)%uint64(len(c.conns))]
}

// Close closes the connections the client dialed; a GRPCConn stays open.
func (c *Client) Close() error {
	if c.opts.GRPCConn != nil {
		return nil
	}
	var errs []error
	for _, cn := range c.conns {
		errs = append(errs, cn.cc.Close())
	}
	return errors.Join(errs...)
}

// bearerCredentials sends a static token or the trimmed content of a token
// file on each RPC. When backed by a file, each call stats it and reads it
// again only when its stat changes (another file in its place, a new
// modification time or a new size), matching the server's BearerAuth.
// Because a client connection for an http:// endpoint is plaintext,
// RequireTransportSecurity returns false.
type bearerCredentials struct {
	token     string
	tokenFile string

	mu     sync.Mutex
	cached string
	stat   os.FileInfo
}

func newFileBearerCredentials(path string) (*bearerCredentials, error) {
	b := &bearerCredentials{tokenFile: path}
	if _, err := b.load(); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *bearerCredentials) load() (string, error) {
	if b.tokenFile == "" {
		return b.token, nil
	}
	fi, err := os.Stat(b.tokenFile)
	if err != nil {
		b.mu.Lock()
		b.cached, b.stat = "", nil
		b.mu.Unlock()
		return "", fmt.Errorf("reading auth token file %q: %w", b.tokenFile, err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stat != nil && os.SameFile(b.stat, fi) && b.stat.ModTime().Equal(fi.ModTime()) && b.stat.Size() == fi.Size() {
		return b.cached, nil
	}
	f, err := os.Open(b.tokenFile)
	if err != nil {
		b.cached, b.stat = "", nil
		return "", fmt.Errorf("reading auth token file %q: %w", b.tokenFile, err)
	}
	defer f.Close()
	// Stat the open descriptor so the cached stat matches the bytes read.
	openFI, err := f.Stat()
	if err != nil {
		b.cached, b.stat = "", nil
		return "", fmt.Errorf("reading auth token file %q: %w", b.tokenFile, err)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		b.cached, b.stat = "", nil
		return "", fmt.Errorf("reading auth token file %q: %w", b.tokenFile, err)
	}
	tok := strings.TrimSpace(string(data))
	if tok == "" {
		b.cached, b.stat = "", nil
		return "", fmt.Errorf("auth token file %q is empty", b.tokenFile)
	}
	for i := 0; i < len(tok); i++ {
		if tok[i] < 0x20 || tok[i] >= 0x7f {
			b.cached, b.stat = "", nil
			return "", fmt.Errorf("auth token file %q contains a control or non-ASCII character", b.tokenFile)
		}
	}
	b.cached, b.stat = tok, openFI
	return tok, nil
}

func (b *bearerCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	tok, err := b.load()
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

func (*bearerCredentials) RequireTransportSecurity() bool { return false }

// authConn attaches the token on every call of a caller-supplied GRPCConn
// unless the outgoing context already carries an authorization header. The
// client's own connections send the token via grpc.WithPerRPCCredentials
// instead, so the header is never sent twice.
type authConn struct {
	grpc.ClientConnInterface
	auth *bearerCredentials
}

func (c authConn) withAuth(ctx context.Context) (context.Context, error) {
	if md, ok := metadata.FromOutgoingContext(ctx); ok && len(md.Get("authorization")) > 0 {
		return ctx, nil
	}
	tok, err := c.auth.load()
	if err != nil {
		return nil, err
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok), nil
}

func (c authConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	ctx, err := c.withAuth(ctx)
	if err != nil {
		return err
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

func (c authConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	ctx, err := c.withAuth(ctx)
	if err != nil {
		return nil, err
	}
	return c.ClientConnInterface.NewStream(ctx, desc, method, opts...)
}

// Create registers a new env with the parameters given in req and
// starts it using the gRPC EnvironmentService. The returned Env keeps the
// connection the call went on (see ClientOptions.Connections).
//
// req.Labels attaches caller-supplied labels (at most 32; keys 1–63 bytes of
// printable ASCII 0x20..0x7e; values at most 256 bytes of valid UTF-8). Labels
// are immutable after Create and require the server's environment store
// (GetServerInfo lists "labels"; otherwise ErrFailedPrecondition). Non-UTF-8
// label keys or values fail client-side during protobuf marshaling
// (codes.Internal, not ErrInvalidArgument) before the RPC is sent; an older
// server predating labels refuses a request that sets them with
// ErrInvalidArgument.
//
// req.SourceSnapshot seeds the environment from an existing
// SNAPSHOT_STATUS_READY snapshot in the same atespace (mutually exclusive with
// req.Template and req.RootfsImage, otherwise ErrInvalidArgument). It returns
// ErrNotFound when the snapshot is missing, a golden tag, or has a scope other
// than TAG_SCOPE_ATESPACE, and ErrFailedPrecondition when it is pending,
// deleting, or its template UID matches no template in the atespace or matches
// a template with delete_time set. Egress follows
// req.EgressPolicy, else the server's default egress policy, else deny-all.
// Check ServerInfo's features for "snapshots" first.
func (c *Client) Create(ctx context.Context, req *ateenvv1alpha.CreateEnvironmentRequest) (_ *Env, err error) {
	asked := time.Now()
	ctx, span := c.tracer.startRPC(ctx, opCreateEnvironment, "CreateEnvironment",
		AttrActorName.String(req.GetId()),
		AttrAtespace.String(req.GetAtespace()),
		AttrTemplateName.String(req.GetTemplate().GetName()),
		AttrTemplateAtespace.String(req.GetTemplate().GetAtespace()),
		AttrRootfsImage.String(imageRefAttr(req.GetRootfsImage())))
	defer func() { endSpan(span, err) }()
	cn := c.pickEnv()
	resp, err := cn.env.CreateEnvironment(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	created := resp.GetEnvironment()
	// The server resolves the defaults; record what it chose.
	setAttributes(span,
		AttrAtespace.String(created.GetAtespace()),
		AttrTemplateName.String(created.GetTemplate().GetName()),
		AttrTemplateAtespace.String(created.GetTemplate().GetAtespace()))
	e := c.envOn(cn, created.GetAtespace(), created.GetId())
	e.askedAt = asked
	return e, nil
}

// Get returns the environment's current status and configuration (including
// crash_reason, labels, and expire_time when present) using the gRPC
// EnvironmentService.
func (c *Client) Get(ctx context.Context, atespace, id string) (*ateenvv1alpha.Environment, error) {
	return c.get(ctx, c.pick(), atespace, id)
}

func (c *Client) get(ctx context.Context, cn *conn, atespace, id string) (_ *ateenvv1alpha.Environment, err error) {
	ctx, span := c.tracer.startRPC(ctx, opGetEnvironment, "GetEnvironment", AttrActorName.String(id), AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	resp, err := cn.env.GetEnvironment(ctx, &ateenvv1alpha.GetEnvironmentRequest{Id: id, Atespace: atespace})
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp.GetEnvironment(), nil
}

// List returns one page of the environments of one atespace: the
// environments and the token of the next page, empty on the last one. A nil
// or empty request reads the first page of the default atespace with the
// server's page size. With req.LabelSelector, the server reads matching
// environments from its environment store informer in ascending ID order and
// returns ErrFailedPrecondition when the store is off (GetServerInfo lists
// "labels" when on); req.PageToken resumes strictly after that ID. Non-UTF-8
// selector keys or values fail client-side during protobuf marshaling
// (codes.Internal, not ErrInvalidArgument) before the RPC is sent; an older
// server predating label_selector refuses a request that sets it with
// ErrInvalidArgument. With
// req.Statuses, the server filters each page after it reads it, thus a page
// can hold fewer environments than the page size, or none, while the token is
// set: follow the token until it is empty. ENVIRONMENT_STATUS_UNSPECIFIED in
// req.Statuses is a status like the others, not "all": it keeps only the
// environments whose state the server cannot name. The server lists only the
// atespaces its -list-environments-atespaces flag names (the default atespace
// alone, by default) and answers ErrPermissionDenied for another.
func (c *Client) List(ctx context.Context, req *ateenvv1alpha.ListEnvironmentsRequest) (_ *ateenvv1alpha.ListEnvironmentsResponse, err error) {
	if req == nil {
		req = &ateenvv1alpha.ListEnvironmentsRequest{}
	}
	ctx, span := c.tracer.startRPC(ctx, opListEnvironments, "ListEnvironments", AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.ListEnvironments(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp, nil
}

// Suspend checkpoints and stops the environment using the gRPC
// EnvironmentService. It returns once the snapshot is in object storage, so
// the environment survives the loss of its node. The request carries no mode,
// so it works against an ate-env-api that predates SuspendEnvironment's mode.
// An environment that is already suspended, or paused with its upload still
// pending, is left as it is: the call returns at once and does not wait for
// the upload.
func (c *Client) Suspend(ctx context.Context, atespace, id string) error {
	return c.suspend(ctx, c.pick(), atespace, id, ateenvv1alpha.SuspendMode_SUSPEND_MODE_UNSPECIFIED)
}

// SuspendLocal checkpoints and stops the environment and returns once the
// snapshot is on the worker's node; the upload to object storage goes on in
// the background. Until it lands the environment resumes on that node only,
// reports PAUSED, and a node lost before then takes the snapshot with it. One
// park-and-resume cycle is cheaper than with Suspend. An ate-env-api that
// predates the mode refuses the call with InvalidArgument; check
// ServerInfo's features for "suspend_mode" first. Like Suspend, it leaves an
// environment that is already suspended or paused as it is.
func (c *Client) SuspendLocal(ctx context.Context, atespace, id string) error {
	return c.suspend(ctx, c.pick(), atespace, id, ateenvv1alpha.SuspendMode_SUSPEND_MODE_LOCAL)
}

func (c *Client) suspend(ctx context.Context, cn *conn, atespace, id string, mode ateenvv1alpha.SuspendMode) (err error) {
	ctx, span := c.tracer.startRPC(ctx, opSuspendEnvironment, "SuspendEnvironment", AttrActorName.String(id), AttrAtespace.String(atespace))
	began := time.Now()
	defer func() {
		c.metrics.observeSuspend(ctx, time.Since(began), err)
		endSpan(span, err)
	}()
	req := &ateenvv1alpha.SuspendEnvironmentRequest{
		Id:       id,
		Atespace: atespace,
		Mode:     mode,
	}
	_, err = cn.env.SuspendEnvironment(ctx, req)
	if err != nil {
		return fromGRPCError(err)
	}
	return nil
}

// Delete removes the environment permanently using the gRPC EnvironmentService.
func (c *Client) Delete(ctx context.Context, atespace, id string) error {
	return c.delete(ctx, c.pick(), atespace, id)
}

func (c *Client) delete(ctx context.Context, cn *conn, atespace, id string) (err error) {
	ctx, span := c.tracer.startRPC(ctx, opDeleteEnvironment, "DeleteEnvironment", AttrActorName.String(id), AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	req := &ateenvv1alpha.DeleteEnvironmentRequest{
		Id:       id,
		Atespace: atespace,
	}
	_, err = cn.env.DeleteEnvironment(ctx, req)
	if err != nil {
		return fromGRPCError(err)
	}
	return nil
}

// SetTimeToLive gives the environment a new deadline, the time the server
// handles the call plus ttl, and returns the environment with that deadline
// in ExpireTime. Zero removes the deadline. The server deletes an environment
// after its deadline, in any status, also while it is suspended. A negative
// ttl is codes.InvalidArgument, and an environment that does not exist
// codes.NotFound. A server that runs without the environment store answers
// codes.FailedPrecondition and changes nothing; check ServerInfo's features
// for "time_to_live" first. A server that predates the RPC answers
// codes.Unimplemented. To give an environment a deadline from its
// start, set TimeToLive in the request of Create.
func (c *Client) SetTimeToLive(ctx context.Context, atespace, id string, ttl time.Duration) (*ateenvv1alpha.Environment, error) {
	return c.setTimeToLive(ctx, c.pick(), atespace, id, ttl)
}

func (c *Client) setTimeToLive(ctx context.Context, cn *conn, atespace, id string, ttl time.Duration) (_ *ateenvv1alpha.Environment, err error) {
	ctx, span := c.tracer.startRPC(ctx, opSetEnvironmentTimeToLive, "SetEnvironmentTimeToLive", AttrActorName.String(id), AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	req := &ateenvv1alpha.SetEnvironmentTimeToLiveRequest{
		Id:         id,
		Atespace:   atespace,
		TimeToLive: durationpb.New(ttl),
	}
	resp, err := cn.env.SetEnvironmentTimeToLive(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp.GetEnvironment(), nil
}

// ForkResult holds the environments created by Client.ForkWithSnapshot and the
// name of the Substrate tag they were created from.
type ForkResult struct {
	// Environments are the copies, in the order of req.Ids or of i for
	// "<id_prefix>-<i>".
	Environments []*Env
	// SourceTag is the name of the Substrate tag in the request's atespace
	// that the copies were created from.
	SourceTag string
}

// Fork copies the environment req.Id (or the saved snapshot
// req.SourceSnapshot) req.Count times (1 to 64) and returns the copies. The
// call goes on the next connection, round robin, and each copy gets a
// connection of its own as from Env: a copy is born suspended, so no replica
// holds it. With req.Id, the server suspends the source locally, tags its
// snapshot (under req.SnapshotId when set, else an internal fork-* name) and
// creates each copy from the tag, so every copy resumes from the source's
// state at the time of the call; the source wakes on its next call. With
// req.SourceSnapshot, the server creates each copy directly from that
// SNAPSHOT_STATUS_READY snapshot without suspending or tagging any actor. All
// or nothing: on an error the server deletes the copies it made and, only when
// the call created the tag, the tag (a delete that fails is logged by the
// server and leaves that copy; a pre-existing req.SourceSnapshot is never
// deleted). A tag-creating fork (with req.Id) returns codes.ResourceExhausted
// when the atespace is at or above -max-snapshots-per-atespace. A positive
// req.SnapshotTimeToLive wraps ErrFailedPrecondition when the snapshot store
// is off, wraps ErrNotFound when the named tag is deleted before its deadline
// write, returns codes.Unavailable on a store write failure or timeout,
// returns codes.Aborted after 3 store conflicts or concurrent tag replacement,
// and returns codes.Internal when the tag lacks a UID, rollback is skipped for
// a non-positive version, or rollback fails or aborts without confirming the
// tag is gone or replaced. Check ServerInfo's features for "fork_environment"
// first, for "snapshots" before setting req.SourceSnapshot or req.SnapshotId,
// and for "snapshot_policy" before setting req.SnapshotTimeToLive (which
// requires req.SnapshotId and is rejected with req.SourceSnapshot). Use
// ForkWithSnapshot to also receive the tag name.
func (c *Client) Fork(ctx context.Context, req *ateenvv1alpha.ForkEnvironmentRequest) ([]*Env, error) {
	res, err := c.fork(ctx, c.pick(), req)
	if err != nil {
		return nil, err
	}
	return res.Environments, nil
}

// ForkWithSnapshot forks as Fork does and returns both the copies and the
// SourceTag they were created from. With --environment-store=configmaps on,
// the server marks an internal fork-* tag (from Id without SnapshotId) as
// SNAPSHOT_STATUS_DELETING once all coalesced fork callers finish, so passing
// it as SourceSnapshot fails with ErrFailedPrecondition. Set
// req.SnapshotTimeToLive alongside req.SnapshotId to give a new named snapshot
// a deadline (requires "snapshot_policy" when positive). It returns the same
// errors as Fork, including codes.ResourceExhausted and deadline-write errors.
func (c *Client) ForkWithSnapshot(ctx context.Context, req *ateenvv1alpha.ForkEnvironmentRequest) (*ForkResult, error) {
	return c.fork(ctx, c.pick(), req)
}

func (c *Client) fork(ctx context.Context, cn *conn, req *ateenvv1alpha.ForkEnvironmentRequest) (_ *ForkResult, err error) {
	if req == nil {
		req = &ateenvv1alpha.ForkEnvironmentRequest{}
	}
	asked := time.Now()
	ctx, span := c.tracer.startRPC(ctx, opForkEnvironment, "ForkEnvironment", AttrActorName.String(req.GetId()), AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := cn.env.ForkEnvironment(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	envs := make([]*Env, 0, len(resp.GetEnvironments()))
	for _, e := range resp.GetEnvironments() {
		env := c.envOn(c.pickEnv(), e.GetAtespace(), e.GetId())
		env.askedAt = asked
		envs = append(envs, env)
	}
	return &ForkResult{Environments: envs, SourceTag: resp.GetSourceTag()}, nil
}

// CreateSnapshot saves the state of req.SourceEnvironmentId as a named
// snapshot req.Id in req.Atespace (the default atespace when empty). The
// server suspends the source locally, tags its snapshot with
// TAG_SCOPE_ATESPACE, and returns the created Snapshot. Invalid names
// (including the "fork-" prefix and ActorTemplate UIDs), invalid req.Labels,
// and invalid, negative, or out-of-range req.TimeToLive wrap
// ErrInvalidArgument, an existing name returns codes.AlreadyExists, an
// atespace at or above -max-snapshots-per-atespace returns
// codes.ResourceExhausted, and a missing source (or a new tag deleted before
// its metadata write) wraps ErrNotFound. A positive req.TimeToLive or
// non-empty req.Labels requires "snapshot_policy" in ServerInfo's features
// (ErrFailedPrecondition when the snapshot store is off). Metadata writes
// return codes.Unavailable on a store failure or timeout, codes.Aborted after
// 3 store conflicts or concurrent tag replacement, and codes.Internal when the
// tag lacks a UID, rollback is skipped for a non-positive version, or rollback
// fails or aborts without confirming the tag is gone or replaced. Check
// ServerInfo's features for "snapshots" first; a server that predates the RPC
// returns codes.Unimplemented.
func (c *Client) CreateSnapshot(ctx context.Context, req *ateenvv1alpha.CreateSnapshotRequest) (_ *ateenvv1alpha.Snapshot, err error) {
	if req == nil {
		req = &ateenvv1alpha.CreateSnapshotRequest{}
	}
	ctx, span := c.tracer.startRPC(ctx, opCreateSnapshot, "CreateSnapshot",
		AttrActorName.String(req.GetSourceEnvironmentId()),
		AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.CreateSnapshot(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp.GetSnapshot(), nil
}

// GetSnapshot returns one snapshot in atespace (the default atespace when
// empty). A missing snapshot, a Substrate golden tag, or a tag with a scope
// other than TAG_SCOPE_ATESPACE wraps ErrNotFound. An empty or non-DNS-label
// id or atespace wraps
// ErrInvalidArgument. A server that predates the RPC returns
// codes.Unimplemented.
func (c *Client) GetSnapshot(ctx context.Context, atespace, id string) (_ *ateenvv1alpha.Snapshot, err error) {
	ctx, span := c.tracer.startRPC(ctx, opGetSnapshot, "GetSnapshot", AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.GetSnapshot(ctx, &ateenvv1alpha.GetSnapshotRequest{Id: id, Atespace: atespace})
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp.GetSnapshot(), nil
}

// ListSnapshots returns one page of snapshots in an atespace and the token for
// the next page, empty on the last one. A nil or empty request reads the first
// page of the default atespace with the server's default page size. A
// non-empty req.LabelSelector matches every key and value by exact equality in
// ascending snapshot ID order and requires "snapshot_policy" in ServerInfo's
// features (ErrFailedPrecondition when the snapshot store is off); its
// PageToken is a snapshot ID and is not interchangeable with an unfiltered
// token. The server omits Substrate golden tags, tags with a scope other than
// TAG_SCOPE_ATESPACE, and (unless req.IncludeInternal is true) internal fork-*
// tags (plus missing or UID-mismatched orphans under req.LabelSelector), so a
// page can be shorter than req.PageSize or empty while NextPageToken is set.
// A server that predates the RPC returns codes.Unimplemented.
func (c *Client) ListSnapshots(ctx context.Context, req *ateenvv1alpha.ListSnapshotsRequest) (_ *ateenvv1alpha.ListSnapshotsResponse, err error) {
	if req == nil {
		req = &ateenvv1alpha.ListSnapshotsRequest{}
	}
	ctx, span := c.tracer.startRPC(ctx, opListSnapshots, "ListSnapshots", AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.ListSnapshots(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp, nil
}

// DeleteSnapshot deletes the snapshot req.Id in req.Atespace (the default
// atespace when empty). Without req.Force, a server without
// --environment-store=configmaps scans borrowers synchronously and refuses
// with ErrFailedPrecondition when any environment in the atespace still
// borrows the snapshot's durable URI. With --environment-store=configmaps on,
// the server marks the snapshot SNAPSHOT_STATUS_DELETING (even with zero
// borrowers) and deletes it after a 60 s grace window once no environment
// borrows it. With req.Force, the server skips the borrower check and deletes
// the tag directly (removing any matching snapshot store record), making any
// borrowing environment unrecoverable. Golden tags and tags with a scope other
// than TAG_SCOPE_ATESPACE always wrap ErrFailedPrecondition, a concurrent UID,
// version, or store-record change returns codes.Aborted, a snapshot store
// write failure (without req.Force, leaving the tag in place) returns
// codes.Unavailable, and a missing snapshot wraps ErrNotFound. A server that
// predates the RPC returns codes.Unimplemented.
func (c *Client) DeleteSnapshot(ctx context.Context, req *ateenvv1alpha.DeleteSnapshotRequest) (err error) {
	if req == nil {
		req = &ateenvv1alpha.DeleteSnapshotRequest{}
	}
	ctx, span := c.tracer.startRPC(ctx, opDeleteSnapshot, "DeleteSnapshot", AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	_, err = c.pick().env.DeleteSnapshot(ctx, req)
	if err != nil {
		return fromGRPCError(err)
	}
	return nil
}

// SetSnapshotTimeToLive sets the deadline of snapshot req.Id in req.Atespace
// (the default atespace when empty) to the server's current time plus
// req.TimeToLive, or clears the deadline when req.TimeToLive is nil or zero.
// It returns the Snapshot with the stored ExpireTime and Labels. Once past
// ExpireTime, the server marks the snapshot SNAPSHOT_STATUS_DELETING and
// deletes it after the 60 s grace window once no environment borrows it.
//
// Invalid names or an invalid, negative, or out-of-range req.TimeToLive wrap
// ErrInvalidArgument, and a missing snapshot wraps ErrNotFound. A server
// without the snapshot store (check ServerInfo's features for
// "snapshot_policy"), a golden tag, a tag outside TAG_SCOPE_ATESPACE, or a
// snapshot that is already deleting or failed (including a failed deferred
// delete, which DeleteSnapshot resets) wraps ErrFailedPrecondition. Concurrent
// tag or store-record changes return codes.Aborted, store read or write
// failures return codes.Unavailable, and a tag with no UID returns
// codes.Internal. A server that predates the RPC returns codes.Unimplemented.
func (c *Client) SetSnapshotTimeToLive(ctx context.Context, req *ateenvv1alpha.SetSnapshotTimeToLiveRequest) (_ *ateenvv1alpha.Snapshot, err error) {
	if req == nil {
		req = &ateenvv1alpha.SetSnapshotTimeToLiveRequest{}
	}
	ctx, span := c.tracer.startRPC(ctx, opSetSnapshotTimeToLive, "SetSnapshotTimeToLive", AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.SetSnapshotTimeToLive(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp.GetSnapshot(), nil
}

// SetEgressPolicy replaces the egress policy of the environment with policy,
// or gives it one when it has none, and returns the response, whose
// EgressPolicy is the policy as stored, with the port defaults applied. A
// policy with no rules denies all egress. It does not wake a suspended
// environment. A rule Substrate would refuse wraps ErrInvalidArgument, and an
// environment that does not exist ErrNotFound. codes.Aborted means concurrent
// writers kept changing the policy; try again. A running environment applies
// a change within seconds, and connections already open stay open. Like
// Create with EgressPolicy, the client does not check ServerInfo itself: a
// server that predates the RPC answers codes.Unimplemented, so check the
// "egress_policy" feature first. WaitForEnforcement makes it wait for the
// change to be enforced.
func (c *Client) SetEgressPolicy(ctx context.Context, atespace, id string, policy *ateenvv1alpha.EgressPolicy, opts ...SetEgressPolicyOption) (*ateenvv1alpha.SetEnvironmentEgressPolicyResponse, error) {
	return c.setEgressPolicy(ctx, c.pick(), atespace, id, policy, opts)
}

// SetEgressPolicyOption changes a SetEgressPolicy call.
type SetEgressPolicyOption func(*ateenvv1alpha.SetEnvironmentEgressPolicyRequest)

// WaitForEnforcement makes SetEgressPolicy return once the access the change
// removes is enforced for new connections and for DNS: each removed hostname
// answers NXDOMAIN inside the environment, and the egress gateway's policy
// cache has expired (15 seconds with the server's default TTL). The response's
// Enforcement lists the hostnames the server probed and the time it waited.
// The probes do not wake a suspended environment. The client adds no
// deadline. The server ends the wait at 60 seconds, or 1 second before the
// caller's deadline, with codes.DeadlineExceeded, and a guest that predates
// NetworkService wraps ErrFailedPrecondition. The policy stays written in
// both cases, so a second call with the same policy probes nothing: check
// with CheckEgress instead. Connections opened before the change stay open.
// A server that predates the wait refuses it with ErrInvalidArgument, so
// check the "egress_policy_wait" feature first.
func WaitForEnforcement() SetEgressPolicyOption {
	return func(req *ateenvv1alpha.SetEnvironmentEgressPolicyRequest) { req.WaitForEnforcement = true }
}

func (c *Client) setEgressPolicy(ctx context.Context, cn *conn, atespace, id string, policy *ateenvv1alpha.EgressPolicy, opts []SetEgressPolicyOption) (_ *ateenvv1alpha.SetEnvironmentEgressPolicyResponse, err error) {
	ctx, span := c.tracer.startRPC(ctx, opSetEnvironmentEgressPolicy, "SetEnvironmentEgressPolicy", AttrActorName.String(id), AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	req := &ateenvv1alpha.SetEnvironmentEgressPolicyRequest{Id: id, Atespace: atespace, EgressPolicy: policy}
	for _, opt := range opts {
		if opt != nil {
			opt(req)
		}
	}
	resp, err := cn.env.SetEnvironmentEgressPolicy(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp, nil
}

// GetEgressPolicy returns the egress policy of the environment, with the
// port defaults applied. It wraps ErrNotFound for an environment that does
// not exist, and returns an empty deny-all EgressPolicy for an existing
// environment with no stored policy row. A server predating this change
// answers ErrNotFound when no policy is stored, and a server that predates
// the RPC answers codes.Unimplemented.
func (c *Client) GetEgressPolicy(ctx context.Context, atespace, id string) (*ateenvv1alpha.EgressPolicy, error) {
	return c.getEgressPolicy(ctx, c.pick(), atespace, id)
}

func (c *Client) getEgressPolicy(ctx context.Context, cn *conn, atespace, id string) (_ *ateenvv1alpha.EgressPolicy, err error) {
	ctx, span := c.tracer.startRPC(ctx, opGetEnvironmentEgressPolicy, "GetEnvironmentEgressPolicy", AttrActorName.String(id), AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	resp, err := cn.env.GetEnvironmentEgressPolicy(ctx, &ateenvv1alpha.GetEnvironmentEgressPolicyRequest{Id: id, Atespace: atespace})
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp.GetEgressPolicy(), nil
}

// CheckEgress resolves hostnames from inside the environment, with its
// nameservers and no cache, and returns one result per hostname in request
// order. An nxdomain result means that the egress policy blocks the name, or
// that the name does not exist. It checks DNS only. It wakes a suspended
// environment, which can take longer than a short deadline. More than 256
// hostnames, or one that is not a DNS name (a wildcard, an IP literal), wraps
// ErrInvalidArgument without a wake, and an empty list returns no results
// without a wake. An environment that does not exist wraps ErrNotFound. A
// guest that predates name resolution, or whose /etc/resolv.conf names no
// nameserver, wraps ErrFailedPrecondition. A server that predates the RPC
// answers codes.Unimplemented.
func (c *Client) CheckEgress(ctx context.Context, atespace, id string, hostnames []string) ([]*ateenvv1alpha.EgressHostCheck, error) {
	return c.checkEgress(ctx, c.pick(), atespace, id, hostnames)
}

func (c *Client) checkEgress(ctx context.Context, cn *conn, atespace, id string, hostnames []string) (_ []*ateenvv1alpha.EgressHostCheck, err error) {
	ctx, span := c.tracer.startRPC(ctx, opCheckEnvironmentEgress, "CheckEnvironmentEgress", AttrActorName.String(id), AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	req := &ateenvv1alpha.CheckEnvironmentEgressRequest{Id: id, Atespace: atespace, Hostnames: hostnames}
	// The call wakes the environment, so its trailer can carry a start
	// failure (see StartError). cn.env reads no trailers: read it here.
	var md metadata.MD
	resp, err := cn.env.CheckEnvironmentEgress(ctx, req, grpc.Trailer(&md))
	if err != nil {
		return nil, fromGRPCError(markEnv(err, md, atespace, id))
	}
	return resp.GetResults(), nil
}

// Probe checks whether the environment is usable and returns its status,
// crash reason, guest reachability, actor UID, and guest boot ID without
// waking a suspended or paused environment. An environment that does not exist
// wraps ErrNotFound, a missing id wraps ErrInvalidArgument, and a server that
// predates the RPC returns codes.Unimplemented.
func (c *Client) Probe(ctx context.Context, atespace, id string) (*ateenvv1alpha.ProbeEnvironmentResponse, error) {
	return c.probe(ctx, c.pick(), atespace, id)
}

func (c *Client) probe(ctx context.Context, cn *conn, atespace, id string) (_ *ateenvv1alpha.ProbeEnvironmentResponse, err error) {
	ctx, span := c.tracer.startRPC(ctx, opProbeEnvironment, "ProbeEnvironment", AttrActorName.String(id), AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	resp, err := cn.env.ProbeEnvironment(ctx, &ateenvv1alpha.ProbeEnvironmentRequest{Id: id, Atespace: atespace})
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp, nil
}

// ServerInfo returns the server implementation, its version, the Substrate
// version it was built against and its optional features (e.g. "time_to_live",
// "labels", "default_egress_policy"). Check a feature with
// slices.Contains(info.GetFeatures(), name) before depending on it. A server
// that predates GetServerInfo returns an error with codes.Unimplemented.
func (c *Client) ServerInfo(ctx context.Context) (_ *ateenvv1alpha.GetServerInfoResponse, err error) {
	ctx, span := c.tracer.startRPC(ctx, opGetServerInfo, "GetServerInfo")
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.GetServerInfo(ctx, &ateenvv1alpha.GetServerInfoRequest{})
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp, nil
}

// ImageStatus reports the template derived for a rootfs image and the state
// of its golden snapshot, without creating anything.
func (c *Client) ImageStatus(ctx context.Context, req *ateenvv1alpha.GetImageStatusRequest) (_ *ateenvv1alpha.ImageStatus, err error) {
	ctx, span := c.tracer.startRPC(ctx, opGetImageStatus, "GetImageStatus",
		AttrRootfsImage.String(imageRefAttr(req.GetRootfsImage())),
		AttrTemplateName.String(req.GetTemplate().GetName()),
		AttrTemplateAtespace.String(req.GetTemplate().GetAtespace()),
		AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.GetImageStatus(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	// The server resolves the derived template; record what it chose.
	setAttributes(span,
		AttrTemplateName.String(resp.GetTemplate().GetName()),
		AttrTemplateAtespace.String(resp.GetTemplate().GetAtespace()))
	return resp, nil
}

// EnsureImageTemplate creates the template derived for a rootfs image when
// it is missing, which starts its golden snapshot bake, and reports it as
// ImageStatus does. No environment is created.
func (c *Client) EnsureImageTemplate(ctx context.Context, req *ateenvv1alpha.EnsureImageTemplateRequest) (_ *ateenvv1alpha.ImageStatus, err error) {
	ctx, span := c.tracer.startRPC(ctx, opEnsureImageTemplate, "EnsureImageTemplate",
		AttrRootfsImage.String(imageRefAttr(req.GetRootfsImage())),
		AttrTemplateName.String(req.GetTemplate().GetName()),
		AttrTemplateAtespace.String(req.GetTemplate().GetAtespace()),
		AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.EnsureImageTemplate(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	setAttributes(span,
		AttrTemplateName.String(resp.GetTemplate().GetName()),
		AttrTemplateAtespace.String(resp.GetTemplate().GetAtespace()))
	return resp, nil
}

// ListPlacementDomains reports the worker pools a per-environment worker
// selector can address, as ate-env-api reads them from Substrate's workers:
// name, namespace, the labels (the selector), nodes, workers, slots per node
// and node_cache_bytes (0 when Substrate does not report image cache capacity).
// A nil or empty request reports every pool; with a template, only the
// pools that template's own worker selector matches (NotFound for an unknown
// template). PermissionDenied when ate-env-api lacks the global viewer role.
func (c *Client) ListPlacementDomains(ctx context.Context, req *ateenvv1alpha.ListPlacementDomainsRequest) (_ []*ateenvv1alpha.PlacementDomain, err error) {
	if req == nil {
		req = &ateenvv1alpha.ListPlacementDomainsRequest{}
	}
	ctx, span := c.tracer.startRPC(ctx, opListPlacementDomains, "ListPlacementDomains",
		AttrTemplateName.String(req.GetTemplate().GetName()),
		AttrTemplateAtespace.String(req.GetTemplate().GetAtespace()),
		AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.ListPlacementDomains(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp.GetDomains(), nil
}

// WarmImage puts one rootfs image on every node of one placement domain
// through ate-env-api's WarmImage and returns the coverage once the stream
// ends. onProbe, when non-nil, sees each probe as it settles. The call lasts
// for the server's rounds (minutes for a cold image), so give ctx a deadline
// above the request's probe_timeout times max_rounds.
func (c *Client) WarmImage(ctx context.Context, req *ateenvv1alpha.WarmImageRequest, onProbe func(*ateenvv1alpha.WarmProbe)) (_ *ateenvv1alpha.WarmImageCoverage, err error) {
	ctx, span := c.tracer.startRPC(ctx, opWarmImage, "WarmImage",
		AttrRootfsImage.String(imageRefAttr(req.GetRootfsImage())),
		AttrTemplateName.String(req.GetTemplate().GetName()),
		AttrTemplateAtespace.String(req.GetTemplate().GetAtespace()),
		AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	stream, err := c.pick().env.WarmImage(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	var cov *ateenvv1alpha.WarmImageCoverage
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fromGRPCError(err)
		}
		switch e := ev.GetEvent().(type) {
		case *ateenvv1alpha.WarmImageEvent_Probe:
			if onProbe != nil {
				onProbe(e.Probe)
			}
		case *ateenvv1alpha.WarmImageEvent_Coverage:
			cov = e.Coverage
		}
	}
	if cov == nil {
		return nil, errors.New("ate-env: WarmImage ended without a coverage")
	}
	return cov, nil
}

// CheckImagePull tests whether worker nodes matching req.WorkerSelector can
// pull one digest-pinned rootfs_image without starting a golden snapshot bake
// or leaving a derived template behind. Probe outcomes (OK, DENIED, NOT_FOUND,
// ERROR) are returned in the response status; setup, validation, auth, and
// transport errors return a Go error (wrapped via the client's sentinels and
// preserving the gRPC status code, such as codes.Unimplemented against an older
// server).
func (c *Client) CheckImagePull(ctx context.Context, req *ateenvv1alpha.CheckImagePullRequest) (_ *ateenvv1alpha.CheckImagePullResponse, err error) {
	if req == nil {
		req = &ateenvv1alpha.CheckImagePullRequest{}
	}
	ctx, span := c.tracer.startRPC(ctx, opCheckImagePull, "CheckImagePull",
		AttrRootfsImage.String(imageRefAttr(req.GetRootfsImage())),
		AttrTemplateName.String(req.GetTemplate().GetName()),
		AttrTemplateAtespace.String(req.GetTemplate().GetAtespace()),
		AttrAtespace.String(req.GetAtespace()))
	defer func() { endSpan(span, err) }()
	resp, err := c.pick().env.CheckImagePull(ctx, req)
	if err != nil {
		return nil, fromGRPCError(err)
	}
	return resp, nil
}

// MintPortCapability returns a v2 port capability for port of the environment
// id in atespace (DefaultAtespace when empty), bound to the caller's
// principal, and its expiry. Pass it as "ate-env-capability:<capability>@" in
// the user info of a WebSocket URL to the port proxy. A zero ttl asks for the
// server's default of one hour. The server takes whole seconds from 60 s to
// 604500 s and answers codes.InvalidArgument for any other ttl. A server
// without -port-capability-key-file answers codes.FailedPrecondition: check
// ServerInfo's features for "port_capability_mint" first. A server that
// predates the RPC answers codes.Unimplemented.
func (c *Client) MintPortCapability(ctx context.Context, atespace, id string, port int, ttl time.Duration) (_ string, _ time.Time, err error) {
	if port < 1 || port > 65535 {
		return "", time.Time{}, fromGRPCError(status.Errorf(codes.InvalidArgument, "port %d is not in 1 to 65535", port))
	}
	// The span never carries the capability (CA-77).
	ctx, span := c.tracer.startRPC(ctx, opMintPortCapability, "MintPortCapability", AttrActorName.String(id), AttrAtespace.String(atespace))
	defer func() { endSpan(span, err) }()
	req := &ateenvv1alpha.MintPortCapabilityRequest{Id: id, Atespace: atespace, Port: int32(port)}
	if ttl != 0 {
		req.TimeToLive = durationpb.New(ttl)
	}
	resp, err := c.pick().env.MintPortCapability(ctx, req)
	if err != nil {
		return "", time.Time{}, fromGRPCError(err)
	}
	return resp.GetCapability(), resp.GetExpireTime().AsTime(), nil
}

// Env returns a handle to an environment without checking that it exists.
// The handle takes the next connection, round robin, and keeps it (see
// ClientOptions.Connections).
func (c *Client) Env(atespace, id string) *Env {
	return c.envOn(c.pickEnv(), atespace, id)
}

func (c *Client) envOn(cn *conn, atespace, id string) *Env {
	if atespace == "" {
		atespace = DefaultAtespace
	}
	return &Env{
		id:        id,
		atespace:  atespace,
		client:    c,
		conn:      cn,
		createdAt: time.Now(),
	}
}
