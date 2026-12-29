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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	env "github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/routertls"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// BackendDriverOptions configures NewBackendDriver across the supported
// (-backend, -access) combinations:
//   - Backend: "substrate" (default) or "agent-sandbox"
//   - Access:  "ate-env-api" (default), "direct", or "sdk"
type BackendDriverOptions struct {
	Backend          string
	Access           string
	Endpoint         string
	ControlAddr      string
	RouterAddr       string
	Atespace         string
	BaseTemplate     string
	WarmPool         string
	Connections      int
	AuthToken        string
	AtenetClientCert string
	AtenetCAFile     string
	AtenetServerName string
	AteapiTokenFile  string
	// AteapiTLS verifies the control plane's certificate
	// (ate.ControlTLSConfig). When it is nil, AteapiSkipVerify decides, and
	// its zero value verifies against the system roots.
	AteapiTLS        *tls.Config
	AteapiSkipVerify bool
	// APITLS verifies ate-env-api's certificate for an https:// Endpoint
	// (WithTLSConfig). It is an error with the other drivers.
	APITLS *tls.Config
	// DeleteRate caps the environment deletes per second through the
	// ate-env-api backend (WithDeleteRate); 0 removes the cap.
	DeleteRate float64
	// Placement, when set, steers each image's environments into the domains
	// an image placement plan assigns it (EnvBackend only).
	Placement *schema.ImagePlacement
}

type nopCloser struct{}

func (nopCloser) Close() error { return nil }

// ValidateBackendDriverFlags validates the (-backend, -access) flag values.
func ValidateBackendDriverFlags(backend, access string) error {
	switch backend {
	case "", "substrate":
		switch access {
		case "", "ate-env-api", "direct", "sdk":
			return nil
		default:
			return fmt.Errorf("unsupported -access %q for -backend %q (want ate-env-api, direct, or sdk)", access, backend)
		}
	case "agent-sandbox":
		switch access {
		case "", "ate-env-api", "direct", "sdk":
			return nil
		default:
			return fmt.Errorf("unsupported -access %q for -backend %q (want sdk, direct, or ate-env-api)", access, backend)
		}
	default:
		return fmt.Errorf("unsupported -backend %q (want substrate or agent-sandbox)", backend)
	}
}

// ValidatePlacementDriver refuses a placement plan on any driver but the
// ate-env API over Substrate: only that one sends a per-environment worker
// selector. Backend and access default to that driver when empty.
func ValidatePlacementDriver(backend, access string, hasPlacement bool) error {
	if !hasPlacement {
		return nil
	}
	if (backend != "" && backend != "substrate") || (access != "" && access != "ate-env-api") {
		return fmt.Errorf("a placement plan needs the ate-env API backend (-backend substrate -access ate-env-api); %s/%s cannot place environments", backend, access)
	}
	return nil
}

// ValidateAdoptDriver refuses -adopt on any driver other than the ate-env API
// over Substrate: only EnvBackend implements Adopter. Backend and access
// default to that driver when empty.
func ValidateAdoptDriver(backend, access string, adopt bool) error {
	if !adopt {
		return nil
	}
	if (backend != "" && backend != "substrate") || (access != "" && access != "ate-env-api") {
		return fmt.Errorf("-adopt needs the ate-env API backend (-backend substrate -access ate-env-api); %s/%s cannot adopt environments", backend, access)
	}
	return nil
}

// ValidateSnapshotDriver refuses -snapshot-after-setup on any driver other than
// the ate-env API over Substrate: only EnvBackend implements Snapshotter.
// Backend and access default to that driver when empty.
func ValidateSnapshotDriver(backend, access string, snapshotAfterSetup bool) error {
	if !snapshotAfterSetup {
		return nil
	}
	if (backend != "" && backend != "substrate") || (access != "" && access != "ate-env-api") {
		return fmt.Errorf("-snapshot-after-setup needs the ate-env API backend (-backend substrate -access ate-env-api); %s/%s cannot snapshot environments", backend, access)
	}
	return nil
}

// ValidateReadFileDriver refuses trajectories with Step.Read actions on
// drivers whose sandboxes do not implement FileReader (such as agent-sandbox).
func ValidateReadFileDriver(backend, access string, hasRead bool) error {
	if !hasRead {
		return nil
	}
	if backend == "agent-sandbox" {
		return fmt.Errorf("trajectory contains read steps, which require -backend substrate (-backend %s/%s does not support ReadFile)", backend, access)
	}
	return nil
}

// NewBackendDriver constructs the requested Backend implementation and an
// io.Closer for releasing its underlying connections.
func NewBackendDriver(opts BackendDriverOptions) (Backend, io.Closer, error) {
	if err := ValidateBackendDriverFlags(opts.Backend, opts.Access); err != nil {
		return nil, nil, err
	}
	if err := ValidatePlacementDriver(opts.Backend, opts.Access, opts.Placement != nil); err != nil {
		return nil, nil, err
	}
	if opts.APITLS != nil && (opts.Backend == "agent-sandbox" || opts.Access == "direct") {
		return nil, nil, fmt.Errorf("-tls-ca-file and -tls-server-name apply only to ate-env-api (-backend substrate, -access ate-env-api or sdk); got -backend %s -access %s", opts.Backend, opts.Access)
	}
	switch opts.Backend {
	case "agent-sandbox":
		b, err := NewAgentSandboxBackend(AgentSandboxOptions{
			Endpoint:  opts.Endpoint,
			Namespace: opts.Atespace,
			WarmPool:  opts.WarmPool,
			AuthToken: opts.AuthToken,
		})
		if err != nil {
			return nil, nil, err
		}
		return b, nopCloser{}, nil

	default: // "substrate" or ""
		if opts.Access == "direct" {
			ctrl := opts.ControlAddr
			if ctrl == "" {
				ctrl = opts.Endpoint
			}
			routerAddr := opts.RouterAddr
			var routerTLS *tls.Config
			if opts.AtenetClientCert != "" || opts.AtenetCAFile != "" {
				serverName := opts.AtenetServerName
				if serverName == "" {
					serverName = "atenet-router.ate-system.svc"
				}
				tlsCfg, err := (routertls.Options{
					CredentialBundleFile: opts.AtenetClientCert,
					TrustBundleFile:      opts.AtenetCAFile,
					ServerName:           serverName,
				}).Config()
				if err != nil {
					return nil, nil, fmt.Errorf("router TLS: %w", err)
				}
				routerTLS = tlsCfg
				if routerAddr == "" || routerAddr == ate.DefaultRouterAddr {
					routerAddr = ate.DefaultRouterTLSAddr
				}
			}
			b, err := NewDirectSubstrateBackend(DirectSubstrateOptions{
				ATEOptions: ate.Options{
					ControlAddr:     ctrl,
					RouterAddr:      routerAddr,
					TLSConfig:       opts.AteapiTLS,
					RouterTLS:       routerTLS,
					BearerTokenFile: opts.AteapiTokenFile,
					SkipVerify:      opts.AteapiSkipVerify,
				},
				Atespace:     opts.Atespace,
				BaseTemplate: opts.BaseTemplate,
			})
			if err != nil {
				return nil, nil, err
			}
			return b, b, nil
		}
		envOpts := []EnvBackendOption{WithDeleteRate(opts.DeleteRate), WithTLSConfig(opts.APITLS)}
		if opts.Placement != nil {
			envOpts = append(envOpts, WithPlacement(opts.Placement))
		}
		b, err := NewEnvBackend(opts.Endpoint, opts.Atespace, opts.BaseTemplate, opts.Connections, opts.AuthToken, envOpts...)
		if err != nil {
			return nil, nil, err
		}
		return b, b, nil
	}
}

type directFileTokenCreds struct {
	path string
}

func (f directFileTokenCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	raw, err := os.ReadFile(f.path)
	if err != nil {
		return nil, fmt.Errorf("reading ateapi token file %s: %w", f.path, err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return nil, fmt.Errorf("ateapi token file %s is empty", f.path)
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

func (directFileTokenCreds) RequireTransportSecurity() bool { return true }

// DirectSubstrateOptions configures a DirectSubstrateBackend that talks
// directly to the Substrate control plane and atenet router without routing
// directly through ate-env-api (isolating API-proxy overhead per DESIGN.md §4/§5.4).
type DirectSubstrateOptions struct {
	ATEOptions   ate.Options
	Atespace     string
	BaseTemplate string
}

// DirectSubstrateBackend implements Backend, ForkBackend, and Prewarmer
// directly against Substrate's control plane and atenet router.
type DirectSubstrateBackend struct {
	client       *ate.Client
	controlConn  *grpc.ClientConn
	control      ateapipb.ControlClient
	ownsClient   bool
	atespace     string
	baseTemplate string
}

// NewDirectSubstrateBackend dials the Substrate control plane and router.
func NewDirectSubstrateBackend(opts DirectSubstrateOptions) (*DirectSubstrateBackend, error) {
	if opts.ATEOptions.BearerTokenFile != "" {
		if _, err := (directFileTokenCreds{path: opts.ATEOptions.BearerTokenFile}).GetRequestMetadata(context.Background()); err != nil {
			return nil, err
		}
	}
	c, err := ate.New(opts.ATEOptions)
	if err != nil {
		return nil, err
	}
	var creds credentials.TransportCredentials
	if opts.ATEOptions.TLSConfig != nil {
		creds = credentials.NewTLS(opts.ATEOptions.TLSConfig)
	} else {
		creds = credentials.NewTLS(&tls.Config{InsecureSkipVerify: opts.ATEOptions.SkipVerify})
	}
	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(creds)}
	if opts.ATEOptions.BearerTokenFile != "" {
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(directFileTokenCreds{path: opts.ATEOptions.BearerTokenFile}))
	}
	controlConn, err := grpc.NewClient(opts.ATEOptions.ControlAddr, dialOpts...)
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	b := NewDirectSubstrateBackendFromClient(c, opts.Atespace, opts.BaseTemplate)
	b.controlConn = controlConn
	b.control = ateapipb.NewControlClient(controlConn)
	b.ownsClient = true
	return b, nil
}

// NewDirectSubstrateBackendFromClient wraps an existing ate.Client as a
// DirectSubstrateBackend.
func NewDirectSubstrateBackendFromClient(client *ate.Client, atespace, baseTemplate string) *DirectSubstrateBackend {
	if atespace == "" {
		atespace = ate.DefaultAtespace
	}
	if baseTemplate == "" {
		baseTemplate = apiservice.DefaultTemplate
	}
	return &DirectSubstrateBackend{
		client:       client,
		atespace:     atespace,
		baseTemplate: baseTemplate,
	}
}

// Close releases the underlying control-plane and guest connections if owned.
func (b *DirectSubstrateBackend) Close() error {
	if b.controlConn != nil {
		_ = b.controlConn.Close()
	}
	if b.ownsClient && b.client != nil {
		return b.client.Close()
	}
	return nil
}

// ensureImageTemplate resolves or derives the per-image ActorTemplate on the
// Substrate control plane, returning an error if b.baseTemplate is missing.
func (b *DirectSubstrateBackend) ensureImageTemplate(ctx context.Context, image string) (string, error) {
	if image == "" {
		return b.baseTemplate, nil
	}
	name, err := ate.ImageTemplateName(b.baseTemplate, image)
	if err != nil {
		return "", err
	}
	if _, err := b.client.GetActorTemplate(ctx, b.atespace, name); err == nil {
		return name, nil
	} else if !errors.Is(err, ate.ErrNotFound) {
		return "", err
	}
	baseTmpl, err := b.client.GetActorTemplate(ctx, b.atespace, b.baseTemplate)
	if err != nil {
		return "", fmt.Errorf("base template %q: %w", b.baseTemplate, err)
	}
	derived, err := apiservice.DeriveImageTemplate(baseTmpl, name, image)
	if err != nil {
		return "", err
	}
	if _, err := b.client.CreateActorTemplate(ctx, derived); err != nil && !errors.Is(err, ate.ErrAlreadyExists) {
		return "", err
	}
	return name, nil
}

// Prewarm ensures derived ActorTemplates exist for each image in images.
func (b *DirectSubstrateBackend) Prewarm(ctx context.Context, images []string) error {
	for _, img := range images {
		if _, err := b.ensureImageTemplate(ctx, img); err != nil {
			return fmt.Errorf("prewarm %s: %w", img, err)
		}
	}
	return nil
}

// Create registers and starts an actor directly on the Substrate control plane.
func (b *DirectSubstrateBackend) Create(ctx context.Context, id, image string) (Sandbox, error) {
	tmplName, err := b.ensureImageTemplate(ctx, image)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", id, err)
	}
	if _, err := b.client.Create(ctx, ate.CreateOptions{
		ID:       id,
		Atespace: b.atespace,
		Template: tmplName,
	}); err != nil {
		return nil, fmt.Errorf("create %s: %w", id, err)
	}
	return &directSubstrateSandbox{b: b, id: id}, nil
}

// forkCleanupTimeout bounds the reads and deletes that undo a failed Fork.
// They run on a context of their own, because the caller's can be what
// ended the fork.
const forkCleanupTimeout = 30 * time.Second

// Fork creates newID from a snapshot of fromID, as ate-env-api's
// ForkEnvironment does: it suspends fromID locally (a no-op on a suspended
// actor), tags its snapshot, and creates newID from the tag under fromID's
// template and worker selector. Unlike ForkEnvironment, it writes newID no
// egress policy. The tag of a fork that succeeds stays:
// Substrate's DeleteTag makes a copy that has not suspended since
// unrecoverable.
//
// A failed fork leaves nothing behind when it can tell what landed: a
// CreateTag cut off (forkOutcomeUnknown) deletes the tag, a CreateActor
// refused outright deletes the tag, and a CreateActor cut off deletes the
// copy it may have stored (undoForkCopy), then the tag. A cleanup that fails
// is joined to the returned error.
func (b *DirectSubstrateBackend) Fork(ctx context.Context, fromID, newID string) (Sandbox, error) {
	if newID == "" {
		return nil, fmt.Errorf("fork %s: the new id is required", fromID)
	}
	src, err := b.client.Get(ctx, b.atespace, fromID)
	if err != nil {
		return nil, fmt.Errorf("fork %s -> %s: %w", fromID, newID, err)
	}
	if err := b.client.SuspendLocal(ctx, b.atespace, fromID); err != nil {
		return nil, fmt.Errorf("fork %s -> %s: %w", fromID, newID, err)
	}
	tagName := "fork-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	if _, err := b.client.CreateTag(ctx, b.atespace, fromID, tagName); err != nil {
		if forkOutcomeUnknown(err) {
			// The tag can have landed with its reply lost; no actor uses it.
			err = errors.Join(err, b.deleteForkTag(ctx, tagName))
		}
		return nil, fmt.Errorf("fork %s -> %s: %w", fromID, newID, err)
	}
	tmplName := src.GetActorTemplate().GetName()
	if tmplName == "" {
		tmplName = b.baseTemplate
	}
	if _, err := b.client.CreateActor(ctx, ate.CreateOptions{
		ID:             newID,
		Atespace:       b.atespace,
		Template:       tmplName,
		WorkerSelector: src.GetWorkerSelector().GetMatchLabels(),
		SourceTag:      tagName,
	}); err != nil {
		return nil, fmt.Errorf("fork %s -> %s: %w", fromID, newID, errors.Join(err, b.undoFork(ctx, newID, tagName, err)))
	}
	return &directSubstrateSandbox{b: b, id: newID}, nil
}

// undoFork undoes a Fork whose CreateActor failed with createErr: after a
// call cut off it deletes the copy the call may have stored
// (undoForkCopy), then the tag. A copy left in place keeps the tag.
func (b *DirectSubstrateBackend) undoFork(ctx context.Context, newID, tagName string, createErr error) error {
	if forkOutcomeUnknown(createErr) {
		if err := b.undoForkCopy(ctx, newID, tagName); err != nil {
			return fmt.Errorf("keeping tag %s: %w", tagName, err)
		}
	}
	return b.deleteForkTag(ctx, tagName)
}

// undoForkCopy deletes the actor newID when the tag tagName seeds it, as
// ate-env-api's undoForkCopy does: an actor that held the id before the
// fork stays. The delete names the copy's uid. It returns an error when the
// read fails, the copy has no uid, or the delete fails other than NotFound.
func (b *DirectSubstrateBackend) undoForkCopy(ctx context.Context, newID, tagName string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), forkCleanupTimeout)
	defer cancel()
	got, err := b.client.Get(ctx, b.atespace, newID)
	if errors.Is(err, ate.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading copy %s: %w", newID, err)
	}
	if ref := got.GetSourceTag(); ref.GetName() != tagName || ref.GetAtespace() != b.atespace {
		return nil
	}
	uid := got.GetMetadata().GetUid()
	if uid == "" {
		return fmt.Errorf("copy %s has no uid to delete by", newID)
	}
	if err := b.client.DeleteWithUID(ctx, b.atespace, newID, uid); err != nil && !errors.Is(err, ate.ErrNotFound) {
		return fmt.Errorf("deleting copy %s: %w", newID, err)
	}
	return nil
}

// deleteForkTag deletes tagName on a context of its own, bounded by
// forkCleanupTimeout. A missing tag is not an error.
func (b *DirectSubstrateBackend) deleteForkTag(ctx context.Context, tagName string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), forkCleanupTimeout)
	defer cancel()
	if err := b.client.DeleteTag(ctx, b.atespace, tagName); err != nil && !errors.Is(err, ate.ErrNotFound) {
		return err
	}
	return nil
}

// forkOutcomeUnknown reports whether a CreateTag or CreateActor error leaves
// it unknown whether the resource was stored: the call was cut off rather
// than refused. A NotFound is a refusal: the ate client wraps it in
// ate.ErrNotFound without its gRPC status, so status.Code alone reads it as
// Unknown. It matches createOutcomeUnknown in internal/apiservice.
func forkOutcomeUnknown(err error) bool {
	if errors.Is(err, ate.ErrNotFound) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Unknown, codes.Internal, codes.Aborted:
		return true
	}
	return false
}

// SuspendWithMode suspends actor id using asynchronous or synchronous
// durability mode.
func (b *DirectSubstrateBackend) SuspendWithMode(ctx context.Context, id string, async bool) error {
	if async && b.control != nil {
		_, err := b.control.SuspendActor(ctx, &ateapipb.SuspendActorRequest{
			Actor:   &ateapipb.ObjectRef{Atespace: b.atespace, Name: id},
			Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		})
		return err
	}
	return b.client.Suspend(ctx, b.atespace, id)
}

// Delete suspends and deletes actor id directly on the Substrate control plane.
func (b *DirectSubstrateBackend) Delete(ctx context.Context, id string) error {
	return b.client.Delete(ctx, b.atespace, id)
}

type directSubstrateSandbox struct {
	b  *DirectSubstrateBackend
	id string
}

// Run runs the command through the SDK over the actor's guest connection,
// polled (env.ShellRequest.Poll), so no request outlives the router's route
// timeout.
func (s *directSubstrateSandbox) Run(ctx context.Context, command string, timeout time.Duration) (Result, error) {
	conn, err := s.b.client.DialGuest(s.b.atespace, s.id)
	if err != nil {
		return Result{}, err
	}
	c, err := env.NewClient(env.ClientOptions{GRPCConn: conn})
	if err != nil {
		return Result{}, err
	}
	res, err := c.Env(s.b.atespace, s.id).Run(ctx, env.ShellRequest{Command: command, Timeout: timeout, Poll: true})
	if err != nil {
		return Result{}, err
	}
	return Result{ExitCode: res.ExitCode, Stdout: res.Stdout, Stderr: res.Stderr, TimedOut: &res.TimedOut}, nil
}

func (s *directSubstrateSandbox) WriteFile(ctx context.Context, path string, content []byte, mode fs.FileMode) error {
	conn, err := s.b.client.DialGuest(s.b.atespace, s.id)
	if err != nil {
		return err
	}
	fsClient := ateenvv1alpha.NewFileSystemServiceClient(conn)
	stream, err := fsClient.WriteFile(ctx)
	if err != nil {
		return err
	}
	const chunkSize = 64 * 1024
	first := content
	var rest []byte
	if len(first) > chunkSize {
		first, rest = content[:chunkSize], content[chunkSize:]
	}
	if err := stream.Send(&ateenvv1alpha.WriteFileRequest{
		Path:  path,
		Mode:  uint32(mode.Perm()),
		Chunk: first,
	}); err != nil {
		return err
	}
	for len(rest) > 0 {
		chunk := rest
		if len(chunk) > chunkSize {
			chunk = rest[:chunkSize]
		}
		if err := stream.Send(&ateenvv1alpha.WriteFileRequest{Chunk: chunk}); err != nil {
			return err
		}
		rest = rest[len(chunk):]
	}
	_, err = stream.CloseAndRecv()
	return err
}

func (s *directSubstrateSandbox) ReadFile(ctx context.Context, path string) ([]byte, error) {
	conn, err := s.b.client.DialGuest(s.b.atespace, s.id)
	if err != nil {
		return nil, err
	}
	fsClient := ateenvv1alpha.NewFileSystemServiceClient(conn)
	stream, err := fsClient.ReadFile(ctx, &ateenvv1alpha.ReadFileRequest{Path: path})
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return buf.Bytes(), nil
		}
		if err != nil {
			return nil, err
		}
		buf.Write(resp.GetChunk())
	}
}

func (s *directSubstrateSandbox) Suspend(ctx context.Context) error {
	return s.SuspendWithMode(ctx, false)
}

func (s *directSubstrateSandbox) SuspendAsync(ctx context.Context) error {
	return s.SuspendWithMode(ctx, true)
}

func (s *directSubstrateSandbox) SuspendWithMode(ctx context.Context, async bool) error {
	return s.b.SuspendWithMode(ctx, s.id, async)
}

func (s *directSubstrateSandbox) Fork(ctx context.Context, newID string) (Sandbox, error) {
	return s.b.Fork(ctx, s.id, newID)
}

func (s *directSubstrateSandbox) Delete(ctx context.Context) error {
	return s.b.Delete(ctx, s.id)
}

// AgentSandboxOptions configures an AgentSandboxBackend driving Kubernetes
// Agent Sandbox CRDs / HTTP gateway.
type AgentSandboxOptions struct {
	Endpoint   string
	Namespace  string
	WarmPool   string
	AuthToken  string
	HTTPClient *http.Client
}

// AgentSandboxBackend implements Backend, ForkBackend, and Prewarmer against
// the Kubernetes Agent Sandbox HTTP gateway / controller API.
type AgentSandboxBackend struct {
	endpoint  string
	namespace string
	warmPool  string
	authToken string
	http      *http.Client
}

// NewAgentSandboxBackend constructs an AgentSandboxBackend targeting
// opts.Endpoint.
func NewAgentSandboxBackend(opts AgentSandboxOptions) (*AgentSandboxBackend, error) {
	endpoint := strings.TrimRight(strings.TrimSpace(opts.Endpoint), "/")
	if endpoint == "" {
		return nil, errors.New("swebench: AgentSandboxOptions.Endpoint is required")
	}
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		endpoint = "http://" + endpoint
	}
	ns := opts.Namespace
	if ns == "" {
		ns = "default"
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Minute}
	}
	return &AgentSandboxBackend{
		endpoint:  endpoint,
		namespace: ns,
		warmPool:  opts.WarmPool,
		authToken: opts.AuthToken,
		http:      hc,
	}, nil
}

func (b *AgentSandboxBackend) doJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.endpoint+path, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if b.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+b.authToken)
	}
	resp, err := b.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusNotFound {
		return fmt.Errorf("%w: %s", env.ErrNotFound, strings.TrimSpace(string(data)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("agent-sandbox %s %s: status %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if respBody != nil && len(data) > 0 {
		if err := json.Unmarshal(data, respBody); err != nil {
			return fmt.Errorf("agent-sandbox decoding %s response: %w", path, err)
		}
	}
	return nil
}

// Create claims or creates an Agent Sandbox instance.
func (b *AgentSandboxBackend) Create(ctx context.Context, id, image string) (Sandbox, error) {
	payload := map[string]any{
		"id":        id,
		"namespace": b.namespace,
		"image":     image,
		"warm_pool": b.warmPool,
	}
	if err := b.doJSON(ctx, http.MethodPost, "/v1/sandboxes", payload, nil); err != nil {
		return nil, fmt.Errorf("create %s: %w", id, err)
	}
	return &agentSandbox{b: b, id: id}, nil
}

// Delete removes an Agent Sandbox claim/instance by ID.
func (b *AgentSandboxBackend) Delete(ctx context.Context, id string) error {
	q := url.Values{"namespace": []string{b.namespace}}
	err := b.doJSON(ctx, http.MethodDelete, "/v1/sandboxes/"+url.PathEscape(id)+"?"+q.Encode(), nil, nil)
	if errors.Is(err, env.ErrNotFound) {
		return nil
	}
	return err
}

// SuspendWithMode suspends an Agent Sandbox instance with the requested
// durability mode.
func (b *AgentSandboxBackend) SuspendWithMode(ctx context.Context, id string, async bool) error {
	mode := "SYNCHRONOUS"
	if async {
		mode = "ASYNCHRONOUS"
	}
	payload := map[string]any{
		"namespace":       b.namespace,
		"async":           async,
		"durability_mode": mode,
	}
	return b.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/suspend", payload, nil)
}

// Fork clones a new Agent Sandbox instance from fromID.
func (b *AgentSandboxBackend) Fork(ctx context.Context, fromID, newID string) (Sandbox, error) {
	payload := map[string]any{
		"new_id":    newID,
		"namespace": b.namespace,
	}
	if err := b.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(fromID)+"/fork", payload, nil); err != nil {
		return nil, fmt.Errorf("fork %s -> %s: %w", fromID, newID, err)
	}
	return &agentSandbox{b: b, id: newID}, nil
}

// Prewarm warms the configured SandboxWarmPool with images.
func (b *AgentSandboxBackend) Prewarm(ctx context.Context, images []string) error {
	payload := map[string]any{
		"namespace": b.namespace,
		"warm_pool": b.warmPool,
		"images":    images,
	}
	return b.doJSON(ctx, http.MethodPost, "/v1/warmpools/prewarm", payload, nil)
}

type agentSandbox struct {
	b  *AgentSandboxBackend
	id string
}

func (s *agentSandbox) Run(ctx context.Context, command string, timeout time.Duration) (Result, error) {
	payload := map[string]any{
		"namespace":  s.b.namespace,
		"command":    []string{"sh", "-c", command},
		"timeout_ms": timeout.Milliseconds(),
	}
	var resp struct {
		ExitCode int    `json:"exit_code"`
		Stdout   string `json:"stdout"`
		Stderr   string `json:"stderr"`
	}
	if err := s.b.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(s.id)+"/exec", payload, &resp); err != nil {
		return Result{}, err
	}
	return Result{ExitCode: resp.ExitCode, Stdout: resp.Stdout, Stderr: resp.Stderr}, nil
}

func (s *agentSandbox) WriteFile(ctx context.Context, path string, content []byte, mode fs.FileMode) error {
	payload := map[string]any{
		"namespace": s.b.namespace,
		"path":      path,
		"content":   string(content),
		"mode":      uint32(mode.Perm()),
	}
	return s.b.doJSON(ctx, http.MethodPut, "/v1/sandboxes/"+url.PathEscape(s.id)+"/files", payload, nil)
}

func (s *agentSandbox) Suspend(ctx context.Context) error {
	return s.SuspendWithMode(ctx, false)
}

func (s *agentSandbox) SuspendAsync(ctx context.Context) error {
	return s.SuspendWithMode(ctx, true)
}

func (s *agentSandbox) SuspendWithMode(ctx context.Context, async bool) error {
	return s.b.SuspendWithMode(ctx, s.id, async)
}

func (s *agentSandbox) Fork(ctx context.Context, newID string) (Sandbox, error) {
	return s.b.Fork(ctx, s.id, newID)
}

func (s *agentSandbox) Delete(ctx context.Context) error {
	return s.b.Delete(ctx, s.id)
}

// SupportsReadFile reports that DirectSubstrateBackend sandboxes implement FileReader.
func (*DirectSubstrateBackend) SupportsReadFile() bool { return true }

// SupportsReadFile reports that AgentSandboxBackend sandboxes do not implement FileReader.
func (*AgentSandboxBackend) SupportsReadFile() bool { return false }
