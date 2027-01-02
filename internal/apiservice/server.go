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

// Package apiservice implements the EnvironmentService, ProcessService, and
// FileSystemService gRPC APIs for the ate-env API server, proxying in-actor
// execution and filesystem operations directly to the guest daemon via atenet.
package apiservice

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/envstore"
	"github.com/gke-labs/env-rl/internal/routertls"
	"github.com/gke-labs/env-rl/internal/snapstore"
	"github.com/gke-labs/env-rl/internal/telemetry"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// DefaultTemplate is the ActorTemplate name used when a create request
// does not specify one.
const DefaultTemplate = "default-template"

type targetActorCtxKey struct{}

// DefaultNamespace is the default Kubernetes namespace used when deploying
// ate-env manifests.
const DefaultNamespace = "ate-env"

// DefaultAtespace is the Substrate atespace used when a request does not
// specify one; the same one ate-env-api creates at startup.
const DefaultAtespace = ate.DefaultAtespace

// Server implements ateenvv1alpha.EnvironmentServiceServer, ateenvv1alpha.ProcessServiceServer,
// and ateenvv1alpha.FileSystemServiceServer.
type Server struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	ateenvv1alpha.UnimplementedProcessServiceServer
	ateenvv1alpha.UnimplementedFileSystemServiceServer

	client     *ate.Client
	routerAddr string
	hostSuffix string

	// Store keeps the labels and the deadline of an environment
	// (internal/envstore) and, when set, coordinates cross-replica AE-5
	// failed-template recreates via ate-env-recreate.<atespace>.<name>
	// ConfigMaps. Nil, the default, means the store is off: when
	// SnapshotStore is also nil and TemplateGCIdle is zero, the server makes
	// no call to Kubernetes.
	Store *envstore.Store
	// SnapshotStore keeps snapshot labels, deadlines, deletion tombstones, and
	// ephemeral fork-* tag cleanup records (internal/snapstore). When non-nil,
	// GetServerInfo lists "snapshot_policy", snapshot labels and TTLs are
	// served, DeleteSnapshot(force=false) defers deletion through
	// SweepSnapshots, and ForkEnvironment records ephemeral fork-* tags for
	// cleanup (SN-7, SN-9, SN-10, SN-16, SN-17). Nil, the default, refuses
	// snapshot labels and TTLs with FailedPrecondition, keeps DeleteSnapshot
	// synchronous, and leaves fork-* tags for manual deletion. Set it before
	// the server serves.
	SnapshotStore *snapstore.Store
	// TemplateStore keeps derived-template last-use records, GC marks, and the
	// GC epoch (internal/envstore.TemplateStore). Required when TemplateGCIdle
	// is positive. Set it before the server serves.
	TemplateStore *envstore.TemplateStore
	// TemplateGCIdle, when positive, turns on derived-template last-use
	// tracking, GC mark handling, the 10-minute create cap, and the template
	// GC sweep (SweepTemplates, RunTemplateGCSweep, and SweepTemplateRecords).
	// Zero, the default, leaves them off. A non-zero value must be at least
	// MinTemplateGCIdle (1h) with a non-nil TemplateStore. The
	// --template-gc-idle flag sets it. Set it before the server serves.
	TemplateGCIdle time.Duration
	// TemplateGCFailedIdle is the idle threshold for failed and stuck derived
	// templates, and combines with TemplateGCIdle as T = min(D, F) for the
	// write-on-use interval G = min(T/10, 1h) and the TG-14 limit T/4. Zero
	// means DefaultTemplateGCFailedIdle (1h). When TemplateGCIdle is positive,
	// a non-zero value must be at least MinTemplateGCFailedIdle (20m). Ignored
	// when TemplateGCIdle is zero. The --template-gc-failed-idle flag sets it.
	// Set it before the server serves.
	TemplateGCFailedIdle time.Duration
	// TemplateGCDryRun, when true, makes the template GC sweep log and count
	// each template it would delete (dry_run="true"), clear its marks, and
	// delete no template and no record (TG-32). Ignored when TemplateGCIdle is
	// zero. The --template-gc-dry-run flag sets it. Set it before the server
	// serves.
	TemplateGCDryRun bool

	// WakeBudget bounds how long a guest call waits for a suspended
	// environment to wake; see ensureAwake. Zero means DefaultWakeBudget.
	WakeBudget time.Duration
	// WakeRunningBudget bounds the wait once the control plane reports the
	// environment RUNNING; see ensureAwake. Zero means DefaultWakeRunningBudget.
	WakeRunningBudget time.Duration
	// ProbeRunningBudget bounds how long ProbeEnvironment retries Unavailable
	// answers while the environment is RUNNING. Zero or less on the struct
	// field means DefaultProbeRunningBudget (3 s); the -probe-running-budget
	// flag sets it and rejects values <= 0 at start. Set it before the server
	// serves.
	ProbeRunningBudget time.Duration
	// WakeNoCapacityGrace, when positive, fails a guest call with
	// ResourceExhausted once the router has said for this long that no
	// worker has room for the environment, or that the environment is
	// larger than every eligible worker; see ensureAwake. Zero (the
	// default) keeps waiting for the whole WakeBudget.
	WakeNoCapacityGrace time.Duration
	// WarmMaxProbesPerNode caps the WarmImage probes in flight per node of
	// one worker selector, across calls: a round takes nodes x
	// probes_per_node slots on its selector before it creates its probes
	// and gives them back once they are deleted, so a pre-flight that fans
	// out one call per image puts at most this many first boots (image
	// unpacks) on a node at once. A request's probes_per_node above it is
	// refused. Zero means DefaultWarmMaxProbesPerNode.
	WarmMaxProbesPerNode int
	// DerivedTemplatesPerAtespace, when positive, is the soft limit on derived
	// ActorTemplates without delete_time in one atespace before
	// CreateEnvironment, EnsureImageTemplate, or WarmImage refuses to create a
	// new one with ResourceExhausted (TG-1 to TG-5). Zero or less sets no
	// limit. The --derived-templates-per-atespace flag sets it. Set it before
	// the server serves.
	DerivedTemplatesPerAtespace int
	// MaxSnapshotsPerAtespace, when positive, is the soft limit on non-golden
	// Substrate tags in one atespace before CreateSnapshot or a tag-creating
	// ForkEnvironment refuses with ResourceExhausted (SN-11). It runs whether
	// SnapshotStore is set or nil, and does not block ForkEnvironment with
	// source_snapshot. Zero or less sets no limit. The
	// -max-snapshots-per-atespace flag sets it. Set it before the server
	// serves.
	MaxSnapshotsPerAtespace int
	// MaxForkWaitersPerSource caps how many concurrent ForkEnvironment calls
	// may coalesce on a single source's in-flight suspend/tag preparation;
	// further concurrent calls receive ResourceExhausted. Zero or less means
	// DefaultMaxForkWaitersPerSource.
	MaxForkWaitersPerSource int
	// WakeStateReadCap bounds one control-plane state read of a wake; see
	// ensureAwake. Zero or less means DefaultWakeStateReadCap; the
	// -wake-state-read-cap flag sets it.
	WakeStateReadCap time.Duration
	// Info is the build and configuration GetServerInfo reports.
	Info ServerInfo
	// DefaultEgressPolicy, when set, is the egress policy CreateEnvironment
	// writes for a request without egress_policy and ForkEnvironment writes
	// for a request with source_snapshot (EG-20, SN-3). Nil, the default,
	// writes none, and Substrate then denies all egress of such an
	// environment. The -default-egress-policy-file flag sets it, from
	// ParseDefaultEgressPolicy. Set it before the server serves.
	DefaultEgressPolicy *ateenvv1alpha.EgressPolicy
	// EgressPolicyCacheTTL is the TTL of the egress gateway's policy cache
	// (Substrate's --egress-policy-cache-ttl), which bounds how long the
	// gateway decides new connections with a replaced policy. The wait of
	// SetEnvironmentEgressPolicy uses it (EG-37). New sets
	// DefaultEgressPolicyCacheTTL, and zero is a valid TTL. The
	// -egress-policy-cache-ttl flag sets it.
	EgressPolicyCacheTTL time.Duration
	// ListEnvironmentsAtespaces, when set, are the only atespaces
	// ListEnvironments reads; a request for another is PermissionDenied,
	// before any other check and any read of the control plane. Empty means
	// any atespace the access policy lets ate-env-api read. DefaultAtespace
	// is not implied: list it to serve requests that name no atespace. The
	// -list-environments-atespaces flag sets it.
	ListEnvironmentsAtespaces []string
	// PortProxyAtespaces, when set, are the only atespaces whose
	// environments the port proxy forwards to. MintPortCapability refuses
	// another (CA-72). Empty means any atespace. The -port-proxy-atespaces
	// flag sets it.
	PortProxyAtespaces []string
	// PortCapabilityKeys sign the capabilities of MintPortCapability. Nil,
	// the default, refuses the RPC (CA-68). The -port-capability-key-file
	// flag sets it.
	PortCapabilityKeys *PortCapabilityKeys
	// RouterTLS, when set, is the client TLS configuration for the router's
	// listeners (see internal/routertls); nil dials them in plaintext.
	RouterTLS *tls.Config
	// RouterIdentity is the SPIFFE ID of the certificate RouterTLS presents,
	// named in the error when the router rejects it.
	RouterIdentity string

	// RouterPoolSize, when positive, reuses a striped pool of persistent
	// round_robin gRPC connections to the atenet router instead of opening and
	// closing a connection on every guest RPC (0 opens one connection per call).
	RouterPoolSize int
	// ReactiveWake, when true, skips the pre-flight ensureAwake probe for
	// environments cached as awake since creation or suspend. On a fast-path
	// Unavailable, the cache entry is evicted and a bounded actor-state check
	// runs: CRASHED fails at once with FailedPrecondition (and the
	// StartFailureCrashed trailer), DELETING fails at once with NotFound,
	// idempotent calls and StartProcess to a guest that advertised
	// start-request-id otherwise wake and retry, and SignalProcess and
	// StartProcess to an older guest return Unavailable without replaying.
	ReactiveWake bool
	// StreamOutputResume, when true, reopens a broken StreamProcessOutput guest
	// stream server-side after at least one message has been forwarded
	// (RS-33..36, RS-43..44), waking through guestSession and resuming from
	// request offset + forwarded bytes (saturating at math.MaxInt64). Off by
	// default so resuming SDKs keep a single retry budget and per-reopen caller
	// authz stays intact.
	StreamOutputResume bool

	// Metrics, when set, receives the create_to_ready and wake_wait
	// observations, counts deadline and snapshot delete failures,
	// derived-template quota refusals, template GC deletes and failures, and
	// tolerated template last-use write failures, and tracks the atespaces
	// ate_env_api_environments reports (see EnvironmentCounts). Nil records
	// nothing.
	Metrics *telemetry.Metrics

	routerPoolMu  sync.Mutex
	routerClosed  bool
	routerConns   []*grpc.ClientConn
	routerConnSeq atomic.Uint64
	awakeEnvs     *boundedAwakeCache

	readyMu   sync.Mutex
	pending   map[string]pendingCreate // atespace/id -> creation start, until the guest first answers
	atespaces map[string]bool          // atespaces environments were created in, for EnvironmentCounts

	// imageTemplates serializes the recreate of a failed derived template
	// with the creates that use it.
	imageTemplates imageTemplateLocks
	// templateCounts caches derived-template counts per atespace for
	// DerivedTemplatesPerAtespace.
	templateCounts templateCountCache
	// warmSlots are the WarmImage probe slots per worker selector; see
	// WarmMaxProbesPerNode.
	warmSlots warmSlotRegistry
	// forkOps coalesces concurrent ForkEnvironment suspend/tag preparations
	// on the same source environment (#69).
	forkOps forkCoalescer
	// forkRecords bounds and drains detached ephemeral fork-* snapshot store
	// writes (SN-7).
	forkRecords forkRecordPool
	// snapshotSweepSpaceCursor and snapshotSweepTick rotate atespaces and
	// shuffle due candidates across SweepSnapshots passes so backlogs and
	// stalled RPCs do not starve later items (SN-16).
	snapshotSweepSpaceCursor atomic.Uint64
	snapshotSweepTick        atomic.Uint64
	// now returns the wall clock for template GC and snapshot store timestamps
	// written to or compared against shared objects (records, epoch, template
	// create_time). Local elapsed-time deadlines and timers always use
	// time.Now.
	now func() time.Time
}

// New creates a new Server.
func New(client *ate.Client, routerAddr, hostSuffix string) *Server {
	if hostSuffix == "" {
		hostSuffix = ate.DefaultHostSuffix
	}
	routerAddr = strings.TrimPrefix(routerAddr, "http://")
	routerAddr = strings.TrimPrefix(routerAddr, "https://")
	return &Server{
		client:               client,
		routerAddr:           routerAddr,
		hostSuffix:           hostSuffix,
		WakeBudget:           DefaultWakeBudget,
		WakeRunningBudget:    DefaultWakeRunningBudget,
		ProbeRunningBudget:   DefaultProbeRunningBudget,
		EgressPolicyCacheTTL: DefaultEgressPolicyCacheTTL,
		awakeEnvs:            newBoundedAwakeCache(defaultAwakeCapacity, defaultAwakeTTL),
		now:                  time.Now,
	}
}

// Close releases any pooled router connections held by the server, rejects
// subsequent guest sessions with Unavailable, and drains in-flight detached
// fork-tag snapshot store writes for up to forkRecordDrainTimeout before
// canceling them.
func (s *Server) Close() {
	s.routerPoolMu.Lock()
	s.routerClosed = true
	conns := s.routerConns
	s.routerConns = nil
	s.routerPoolMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	s.forkRecords.close()
}

func (s *Server) isRouterClosed() bool {
	s.routerPoolMu.Lock()
	closed := s.routerClosed
	s.routerPoolMu.Unlock()
	return closed
}

// ============================================================================
// --- ENVIRONMENT SERVICE ---
// ============================================================================

// CreateEnvironment registers and starts a new environment.
//
// Defaults: id is required. The template name defaults to DefaultTemplate.
// The atespace is the request's atespace, else template.atespace, else
// DefaultAtespace, and that one atespace is used both to resolve the template
// and to create the actor; a template.atespace that differs from a non-empty
// request atespace is ignored.
//
// When rootfs_image is set, the template acts as the base and the environment is
// created from a template derived from it, named
// "<base>-<first 12 hex digits of the image digest>" in the same atespace.
// The derived template keeps the base's settings, runs the rootfs image as
// the container image and mounts the base's guest as a read-only image volume,
// so the image runs unmodified (see ensureImageTemplate and
// DeriveImageTemplate). It is created on first use and reused by later
// creates on the same image (created again when its golden snapshot build
// failed long enough ago and no actor or non-golden tag uses it; see
// recreateFailedImageTemplate), and the response reports it in
// Environment.template. When rootfs_image is empty the template is used as is.
//
// With labels or time_to_live, the actor is created first, then its object in
// the store, with the uid of the actor, its labels, and/or its deadline (the
// create time of the actor plus time_to_live; decision EM-E). When that write
// fails, the actor is deleted, with its uid as the precondition, and the create
// fails. A create with neither labels nor time_to_live writes no environment
// object (EM-3), and makes no call to Kubernetes when TemplateGCIdle is zero
// unless Store is set and the derived template's golden snapshot is pending or
// failed (in which case it coordinates via ate-env-recreate.<atespace>.<name>,
// AE-5, coalesced per replica).
//
// When TemplateGCIdle is positive, a create with rootfs_image, a direct
// template name, or a template resolved from source_snapshot that is present
// in TemplateStore's informer checks and refreshes the template's last-use
// record before CreateActor, waits up to templateRecreateTimeout outside the
// template lock on a fresh gc=deleting mark or delete_time (for
// source_snapshot, a template already carrying delete_time is refused at once
// with FailedPrecondition before this check), refuses a same-uid gc=failed
// mark at once with FailedPrecondition, and caps the time from the record
// check to CreateActor at 10 minutes (TG-10, TG-11, TG-14, TG-18 to TG-22,
// TG-44, TG-45; pending or failed derived templates with Store set also apply
// the 60 s AE-5 reader fence). An untracked direct template name makes no
// Kubernetes or GetActorTemplate call when TemplateGCIdle is positive, and
// still keeps the 10-minute cap from its informer check to CreateActor. With
// TemplateGCIdle zero and Store set, a direct template name (or template
// resolved from source_snapshot) matching a derived template whose golden
// snapshot is pending or failed also coordinates via the AE-5 guard.
//
// Errors: InvalidArgument for a missing id, a negative time_to_live, labels
// outside the limits (more than 32, or a key/value outside length or encoding
// limits), a rootfs image not pinned by digest, a
// derived name that is too long or not a valid resource name, an atespace that
// is not a valid resource name (with rootfs_image and TemplateGCIdle
// positive), or a base that
// cannot be derived from (no containers, unpinned guest image, or a command
// that cannot be re-rooted under the guest volume). FailedPrecondition when
// the base template does not exist in the atespace, when the derived name
// is already held by a template running a different image, or when
// time_to_live or labels are set on a server that runs without the store
// (nothing is created). ResourceExhausted (with no ate-env-start-failure
// trailer, nothing created) when DerivedTemplatesPerAtespace is positive,
// rootfs_image needs a new derived template, and the atespace already holds at
// least that many derived templates without delete_time.
// InvalidArgument for an egress_policy that Substrate would refuse (nothing
// is created). When the egress policy is not written, the code of that
// write, after the environment was deleted again; Internal when the delete
// fails too, or when the control plane returned the actor with no uid, and
// the environment then exists with no policy.
// Unavailable when the derived template still has delete_time set (or, with
// TemplateGCIdle positive, a fresh gc=deleting mark) or another replica holds
// the cross-replica recreate guard after templateRecreateTimeout (no actor is
// created), when acquiring or reading the cross-replica recreate guard fails
// (including reader-table overflow or CAS contention), when a required template
// record write fails on a missing, other-uid, marked, or older-than-T/4 record
// (or a post-conflict re-read fails, the template record is invalid, or the
// store is unsynced), or when the
// labels or deadline were not written and the environment was deleted again.
// With TemplateGCIdle positive, FailedPrecondition also covers a same-uid
// gc=failed record and a tracked direct template that is gone (and with Store
// set and TemplateGCIdle zero, a missing derived-name direct template when no
// cross-replica recreate is active).
// DeadlineExceeded or Canceled when the request ends while a recreate or
// delete wait for its derived template runs, and DeadlineExceeded when the
// 10-minute cap from the template record check to CreateActor (TG-22) or the
// 60-second cross-replica recreate reader fence (AE-5) expires.
// Internal when TemplateGCIdle is misconfigured or a template lacks a uid.
// With source_snapshot (SN-2), InvalidArgument when combined with template or
// rootfs_image or when source_snapshot or atespace is not a DNS label;
// NotFound when the snapshot does not exist, is a golden tag, or has a scope
// other than TAG_SCOPE_ATESPACE; FailedPrecondition when the snapshot is
// pending or deleting, or when no ActorTemplate in atespace matches its
// template UID or the matching template has delete_time set; Unavailable when
// SnapshotStore is set and has not synced, holds an unreadable record for the
// snapshot, or holds a deleting record while the tag has no UID.
// Other control plane failures are mapped by toGRPCError.
func (s *Server) CreateEnvironment(ctx context.Context, req *ateenvv1alpha.CreateEnvironmentRequest) (resp *ateenvv1alpha.CreateEnvironmentResponse, retErr error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	ttl, err := timeToLive(req.GetTimeToLive())
	if err != nil {
		return nil, err
	}
	if err := validateLabels("labels", req.GetLabels()); err != nil {
		return nil, err
	}
	sourceSnap := req.GetSourceSnapshot()
	if sourceSnap != "" {
		if req.GetTemplate() != nil {
			return nil, status.Error(codes.InvalidArgument, "source_snapshot and template are exclusive")
		}
		if req.GetRootfsImage() != "" {
			return nil, status.Error(codes.InvalidArgument, "source_snapshot and rootfs_image are exclusive")
		}
		if err := validateSnapshotDNSLabel("source_snapshot", sourceSnap); err != nil {
			return nil, err
		}
		if _, err := resolveSnapshotAtespace(req.GetAtespace()); err != nil {
			return nil, err
		}
	}
	if ttl > 0 && s.Store == nil {
		// Never accept and drop: the caller would wait for a delete that
		// does not come.
		return nil, errStoreOff("time_to_live", FeatureTimeToLive)
	}
	if len(req.GetLabels()) > 0 && s.Store == nil {
		return nil, errStoreOff("labels", FeatureLabels)
	}
	if err := checkEgressPolicy(req.GetEgressPolicy()); err != nil {
		return nil, err
	}
	var start time.Time
	if s.Metrics != nil {
		start = requestedAt(ctx, time.Now())
	}
	templateName, atespace := templateDefaults(req.GetTemplate(), req.GetAtespace())
	setSpanEnvAttributes(ctx, atespace, req.GetId())
	if sourceSnap == "" {
		setSpanTemplateAttributes(ctx, atespace, templateName)
	}
	if s.Metrics != nil {
		defer func() {
			if retErr != nil {
				s.Metrics.ObserveCreateToReady(atespace, telemetry.ReadyStatusError, time.Since(start))
				return
			}
			s.trackCreate(atespace, req.GetId(), start)
		}()
	}

	var (
		checkedAt      time.Time
		readerDeadline time.Time
	)
	if image := req.GetRootfsImage(); image != "" {
		name, _, release, checked, readerDL, err := s.ensureImageTemplate(ctx, atespace, templateName, image, true)
		if err != nil {
			return nil, err
		}
		defer release()
		templateName = name
		checkedAt = checked
		readerDeadline = readerDL
	} else {
		var snapUID string
		if sourceSnap != "" {
			snapTag, tmpl, err := s.resolveReadySnapshot(ctx, atespace, sourceSnap)
			if err != nil {
				return nil, err
			}
			snapUID = snapTag.GetMetadata().GetUid()
			templateName = tmpl.GetMetadata().GetName()
			setSpanTemplateAttributes(ctx, atespace, templateName)
		}
		release, checked, readerDL, err := s.useDirectTemplate(ctx, atespace, templateName, true)
		if err != nil {
			return nil, err
		}
		defer release()
		if sourceSnap != "" {
			// Re-check the informer after useDirectTemplate in case the
			// snapshot was marked deleting (or recreated and marked deleting)
			// while waiting on a template lock or GC mark.
			if err := s.recheckSnapshotNotDeleting(ctx, atespace, sourceSnap, snapUID); err != nil {
				return nil, err
			}
		}
		checkedAt = checked
		readerDeadline = readerDL
	}

	opts := ate.CreateOptions{
		ID:             req.GetId(),
		Template:       templateName,
		Atespace:       atespace,
		WorkerSelector: req.GetWorkerSelector(),
		SourceTag:      sourceSnap,
	}
	actor, err := s.createActorWithCap(ctx, opts, checkedAt, readerDeadline)
	if err != nil {
		return nil, err
	}
	setSpanActorAttributes(ctx, actor)
	if s.ReactiveWake && s.awakeEnvs != nil {
		s.awakeEnvs.Remove(atespace + "/" + req.GetId())
	}

	env := &ateenvv1alpha.Environment{
		Id:       req.GetId(),
		Atespace: atespace,
		Template: &ateenvv1alpha.Template{
			Name:     templateName,
			Atespace: atespace,
		},
		Status:         ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED,
		WorkerSelector: req.GetWorkerSelector(),
		CreateTime:     actor.GetMetadata().GetCreateTime(),
	}
	// The policy goes first: a failed metadata write below deletes the
	// actor, and Substrate deletes its policy with it.
	// A request's policy replaces the server's default and is never merged
	// with it, also when it has no rules (EG-21).
	// Skip CreateActorEgressPolicy when the resolved policy has no rules:
	// Substrate denies all egress when an actor has no policy row (and
	// golden-snapshot restores do not inherit golden_egress_policy, EG-E),
	// and GetEnvironmentEgressPolicy returns an empty deny-all policy for
	// existing actors with no stored row.
	p := req.GetEgressPolicy()
	serverDefault := p == nil
	if serverDefault {
		p = s.DefaultEgressPolicy
	}
	if p != nil && len(p.GetRules()) > 0 {
		if err := s.writeCreateEgressPolicy(ctx, atespace, actor, p, serverDefault); err != nil {
			return nil, err
		}
	}
	if ttl > 0 || len(req.GetLabels()) > 0 {
		written, err := s.writeCreateMetadata(ctx, atespace, actor, ttl, req.GetLabels())
		if err != nil {
			return nil, err
		}
		// What this call wrote: the informer can be behind it (EM-D).
		attachRecord(env, written)
	}
	return &ateenvv1alpha.CreateEnvironmentResponse{Environment: env}, nil
}

// templateDefaults resolves a request's base template name and atespace the
// way CreateEnvironment does: the template name defaults to DefaultTemplate,
// the atespace to the template's, then to DefaultAtespace.
func templateDefaults(tmpl *ateenvv1alpha.Template, atespace string) (name, space string) {
	name = tmpl.GetName()
	if name == "" {
		name = DefaultTemplate
	}
	space = atespace
	if space == "" {
		space = tmpl.GetAtespace()
	}
	if space == "" {
		space = DefaultAtespace
	}
	return name, space
}

// GetImageStatus reports the template derived for a rootfs image and the
// state of its golden snapshot, without creating anything.
func (s *Server) GetImageStatus(ctx context.Context, req *ateenvv1alpha.GetImageStatusRequest) (*ateenvv1alpha.ImageStatus, error) {
	base, atespace := templateDefaults(req.GetTemplate(), req.GetAtespace())
	setSpanTemplateAttributes(ctx, atespace, base)
	name, err := ate.ImageTemplateName(base, req.GetRootfsImage())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	setSpanTemplateAttributes(ctx, atespace, name)
	tmpl, err := s.client.GetActorTemplate(ctx, atespace, name)
	if err != nil && !errors.Is(err, ate.ErrNotFound) {
		return nil, toGRPCError(err)
	}
	// The same conflict a create reports: a template under the derived name
	// that runs another image is not this image's template.
	if got := firstContainerImage(tmpl); tmpl != nil && !sameImageDigest(got, req.GetRootfsImage()) {
		return nil, status.Errorf(codes.FailedPrecondition,
			"actor template %q exists but runs %q, not %q; delete it or use another base template", name, got, req.GetRootfsImage())
	}
	return imageStatus(req.GetRootfsImage(), atespace, name, tmpl), nil
}

// EnsureImageTemplate creates the template derived for a rootfs image when
// it is missing, which starts its golden snapshot bake, and reports it. It
// takes the same path a create does, so it waits for a template with
// delete_time set, recreates a template whose bake failed, enforces
// DerivedTemplatesPerAtespace on a missing template (ResourceExhausted with no
// ate-env-start-failure trailer when at or above the limit), and (when
// TemplateGCIdle is positive) checks and refreshes the template record under
// the same rules, without creating an actor.
func (s *Server) EnsureImageTemplate(ctx context.Context, req *ateenvv1alpha.EnsureImageTemplateRequest) (*ateenvv1alpha.ImageStatus, error) {
	base, atespace := templateDefaults(req.GetTemplate(), req.GetAtespace())
	setSpanTemplateAttributes(ctx, atespace, base)
	name, tmpl, release, _, _, err := s.ensureImageTemplate(ctx, atespace, base, req.GetRootfsImage(), false)
	if err != nil {
		return nil, err
	}
	release()
	return imageStatus(req.GetRootfsImage(), atespace, name, tmpl), nil
}

// imageStatus is the ImageStatus for the derived template tmpl, nil when it
// does not exist. The golden state follows Substrate's
// golden_snapshot_status: a tag means READY, an error message FAILED, a
// template with neither is still baking, and a template whose golden
// snapshots are disabled reports NONE, because none will come.
func imageStatus(image, atespace, name string, tmpl *ateapipb.ActorTemplate) *ateenvv1alpha.ImageStatus {
	out := &ateenvv1alpha.ImageStatus{
		RootfsImage: image,
		Template:    &ateenvv1alpha.Template{Name: name, Atespace: atespace},
		Golden:      ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_NONE,
	}
	if tmpl == nil {
		return out
	}
	out.TemplateExists = true
	if tmpl.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() == ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
		return out
	}
	golden := tmpl.GetStatus().GetGoldenSnapshotStatus()
	switch {
	case golden.GetErrorMessage() != "":
		out.Golden = ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_FAILED
		out.GoldenError = golden.GetErrorMessage()
	case golden.GetGoldenTag().GetName() != "":
		out.Golden = ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_READY
		out.GoldenTag = golden.GetGoldenTag().GetName()
	default:
		out.Golden = ateenvv1alpha.GoldenSnapshotState_GOLDEN_SNAPSHOT_STATE_PENDING
	}
	return out
}

// ensureImageTemplate returns the name of the ActorTemplate that runs image
// on top of base, creating it from base on first use. The derived template
// lives in the environment's atespace, next to base. It never returns a
// template with delete_time set (TG-8): it drops the lock, waits up to
// templateRecreateTimeout for the template to disappear or be replaced, and
// returns Unavailable naming the template if it stays. When TemplateGCIdle is
// positive, it also checks the template record before and after taking the
// read lock, obeys gc=deleting and gc=failed marks, refreshes last_used once
// the template settles, and returns checkedAt (bounding the record check by
// templateUseCap when capCreate is true). For a newly created template,
// CreateActorTemplate runs before the record write because the record stores
// the template's uid; a failed record write leaves that shared template in
// place and returns Unavailable so no actor is created. The caller must call
// release once its actor is created: until then, this process does not
// delete the template (see recreateFailedImageTemplate).
func (s *Server) ensureImageTemplate(ctx context.Context, atespace, base, image string, capCreate bool) (name string, tmpl *ateapipb.ActorTemplate, release func(), checkedAt time.Time, readerDeadline time.Time, err error) {
	name, err = ate.ImageTemplateName(base, image)
	if err != nil {
		return "", nil, nil, time.Time{}, time.Time{}, status.Error(codes.InvalidArgument, err.Error())
	}
	// The derived template is the RPC's template from here on, also when a
	// step below fails on it (FS-16): CreateEnvironment, EnsureImageTemplate
	// and WarmImage stamp the base before the call, and GetImageStatus stamps
	// the derived name at the same point.
	setSpanTemplateAttributes(ctx, atespace, name)
	gcCfg, gcOn, err := s.templateGCConfig()
	if err != nil {
		return "", nil, nil, time.Time{}, time.Time{}, err
	}
	var gcPtr *templateGCConfig
	if gcOn || s.Store != nil {
		if err := validateGuardAtespace(atespace); err != nil {
			return "", nil, nil, time.Time{}, time.Time{}, err
		}
	}
	if gcOn {
		if !gcCfg.store.HasSynced() {
			return "", nil, nil, time.Time{}, time.Time{}, errTemplateStoreUnsynced()
		}
		gcPtr = &gcCfg
	}
	lock := s.imageTemplates.get(atespace, name)
	var (
		deleteDeadline time.Time
		lockWaitStart  time.Time
		recreated      bool
		replace        bool
		forceAPIRead   bool
		activeDeleting bool
		seen           templateMarkSnapshot
		rechecks       int
	)
	// Anchor a later delete wait to when this call first blocked on lock.mu,
	// so a caller queued behind a 30 s recreate does not wait a second 30 s.
	waitOrigin := func() time.Time {
		if !lockWaitStart.IsZero() {
			return lockWaitStart
		}
		return time.Now()
	}
	var rLocked, wLocked bool
	unlockR := func() {
		if rLocked {
			rLocked = false
			lock.mu.RUnlock()
		}
	}
	unlockW := func() {
		if wLocked {
			wLocked = false
			lock.mu.Unlock()
		}
	}
	defer func() {
		unlockR()
		unlockW()
	}()
	for {
		if gcOn && !forceAPIRead {
			pre, err := s.preLockTemplateCheck(ctx, gcCfg, atespace, name, image, false, activeDeleting, deleteDeadline, waitOrigin)
			if err != nil {
				return "", nil, nil, time.Time{}, time.Time{}, err
			}
			seen = pre.seen
			deleteDeadline = pre.deadline
			activeDeleting = pre.activeDeleting
			if pre.forceAPIRead {
				forceAPIRead = true
			}
			if pre.waited {
				continue
			}
		}
		if !lock.mu.TryRLock() {
			if lockWaitStart.IsZero() {
				lockWaitStart = time.Now()
			}
			lockCtx, cancelLock := ctx, func() {}
			if activeDeleting {
				if cerr := callerContextErr(ctx); cerr != nil {
					return "", nil, nil, time.Time{}, time.Time{}, cerr
				}
				if !time.Now().Before(deleteDeadline) {
					if cerr := callerContextErr(ctx); cerr != nil {
						return "", nil, nil, time.Time{}, time.Time{}, cerr
					}
					return "", nil, nil, time.Time{}, time.Time{}, errTemplateDeleting(name)
				}
				lockCtx, cancelLock = context.WithDeadline(ctx, deleteDeadline)
			}
			if gcOn {
				recheck, err := lock.lockCheckingMark(lockCtx, lock.mu.TryRLock, gcCfg, atespace, name, seen)
				cancelLock()
				if err != nil {
					if activeDeleting {
						if cerr := callerContextErr(ctx); cerr != nil {
							return "", nil, nil, time.Time{}, time.Time{}, cerr
						}
						return "", nil, nil, time.Time{}, time.Time{}, errTemplateDeleting(name)
					}
					return "", nil, nil, time.Time{}, time.Time{}, err
				}
				if recheck {
					forceAPIRead = false
					continue
				}
			} else {
				err := lock.rlock(lockCtx)
				cancelLock()
				if err != nil {
					if activeDeleting {
						if cerr := callerContextErr(ctx); cerr != nil {
							return "", nil, nil, time.Time{}, time.Time{}, cerr
						}
						return "", nil, nil, time.Time{}, time.Time{}, errTemplateDeleting(name)
					}
					return "", nil, nil, time.Time{}, time.Time{}, err
				}
			}
		}
		rLocked = true
		var preRec templateRecordSnapshot
		if gcOn {
			preRec = snapshotRecord(gcCfg, atespace, name)
		}
		if activeDeleting {
			var found bool
			tmpl, found, err = s.getTemplateBeforeDeadline(ctx, atespace, name, image, deleteDeadline)
			if err != nil {
				unlockR()
				return "", nil, nil, time.Time{}, time.Time{}, err
			}
			activeDeleting = false
			if !found {
				tmpl, err = s.getOrCreateImageTemplate(ctx, atespace, base, name, image, replace)
			}
		} else {
			tmpl, err = s.getOrCreateImageTemplate(ctx, atespace, base, name, image, replace)
		}
		if err != nil {
			unlockR()
			return "", nil, nil, time.Time{}, time.Time{}, err
		}
		if recreated || !lock.recreateDue(tmpl, image, time.Now()) {
			if templateDeleting(tmpl) {
				unlockR()
				deleteDeadline = templateWaitDeadline(deleteDeadline, waitOrigin())
				if gcOn {
					seen = snapshotMark(gcCfg, atespace, name, gcCfg.now())
					seen, err = s.waitForTemplateDeletingGC(ctx, gcCfg, atespace, name, tmpl.GetMetadata().GetUid(), forceAPIRead, seen, deleteDeadline)
					if err != nil {
						return "", nil, nil, time.Time{}, time.Time{}, err
					}
					forceAPIRead = true
				} else if err := s.waitForTemplateDelete(ctx, atespace, name, deleteDeadline); err != nil {
					return "", nil, nil, time.Time{}, time.Time{}, err
				}
				continue
			}
			var (
				relGuard func()
				readerDL time.Time
			)
			// Cross-replica AE-5 guard: when an actor will be created on a
			// derived template whose golden snapshot is failed or still pending
			// and the environment store is configured, register as an active
			// reader before recording template use so Kubernetes outages refuse
			// the create without counting ate_env_api_template_last_use_write_failed_total
			// and another replica cannot delete and recreate the template under
			// this actor.
			if capCreate && s.Store != nil && templateCanFailGolden(tmpl) {
				tmplUID := tmpl.GetMetadata().GetUid()
				if gcOn && tmplUID != "" && informerMarksFailed(gcCfg, atespace, name, tmplUID) {
					unlockR()
					return "", nil, nil, time.Time{}, time.Time{}, errTemplateGCFailed(atespace, name)
				}
				rg, rDL, wait, rerr := s.acquireCrossReplicaReaderUnwind(ctx, lock, atespace, name, tmplUID, unlockR)
				if rerr != nil {
					unlockR()
					if rg != nil {
						rg()
					}
					return "", nil, nil, time.Time{}, time.Time{}, rerr
				}
				if wait {
					unlockR()
					if rg != nil {
						rg()
					}
					deleteDeadline = templateWaitDeadline(deleteDeadline, waitOrigin())
					if werr := s.waitForCrossReplicaRecreate(ctx, atespace, name, deleteDeadline, gcPtr, tmplUID); werr != nil {
						return "", nil, nil, time.Time{}, time.Time{}, werr
					}
					if gcOn {
						forceAPIRead = true
					}
					continue
				}
				relGuard = rg
				readerDL = rDL
			}
			var checkedAt time.Time
			if gcOn {
				res, err := s.recordTemplateUse(ctx, gcCfg, atespace, name, tmpl, preRec, forceAPIRead, capCreate, readerDL)
				if err != nil {
					unlockR()
					if relGuard != nil {
						relGuard()
					}
					return "", nil, nil, time.Time{}, time.Time{}, err
				}
				if res.recheck {
					unlockR()
					if relGuard != nil {
						relGuard()
					}
					rechecks++
					if rechecks > maxTemplateUseRechecks {
						return "", nil, nil, time.Time{}, time.Time{}, status.Errorf(codes.Unavailable, "derived template %q changed repeatedly; try again", name)
					}
					forceAPIRead = true
					continue
				}
				if res.wait {
					unlockR()
					if relGuard != nil {
						relGuard()
					}
					seen = snapshotMark(gcCfg, atespace, name, gcCfg.now())
					deleteDeadline, seen, err = s.waitAfterRecordUse(ctx, gcCfg, atespace, name, tmpl.GetMetadata().GetUid(), res, seen, deleteDeadline, waitOrigin)
					if err != nil {
						return "", nil, nil, time.Time{}, time.Time{}, err
					}
					forceAPIRead = true
					continue
				}
				checkedAt = res.checkedAt
			}
			rLocked = false
			release := lock.mu.RUnlock
			if relGuard != nil {
				release = func() {
					lock.mu.RUnlock()
					relGuard()
				}
			}
			return name, tmpl, release, checkedAt, readerDL, nil
		}
		seenDeleting := templateDeleting(tmpl)
		if seenDeleting {
			deleteDeadline = templateWaitDeadline(deleteDeadline, waitOrigin())
		}
		unlockR()

		var gcState *recreateGC
		if gcOn {
			acq, err := s.acquireRecreateLockGC(ctx, gcCfg, lock, atespace, name, tmpl, forceAPIRead, seenDeleting, deleteDeadline, lockWaitStart)
			seen = acq.seen
			deleteDeadline = acq.deadline
			lockWaitStart = acq.lockWaitStart
			forceAPIRead = acq.forceAPIRead
			if err != nil {
				return "", nil, nil, time.Time{}, time.Time{}, err
			}
			if acq.skipRecreate {
				recreated = true
				continue
			}
			if !acq.locked {
				continue
			}
			gcState = &recreateGC{cfg: gcCfg, expectedUID: tmpl.GetMetadata().GetUid(), seen: acq.seen}
		} else if !lock.mu.TryLock() {
			if lockWaitStart.IsZero() {
				lockWaitStart = time.Now()
			}
			if seenDeleting {
				wres, err := s.waitForTemplate(ctx, lock, atespace, name, deleteDeadline, nil, templateWaitOpts{})
				if err != nil {
					return "", nil, nil, time.Time{}, time.Time{}, err
				}
				if !wres.locked {
					continue
				}
			} else {
				lock.mu.Lock()
			}
		}
		wLocked = true
		var (
			recreateDeadline time.Time
			wait             recreateWait
			waitUID          string
			relWriter        func()
		)
		recreateDeadline, wait, waitUID, relWriter, err = s.recreateFailedImageTemplate(ctx, lock, atespace, base, name, image, deleteDeadline, seenDeleting, gcState)
		unlockW()
		if relWriter != nil {
			relWriter()
		}
		if errors.Is(err, errCrossReplicaRecreateBusy) {
			deleteDeadline = templateWaitDeadline(recreateDeadline, waitOrigin())
			if !recreateDeadline.IsZero() {
				activeDeleting = true
			}
			if werr := s.waitForCrossReplicaRecreate(ctx, atespace, name, deleteDeadline, gcPtr, waitUID); werr != nil {
				return "", nil, nil, time.Time{}, time.Time{}, werr
			}
			if gcOn {
				forceAPIRead = true
			}
			continue
		}
		if errors.Is(err, errRecreateWaitMark) {
			deleteDeadline = templateWaitDeadline(recreateDeadline, waitOrigin())
			wres, werr := s.waitForTemplate(ctx, nil, atespace, name, deleteDeadline, gcPtr, templateWaitOpts{
				initialUID:  waitUID,
				initialSeen: gcState.seen,
			})
			if werr != nil {
				return "", nil, nil, time.Time{}, time.Time{}, werr
			}
			seen = wres.seen
			forceAPIRead = true
			continue
		}
		if err != nil {
			return "", nil, nil, time.Time{}, time.Time{}, err
		}
		recreated = true
		if !recreateDeadline.IsZero() {
			deleteDeadline = recreateDeadline
		}
		if gcOn {
			seen = gcState.seen
			if !deleteDeadline.IsZero() {
				forceAPIRead = true
			}
		}
		if wait != recreateNoWait {
			if wait == recreateWaitReplace {
				replace = true
			}
			deleteDeadline = templateWaitDeadline(deleteDeadline, waitOrigin())
			wres, err := s.waitForTemplate(ctx, nil, atespace, name, deleteDeadline, gcPtr, templateWaitOpts{
				initialUID:       waitUID,
				initialDeleting:  true,
				initialSeen:      seen,
				checkRecordFirst: gcOn,
			})
			if err != nil {
				return "", nil, nil, time.Time{}, time.Time{}, err
			}
			if gcOn {
				seen = wres.seen
				forceAPIRead = true
			}
		}
	}
}

// getOrCreateImageTemplate returns the derived template name, creating it
// from base when it does not exist. A template that runs the same digest
// under another repository path is reused: the digest pins the bytes, and
// datasets list one image under many paths. When replace is true (continuing a
// failed-template recreate after recreateWaitReplace invalidated the quota
// cache), the create branch skips the quota check (TG-5) while still tracking
// the new template in templateCountCache. The returned template may have
// delete_time set; callers must check templateDeleting before using it.
func (s *Server) getOrCreateImageTemplate(ctx context.Context, atespace, base, name, image string, replace bool) (*ateapipb.ActorTemplate, error) {
	existing, err := s.client.GetActorTemplate(ctx, atespace, name)
	switch {
	case err == nil:
		if err := checkImageTemplateDigest(existing, name, image); err != nil {
			return nil, err
		}
		return existing, nil
	case !errors.Is(err, ate.ErrNotFound):
		return nil, toGRPCError(err)
	}
	quota := quotaEnforce
	if replace {
		quota = quotaReplaceTracked
	}
	return s.createImageTemplate(ctx, atespace, base, name, image, quota)
}

func checkImageTemplateDigest(tmpl *ateapipb.ActorTemplate, name, image string) error {
	if got := firstContainerImage(tmpl); !sameImageDigest(got, image) {
		return status.Errorf(codes.FailedPrecondition,
			"actor template %q exists but runs %q, not %q; delete it or use another base template", name, got, image)
	}
	return nil
}

// createImageTemplate derives and creates name from base, returning the
// existing winner (after a digest check) on AlreadyExists. quota controls
// whether the derived-template quota is checked and whether this call brackets
// CreateActorTemplate with beginCreate/finishCreate (see templateQuotaMode).
// The returned template may have delete_time set; callers must check
// templateDeleting before using it.
//
// When TemplateGCIdle is positive, reading base counts as a use of base:
// useDirectTemplate obeys its gc marks and delete_time, refreshes its
// last_used, and holds its read lock until CreateActorTemplate returns, which
// must start within templateUseCap of the record check. A derivation that
// succeeds thus keeps a tracked derived base for another idle period, also
// across replicas (TG-27).
func (s *Server) createImageTemplate(ctx context.Context, atespace, base, name, image string, quota templateQuotaMode) (*ateapipb.ActorTemplate, error) {
	releaseBase, baseCheckedAt, _, err := s.useDirectTemplate(ctx, atespace, base, false)
	if err != nil {
		return nil, err
	}
	defer releaseBase()
	baseTmpl, err := s.client.GetActorTemplate(ctx, atespace, base)
	if err != nil {
		if errors.Is(err, ate.ErrNotFound) {
			return nil, status.Errorf(codes.FailedPrecondition,
				"base actor template %q not found in atespace %q; register it first (ate-env manifest template)", base, atespace)
		}
		return nil, toGRPCError(err)
	}
	derived, err := DeriveImageTemplate(baseTmpl, name, image)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	derived.Metadata.Atespace = atespace
	if quota == quotaEnforce {
		existing, err := s.checkDerivedTemplateQuota(ctx, atespace, name, image)
		if err != nil {
			return nil, err
		}
		if existing != nil {
			return existing, nil
		}
	}
	track := quota != quotaReplaceBracketed && s.DerivedTemplatesPerAtespace > 0
	createCtx := ctx
	var capDeadline time.Time
	if !baseCheckedAt.IsZero() {
		capDeadline = baseCheckedAt.Add(templateUseCap)
		if err := checkTemplateUseCap(ctx, base, capDeadline); err != nil {
			return nil, err
		}
		var cancel context.CancelFunc
		createCtx, cancel = context.WithDeadline(ctx, capDeadline)
		defer cancel()
	}
	created, err := s.createDerivedTemplate(createCtx, atespace, name, derived, track)
	if err == nil {
		return created, nil
	}
	if !errors.Is(err, ate.ErrAlreadyExists) {
		if !capDeadline.IsZero() {
			return nil, mapTemplateUseCapErr(ctx, createCtx.Err(), capDeadline, base, err)
		}
		return nil, toGRPCError(err)
	}
	// A concurrent create won the race. It may have built the template for
	// another digest that shares the first 12 hex digits (the derived name
	// keeps only those), so check the image as for a template that already
	// existed.
	existing, err := s.client.GetActorTemplate(ctx, atespace, name)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if err := checkImageTemplateDigest(existing, name, image); err != nil {
		return nil, err
	}
	return existing, nil
}

func firstContainerImage(t *ateapipb.ActorTemplate) string {
	if len(t.GetContainers()) == 0 {
		return ""
	}
	return t.GetContainers()[0].GetImage()
}

// sameImageDigest reports whether two digest-pinned references name the same
// image, whatever their repository paths. An unpinned reference matches
// nothing.
func sameImageDigest(a, b string) bool {
	da, err := ate.ImageDigest(a)
	if err != nil {
		return false
	}
	db, err := ate.ImageDigest(b)
	if err != nil {
		return false
	}
	return da == db
}

// GetEnvironment retrieves the status and configuration of an existing
// environment. Its expire_time comes from the informer of the store: the
// read makes no call to Kubernetes (decision EM-D).
func (s *Server) GetEnvironment(ctx context.Context, req *ateenvv1alpha.GetEnvironmentRequest) (*ateenvv1alpha.GetEnvironmentResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	atespace := req.GetAtespace()
	if atespace == "" {
		atespace = DefaultAtespace
	}

	setSpanEnvAttributes(ctx, atespace, req.GetId())

	actor, err := s.client.Get(ctx, atespace, req.GetId())
	if err != nil {
		return nil, toGRPCError(err)
	}
	setSpanActorAttributes(ctx, actor)

	return &ateenvv1alpha.GetEnvironmentResponse{
		Environment: s.withMetadata(ActorToEnvironment(actor), actor.GetMetadata().GetUid()),
	}, nil
}

// Page sizes of ListEnvironments: the actors one call reads from Substrate.
const (
	// DefaultListPageSize is what a request with page_size 0 reads.
	DefaultListPageSize = 100
	// MaxListPageSize is Substrate's largest page. A larger page_size reads
	// this many.
	MaxListPageSize = 1000
)

// ListEnvironments returns one page of the environments of one atespace: one
// page of Substrate's actors (or, when label_selector is set, the matching IDs
// from the store informer in ascending ID order per EM-G, each fetched via
// GetActor with missing or UID-mismatched orphans skipped), each converted as
// GetEnvironment does, with a token for the next page (Substrate's opaque token
// without label_selector, or the last ID taken before status filtering with
// label_selector).
//
// The statuses filter applies to the page after the read. A page can thus
// hold fewer environments than page_size, or none, while next_page_token is
// set.
//
// Errors: InvalidArgument for a negative page_size, a status outside
// EnvironmentStatus, a label_selector outside label limits, a non-DNS-label
// page_token with label_selector, or a page_token Substrate refuses.
// FailedPrecondition when label_selector is non-empty and the server runs
// without the environment store. PermissionDenied for an atespace outside
// ListEnvironmentsAtespaces. Other control plane failures are mapped by
// toGRPCError.
func (s *Server) ListEnvironments(ctx context.Context, req *ateenvv1alpha.ListEnvironmentsRequest) (*ateenvv1alpha.ListEnvironmentsResponse, error) {
	atespace := req.GetAtespace()
	if atespace == "" {
		atespace = DefaultAtespace
	}
	setSpanAtespaceAttribute(ctx, atespace)
	if len(s.ListEnvironmentsAtespaces) > 0 && !slices.Contains(s.ListEnvironmentsAtespaces, atespace) {
		return nil, status.Errorf(codes.PermissionDenied, "ListEnvironments does not read atespace %q; -list-environments-atespaces names the atespaces it reads", atespace)
	}
	size := req.GetPageSize()
	switch {
	case size < 0:
		return nil, status.Errorf(codes.InvalidArgument, "page_size %d is negative", size)
	case size == 0:
		size = DefaultListPageSize
	case size > MaxListPageSize:
		size = MaxListPageSize
	}
	keep := make(map[ateenvv1alpha.EnvironmentStatus]bool, len(req.GetStatuses()))
	for _, st := range req.GetStatuses() {
		if _, ok := ateenvv1alpha.EnvironmentStatus_name[int32(st)]; !ok {
			return nil, status.Errorf(codes.InvalidArgument, "status %d is not an EnvironmentStatus", st)
		}
		keep[st] = true
	}
	if err := validateLabels("label_selector", req.GetLabelSelector()); err != nil {
		return nil, err
	}
	if len(req.GetLabelSelector()) > 0 {
		if s.Store == nil {
			return nil, errStoreOff("label_selector", FeatureLabels)
		}
		return s.listEnvironmentsByLabels(ctx, atespace, req.GetLabelSelector(), size, req.GetPageToken(), keep)
	}

	actors, next, err := s.client.ListPage(ctx, atespace, size, req.GetPageToken())
	if err != nil {
		return nil, toGRPCError(err)
	}
	resp := &ateenvv1alpha.ListEnvironmentsResponse{NextPageToken: next}
	for _, actor := range actors {
		env := s.withMetadata(ActorToEnvironment(actor), actor.GetMetadata().GetUid())
		if len(keep) > 0 && !keep[env.GetStatus()] {
			continue
		}
		resp.Environments = append(resp.Environments, env)
	}
	return resp, nil
}

// SuspendEnvironment checkpoints and stops an active environment.
func (s *Server) SuspendEnvironment(ctx context.Context, req *ateenvv1alpha.SuspendEnvironmentRequest) (*ateenvv1alpha.SuspendEnvironmentResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	atespace := req.GetAtespace()
	if atespace == "" {
		atespace = DefaultAtespace
	}

	setSpanEnvAttributes(ctx, atespace, req.GetId())

	var err error
	switch req.GetMode() {
	case ateenvv1alpha.SuspendMode_SUSPEND_MODE_UNSPECIFIED, ateenvv1alpha.SuspendMode_SUSPEND_MODE_DURABLE:
		err = s.client.Suspend(ctx, atespace, req.GetId())
	case ateenvv1alpha.SuspendMode_SUSPEND_MODE_LOCAL:
		err = s.client.SuspendLocal(ctx, atespace, req.GetId())
	default:
		return nil, status.Errorf(codes.InvalidArgument, "mode %d is not a SuspendMode", req.GetMode())
	}
	if err != nil {
		return nil, toGRPCError(err)
	}
	if s.ReactiveWake && s.awakeEnvs != nil {
		s.awakeEnvs.Remove(atespace + "/" + req.GetId())
	}

	return &ateenvv1alpha.SuspendEnvironmentResponse{}, nil
}

// DeleteEnvironment permanently removes an environment and its resources.
func (s *Server) DeleteEnvironment(ctx context.Context, req *ateenvv1alpha.DeleteEnvironmentRequest) (*ateenvv1alpha.DeleteEnvironmentResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	atespace := req.GetAtespace()
	if atespace == "" {
		atespace = DefaultAtespace
	}

	setSpanEnvAttributes(ctx, atespace, req.GetId())

	// The object of the environment, as the store's informer has it before
	// the delete. An environment with no label and no deadline has none, and
	// its delete then makes no call to Kubernetes.
	var record envstore.Record
	var hasRecord bool
	if s.Store != nil {
		var err error
		record, hasRecord, err = s.Store.Get(atespace, req.GetId())
		if err != nil {
			// An object that holds no readable record is not an environment
			// with no object. The delete goes on, because the actor is the
			// truth, and the object stays for the sweep, which deletes and
			// reports it after the grace period.
			log.Printf("apiservice: DeleteEnvironment %s/%s: %v; the orphan sweep removes the object", atespace, req.GetId(), err)
		}
	}

	// A caller's delete names the environment by its id and sends no uid
	// precondition; the deadline sweep, on the same path, sends one.
	if err := s.deleteEnvironment(ctx, atespace, req.GetId(), "", record, hasRecord); err != nil {
		return nil, toGRPCError(err)
	}

	return &ateenvv1alpha.DeleteEnvironmentResponse{}, nil
}

// ============================================================================
// --- PROCESS SERVICE ---
// ============================================================================

// evictOnGuestUnavailable reports whether err is a router or guest Unavailable
// not caused by caller context cancellation or deadline expiry. Under
// ReactiveWake it also removes targetActor from awakeEnvs so neither a cold
// call nor a post-wake retry that hits Unavailable leaves the environment
// cached as awake.
func (s *Server) evictOnGuestUnavailable(ctx context.Context, targetActor string, err error) bool {
	if err == nil || status.Code(err) != codes.Unavailable || ctx.Err() != nil {
		return false
	}
	if s.ReactiveWake && s.awakeEnvs != nil {
		s.awakeEnvs.Remove(targetActor)
	}
	return true
}

func (s *Server) callProcessUnary(ctx context.Context, isIdempotent bool, fn func(ateenvv1alpha.ProcessServiceClient, context.Context, ...grpc.CallOption) (*ateenvv1alpha.Process, error)) (*ateenvv1alpha.Process, error) {
	envID, atespace, err := envFromContext(ctx)
	if err != nil {
		return nil, err
	}
	targetActor := atespace + "/" + envID
	conn, outCtx, closeFn, fastPath, err := s.guestSession(ctx, atespace, envID, false)
	if err != nil {
		return nil, err
	}
	resp, err := fn(ateenvv1alpha.NewProcessServiceClient(conn), outCtx)
	closeFn()
	if s.evictOnGuestUnavailable(ctx, targetActor, err) && fastPath {
		if stateErr := s.fastPathUnavailableStateErr(ctx, atespace, envID, err); stateErr != nil {
			return nil, stateErr
		}
		if isIdempotent {
			conn2, outCtx2, closeFn2, _, werr := s.guestSession(ctx, atespace, envID, true)
			if werr != nil {
				return nil, werr
			}
			defer closeFn2()
			resp, err = fn(ateenvv1alpha.NewProcessServiceClient(conn2), outCtx2)
			s.evictOnGuestUnavailable(ctx, targetActor, err)
			return resp, err
		}
	}
	return resp, err
}

// StartProcess launches a process inside the target environment container.
func (s *Server) StartProcess(ctx context.Context, req *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
	envID, atespace, err := envFromContext(ctx)
	if err != nil {
		return nil, err
	}
	targetActor := atespace + "/" + envID

	conn, outCtx, closeFn, fastPath, err := s.guestSession(ctx, atespace, envID, false)
	if err != nil {
		return nil, err
	}

	reqSend := req
	isIdempotent := false
	if s.ReactiveWake {
		reqSend = proto.Clone(req).(*ateenvv1alpha.StartProcessRequest)
		if s.hasGuestCap(targetActor, guestCapStartRequestID) {
			if reqSend.GetRequestId() == "" {
				reqSend.RequestId = uuid.NewString()
			}
			isIdempotent = true
		} else {
			// Without observed guest support, clear any client-supplied request_id
			// and never treat the call as idempotent, preventing double execution on
			// older guests.
			reqSend.RequestId = ""
		}
	}

	// Retry bounded pre-guest router/control-plane AssignWorker prerequisite
	// errors (WF-19). Substrate v1.0.0 returns this 503/Unavailable before
	// forwarding to the worker when the actor is in SUSPENDING, REVERTING,
	// CRASHED, DELETING, or UNSPECIFIED. Checking that x-ate-env-guest-caps is
	// absent from the response trailers guards against replaying an error that
	// actually came back from a current guest. For a transient state like
	// SUSPENDING, the follow-up guestSession -> ensureAwake waits for the
	// transition and resumes the environment (which can take up to WakeBudget
	// per retry, so up to four wake budgets across the initial call and three
	// retries), while CRASHED and DELETING fail fast per WF-2/WF-15. Scoped
	// to StartProcess here; extending to other guest RPCs is a follow-up.
	const maxStartAssignRetries = 3
	var (
		resp          *ateenvv1alpha.Process
		assignRetries int
	)
	for {
		var trailer metadata.MD
		resp, err = ateenvv1alpha.NewProcessServiceClient(conn).StartProcess(outCtx, reqSend, grpc.Trailer(&trailer))
		closeFn()

		suppressAssignRetry := false
		if s.ReactiveWake {
			evicted := s.evictOnGuestUnavailable(ctx, targetActor, err)
			if evicted && fastPath {
				if stateErr := s.fastPathUnavailableStateErr(ctx, atespace, envID, err); stateErr != nil {
					return nil, stateErr
				}
				if isIdempotent {
					// WF-11: idempotent fast-path call wakes and retries once
					// immediately without backoff.
					fastPath = false
					conn, outCtx, closeFn, _, err = s.guestSession(ctx, atespace, envID, true)
					if err != nil {
						return nil, err
					}
					var replayTrailer metadata.MD
					resp, err = ateenvv1alpha.NewProcessServiceClient(conn).StartProcess(outCtx, reqSend, grpc.Trailer(&replayTrailer))
					closeFn()
					s.evictOnGuestUnavailable(ctx, targetActor, err)
					trailer = replayTrailer
					// Count the WF-11 replay toward the 4-attempt bound if it
					// also hits a pre-guest AssignWorker error.
					if err != nil && isTransientAssignWorkerUnavailable(err, trailer) {
						assignRetries++
					} else {
						return resp, err
					}
				} else if routerActorCrashed(err) {
					// WF-15: on a fast-path non-idempotent call whose actor read
					// failed transiently while the router reported CRASHED,
					// return the original Unavailable without replaying.
					suppressAssignRetry = true
				}
			}
		}

		if err == nil || ctx.Err() != nil || suppressAssignRetry || assignRetries >= maxStartAssignRetries || !isTransientAssignWorkerUnavailable(err, trailer) {
			if assignRetries > 0 {
				log.Printf("StartProcess %s/%s: retried %d time(s) on transient AssignWorker prerequisite error (err=%v)", atespace, envID, assignRetries, err)
			}
			return resp, err
		}

		if waitErr := waitWithContext(ctx, assignWorkerRetryDelay(assignRetries)); waitErr != nil {
			log.Printf("StartProcess %s/%s: canceled during AssignWorker retry backoff after %d retry attempt(s): %v", atespace, envID, assignRetries, waitErr)
			return nil, waitErr
		}
		assignRetries++
		fastPath = false
		// forceWake=true forces a live ensureAwake probe under ReactiveWake
		// (when ReactiveWake is false, guestSession always probes regardless).
		conn, outCtx, closeFn, _, err = s.guestSession(ctx, atespace, envID, true)
		if err != nil {
			log.Printf("StartProcess %s/%s: aborted after %d AssignWorker retry attempt(s): %v", atespace, envID, assignRetries, err)
			return nil, err
		}
	}
}

// GetProcess retrieves the state of a process inside the environment.
func (s *Server) GetProcess(ctx context.Context, req *ateenvv1alpha.GetProcessRequest) (*ateenvv1alpha.Process, error) {
	return s.callProcessUnary(ctx, true, func(c ateenvv1alpha.ProcessServiceClient, outCtx context.Context, opts ...grpc.CallOption) (*ateenvv1alpha.Process, error) {
		return c.GetProcess(outCtx, req, opts...)
	})
}

// SignalProcess delivers a signal to a process inside the environment.
func (s *Server) SignalProcess(ctx context.Context, req *ateenvv1alpha.SignalProcessRequest) (*ateenvv1alpha.Process, error) {
	// SignalProcess is not idempotent and carries no request_id, so a fast-path
	// Unavailable evicts the awake cache, checks whether the actor is CRASHED
	// or DELETING, and otherwise returns Unavailable without replaying.
	return s.callProcessUnary(ctx, false, func(c ateenvv1alpha.ProcessServiceClient, outCtx context.Context, opts ...grpc.CallOption) (*ateenvv1alpha.Process, error) {
		return c.SignalProcess(outCtx, req, opts...)
	})
}

// ResizeProcess updates the window size of a process's pseudo-terminal inside the environment.
func (s *Server) ResizeProcess(ctx context.Context, req *ateenvv1alpha.ResizeProcessRequest) (*ateenvv1alpha.ResizeProcessResponse, error) {
	envID, atespace, err := envFromContext(ctx)
	if err != nil {
		return nil, err
	}
	targetActor := atespace + "/" + envID
	conn, outCtx, closeFn, fastPath, err := s.guestSession(ctx, atespace, envID, false)
	if err != nil {
		return nil, err
	}
	resp, err := ateenvv1alpha.NewProcessServiceClient(conn).ResizeProcess(outCtx, req)
	closeFn()
	if s.evictOnGuestUnavailable(ctx, targetActor, err) && fastPath {
		if stateErr := s.fastPathUnavailableStateErr(ctx, atespace, envID, err); stateErr != nil {
			return nil, stateErr
		}
		conn2, outCtx2, closeFn2, _, werr := s.guestSession(ctx, atespace, envID, true)
		if werr != nil {
			return nil, werr
		}
		defer closeFn2()
		resp, err = ateenvv1alpha.NewProcessServiceClient(conn2).ResizeProcess(outCtx2, req)
		s.evictOnGuestUnavailable(ctx, targetActor, err)
		return resp, err
	}
	return resp, err
}

const maxMidStreamEmptyReopens = 3

func saturatingAddInt64(base, delta int64) int64 {
	if base < 0 {
		base = 0
	}
	if delta <= 0 {
		return base
	}
	if delta > math.MaxInt64-base {
		return math.MaxInt64
	}
	return base + delta
}

// isResumableGuestStreamErr reports whether a guest-leg StreamProcessOutput
// error is resumable per RS-C while the caller context is live.
func isResumableGuestStreamErr(ctx context.Context, err error, trailer metadata.MD) bool {
	if callerContextErr(ctx) != nil {
		return false
	}
	if len(trailer.Get(StartFailureKey)) > 0 {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Aborted, codes.Canceled, codes.Unknown:
		return true
	default:
		return false
	}
}

// StreamProcessOutput streams stdout, stderr and the exit message from a process.
func (s *Server) StreamProcessOutput(req *ateenvv1alpha.StreamProcessOutputRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ProcessOutput]) error {
	ctx := stream.Context()
	envID, atespace, err := envFromContext(ctx)
	if err != nil {
		return err
	}
	targetActor := atespace + "/" + envID
	conn, outCtx, closeFn, fastPath, err := s.guestSession(ctx, atespace, envID, false)
	if err != nil {
		return err
	}
	defer func() { closeFn() }()

	clientStream, err := ateenvv1alpha.NewProcessServiceClient(conn).StreamProcessOutput(outCtx, req)
	if s.evictOnGuestUnavailable(ctx, targetActor, err) && fastPath {
		closeFn()
		closeFn = noopClose
		if stateErr := s.fastPathUnavailableStateErr(ctx, atespace, envID, err); stateErr != nil {
			return stateErr
		}
		conn2, outCtx2, closeFn2, fastPath2, werr := s.guestSession(ctx, atespace, envID, true)
		if werr != nil {
			return werr
		}
		conn, outCtx, closeFn, fastPath = conn2, outCtx2, closeFn2, fastPath2
		clientStream, err = ateenvv1alpha.NewProcessServiceClient(conn).StreamProcessOutput(outCtx, req)
		s.evictOnGuestUnavailable(ctx, targetActor, err)
	}
	if err != nil {
		return err
	}
	// The headers tell the client that the wake and the guest open are done,
	// so its output window can start for a command that prints nothing (RS-37).
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	first := true
	var (
		forwardedAny    bool
		forwardedExit   bool
		forwardedStdout int64
		forwardedStderr int64
		emptyReopens    int
		reopenForwarded bool
		inReopen        bool
	)
	for {
		msg, err := clientStream.Recv()
		if s.evictOnGuestUnavailable(ctx, targetActor, err) && first && fastPath {
			closeFn()
			closeFn = noopClose
			if stateErr := s.fastPathUnavailableStateErr(ctx, atespace, envID, err); stateErr != nil {
				return stateErr
			}
			conn2, outCtx2, closeFn2, fastPath2, werr := s.guestSession(ctx, atespace, envID, true)
			if werr != nil {
				return werr
			}
			conn, outCtx, closeFn, fastPath = conn2, outCtx2, closeFn2, fastPath2
			clientStream, err = ateenvv1alpha.NewProcessServiceClient(conn).StreamProcessOutput(outCtx, req)
			if err != nil {
				s.evictOnGuestUnavailable(ctx, targetActor, err)
				return err
			}
			first = false
			continue
		}
		first = false
		if err != nil {
			isEOF := errors.Is(err, io.EOF)
			if !s.StreamOutputResume || !forwardedAny || forwardedExit {
				if isEOF {
					return nil
				}
				return err
			}
			if isEOF && !req.GetFollow() {
				return nil
			}
			if cerr := callerContextErr(ctx); cerr != nil {
				return cerr
			}
			if !isEOF && !isResumableGuestStreamErr(ctx, err, clientStream.Trailer()) {
				return err
			}
			if inReopen && !reopenForwarded {
				emptyReopens++
				if emptyReopens >= maxMidStreamEmptyReopens {
					if isEOF {
						return nil
					}
					return err
				}
			}
			if berr := waitWithContext(ctx, assignWorkerRetryDelay(emptyReopens)); berr != nil {
				return berr
			}
			if cerr := callerContextErr(ctx); cerr != nil {
				return cerr
			}
			if s.ReactiveWake && s.awakeEnvs != nil {
				s.awakeEnvs.Remove(targetActor)
			}
			closeFn()
			closeFn = noopClose
			conn2, outCtx2, closeFn2, fastPath2, werr := s.guestSession(ctx, atespace, envID, true)
			if werr != nil {
				if cerr := callerContextErr(ctx); cerr != nil {
					return cerr
				}
				return werr
			}
			conn, outCtx, closeFn, fastPath = conn2, outCtx2, closeFn2, fastPath2
			reopenReq := proto.Clone(req).(*ateenvv1alpha.StreamProcessOutputRequest)
			reopenReq.StdoutOffset = saturatingAddInt64(req.GetStdoutOffset(), forwardedStdout)
			reopenReq.StderrOffset = saturatingAddInt64(req.GetStderrOffset(), forwardedStderr)
			clientStream, err = ateenvv1alpha.NewProcessServiceClient(conn).StreamProcessOutput(outCtx, reopenReq)
			if err != nil {
				s.evictOnGuestUnavailable(ctx, targetActor, err)
				if cerr := callerContextErr(ctx); cerr != nil {
					return cerr
				}
				return err
			}
			inReopen = true
			reopenForwarded = false
			continue
		}
		if err := stream.Send(msg); err != nil {
			return err
		}
		forwardedAny = true
		hasProgress := false
		switch out := msg.GetOutput().(type) {
		case *ateenvv1alpha.ProcessOutput_Stdout:
			if len(out.Stdout) > 0 {
				forwardedStdout = saturatingAddInt64(forwardedStdout, int64(len(out.Stdout)))
				hasProgress = true
			}
		case *ateenvv1alpha.ProcessOutput_Stderr:
			if len(out.Stderr) > 0 {
				forwardedStderr = saturatingAddInt64(forwardedStderr, int64(len(out.Stderr)))
				hasProgress = true
			}
		case *ateenvv1alpha.ProcessOutput_Exit:
			forwardedExit = true
			hasProgress = true
		}
		if inReopen && hasProgress {
			reopenForwarded = true
			emptyReopens = 0
		}
	}
}

// WriteProcessInput forwards stdin chunks to a process inside the environment.
func (s *Server) WriteProcessInput(stream grpc.ClientStreamingServer[ateenvv1alpha.WriteProcessInputRequest, ateenvv1alpha.WriteProcessInputResponse]) error {
	// The environment's identity goes on the server span first, so a stream
	// whose first message fails still carries it (FS-16), as WriteFile does.
	ctx := stream.Context()
	envID, atespace, err := envFromContext(ctx)
	if err != nil {
		return err
	}
	targetActor := atespace + "/" + envID
	// Receive the first message before waking the guest, so a request the API
	// rejects (one with unknown fields) does not resume a suspended environment.
	// A client that opens a stream and sends nothing therefore holds no guest
	// connection until it closes.
	req, err := nextMessage(stream)
	if err != nil {
		return err
	}
	conn, outCtx, closeFn, _, err := s.guestSession(ctx, atespace, envID, true)
	if err != nil {
		return err
	}
	defer closeFn()

	clientStream, err := ateenvv1alpha.NewProcessServiceClient(conn).WriteProcessInput(outCtx)
	if err != nil {
		s.evictOnGuestUnavailable(ctx, targetActor, err)
		return err
	}
	for req != nil {
		if err := clientStream.Send(req); err != nil {
			// The guest rejected the stream; surface its status instead of io.EOF.
			if errors.Is(err, io.EOF) {
				_, err = clientStream.CloseAndRecv()
			}
			s.evictOnGuestUnavailable(ctx, targetActor, err)
			return err
		}
		if req, err = nextMessage(stream); err != nil {
			return err
		}
	}

	resp, err := clientStream.CloseAndRecv()
	if err != nil {
		s.evictOnGuestUnavailable(ctx, targetActor, err)
		return err
	}
	return stream.SendAndClose(resp)
}

// ============================================================================
// --- FILESYSTEM SERVICE ---
// ============================================================================

// ReadFile streams file contents from the target environment.
func (s *Server) ReadFile(req *ateenvv1alpha.ReadFileRequest, stream grpc.ServerStreamingServer[ateenvv1alpha.ReadFileResponse]) error {
	ctx := stream.Context()
	envID, atespace, err := envFromContext(ctx)
	if err != nil {
		return err
	}
	targetActor := atespace + "/" + envID
	conn, outCtx, closeFn, fastPath, err := s.guestSession(ctx, atespace, envID, false)
	if err != nil {
		return err
	}
	defer func() { closeFn() }()

	clientStream, err := ateenvv1alpha.NewFileSystemServiceClient(conn).ReadFile(outCtx, req)
	if s.evictOnGuestUnavailable(ctx, targetActor, err) && fastPath {
		closeFn()
		closeFn = noopClose
		if stateErr := s.fastPathUnavailableStateErr(ctx, atespace, envID, err); stateErr != nil {
			return stateErr
		}
		conn2, outCtx2, closeFn2, fastPath2, werr := s.guestSession(ctx, atespace, envID, true)
		if werr != nil {
			return werr
		}
		conn, outCtx, closeFn, fastPath = conn2, outCtx2, closeFn2, fastPath2
		clientStream, err = ateenvv1alpha.NewFileSystemServiceClient(conn).ReadFile(outCtx, req)
		s.evictOnGuestUnavailable(ctx, targetActor, err)
	}
	if err != nil {
		return err
	}

	first := true
	for {
		chunk, err := clientStream.Recv()
		if s.evictOnGuestUnavailable(ctx, targetActor, err) && first && fastPath {
			closeFn()
			closeFn = noopClose
			if stateErr := s.fastPathUnavailableStateErr(ctx, atespace, envID, err); stateErr != nil {
				return stateErr
			}
			conn2, outCtx2, closeFn2, fastPath2, werr := s.guestSession(ctx, atespace, envID, true)
			if werr != nil {
				return werr
			}
			conn, outCtx, closeFn, fastPath = conn2, outCtx2, closeFn2, fastPath2
			clientStream, err = ateenvv1alpha.NewFileSystemServiceClient(conn).ReadFile(outCtx, req)
			if err != nil {
				s.evictOnGuestUnavailable(ctx, targetActor, err)
				return err
			}
			first = false
			continue
		}
		first = false
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(chunk); err != nil {
			return err
		}
	}
}

// WriteFile streams file contents to the target environment.
func (s *Server) WriteFile(stream grpc.ClientStreamingServer[ateenvv1alpha.WriteFileRequest, ateenvv1alpha.WriteFileResponse]) error {
	ctx := stream.Context()
	envID, atespace, err := envFromContext(ctx)
	if err != nil {
		return err
	}
	targetActor := atespace + "/" + envID
	// Receive the first message before waking the guest, as WriteProcessInput
	// does.
	req, err := nextMessage(stream)
	if err != nil {
		return err
	}
	conn, outCtx, closeFn, _, err := s.guestSession(ctx, atespace, envID, true)
	if err != nil {
		return err
	}
	defer closeFn()

	clientStream, err := ateenvv1alpha.NewFileSystemServiceClient(conn).WriteFile(outCtx)
	if err != nil {
		s.evictOnGuestUnavailable(ctx, targetActor, err)
		return err
	}

	for req != nil {
		if err := clientStream.Send(req); err != nil {
			// The guest rejected the stream; surface its status instead of io.EOF.
			if errors.Is(err, io.EOF) {
				_, err = clientStream.CloseAndRecv()
			}
			s.evictOnGuestUnavailable(ctx, targetActor, err)
			return err
		}
		if req, err = nextMessage(stream); err != nil {
			return err
		}
	}

	resp, err := clientStream.CloseAndRecv()
	if err != nil {
		s.evictOnGuestUnavailable(ctx, targetActor, err)
		return err
	}
	return stream.SendAndClose(resp)
}

// ============================================================================
// --- HELPERS ---
// ============================================================================

// envFromContext returns the environment id and atespace of a guest call,
// from its x-env-id and x-env-atespace metadata, and stamps them on the
// call's server span.
func envFromContext(ctx context.Context) (string, string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", "", status.Error(codes.InvalidArgument, "missing environment metadata in request context")
	}
	ids := md.Get("x-env-id")
	if len(ids) == 0 || ids[0] == "" {
		return "", "", status.Error(codes.InvalidArgument, "x-env-id header is required")
	}
	atespaces := md.Get("x-env-atespace")
	atespace := DefaultAtespace
	if len(atespaces) > 0 && atespaces[0] != "" {
		atespace = atespaces[0]
	}
	setSpanEnvAttributes(ctx, atespace, ids[0])
	return ids[0], atespace, nil
}

func (s *Server) dialEphemeralRouterConn(targetActor string) (*grpc.ClientConn, error) {
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(s.routerCredentials()),
		grpc.WithChainUnaryInterceptor(s.routerUnaryInterceptor(targetActor)),
		grpc.WithChainStreamInterceptor(s.routerStreamInterceptor(targetActor)),
	}
	if s.client != nil && s.client.TracingEnabled() {
		dialOpts = append(dialOpts, ate.Options{EnableTracing: true}.TracingDialOptions()...)
	}
	return grpc.NewClient(s.routerAddr, dialOpts...)
}

func noopClose() {}

// pickPooledRouterConn returns the pooled connection for the next guest call,
// and opens the pool on the first call. From the next index of the rotation it
// takes the first connection that is Ready or Idle: an Idle connection dials
// on its first call, so the rotation warms the pool. Without one it takes a
// Connecting connection, and otherwise the one at the rotation index. A
// connection in TransientFailure fails a call at once until its own backoff
// (up to about 120 s) ends, and it reconnects without a call.
func (s *Server) pickPooledRouterConn() (*grpc.ClientConn, error) {
	s.routerPoolMu.Lock()
	if s.routerClosed {
		s.routerPoolMu.Unlock()
		return nil, status.Error(codes.Unavailable, "server is closed")
	}
	if len(s.routerConns) == 0 {
		dialOpts := []grpc.DialOption{
			grpc.WithTransportCredentials(s.routerCredentials()),
			grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
			grpc.WithChainUnaryInterceptor(s.routerUnaryInterceptor("")),
			grpc.WithChainStreamInterceptor(s.routerStreamInterceptor("")),
		}
		if s.client != nil && s.client.TracingEnabled() {
			dialOpts = append(dialOpts, ate.Options{EnableTracing: true}.TracingDialOptions()...)
		}
		target := s.routerAddr
		if !strings.Contains(target, "://") {
			target = "dns:///" + target
		}
		conns := make([]*grpc.ClientConn, 0, s.RouterPoolSize)
		for range s.RouterPoolSize {
			c, err := grpc.NewClient(target, dialOpts...)
			if err != nil {
				for _, prev := range conns {
					_ = prev.Close()
				}
				s.routerPoolMu.Unlock()
				return nil, status.Errorf(codes.Internal, "dialing pooled guest router %s: %v", target, err)
			}
			conns = append(conns, c)
		}
		s.routerConns = conns
	}
	conns := s.routerConns
	s.routerPoolMu.Unlock()
	n := uint64(len(conns))
	start := (s.routerConnSeq.Add(1) - 1) % n
	var connecting *grpc.ClientConn
	for i := range n {
		c := conns[(start+i)%n]
		switch c.GetState() {
		case connectivity.Ready, connectivity.Idle:
			return c, nil
		case connectivity.Connecting:
			if connecting == nil {
				connecting = c
			}
		}
	}
	if connecting != nil {
		return connecting, nil
	}
	return conns[start], nil
}

// guestSession prepares a router gRPC connection and outgoing context for an
// environment's guest, and waits within WakeBudget for the guest to answer
// unless ReactiveWake is enabled, forceWake is false, and the environment is
// cached as awake (fastPath == true). The returned closeFn is always non-nil
// (a no-op on error or when pooled).
//
// Calls on the returned connection take ctx for its deadline, cancellation, and
// trace span (plus targetActorCtxKey when pooled): routerUnaryInterceptor and
// routerStreamInterceptor are the only writers of ate-target-actor, and no
// incoming caller metadata is forwarded. Forwarding caller metadata once sent
// ate-target-actor twice, which the Substrate router rejects
// (agent-substrate/substrate#2308 answers duplicate ate-target-actor headers
// with "invalid actor reference"), and it would let a client pass routing
// headers through the proxy. Nothing in the guest reads caller metadata.
func (s *Server) guestSession(ctx context.Context, atespace, id string, forceWake bool) (*grpc.ClientConn, context.Context, func(), bool, error) {
	if atespace == "" {
		atespace = DefaultAtespace
	}
	targetActor := atespace + "/" + id
	conn, outCtx, closeFn, err := s.routerConn(ctx, atespace, id)
	if err != nil {
		return nil, nil, noopClose, false, err
	}

	var wakeGen uint64
	if s.ReactiveWake && s.awakeEnvs != nil {
		if !forceWake && s.awakeEnvs.Contains(targetActor) {
			return conn, outCtx, closeFn, true, nil
		}
		wakeGen = s.awakeEnvs.Generation(targetActor)
	}
	if err := s.ensureAwake(outCtx, conn, atespace, id); err != nil {
		if s.ReactiveWake && s.awakeEnvs != nil {
			s.awakeEnvs.Remove(targetActor)
		}
		closeFn()
		return nil, nil, noopClose, false, err
	}
	if s.ReactiveWake && s.awakeEnvs != nil {
		s.awakeEnvs.AddIfGen(targetActor, wakeGen)
	}
	return conn, outCtx, closeFn, false, nil
}

// routerConn prepares a router gRPC connection and outgoing context for the
// guest of atespace/id, without a wake: guestSession adds the wake, and the
// wait of SetEnvironmentEgressPolicy and ProbeEnvironment call it directly so
// that their probes do not resume an environment. The returned closeFn is
// always non-nil (a no-op on error or when pooled).
func (s *Server) routerConn(ctx context.Context, atespace, id string) (*grpc.ClientConn, context.Context, func(), error) {
	if s.routerAddr == "" {
		return nil, nil, noopClose, status.Error(codes.FailedPrecondition, "router address not configured for guest operations")
	}
	targetActor := atespace + "/" + id
	if s.RouterPoolSize > 0 {
		conn, err := s.pickPooledRouterConn()
		if err != nil {
			return nil, nil, noopClose, err
		}
		return conn, context.WithValue(ctx, targetActorCtxKey{}, targetActor), noopClose, nil
	}
	if s.isRouterClosed() {
		return nil, nil, noopClose, status.Error(codes.Unavailable, "server is closed")
	}
	conn, err := s.dialEphemeralRouterConn(targetActor)
	if err != nil {
		return nil, nil, noopClose, status.Errorf(codes.Internal, "dialing guest router for %s: %v", targetActor, err)
	}
	return conn, ctx, func() { _ = conn.Close() }, nil
}

// routerCredentials are the transport credentials for the router: TLS with
// the pod identity certificate when RouterTLS is set, else plaintext.
func (s *Server) routerCredentials() credentials.TransportCredentials {
	if s.RouterTLS != nil {
		return routertls.TransportCredentials(s.RouterTLS)
	}
	return insecure.NewCredentials()
}

// ActorToEnvironment converts an ateapipb Actor to an ateenvv1alpha Environment.
func ActorToEnvironment(actor *ateapipb.Actor) *ateenvv1alpha.Environment {
	if actor == nil {
		return nil
	}
	templateName := ""
	templateAtespace := ""
	if tmpl := actor.GetActorTemplate(); tmpl != nil {
		templateName = tmpl.GetName()
		templateAtespace = tmpl.GetAtespace()
	}
	return &ateenvv1alpha.Environment{
		Id:       actor.GetMetadata().GetName(),
		Atespace: actor.GetMetadata().GetAtespace(),
		Template: &ateenvv1alpha.Template{
			Name:     templateName,
			Atespace: templateAtespace,
		},
		Status:         ActorStatusToEnvStatus(actor.GetStatus()),
		Node:           actorNode(actor.GetStatus()),
		WorkerSelector: actor.GetWorkerSelector().GetMatchLabels(),
		CreateTime:     actor.GetMetadata().GetCreateTime(),
		CrashReason:    actorCrashReason(actor.GetStatus()),
	}
}

// actorCrashReason returns Substrate's crash message when st is CRASHED and
// empty in all other states (AE-20). ate-env-api forwards status.crash.message
// verbatim and relies on Substrate (newActorCrash) to enforce valid UTF-8 and
// the 4,096-byte bound.
func actorCrashReason(st *ateapipb.ActorStatus) string {
	if st.GetState() == ateapipb.ActorState_ACTOR_STATE_CRASHED {
		return st.GetCrash().GetMessage()
	}
	return ""
}

// actorNode is the node an actor is on: the one hosting its worker, or its
// local snapshot while it is suspended (assigned_node), which the worker
// assignment confirms while it runs. Empty before the first placement and
// after a detach.
func actorNode(st *ateapipb.ActorStatus) string {
	if node := st.GetAssignedNode(); node != "" {
		return node
	}
	return st.GetWorkerAssignment().GetNodeName()
}

// ActorStatusToEnvStatus maps an ateapipb ActorStatus to an ateenvv1alpha EnvironmentStatus.
func ActorStatusToEnvStatus(st *ateapipb.ActorStatus) ateenvv1alpha.EnvironmentStatus {
	if st == nil {
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED
	}
	switch st.GetState() {
	case ateapipb.ActorState_ACTOR_STATE_RESUMING:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RESUMING
	case ateapipb.ActorState_ACTOR_STATE_RUNNING:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_RUNNING
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDING:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDING
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
		// Since substrate#2620 a paused actor is SUSPENDED too; Substrate has
		// no PAUSED or PAUSING state. The latest snapshot tells the two
		// apart: a local suspend (SUSPEND_MODE_LOCAL) leaves it on a node
		// with its upload pending, and the actor resumes on that node only.
		// Once the upload lands the environment is SUSPENDED like any other.
		// ENVIRONMENT_STATUS_PAUSING is never produced: Substrate reports
		// SUSPENDING for both modes.
		if localOnly(latestSnapshot(st)) {
			return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_PAUSED
		}
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_SUSPENDED
	case ateapipb.ActorState_ACTOR_STATE_CRASHED:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_CRASHED
	case ateapipb.ActorState_ACTOR_STATE_DELETING:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_DELETING
	default:
		return ateenvv1alpha.EnvironmentStatus_ENVIRONMENT_STATUS_UNSPECIFIED
	}
}

// latestSnapshot returns the actor's snapshot with the highest generation, or
// nil when it has none.
func latestSnapshot(st *ateapipb.ActorStatus) *ateapipb.Snapshot {
	var latest *ateapipb.Snapshot
	for _, snap := range st.GetSnapshots() {
		if latest == nil || snap.GetGeneration() > latest.GetGeneration() {
			latest = snap
		}
	}
	return latest
}

// localOnly reports whether snap exists on a node and not yet in object
// storage: what a local suspend leaves until its background upload lands.
func localOnly(snap *ateapipb.Snapshot) bool {
	return snap.GetLocality() != "" &&
		snap.GetDurableSnapshot().GetState() != ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
}

func toGRPCError(err error) error {
	if err == nil {
		return nil
	}
	if s, ok := status.FromError(err); ok && s.Code() != codes.Unknown {
		return err
	}
	switch {
	case errors.Is(err, ate.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	default:
		return status.Errorf(codes.Internal, "%v", err)
	}
}

// nextMessage receives the next message of a client stream: nil when the
// client closed the stream.
func nextMessage[Req any](stream interface{ Recv() (*Req, error) }) (*Req, error) {
	req, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return nil, nil
	}
	return req, err
}

// ============================================================================
// --- TELEMETRY ---
// ============================================================================

// pendingCreate is an environment created through this replica whose guest
// has not answered yet.
type pendingCreate struct {
	atespace string
	start    time.Time
}

// Bounds on the create_to_ready bookkeeping. An environment that is created
// and never used, deleted or crashed through this replica (another replica
// served its calls, or the client went away) would otherwise stay pending
// forever. Entries older than pendingTTL are dropped unobserved when the map
// is full; maxAtespaces caps the atespace label of ate_env_api_environments.
const (
	maxPending   = 10000
	pendingTTL   = time.Hour
	maxAtespaces = 64
)

// environmentListConcurrency bounds the ListActors calls EnvironmentCounts
// has in flight, so a scrape over up to maxAtespaces atespaces finishes
// within the collector's timeout without flooding the control plane.
const environmentListConcurrency = 8

// requestedAt returns the start of create_to_ready for a CreateEnvironment
// call received at now: the client's x-ate-env-requested-at when it is a
// valid RFC 3339 time no later than now, else now. A time in the future
// (client clock ahead) falls back to now rather than producing a negative
// or shortened duration.
func requestedAt(ctx context.Context, now time.Time) time.Time {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return now
	}
	vals := md.Get(telemetry.RequestedAtHeader)
	if len(vals) == 0 {
		return now
	}
	t, err := time.Parse(time.RFC3339Nano, vals[0])
	if err != nil || t.After(now) {
		return now
	}
	return t
}

// trackCreate starts the create_to_ready clock of a created environment.
func (s *Server) trackCreate(atespace, id string, start time.Time) {
	if s.Metrics == nil {
		return
	}
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if s.pending == nil {
		s.pending = make(map[string]pendingCreate)
	}
	if s.atespaces == nil {
		s.atespaces = map[string]bool{DefaultAtespace: true}
	}
	if !s.atespaces[atespace] && len(s.atespaces) < maxAtespaces {
		s.atespaces[atespace] = true
		s.Metrics.InitAtespace(atespace)
	}
	if len(s.pending) >= maxPending {
		cutoff := time.Now().Add(-pendingTTL)
		for k, p := range s.pending {
			if p.start.Before(cutoff) {
				delete(s.pending, k)
			}
		}
		if len(s.pending) >= maxPending {
			return
		}
	}
	s.pending[atespace+"/"+id] = pendingCreate{atespace: atespace, start: start}
}

// ObserveFirstContact ends create_to_ready (status ok) for an environment
// whose port the port proxy reached: like a guest RPC through ensureAwake,
// a CONNECT the router accepts means the environment answers. It does
// nothing for an environment that is not pending, or without Metrics.
func (s *Server) ObserveFirstContact(atespace, id string) {
	s.finishCreate(atespace, id, telemetry.ReadyStatusOK)
}

// ObserveCrashedContact ends create_to_ready (status crashed) for an
// environment that the port proxy found CRASHED behind a router answer, as
// ensureAwake does for a guest call. It does nothing for an environment that
// is not pending, or without Metrics.
func (s *Server) ObserveCrashedContact(atespace, id string) {
	s.finishCreate(atespace, id, telemetry.ReadyStatusCrashed)
}

// finishCreate observes create_to_ready with readyStatus for a pending
// environment, once; later calls for the same environment do nothing.
func (s *Server) finishCreate(atespace, id, readyStatus string) {
	if s.Metrics == nil {
		return
	}
	key := atespace + "/" + id
	s.readyMu.Lock()
	p, ok := s.pending[key]
	if ok {
		delete(s.pending, key)
	}
	s.readyMu.Unlock()
	if ok {
		s.Metrics.ObserveCreateToReady(p.atespace, readyStatus, time.Since(p.start))
	}
}

// environmentStates are the state label values of ate_env_api_environments,
// reported as zero when no environment is in them so the series stay put.
var environmentStates = []string{"unspecified", "resuming", "running", "suspending", "suspended", "crashed", "deleting"}

func environmentState(st *ateapipb.ActorStatus) string {
	return strings.ToLower(strings.TrimPrefix(ActorStatusToEnvStatus(st).String(), "ENVIRONMENT_STATUS_"))
}

// EnvironmentCounts lists the actors of every atespace this replica has
// created environments in, DefaultAtespace always included, and counts them
// by environment state. It is the source of ate_env_api_environments: the
// control plane is the truth, so the gauge survives restarts and agrees
// across replicas, at the cost of one ListActors per atespace per scrape
// (cached by the collector for --metrics-environments-ttl, default 60 s). The atespaces are listed concurrently,
// at most environmentListConcurrency at a time.
func (s *Server) EnvironmentCounts(ctx context.Context) ([]telemetry.EnvironmentCount, error) {
	s.readyMu.Lock()
	spaces := []string{DefaultAtespace}
	for a := range s.atespaces {
		if a != DefaultAtespace {
			spaces = append(spaces, a)
		}
	}
	s.readyMu.Unlock()
	return countEnvironments(ctx, spaces, environmentListConcurrency, s.client.List)
}

// countEnvironments lists the actors of each atespace in spaces with list,
// running at most limit calls at once, and counts them by environment
// state. The first error cancels the calls still running and is returned.
func countEnvironments(ctx context.Context, spaces []string, limit int,
	list func(ctx context.Context, atespace string) ([]*ateapipb.Actor, error)) ([]telemetry.EnvironmentCount, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make([][]*ateapipb.Actor, len(spaces))
	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	sem := make(chan struct{}, max(limit, 1))
	for i, a := range spaces {
		sem <- struct{}{}
		if ctx.Err() != nil {
			<-sem
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			actors, err := list(ctx, a)
			if err != nil {
				errOnce.Do(func() {
					firstErr = err
					cancel()
				})
				return
			}
			results[i] = actors
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	out := make([]telemetry.EnvironmentCount, 0, len(spaces)*len(environmentStates))
	for i, a := range spaces {
		counts := make(map[string]int, len(environmentStates))
		for _, st := range environmentStates {
			counts[st] = 0
		}
		for _, actor := range results[i] {
			counts[environmentState(actor.GetStatus())]++
		}
		for st, n := range counts {
			out = append(out, telemetry.EnvironmentCount{Atespace: a, State: st, Count: n})
		}
	}
	return out, nil
}

// ActorUIDs returns the uid of each actor of an atespace, by id: what the
// store's orphan sweep compares its objects with (envstore.ActorUIDs).
func (s *Server) ActorUIDs(ctx context.Context, atespace string) (map[string]string, error) {
	actors, err := s.client.List(ctx, atespace)
	if err != nil {
		return nil, err
	}
	uids := make(map[string]string, len(actors))
	for _, a := range actors {
		uids[a.GetMetadata().GetName()] = a.GetMetadata().GetUid()
	}
	return uids, nil
}
