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

package apiservice

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/portproxy"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// CheckImagePull probe timeout defaults and bounds (AE-34, AE-35).
const (
	// DefaultPullProbeTimeout bounds slot wait, create, and resume for one
	// CheckImagePull probe when probe_timeout is omitted.
	DefaultPullProbeTimeout = 2 * time.Minute
	// MaxPullProbeTimeout is the largest probe_timeout CheckImagePull accepts.
	MaxPullProbeTimeout = 10 * time.Minute

	pullProbePrefix         = "pull-probe-"
	pullProbeDetailMaxBytes = 4096
)

var (
	pullDeniedHTTPPattern   = regexp.MustCompile(`(?i)\b(?:status code:?|http)\s+(?:401|403)\b`)
	pullNotFoundHTTPPattern = regexp.MustCompile(`(?i)\b(?:status code:?|http)\s+404\b`)
)

// newPullProbeName returns a random 27-character name "pull-probe-<16 hex>"
// shared by the ephemeral template and probe actor of one CheckImagePull call.
// Sixteen hex digits avoid the "-<12 hex>" suffix shape of derived templates.
func newPullProbeName() string {
	var b [8]byte
	rand.Read(b[:]) // never fails since Go 1.24
	return pullProbePrefix + hex.EncodeToString(b[:])
}

// CheckImagePull tests whether worker nodes matching worker_selector can pull
// one digest-pinned rootfs_image under atelet's actual credential provider
// without starting a golden snapshot bake or creating a <base>-<digest12>
// derived template (AE-34 to AE-36, AE-44).
func (s *Server) CheckImagePull(ctx context.Context, req *ateenvv1alpha.CheckImagePullRequest) (resp *ateenvv1alpha.CheckImagePullResponse, retErr error) {
	baseName, atespace := templateDefaults(req.GetTemplate(), req.GetAtespace())
	setSpanTemplateAttributes(ctx, atespace, baseName)

	image := req.GetRootfsImage()
	if image == "" {
		return nil, status.Error(codes.InvalidArgument, "rootfs_image is required")
	}
	if _, err := ate.ImageDigest(image); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if prefix, _, _ := strings.Cut(image, "@sha256:"); strings.TrimSpace(prefix) == "" {
		return nil, status.Errorf(codes.InvalidArgument, "rootfs_image %q must include a repository before @sha256:", image)
	}
	probeTimeout := DefaultPullProbeTimeout
	if pt := req.GetProbeTimeout(); pt != nil {
		if err := pt.CheckValid(); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "probe_timeout is invalid: %v", err)
		}
		probeTimeout = pt.AsDuration()
		if probeTimeout <= 0 {
			return nil, status.Error(codes.InvalidArgument, "probe_timeout must be positive")
		}
		if probeTimeout > MaxPullProbeTimeout {
			return nil, status.Errorf(codes.InvalidArgument, "probe_timeout %s exceeds maximum %s", probeTimeout, MaxPullProbeTimeout)
		}
	}
	if _, ok := req.GetWorkerSelector()[""]; ok {
		return nil, status.Error(codes.InvalidArgument, "worker_selector keys must be non-empty")
	}
	if !portproxy.IsDNSLabel(atespace) {
		return nil, status.Errorf(codes.InvalidArgument, "atespace %q is not a DNS label", atespace)
	}

	baseTmpl, err := s.client.GetActorTemplate(ctx, atespace, baseName)
	if err != nil {
		if errors.Is(err, ate.ErrNotFound) {
			return nil, status.Errorf(codes.FailedPrecondition,
				"base actor template %q not found in atespace %q; register it first (ate-env manifest template)", baseName, atespace)
		}
		if cerr := callerContextErr(ctx); cerr != nil {
			return nil, cerr
		}
		return nil, toGRPCError(err)
	}
	mergedSelector, err := warmSelector(baseTmpl.GetWorkerSelector().GetMatchLabels(), req.GetWorkerSelector())
	if err != nil {
		return nil, err
	}

	probeName := newPullProbeName()
	derived, err := DeriveImageTemplate(baseTmpl, probeName, image)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	derived.Metadata.Atespace = atespace
	if derived.SnapshotConfig == nil {
		derived.SnapshotConfig = &ateapipb.SnapshotConfig{}
	}
	if derived.SnapshotConfig.PreferredFidelity == ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		derived.SnapshotConfig.PreferredFidelity = ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	}
	derived.SnapshotConfig.GoldenSnapshotConfig = &ateapipb.GoldenSnapshotConfig{
		Mode: ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
	}
	derived.GoldenEgressPolicy = nil

	slotSelector := mergedSelector
	capNodes, lerr := s.listedNodes(ctx, mergedSelector)
	if lerr != nil {
		if grpcStatus(lerr).Code() == codes.PermissionDenied {
			capNodes = 1
			// Without ListWorkers, mergedSelector is unvalidated and
			// caller-controlled; key warmSlots on the base template's
			// selector so distinct request selectors share the capNodes = 1
			// cap and cannot grow warmSlotRegistry unboundedly.
			slotSelector = baseTmpl.GetWorkerSelector().GetMatchLabels()
		} else {
			if cerr := callerContextErr(ctx); cerr != nil {
				return nil, cerr
			}
			return nil, lerr
		}
	}

	start := time.Now()
	pctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	key := selectorKey(slotSelector)
	limit := capNodes * s.warmMaxProbesPerNode()
	slots := s.warmSlots.get(key)
	if _, err := slots.acquire(pctx, 1, limit, func(inflight int) {
		log.Printf("apiservice: check-image-pull %s waits for 1 probe slot on %s: %d of %d in flight", image, key, inflight, limit)
	}); err != nil {
		if cerr := callerContextErr(ctx); cerr != nil {
			return nil, cerr
		}
		return &ateenvv1alpha.CheckImagePullResponse{
			Status:   ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR,
			Detail:   truncateUTF8(fmt.Sprintf("probe slot wait: %v", err), pullProbeDetailMaxBytes),
			Duration: durationpb.New(time.Since(start)),
		}, nil
	}

	var (
		tmplCreated    bool
		tmplUncertain  bool
		tmplUID        string
		actorCreated   bool
		actorUncertain bool
	)
	defer func() {
		undeletedActor, undeletedTemplate := s.cleanupPullProbe(ctx, atespace, probeName, tmplCreated, tmplUncertain, tmplUID, actorCreated, actorUncertain)
		slots.release(1)
		if resp != nil {
			resp.UndeletedActor = undeletedActor
			resp.UndeletedTemplate = undeletedTemplate
		}
	}()

	createdTmpl, err := s.client.CreateActorTemplate(pctx, derived)
	if err != nil {
		if createMayHaveLanded(err) {
			tmplCreated = true
			tmplUncertain = true
		}
		if cerr := callerContextErr(ctx); cerr != nil {
			return nil, cerr
		}
		if isAuthGRPCError(err) {
			return nil, toGRPCError(err)
		}
		if callerContextErr(pctx) != nil && createMayHaveLanded(err) {
			return &ateenvv1alpha.CheckImagePullResponse{
				Status:   ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR,
				Detail:   truncateUTF8(fmt.Sprintf("create template: %v", err), pullProbeDetailMaxBytes),
				Duration: durationpb.New(time.Since(start)),
			}, nil
		}
		return nil, toGRPCError(err)
	}
	tmplCreated = true
	tmplUID = createdTmpl.GetMetadata().GetUid()

	opts := ate.CreateOptions{
		ID:             probeName,
		Template:       probeName,
		Atespace:       atespace,
		WorkerSelector: req.GetWorkerSelector(),
	}
	cut := false
	createErr := warmRetry(pctx, warmCreateAttemptTimeout, func(actx context.Context, _ int) error {
		_, err := s.client.CreateActor(actx, opts)
		if err == nil || (cut && grpcStatus(err).Code() == codes.AlreadyExists) {
			return nil
		}
		cut = cut || createMayHaveLanded(err)
		return err
	})
	actorCreated = createErr == nil || cut || createMayHaveLanded(createErr)
	actorUncertain = cut
	if createErr != nil {
		if cerr := callerContextErr(ctx); cerr != nil {
			return nil, cerr
		}
		if isAuthGRPCError(createErr) {
			return nil, toGRPCError(createErr)
		}
		return &ateenvv1alpha.CheckImagePullResponse{
			Status:   ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR,
			Detail:   truncateUTF8(fmt.Sprintf("create: %v", createErr), pullProbeDetailMaxBytes),
			Duration: durationpb.New(time.Since(start)),
		}, nil
	}

	var actor *ateapipb.Actor
	resumeErr := warmRetry(pctx, 0, func(actx context.Context, _ int) error {
		var err error
		actor, err = s.client.Resume(actx, atespace, probeName)
		return err
	})
	if resumeErr != nil {
		if cerr := callerContextErr(ctx); cerr != nil {
			return nil, cerr
		}
		if isAuthGRPCError(resumeErr) {
			return nil, toGRPCError(resumeErr)
		}
		resumeTimedOut := callerContextErr(pctx) != nil && (warmRetryable(resumeErr) || errors.Is(resumeErr, context.DeadlineExceeded) || errors.Is(resumeErr, context.Canceled))
		if resumeTimedOut {
			return &ateenvv1alpha.CheckImagePullResponse{
				Status:   ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR,
				Detail:   truncateUTF8(fmt.Sprintf("resume: %v", resumeErr), pullProbeDetailMaxBytes),
				Duration: durationpb.New(time.Since(start)),
			}, nil
		}
		crashMsg := actor.GetStatus().GetCrash().GetMessage()
		node := actorNode(actor.GetStatus())
		if crashMsg == "" && callerContextErr(pctx) == nil {
			fetched, gerr := s.client.Get(pctx, atespace, probeName)
			if cerr := callerContextErr(ctx); cerr != nil {
				return nil, cerr
			}
			if gerr != nil && isAuthGRPCError(gerr) {
				return nil, toGRPCError(gerr)
			}
			if gerr == nil {
				crashMsg = fetched.GetStatus().GetCrash().GetMessage()
				if node == "" {
					node = actorNode(fetched.GetStatus())
				}
			}
		}
		rawDetail := fmt.Sprintf("resume: %v", resumeErr)
		if crashMsg != "" && !strings.Contains(rawDetail, crashMsg) {
			rawDetail = fmt.Sprintf("%s; crash: %s", rawDetail, crashMsg)
		}
		return &ateenvv1alpha.CheckImagePullResponse{
			Status:   classifyPullFailure(rawDetail),
			Detail:   truncateUTF8(rawDetail, pullProbeDetailMaxBytes),
			Node:     node,
			Duration: durationpb.New(time.Since(start)),
		}, nil
	}

	var node string
	if st := actor.GetStatus(); st.GetState() == ateapipb.ActorState_ACTOR_STATE_RUNNING {
		node = actorNode(st)
	}
	if node == "" {
		waitNode, waitErr := s.waitRunningActor(pctx, atespace, probeName, probeTimeout)
		if waitErr != nil {
			if cerr := callerContextErr(ctx); cerr != nil {
				return nil, cerr
			}
			if isAuthGRPCError(waitErr) {
				return nil, toGRPCError(waitErr)
			}
			if waitNode == "" {
				waitNode = actorNode(actor.GetStatus())
			}
			st := ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR
			if callerContextErr(pctx) == nil || strings.HasPrefix(waitErr.Error(), "crashed: ") {
				st = classifyPullFailure(waitErr.Error())
			}
			return &ateenvv1alpha.CheckImagePullResponse{
				Status:   st,
				Detail:   truncateUTF8(waitErr.Error(), pullProbeDetailMaxBytes),
				Node:     waitNode,
				Duration: durationpb.New(time.Since(start)),
			}, nil
		}
		node = waitNode
	}

	return &ateenvv1alpha.CheckImagePullResponse{
		Status:   ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_OK,
		Node:     node,
		Duration: durationpb.New(time.Since(start)),
	}, nil
}

// isAuthGRPCError reports whether err carries a control-plane PermissionDenied
// or Unauthenticated status, which AE-34 and AE-44 propagate via toGRPCError
// rather than classifying as a registry pull denial.
func isAuthGRPCError(err error) bool {
	c := grpcStatus(err).Code()
	return c == codes.PermissionDenied || c == codes.Unauthenticated
}

// classifyPullFailure maps Resume, waitRunning, or actor.status.crash.message
// error text to PullCheckStatus in AE-44 precedence order: DENIED first, then
// NOT_FOUND, then ERROR.
func classifyPullFailure(msg string) ateenvv1alpha.PullCheckStatus {
	if strings.Contains(msg, "UNAUTHORIZED") ||
		strings.Contains(msg, "DENIED") ||
		strings.Contains(msg, "downloadArtifacts") ||
		pullDeniedHTTPPattern.MatchString(msg) {
		return ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_DENIED
	}
	if strings.Contains(msg, "MANIFEST_UNKNOWN") ||
		strings.Contains(msg, "NAME_UNKNOWN") ||
		pullNotFoundHTTPPattern.MatchString(msg) {
		return ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_NOT_FOUND
	}
	return ateenvv1alpha.PullCheckStatus_PULL_CHECK_STATUS_ERROR
}

// truncateUTF8 returns valid UTF-8 truncated to at most maxBytes bytes on a
// rune boundary.
func truncateUTF8(s string, maxBytes int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if len(s) <= maxBytes {
		return s
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

// cleanupPullProbe deletes the probe actor (when created or cut off) and the
// ephemeral template under one shared detached warmDeleteTimeout budget (AE-36).
// If actor deletion fails, the template is kept and both names are returned.
// Each leftover name is logged with the atespace so callers that receive a
// gRPC error instead of a response still have an audit trail on the server.
func (s *Server) cleanupPullProbe(ctx context.Context, atespace, name string, tmplCreated, tmplUncertain bool, tmplUID string, actorCreated, actorUncertain bool) (undeletedActor, undeletedTemplate string) {
	if !tmplCreated && !actorCreated {
		return "", ""
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), warmDeleteTimeout.Load())
	defer cancel()

	if actorCreated {
		if err := s.deleteWarmProbeWithContext(dctx, atespace, name, actorUncertain); err != nil {
			undeletedActor = name
			if tmplCreated {
				undeletedTemplate = name
				log.Printf("apiservice: check-image-pull cleanup in %s left undeleted_actor=%s undeleted_template=%s (template kept because actor delete failed): %v", atespace, undeletedActor, undeletedTemplate, err)
			} else {
				log.Printf("apiservice: check-image-pull cleanup in %s left undeleted_actor=%s: %v", atespace, undeletedActor, err)
			}
			return undeletedActor, undeletedTemplate
		}
	}
	if tmplCreated {
		if err := s.deletePullProbeTemplate(dctx, atespace, name, tmplUID, tmplUncertain); err != nil {
			undeletedTemplate = name
			log.Printf("apiservice: check-image-pull cleanup in %s left undeleted_template=%s: %v", atespace, undeletedTemplate, err)
		}
	}
	return undeletedActor, undeletedTemplate
}

// deletePullProbeTemplate deletes the ephemeral probe template within dctx,
// treating ate.ErrNotFound as deleted and retrying transient Aborted,
// Unavailable, and ResourceExhausted failures (AE-36). When uncertain is true
// (a cut-off CreateActorTemplate), an initial NotFound is rechecked across
// warmLateCreateSettle so a late-committing template is deleted.
func (s *Server) deletePullProbeTemplate(dctx context.Context, atespace, name, uid string, uncertain bool) error {
	wait, retryMax := warmRetryInitial.Load(), warmRetryMax.Load()
	rechecks := 0
	settle := warmLateCreateSettle.Load()
	step := time.Duration(0)
	if warmLateCreateRechecks > 0 {
		step = settle / time.Duration(warmLateCreateRechecks)
	}
	for attempt := 1; ; attempt++ {
		err := s.client.DeleteActorTemplate(dctx, atespace, name, uid)
		if err == nil {
			return nil
		}
		if errors.Is(err, ate.ErrNotFound) {
			if !uncertain || settle <= 0 || rechecks == warmLateCreateRechecks {
				return nil
			}
			if deadline, ok := dctx.Deadline(); ok && time.Until(deadline) < step {
				return nil
			}
			rechecks++
			select {
			case <-time.After(step):
				continue
			case <-dctx.Done():
				return nil
			}
		}
		if rechecks > 0 && (dctx.Err() != nil || grpcStatus(err).Code() == codes.DeadlineExceeded) {
			// An earlier delete found no template; the budget ended while
			// this one watched for a late create.
			return nil
		}
		retry := false
		switch grpcStatus(err).Code() {
		case codes.Aborted, codes.Unavailable, codes.ResourceExhausted:
			retry = true
		}
		if retry {
			select {
			case <-time.After(wait):
				wait = min(wait*2, retryMax)
				continue
			case <-dctx.Done():
			}
		}
		return withAttempts(err, attempt)
	}
}
