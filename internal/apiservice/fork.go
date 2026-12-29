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
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MaxForkCount is the most copies one ForkEnvironment call creates.
const MaxForkCount = 64

// DefaultMaxForkWaitersPerSource is the default maximum number of concurrent
// ForkEnvironment calls coalesced on one source's in-flight suspend/tag pass.
const DefaultMaxForkWaitersPerSource = 64

// forkCleanupTimeout bounds the deletes that undo a failed fork. They run
// on a context of their own, because the caller's can be what ended the
// fork.
const forkCleanupTimeout = 30 * time.Second

// forkCleanupWorkers is how many copies the undo of a failed fork deletes
// at a time, so 64 copies fit in forkCleanupTimeout.
const forkCleanupWorkers = 16

type forkSourceKey struct {
	atespace string
	id       string
}

type forkCoalescer struct {
	mu       sync.Mutex
	inFlight map[forkSourceKey]*forkPrep
}

type forkPrep struct {
	key        forkSourceKey
	done       chan struct{}
	cancelPrep context.CancelFunc

	// Immutable once prepDone is set under mu (and before done is closed):
	tagName     string
	tagUID      string
	templateUID string
	err         error

	mu           sync.Mutex
	prepWaiters  int    // callers awaiting <-done; cancelPrep fires when this hits 0
	copyHolders  int    // callers intending to use tagName (including prepWaiters)
	prepDone     bool   // true after results are published and done is about to close
	keepTag      bool   // true if any caller succeeded, left an undeleted copy, or claimed orphan delete
	recordTag    bool   // true if any caller succeeded and the kept tag needs a snapstore GC record (SN-7)
	templateName string // same-atespace source template name from a succeeding caller, when known

	claims map[string]forkCopyClaim // possible owners per copy id under this tag, protected by mu
}

type forkCopyClaim struct {
	holders int
	pending *ateapipb.Actor // read back after a lost reply, pending the other callers' outcomes
}

// claimCopies runs only after a successful wait and before CreateActor.
// A caller that cancels while waiting never claims an id. A successful
// caller keeps its claims for the lifetime of the prep, even after return.
func (p *forkPrep) claimCopies(ids []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.claims == nil {
		p.claims = make(map[string]forkCopyClaim, len(ids))
	}
	for _, id := range ids {
		c := p.claims[id]
		c.holders++
		p.claims[id] = c
	}
}

// rollbackCopy drops a failed caller's claim. A successful create reply
// identifies our own copy by uid. A read-back identifies only the shared
// tag: leave that copy for the last failing claimant, even if that caller
// got AlreadyExists. Check claims after the read so any sibling that could
// have created the observed uid has already registered its claim.
func (p *forkPrep) rollbackCopy(id string, created, observed *ateapipb.Actor) *ateapipb.Actor {
	p.mu.Lock()
	defer p.mu.Unlock()
	c := p.claims[id]
	c.holders--
	if created != nil {
		c.pending = nil // This caller deletes its confirmed copy below.
	} else if observed != nil {
		c.pending = observed
	}
	if c.holders == 0 {
		delete(p.claims, id)
		if created == nil {
			return c.pending
		}
	} else {
		p.claims[id] = c
	}
	return created
}

func (s *Server) maxForkWaiters() int {
	if s.MaxForkWaitersPerSource > 0 {
		return s.MaxForkWaitersPerSource
	}
	return DefaultMaxForkWaitersPerSource
}

// acquireForkPrep joins an in-flight suspend/tag preparation for (atespace, id)
// or starts a new one. Concurrent ForkEnvironment calls on the same source share
// a single SuspendLocal/CreateTag pass instead of racing on Substrate's
// per-actor lease (#69). Each caller reads the source and its egress policy
// before calling acquireForkPrep so policy updates are never masked by an
// earlier caller's read.
func (s *Server) acquireForkPrep(ctx context.Context, atespace, id string) (*forkPrep, error) {
	key := forkSourceKey{atespace: atespace, id: id}
	limit := s.maxForkWaiters()

	s.forkOps.mu.Lock()
	if prep, ok := s.forkOps.inFlight[key]; ok {
		prep.mu.Lock()
		if prep.copyHolders >= limit {
			n := prep.copyHolders
			prep.mu.Unlock()
			s.forkOps.mu.Unlock()
			return nil, status.Errorf(codes.ResourceExhausted, "too many concurrent ForkEnvironment calls for %s/%s (%d in flight); retry shortly", atespace, id, n)
		}
		prep.prepWaiters++
		prep.copyHolders++
		prep.mu.Unlock()
		s.forkOps.mu.Unlock()
		return s.waitForForkPrep(ctx, prep)
	}

	if s.forkOps.inFlight == nil {
		s.forkOps.inFlight = make(map[forkSourceKey]*forkPrep)
	}
	prepCtx, cancelPrep := context.WithCancel(context.WithoutCancel(ctx))
	prep := &forkPrep{
		key:         key,
		done:        make(chan struct{}),
		cancelPrep:  cancelPrep,
		prepWaiters: 1,
		copyHolders: 1,
	}
	s.forkOps.inFlight[key] = prep
	s.forkOps.mu.Unlock()

	go s.runForkPrep(prepCtx, prep)
	return s.waitForForkPrep(ctx, prep)
}

func (s *Server) waitForForkPrep(ctx context.Context, prep *forkPrep) (*forkPrep, error) {
	select {
	case <-prep.done:
		prep.mu.Lock()
		prep.prepWaiters--
		if prep.err != nil {
			prep.copyHolders--
		}
		prep.mu.Unlock()
		if prep.err != nil {
			return nil, prep.err
		}
		return prep, nil
	case <-ctx.Done():
		// Acquire forkOps.mu before prep.mu (same order as acquireForkPrep) so
		// evicting a prep with zero waiters is atomic with new callers looking
		// up inFlight and a later live caller can never join a cancelled prep.
		s.forkOps.mu.Lock()
		prep.mu.Lock()
		prep.prepWaiters--
		prep.copyHolders--
		cancelNow := prep.prepWaiters == 0 && !prep.prepDone
		if cancelNow && s.forkOps.inFlight[prep.key] == prep {
			delete(s.forkOps.inFlight, prep.key)
		}
		deleteTagNow, recordTagNow, recTemplate := prep.finishTagLocked()
		prep.mu.Unlock()
		s.forkOps.mu.Unlock()
		if cancelNow {
			prep.cancelPrep()
		}
		if deleteTagNow {
			s.deleteForkTag(context.WithoutCancel(ctx), prep.key.atespace, prep.tagName)
		}
		if recordTagNow {
			s.recordForkTag(ctx, prep.key.atespace, prep.tagName, prep.tagUID, prep.key.id, recTemplate, prep.templateUID)
		}
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func (s *Server) runForkPrep(ctx context.Context, prep *forkPrep) {
	atespace, id := prep.key.atespace, prep.key.id
	var (
		tagName     string
		tagUID      string
		templateUID string
		prepErr     error
	)

	if err := s.checkSnapshotQuota(ctx, atespace); err != nil {
		prepErr = err
	} else if err := s.client.SuspendLocal(ctx, atespace, id); err != nil {
		prepErr = toGRPCError(err)
	} else if s.ReactiveWake && s.awakeEnvs != nil {
		s.awakeEnvs.Remove(atespace + "/" + id)
	}
	if prepErr == nil {
		tagName = forkTagPrefix + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
		if tag, err := s.client.CreateTag(ctx, atespace, id, tagName); err != nil {
			if createOutcomeUnknown(err) {
				// The tag can have landed with its reply lost; no copy uses it.
				s.deleteForkTag(ctx, atespace, tagName)
			}
			tagName = ""
			prepErr = toGRPCError(err)
		} else {
			tagUID = tag.GetMetadata().GetUid()
			templateUID = tag.GetStatus().GetActorTemplateUid()
		}
	}

	s.forkOps.mu.Lock()
	if s.forkOps.inFlight[prep.key] == prep {
		delete(s.forkOps.inFlight, prep.key)
	}
	s.forkOps.mu.Unlock()

	prep.tagName = tagName
	prep.tagUID = tagUID
	prep.templateUID = templateUID
	prep.err = prepErr

	prep.mu.Lock()
	prep.prepDone = true
	deleteOrphan, _, _ := prep.finishTagLocked()
	prep.mu.Unlock()

	close(prep.done)
	prep.cancelPrep()

	if deleteOrphan {
		s.deleteForkTag(context.Background(), atespace, tagName)
	}
}

// finishTagLocked claims the single terminal action for a completed prep's
// shared tag once copyHolders reaches 0: delete it when no caller kept it, or
// record it for deferred GC when at least one caller succeeded (SN-7). Calling
// it only at copyHolders == 0 keeps the sweeper from seeing a deleting record
// while a coalesced sibling is still creating copies. Caller holds p.mu.
func (p *forkPrep) finishTagLocked() (deleteNow, recordNow bool, templateName string) {
	if !p.prepDone || p.err != nil || p.tagName == "" || p.copyHolders != 0 {
		return false, false, ""
	}
	if !p.keepTag {
		p.keepTag = true
		return true, false, ""
	}
	if p.recordTag {
		p.recordTag = false
		return false, true, p.templateName
	}
	return false, false, ""
}

// release drops this caller's claim on prep's shared tag. keepTag must be true
// when this caller succeeded or left an undeleted copy referencing the tag.
// recordTag is true only when this caller's copies and egress policies all
// succeeded. When the last holder releases, an unneeded tag is deleted (and
// release reports whether that delete succeeded), or a kept tag with at least
// one succeeding caller is recorded in SnapshotStore for deferred GC (SN-7);
// otherwise release returns fallbackUndone.
func (p *forkPrep) release(ctx context.Context, s *Server, keepTag, recordTag, fallbackUndone bool, templateName string) bool {
	p.mu.Lock()
	if keepTag {
		p.keepTag = true
	}
	if recordTag {
		p.recordTag = true
		if p.templateName == "" && templateName != "" {
			p.templateName = templateName
		}
	}
	p.copyHolders--
	deleteTagNow, recordTagNow, recTemplate := p.finishTagLocked()
	p.mu.Unlock()
	if deleteTagNow {
		return s.deleteForkTag(ctx, p.key.atespace, p.tagName)
	}
	if recordTagNow {
		s.recordForkTag(ctx, p.key.atespace, p.tagName, p.tagUID, p.key.id, recTemplate, p.templateUID)
	}
	return fallbackUndone
}

// ForkEnvironment copies one environment (or one saved snapshot) count times.
// With id, it suspends the source locally (Substrate's SuspendActor returns at
// once on a suspended or paused actor), tags its snapshot, and creates each
// copy from the tag under the source's template, in parallel. Concurrent
// ForkEnvironment calls for the same source without snapshot_id coalesce into
// one suspend and tag, then each caller creates its own copies in parallel
// from that shared tag (#69). With id and snapshot_id, the call skips
// coalescing, validates snapshot_id like CreateSnapshot.id before GetTag,
// SuspendLocal, or CreateTag, and creates a SNAPSHOT_ORIGIN_USER tag under
// snapshot_id (SN-3). With source_snapshot, it resolves the
// SNAPSHOT_STATUS_READY snapshot and its template and creates each copy
// directly without suspending or tagging any actor, and without calling
// useDirectTemplate or writing template records (SN-3, TG-10; unlike
// CreateEnvironment, it does not check gc=deleting or gc=failed marks, though
// it refuses a template with delete_time set). The copies are born suspended and wake on their
// first call. The tag stays while any copy borrows it: deleting it would make
// every copy that has not durably suspended since unrecoverable (Substrate's
// DeleteTag). When SnapshotStore is set, once the last coalesced holder of an
// ephemeral fork-* tag finishes and at least one caller succeeded, the server
// records the tag as deleting (origin=fork, gc_when_unreferenced=true) so
// SweepSnapshots removes it after DefaultSnapshotDeleteGrace once no actor
// borrows it (SN-7). The record write runs in a bounded pool of up to
// forkRecordWorkers detached goroutines, each capped at storeWriteTimeout.
// ForkEnvironment waits at most forkRecordWaitCap (stopping at least
// forkRecordDeadlineMargin before the caller's deadline, or at once on
// cancellation) and then returns while the write finishes in the background. A
// failed or dropped record write (when all slots stay busy past the wait) logs
// a warning and returns the created copies without undoing them or deleting the
// tag.
//
// With id, each copy gets the rules of the source's egress policy, as read
// once at the start of the call and written right after the copy's actor is
// created. A source with no policy or an empty policy gives copies with no
// stored policy row, thus Substrate denies all their egress without an extra
// policy write. With source_snapshot, each copy gets DefaultEgressPolicy when
// it has rules, else no stored policy row (EG-6, EG-20).
//
// All or nothing: when a copy fails, its policy write included, the copies
// created by this call are deleted, then the tag only when this call created
// it (and, for a coalesced fork, once no sibling uses it), and the first error
// is returned. A pre-existing source_snapshot is never deleted. The error of a
// policy write names the copy and says whether the fork was undone, because
// the caller cannot see it otherwise: the write's own error names one copy and
// says nothing of the others.
//
// Errors: InvalidArgument for missing both id and source_snapshot, combining
// source_snapshot with id, snapshot_id, or snapshot_time_to_live, setting
// snapshot_time_to_live (even zero) without snapshot_id, an invalid, negative,
// or out-of-range snapshot_time_to_live, a non-DNS-label source_snapshot,
// snapshot_id, id (when snapshot_id is set), or atespace (when either
// snapshot field is set), a snapshot_id starting with "fork-" or matching an
// ActorTemplate UID in atespace, a count outside 1 to MaxForkCount, ids that
// do not match count, are duplicated, or are set along with id_prefix, and an
// id, given or generated, that is not a k8s short name (shortName, at most 63
// characters). AlreadyExists when snapshot_id already exists. NotFound when
// the source environment or source_snapshot does not exist (or source_snapshot
// is a golden tag or has a scope other than TAG_SCOPE_ATESPACE), or when a
// named tag is deleted before its deadline record is written.
// FailedPrecondition when snapshot_time_to_live is positive and SnapshotStore
// is nil, or when source_snapshot is pending or deleting, or its template UID
// matches no template in atespace or matches a template with delete_time set.
// Aborted when writing a named tag's deadline hits 3 store conflicts or the
// tag was replaced first. Unavailable when writing a named tag's deadline
// fails or times out, or when source_snapshot is set and SnapshotStore has not
// synced, holds an unreadable record for the snapshot, or holds a deleting
// record while the tag has no UID. Internal when snapshot_time_to_live is
// positive and the tag (or a conflict re-read) has no UID, rollback is skipped
// for a non-positive version, or rollback deletion fails or aborts without
// confirming the tag is gone or replaced.
// ResourceExhausted when too many concurrent calls wait on the same source, or
// when MaxSnapshotsPerAtespace is positive and a tag-creating fork finds the
// atespace at or above the limit (SN-11).
// Other control plane failures (a source that cannot be suspended, such as a
// CRASHED one, or a copy whose id exists) are mapped by toGRPCError.
func (s *Server) ForkEnvironment(ctx context.Context, req *ateenvv1alpha.ForkEnvironmentRequest) (*ateenvv1alpha.ForkEnvironmentResponse, error) {
	sourceID := req.GetId()
	sourceSnap := req.GetSourceSnapshot()
	snapID := req.GetSnapshotId()
	switch {
	case sourceID == "" && sourceSnap == "":
		return nil, status.Error(codes.InvalidArgument, "id or source_snapshot is required")
	case sourceID != "" && sourceSnap != "":
		return nil, status.Error(codes.InvalidArgument, "id and source_snapshot are exclusive")
	case sourceSnap != "" && snapID != "":
		return nil, status.Error(codes.InvalidArgument, "source_snapshot and snapshot_id are exclusive")
	case sourceSnap != "" && req.GetSnapshotTimeToLive() != nil:
		return nil, status.Error(codes.InvalidArgument, "source_snapshot and snapshot_time_to_live are exclusive")
	case snapID == "" && req.GetSnapshotTimeToLive() != nil:
		return nil, status.Error(codes.InvalidArgument, "snapshot_time_to_live requires snapshot_id")
	}
	atespace := req.GetAtespace()
	if atespace == "" {
		atespace = DefaultAtespace
	}
	if sourceID != "" {
		setSpanEnvAttributes(ctx, atespace, sourceID)
	} else {
		setSpanAtespaceAttribute(ctx, atespace)
	}
	if sourceSnap != "" {
		if err := validateSnapshotDNSLabel("source_snapshot", sourceSnap); err != nil {
			return nil, err
		}
		if err := validateSnapshotDNSLabel("atespace", atespace); err != nil {
			return nil, err
		}
	}
	if snapID != "" {
		if err := validateNewSnapshotName("snapshot_id", snapID); err != nil {
			return nil, err
		}
		if err := validateSnapshotDNSLabel("id", sourceID); err != nil {
			return nil, err
		}
		if err := validateSnapshotDNSLabel("atespace", atespace); err != nil {
			return nil, err
		}
	}
	snapTTL, err := snapshotTimeToLive("snapshot_time_to_live", req.GetSnapshotTimeToLive())
	if err != nil {
		return nil, err
	}
	ids, err := forkIDs(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	var (
		tagName            string
		tagUID             string
		tagVersion         int64
		tagURI             string
		templateName       string
		recordTemplateName string
		egressRules        []*ateapipb.EgressRule
		prep               *forkPrep
		ownsTag            bool
		wroteTagRecord     bool
	)
	selector := req.GetWorkerSelector()
	if sourceSnap != "" {
		_, tmpl, err := s.resolveReadySnapshot(ctx, atespace, sourceSnap)
		if err != nil {
			return nil, err
		}
		templateName = tmpl.GetMetadata().GetName()
		setSpanTemplateAttributes(ctx, atespace, templateName)
		tagName = sourceSnap
		if s.DefaultEgressPolicy != nil && len(s.DefaultEgressPolicy.GetRules()) > 0 {
			egressRules = substrateEgressRules(s.DefaultEgressPolicy)
		}
	} else {
		if snapID != "" {
			if _, err := s.checkNewSnapshotNotTemplateUID(ctx, "snapshot_id", atespace, snapID); err != nil {
				return nil, err
			}
			if snapTTL > 0 && s.SnapshotStore == nil {
				return nil, errStoreOff("snapshot_time_to_live", FeatureSnapshotPolicy)
			}
			if err := s.checkNewSnapshotAbsent(ctx, atespace, snapID); err != nil {
				return nil, err
			}
			if err := s.checkSnapshotQuota(ctx, atespace); err != nil {
				return nil, err
			}
		}
		source, err := s.client.Get(ctx, atespace, sourceID)
		if err != nil {
			return nil, toGRPCError(err)
		}
		setSpanActorAttributes(ctx, source)
		// Substrate keeps an egress policy per actor, and an actor created from a
		// tag gets none. Read the source's once per caller before joining any
		// in-flight suspend/tag pass so that a read failure leaves nothing behind
		// (AE-18) and a caller always sees policy updates made before its call.
		policy, err := s.client.GetEgressPolicy(ctx, atespace, sourceID)
		if err != nil && !errors.Is(err, ate.ErrNotFound) {
			return nil, toGRPCError(err)
		}
		egressRules = policy.GetRules()
		templateName = source.GetActorTemplate().GetName()
		if ref := source.GetActorTemplate(); ref.GetName() != "" && (ref.GetAtespace() == "" || ref.GetAtespace() == atespace) {
			recordTemplateName = ref.GetName()
		}
		if len(selector) == 0 {
			selector = source.GetWorkerSelector().GetMatchLabels()
		}
		ownsTag = true
		if snapID != "" {
			// A caller-named snapshot must not join acquireForkPrep, which
			// creates a shared ephemeral fork-* tag.
			createdTag, err := s.suspendAndCreateNamedTag(ctx, "ForkEnvironment", atespace, sourceID, snapID)
			if err != nil {
				return nil, err
			}
			tagName = snapID
			tagUID = createdTag.GetMetadata().GetUid()
			tagVersion = createdTag.GetMetadata().GetVersion()
			tagURI = createdTag.GetStatus().GetSnapshot().GetDurableSnapshot().GetObject().GetSnapshotUri()
			if snapTTL > 0 {
				if _, err := s.writeCreateSnapshotMetadata(
					ctx, "ForkEnvironment", "snapshot_time_to_live", atespace, snapID,
					sourceID, recordTemplateName, createdTag, snapTTL, nil,
				); err != nil {
					return nil, err
				}
				wroteTagRecord = true
			}
		} else {
			prep, err = s.acquireForkPrep(ctx, atespace, sourceID)
			if err != nil {
				return nil, err
			}
			tagName = prep.tagName
			prep.claimCopies(ids)
		}
	}

	actors := make([]*ateapipb.Actor, len(ids))
	errs := make([]error, len(ids))
	// policyFailed[i]: the actor of copy i was created, and errs[i] is the
	// error of its policy write.
	policyFailed := make([]bool, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Go(func() {
			actors[i], errs[i] = s.client.CreateActor(ctx, ate.CreateOptions{
				ID:             id,
				Template:       templateName,
				Atespace:       atespace,
				WorkerSelector: selector,
				SourceTag:      tagName,
			})
			if errs[i] != nil || len(egressRules) == 0 {
				return
			}
			// The copy is still suspended, as on a create with a policy
			// (EG-1), unless another caller woke it by its id. The rules go
			// as Substrate stores them, credential effects included. A write
			// that fails makes this a failed copy: undoForkCopies deletes its
			// actor (AE-19).
			_, errs[i] = s.client.CreateEgressPolicy(ctx, atespace, id, egressRules)
			policyFailed[i] = errs[i] != nil
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err == nil {
			continue
		}
		copiesUndone := s.undoForkCopies(ctx, atespace, tagName, tagURI, ownsTag, prep, ids, actors, errs)
		var undone bool
		switch {
		case prep != nil:
			undone = prep.release(ctx, s, !copiesUndone, false, copiesUndone, "")
		case ownsTag:
			undone = copiesUndone && s.deleteTagWithPrecondition(ctx, "ForkEnvironment", atespace, tagName, tagUID, tagVersion)
			if undone && wroteTagRecord {
				s.removeSnapshotObjectForUID(ctx, "ForkEnvironment", atespace, tagName, tagUID)
			}
		default:
			undone = copiesUndone
		}
		if !policyFailed[i] {
			return nil, toGRPCError(err)
		}
		code := status.Code(toGRPCError(err))
		if errors.Is(err, ate.ErrAlreadyExists) {
			// ate.Client wraps AlreadyExists in its own error, which
			// toGRPCError does not map. Keep the write's code, as a create
			// with a policy does (EG-4).
			code = codes.AlreadyExists
		}
		if !undone {
			if !ownsTag {
				return nil, status.Errorf(code, "the egress policy of copy %q was not written (%v), and the undo of the fork did not finish: a copy is left, see the server log", ids[i], err)
			}
			return nil, status.Errorf(code, "the egress policy of copy %q was not written (%v), and the undo of the fork did not finish: a copy or the tag is left, see the server log", ids[i], err)
		}
		return nil, status.Errorf(code, "the egress policy of copy %q was not written, and the fork was undone: %v", ids[i], err)
	}

	if prep != nil {
		prep.release(ctx, s, true, true, true, recordTemplateName)
	}
	resp := &ateenvv1alpha.ForkEnvironmentResponse{SourceTag: tagName}
	for _, actor := range actors {
		if s.ReactiveWake && s.awakeEnvs != nil {
			s.awakeEnvs.Remove(atespace + "/" + actor.GetMetadata().GetName())
		}
		resp.Environments = append(resp.Environments, ActorToEnvironment(actor))
	}
	return resp, nil
}

// undoForkCopies deletes the copies a failed fork created. A copy whose actor
// was created and whose egress policy was not written is deleted like any copy
// created. When ownsTag is true, a copy whose create failed is deleted too
// when the failure leaves it unknown whether the create landed (its reply
// lost), and only when the actor of that id was seeded from this fork's tag
// and no sibling can own it. For a caller-named snapshot_id (ownsTag true and
// prep nil), the name can be reused after an earlier tag was deleted, so the
// actor must also borrow tagURI (keyed on the new tag's UID); an empty tagURI
// leaves the actor and tag in place, and an actor that does not borrow tagURI
// stays untouched. When ownsTag is false (a pre-existing source_snapshot), a
// matching source_tag does not prove this call created the actor, so an actor
// found after an uncertain create is logged and left in place. A refusal alone
// never authorizes a delete. An environment that held the id before the fork
// stays. Each delete names the copy's uid. A missing uid or failed delete
// leaves the actor and its tag in place. Cleanup runs at most
// forkCleanupWorkers deletes at a time and reports whether it succeeded.
func (s *Server) undoForkCopies(ctx context.Context, atespace, tagName, tagURI string, ownsTag bool, prep *forkPrep, ids []string, actors []*ateapipb.Actor, errs []error) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), forkCleanupTimeout)
	defer cancel()
	var (
		wg    sync.WaitGroup
		left  atomic.Bool
		slots = make(chan struct{}, forkCleanupWorkers)
	)
	for i, id := range ids {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			if !s.undoForkCopy(ctx, atespace, tagName, tagURI, ownsTag, prep, id, actors[i], errs[i]) {
				left.Store(true)
			}
		})
	}
	wg.Wait()
	if left.Load() {
		if ownsTag {
			log.Printf("apiservice: ForkEnvironment: keeping tag %s/%s, which a copy left in place uses", atespace, tagName)
		}
		return false
	}
	return true
}

// undoForkCopy reports false on a cleanup failure. A sibling that takes
// responsibility for a pending copy also holds a reference to the tag.
func (s *Server) undoForkCopy(ctx context.Context, atespace, tagName, tagURI string, ownsTag bool, prep *forkPrep, id string, actor *ateapipb.Actor, createErr error) bool {
	var observed *ateapipb.Actor
	readFailed := false
	if actor == nil && createOutcomeUnknown(createErr) {
		got, err := s.client.Get(ctx, atespace, id)
		if err != nil && !errors.Is(err, ate.ErrNotFound) {
			log.Printf("apiservice: ForkEnvironment: reading copy %s/%s: %v", atespace, id, err)
			readFailed = true
		} else if ref := got.GetSourceTag(); ref.GetName() == tagName && ref.GetAtespace() == atespace {
			if !ownsTag {
				log.Printf("apiservice: ForkEnvironment: leaving copy %s/%s after uncertain create from pre-existing snapshot %q; another caller may own it", atespace, id, tagName)
				return false
			}
			if prep == nil {
				// A caller-chosen snapshot_id can be reused after an earlier
				// tag of the same name was deleted, and Actor.source_tag has
				// no UID. Require the actor to borrow this tag's UID-keyed
				// durable snapshot URI before deleting it (AE-13).
				if tagURI == "" {
					log.Printf("apiservice: ForkEnvironment: leaving copy %s/%s after uncertain create from snapshot %q with no snapshot URI", atespace, id, tagName)
					return false
				}
				if actorBorrowsTag(got, tagURI) {
					observed = got
				}
			} else {
				observed = got
			}
		}
	}
	if prep != nil {
		// Even if this read failed, a sibling may have recorded the uid.
		actor = prep.rollbackCopy(id, actor, observed)
	} else if actor == nil {
		actor = observed
	}
	if actor == nil {
		return !readFailed
	}
	uid := actor.GetMetadata().GetUid()
	if uid == "" {
		log.Printf("apiservice: ForkEnvironment: leaving copy %s/%s, which has no uid to delete by", atespace, id)
		return false
	}
	err := s.client.DeleteWithUID(ctx, atespace, id, uid)
	if err != nil && !errors.Is(err, ate.ErrNotFound) {
		log.Printf("apiservice: ForkEnvironment: deleting copy %s/%s: %v", atespace, id, err)
		return false
	}
	return true
}

// deleteForkTag deletes the tag of a failed fork on a context of its own,
// bounded by forkCleanupTimeout, and logs a failure other than NotFound. It
// reports whether the tag is gone.
func (s *Server) deleteForkTag(ctx context.Context, atespace, tagName string) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), forkCleanupTimeout)
	defer cancel()
	if err := s.client.DeleteTag(ctx, atespace, tagName); err != nil && !errors.Is(err, ate.ErrNotFound) {
		log.Printf("apiservice: ForkEnvironment: deleting tag %s/%s: %v", atespace, tagName, err)
		return false
	}
	return true
}

// createOutcomeUnknown reports whether a CreateActor or CreateTag error
// leaves it unknown whether the resource was stored: the call was cut off
// rather than refused. A NotFound is a refusal: the ate client wraps it in
// ate.ErrNotFound without its gRPC status, so status.Code alone reads it as
// Unknown.
func createOutcomeUnknown(err error) bool {
	if errors.Is(err, ate.ErrNotFound) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Unknown, codes.Internal, codes.Aborted:
		return true
	}
	return false
}

// forkIDs returns the ids of a fork's copies: req.ids, or "<prefix>-<i>"
// with req.id_prefix, else the source id (or source_snapshot) cut to 50
// characters and 6 random hex digits as the prefix.
func forkIDs(req *ateenvv1alpha.ForkEnvironmentRequest) ([]string, error) {
	count := int(req.GetCount())
	if count == 0 && len(req.GetIds()) > 0 {
		count = len(req.GetIds())
	}
	if count < 1 || count > MaxForkCount {
		return nil, fmt.Errorf("count %d is outside 1 to %d", count, MaxForkCount)
	}
	if len(req.GetIds()) > 0 {
		if req.GetIdPrefix() != "" {
			return nil, fmt.Errorf("ids and id_prefix are exclusive")
		}
		if len(req.GetIds()) != count {
			return nil, fmt.Errorf("%d ids for count %d", len(req.GetIds()), count)
		}
		seen := make(map[string]bool, count)
		for _, id := range req.GetIds() {
			if err := checkForkID(id); err != nil {
				return nil, err
			}
			if seen[id] {
				return nil, fmt.Errorf("id %q is repeated", id)
			}
			seen[id] = true
		}
		return req.GetIds(), nil
	}
	prefix := req.GetIdPrefix()
	if prefix == "" {
		base := req.GetId()
		if base == "" {
			base = req.GetSourceSnapshot()
		}
		if len(base) > 50 {
			base = strings.TrimRight(base[:50], "-")
		}
		prefix = base + "-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:6]
	}
	ids := make([]string, count)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s-%d", prefix, i)
		if err := checkForkID(ids[i]); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

// checkForkID refuses an id Substrate would refuse as an actor name, before
// the fork suspends the source and tags it.
func checkForkID(id string) error {
	if len(id) > maxShortNameLen || !shortName.MatchString(id) {
		return fmt.Errorf("id %q is not a k8s short name (lowercase alphanumerics and '-', at most %d characters)", id, maxShortNameLen)
	}
	return nil
}
