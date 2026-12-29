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
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/snapstore"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// DefaultSnapshotDeleteGrace is how long a snapshot marked deleting waits
	// before SweepSnapshots checks its borrowers and deletes its Substrate tag
	// (SN-7, SN-16). The window lets every replica's informer observe the
	// tombstone and lets in-flight CreateActor calls finish.
	DefaultSnapshotDeleteGrace = 60 * time.Second

	// snapshotDeleteTries is how many refused deferred deletes the sweep
	// counts before stopping for that snapshot (EM-I).
	snapshotDeleteTries = 5
	// snapshotDeleteTryInterval is the minimum gap between two counted
	// refusals of one snapshot across replicas, matching deadlineTryInterval.
	snapshotDeleteTryInterval = envstore.SweepInterval / 2
	// snapshotSweepWorkers bounds concurrent candidate reads and tag deletes
	// within one SweepSnapshots pass, matching deadlineSweepWorkers.
	snapshotSweepWorkers = 16
	// snapshotSweepRPCTimeout bounds each GetTag and SnapshotStore.Read inside
	// SweepSnapshots so one stalled call cannot hold a worker for the whole
	// sweep.
	snapshotSweepRPCTimeout = 5 * time.Second
	// snapshotSweepMinSpaceBudget is the floor on one atespace's share of a
	// deadline-bounded SweepSnapshots pass when many atespaces have due tags.
	// Atespace rotation reaches any remaining atespaces on later ticks.
	snapshotSweepMinSpaceBudget = 2 * time.Second

	// forkRecordWorkers caps concurrent detached goroutines writing ephemeral
	// fork-* snapshot store records (SN-7).
	forkRecordWorkers = 64
	// forkRecordWaitCap is the longest ForkEnvironment waits for a fork-*
	// record write before returning the copies while the detached write
	// continues.
	forkRecordWaitCap = time.Second
	// forkRecordDeadlineMargin stops ForkEnvironment from waiting on a fork-*
	// record write this long before the caller's deadline, matching
	// egressWaitDeadlineMargin so the caller receives the created copies.
	forkRecordDeadlineMargin = time.Second
	// forkRecordDrainTimeout is how long Server.Close waits for in-flight
	// detached fork-* record writes before canceling them.
	forkRecordDrainTimeout = 2 * time.Second
)

func (s *Server) wallNow() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

func errSnapshotStoreUnsynced() error {
	return status.Error(codes.Unavailable, "snapshot store has not synced yet")
}

func snapshotStoreReadErr(ctx context.Context, id string, err error) error {
	if cerr := callerContextErr(ctx); cerr != nil {
		return cerr
	}
	return status.Errorf(codes.Unavailable, "the snapshot store record of %q was not read: %v", id, err)
}

func snapshotStoreWriteErr(ctx context.Context, id string, err error) error {
	if cerr := callerContextErr(ctx); cerr != nil {
		return cerr
	}
	return status.Errorf(codes.Unavailable, "the snapshot store record of %q was not written: %v", id, err)
}

func snapshotStoreOrigin(id string) string {
	if strings.HasPrefix(id, forkTagPrefix) {
		return snapstore.OriginFork
	}
	return snapstore.OriginUser
}

// attachSnapshotRecord applies a matching-UID record's deleting tombstone,
// deadline, and cloned labels to snap (SN-9, SN-10, SN-16).
func attachSnapshotRecord(snap *ateenvv1alpha.Snapshot, r snapstore.Record) {
	if !r.DeletingSince.IsZero() {
		snap.Status = ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING
	}
	if !r.ExpireTime.IsZero() {
		snap.ExpireTime = timestamppb.New(r.ExpireTime)
	}
	if len(r.Labels) > 0 {
		snap.Labels = maps.Clone(r.Labels)
	}
}

// withSnapshotMetadata applies the informer's deleting tombstone, deadline, and
// labels to snap when the cached record matches uid (EM-D, SN-9, SN-10,
// SN-16). A stale record for another UID is ignored. An unreadable record is
// logged and ignored so reads stay usable; SweepOrphans deletes and reports it
// after its grace period.
func (s *Server) withSnapshotMetadata(snap *ateenvv1alpha.Snapshot, uid string) *ateenvv1alpha.Snapshot {
	if s.SnapshotStore == nil || snap == nil || uid == "" {
		return snap
	}
	r, ok, err := s.SnapshotStore.Get(snap.GetAtespace(), snap.GetId())
	if err != nil {
		log.Printf("apiservice: snapshot %s/%s: ignoring unreadable snapshot store record: %v", snap.GetAtespace(), snap.GetId(), err)
		return snap
	}
	if !ok || r.UID != uid {
		return snap
	}
	attachSnapshotRecord(snap, r)
	return snap
}

// lookupDeletingSnapshot checks the informer for a deleting or failed record
// without calling the Kubernetes API (EM-D, SN-16). It fails closed with
// Unavailable when the store is unsynced, when the cached record is invalid,
// or when a deleting record exists and uid is empty. It returns (true, nil)
// when a deleting or failed record exists for a different non-empty UID.
func (s *Server) lookupDeletingSnapshot(atespace, id, uid string) (bool, error) {
	if s.SnapshotStore == nil {
		return false, nil
	}
	if !s.SnapshotStore.HasSynced() {
		return false, errSnapshotStoreUnsynced()
	}
	r, ok, err := s.SnapshotStore.Get(atespace, id)
	if err != nil {
		return false, status.Errorf(codes.Unavailable, "snapshot %q record is invalid: %v", id, err)
	}
	if !ok || r.DeletingSince.IsZero() {
		return false, nil
	}
	if uid == "" {
		return false, status.Errorf(codes.Unavailable, "snapshot %q has no uid and cannot be checked against its deleting record", id)
	}
	if r.UID == uid {
		return false, status.Errorf(codes.FailedPrecondition, "snapshot %q is not ready (status %s)", id, ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING)
	}
	return true, nil
}

// checkSnapshotNotDeleting refuses clones of a snapshot whose informer record
// for uid is marked deleting or failed (SN-16). It makes no Kubernetes API
// call (EM-D) and fails closed with Unavailable when the store is unsynced,
// the cached record cannot be decoded, or uid is empty alongside a deleting
// record.
func (s *Server) checkSnapshotNotDeleting(atespace, id, uid string) error {
	_, err := s.lookupDeletingSnapshot(atespace, id, uid)
	return err
}

// recheckSnapshotNotDeleting repeats checkSnapshotNotDeleting after a slow
// step such as ListActorTemplates or useDirectTemplate (SN-16). When the
// informer holds a deleting or failed record for a UID other than snapUID, it
// calls GetTag once to distinguish a stale tombstone from a recreated tag that
// is gone, hidden, deleting, or no longer ready. It makes no Kubernetes API
// call (EM-D).
func (s *Server) recheckSnapshotNotDeleting(ctx context.Context, atespace, id, snapUID string) error {
	otherUID, err := s.lookupDeletingSnapshot(atespace, id, snapUID)
	if err != nil || !otherUID {
		return err
	}
	tag, err := s.client.GetTag(ctx, atespace, id)
	if err != nil {
		return toGRPCError(err)
	}
	return s.checkReadySnapshotTag(atespace, id, tag)
}

// confirmDeletableTagUID re-reads the live Substrate tag and verifies it still
// exists, still holds uid, and remains deletable through ate-env-api.
func (s *Server) confirmDeletableTagUID(ctx context.Context, atespace, id, uid string) error {
	cur, err := s.client.GetTag(ctx, atespace, id)
	if errors.Is(err, ate.ErrNotFound) {
		return status.Errorf(codes.NotFound, "snapshot %q was deleted before its record was written", id)
	}
	if err != nil {
		return toGRPCError(err)
	}
	if cur.GetMetadata().GetUid() != uid {
		return status.Errorf(codes.Aborted, "snapshot %q changed before its record was written", id)
	}
	return checkDeletableTag(atespace, id, cur)
}

func (s *Server) putSnapshotDeleting(ctx context.Context, desired snapstore.Record) error {
	desired.DeletingSince = s.wallNow().UTC()
	writeCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	defer cancel()
	return s.SnapshotStore.Put(writeCtx, desired)
}

func (s *Server) readSnapshotRecord(ctx context.Context, atespace, id string) (snapstore.Record, bool, error) {
	readCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	defer cancel()
	return s.SnapshotStore.Read(readCtx, atespace, id)
}

func mergeSnapshotMetadata(dst *snapstore.Record, desired snapstore.Record) bool {
	changed := false
	if desired.GCWhenUnreferenced && !dst.GCWhenUnreferenced {
		dst.GCWhenUnreferenced = true
		changed = true
	}
	if dst.TemplateName == "" && desired.TemplateName != "" {
		dst.TemplateName = desired.TemplateName
		changed = true
	}
	return changed
}

// markSnapshotDeleting writes or updates the deleting tombstone for desired
// (SN-7, SN-16). It refreshes DeletingSince right before each Put, Update, or
// Replace that starts a new deletion window, and bounds each store read and
// write with storeWriteTimeout so a slow call cannot consume the grace window.
// When the API server already holds a non-failed deleting record for
// desired.UID, it keeps the earlier DeletingSince (merging GCWhenUnreferenced
// and an empty TemplateName when set) so repeated calls do not stall cleanup.
// When the existing record for desired.UID is active or failed, it updates the
// record in place to deleting with a fresh DeletingSince and zeroed refusal
// counts (mirroring SetEnvironmentTimeToLive, EM-15). When an existing object
// holds another UID or is unreadable, it re-reads the tag before replacing
// with UID and resource version preconditions (EM-14).
func (s *Server) markSnapshotDeleting(ctx context.Context, desired snapstore.Record) error {
	for try := range storeWriteTries {
		if try > 0 {
			if err := s.confirmDeletableTagUID(ctx, desired.Atespace, desired.ID, desired.UID); err != nil {
				return err
			}
		}

		var (
			existing snapstore.Record
			found    bool
			fromAPI  bool
			err      error
		)
		if try == 0 {
			existing, found, err = s.SnapshotStore.Get(desired.Atespace, desired.ID)
			if err == nil && !found {
				// Fast path when no record is cached: Put creates the object
				// in one call, or returns the API server's copy on conflict.
				putErr := s.putSnapshotDeleting(ctx, desired)
				if putErr == nil {
					return nil
				}
				var exists *snapstore.ExistsError
				if !errors.As(putErr, &exists) {
					return snapshotStoreWriteErr(ctx, desired.ID, putErr)
				}
				existing, found, fromAPI = exists.Existing, true, true
			}
		}

		// Trust the informer only when we will update an object of the same
		// tag UID, because Update carries its UID and resource version. A
		// decision that may write nothing (already deleting), another UID, an
		// unreadable object, and every retry read from the API server.
		trustedUpdate := try == 0 && err == nil && found && existing.UID == desired.UID &&
			(existing.DeletingSince.IsZero() || existing.DeleteFailed)
		if !fromAPI && !trustedUpdate {
			existing, found, err = s.readSnapshotRecord(ctx, desired.Atespace, desired.ID)
			if err != nil {
				return snapshotStoreWriteErr(ctx, desired.ID, err)
			}
			if !found {
				putErr := s.putSnapshotDeleting(ctx, desired)
				if putErr == nil {
					return nil
				}
				var exists *snapstore.ExistsError
				if !errors.As(putErr, &exists) {
					return snapshotStoreWriteErr(ctx, desired.ID, putErr)
				}
				existing = exists.Existing
			}
		}

		retry, err := s.applyExistingSnapshotDeleting(ctx, desired, existing)
		if !retry {
			return err
		}
	}
	return status.Errorf(codes.Aborted, "the snapshot store record of %q changed on each of %d tries; try again", desired.ID, storeWriteTries)
}

func (s *Server) applyExistingSnapshotDeleting(ctx context.Context, desired, existing snapstore.Record) (bool, error) {
	var err error
	if existing.UID == desired.UID {
		next := existing
		if !existing.DeletingSince.IsZero() && !existing.DeleteFailed {
			if !mergeSnapshotMetadata(&next, desired) {
				return false, nil
			}
		} else {
			next.DeletingSince = s.wallNow().UTC()
			next.DeleteFailures = 0
			next.LastDeleteFailure = time.Time{}
			next.DeleteFailed = false
			mergeSnapshotMetadata(&next, desired)
		}
		writeCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
		err = s.SnapshotStore.Update(writeCtx, next, existing)
		cancel()
	} else {
		// EM-14: confirm our tag still owns the name after reading the
		// conflicting object, so a late write never overwrites a newer tag.
		if err := s.confirmDeletableTagUID(ctx, desired.Atespace, desired.ID, desired.UID); err != nil {
			return false, err
		}
		desired.DeletingSince = s.wallNow().UTC()
		writeCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
		err = s.SnapshotStore.Replace(writeCtx, desired, existing)
		cancel()
	}
	if err == nil {
		return false, nil
	}
	var exists *snapstore.ExistsError
	if errors.Is(err, snapstore.ErrObjectChanged) || errors.As(err, &exists) {
		return true, nil
	}
	return false, snapshotStoreWriteErr(ctx, desired.ID, err)
}

// forkRecordPool bounds concurrent detached fork-* snapshot store writes and
// drains them on Server.Close. Its zero value is ready for use.
type forkRecordPool struct {
	mu      sync.Mutex
	slots   chan struct{}
	closed  bool
	nextID  uint64
	cancels map[uint64]context.CancelFunc
	wg      sync.WaitGroup
}

// start acquires a slot (waiting on waitCtx when non-nil) and runs fn in a
// detached goroutine capped at storeWriteTimeout. It returns a nil channel
// when the pool is closed or no slot becomes free before waitCtx ends.
func (p *forkRecordPool) start(ctx, waitCtx context.Context, fn func(context.Context)) (<-chan struct{}, bool) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, true
	}
	if p.slots == nil {
		p.slots = make(chan struct{}, forkRecordWorkers)
	}
	slots := p.slots
	p.mu.Unlock()

	select {
	case slots <- struct{}{}:
	default:
		if waitCtx == nil {
			return nil, false
		}
		select {
		case slots <- struct{}{}:
		case <-waitCtx.Done():
			return nil, false
		}
	}

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		cancel()
		<-slots
		return nil, true
	}
	p.nextID++
	id := p.nextID
	if p.cancels == nil {
		p.cancels = make(map[uint64]context.CancelFunc)
	}
	p.cancels[id] = cancel
	p.wg.Add(1)
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer p.wg.Done()
		defer func() {
			cancel()
			p.mu.Lock()
			delete(p.cancels, id)
			p.mu.Unlock()
			<-slots
		}()
		fn(writeCtx)
	}()
	return done, false
}

// close rejects new writes, waits up to forkRecordDrainTimeout for active
// writes to finish, then cancels any still running and waits for them to exit.
func (p *forkRecordPool) close() {
	p.mu.Lock()
	p.closed = true
	active := len(p.cancels)
	p.mu.Unlock()
	if active == 0 {
		p.wg.Wait()
		return
	}
	timer := time.AfterFunc(forkRecordDrainTimeout, func() {
		p.mu.Lock()
		for _, cancel := range p.cancels {
			cancel()
		}
		p.mu.Unlock()
	})
	p.wg.Wait()
	timer.Stop()
}

// recordForkTag writes the snapstore GC record for an ephemeral fork-* tag
// once the last coalesced ForkEnvironment holder releases it and at least one
// caller succeeded (SN-7). It runs in a bounded detached goroutine capped at
// storeWriteTimeout so a canceled last holder still records the tag. The caller
// waits at most forkRecordWaitCap, stopping at least forkRecordDeadlineMargin
// before ctx's deadline or at once on cancellation, so a stalled Kubernetes
// API does not hold ForkEnvironment past the caller's deadline. Failures and
// dropped writes are logged as warnings; the created copies and tag stay
// intact.
func (s *Server) recordForkTag(ctx context.Context, atespace, tagName, tagUID, sourceID, templateName, templateUID string) {
	if s.SnapshotStore == nil {
		return
	}
	if tagUID == "" {
		log.Printf("apiservice: ForkEnvironment: warning: leaving fork tag %s/%s without a snapshot store record because it has no uid", atespace, tagName)
		return
	}
	rec := snapstore.Record{
		Atespace:           atespace,
		ID:                 tagName,
		UID:                tagUID,
		TemplateName:       templateName,
		TemplateUID:        templateUID,
		SourceEnvID:        sourceID,
		Origin:             snapstore.OriginFork,
		GCWhenUnreferenced: true,
	}

	var (
		waitCtx    context.Context
		cancelWait context.CancelFunc
	)
	if ctx.Err() == nil {
		wait := forkRecordWaitCap
		if dl, ok := ctx.Deadline(); ok {
			wait = min(wait, time.Until(dl)-forkRecordDeadlineMargin)
		}
		if wait > 0 {
			waitCtx, cancelWait = context.WithTimeout(ctx, wait)
			defer cancelWait()
		}
	}

	done, closed := s.forkRecords.start(ctx, waitCtx, func(writeCtx context.Context) {
		if err := s.markSnapshotDeleting(writeCtx, rec); err != nil && status.Code(err) != codes.NotFound {
			log.Printf("apiservice: ForkEnvironment: warning: recording fork tag %s/%s (uid %s) for cleanup failed: %v; the tag stays until deleted manually",
				atespace, tagName, tagUID, err)
		}
	})
	if done == nil {
		if closed {
			log.Printf("apiservice: ForkEnvironment: warning: leaving fork tag %s/%s (uid %s) without a snapshot store record because the server is closing; the tag stays until deleted manually",
				atespace, tagName, tagUID)
			return
		}
		log.Printf("apiservice: ForkEnvironment: warning: leaving fork tag %s/%s (uid %s) without a snapshot store record because %d background record writes are busy; the tag stays until deleted manually",
			atespace, tagName, tagUID, forkRecordWorkers)
		return
	}
	if waitCtx == nil {
		return
	}
	select {
	case <-done:
	case <-waitCtx.Done():
	}
}

// removeSnapshotObjectForUID removes the snapshot ConfigMap after a forced
// DeleteTag or rollback DeleteTag succeeds, only when the API server's copy
// still holds uid (SN-10, SN-16). Reading from the API server catches records
// not yet delivered to this replica's informer and avoids stale resource
// versions; Delete's UID and resource version preconditions protect any newer
// record written afterward. Failures are logged and left for SweepOrphans
// (mirroring EM-6).
func (s *Server) removeSnapshotObjectForUID(ctx context.Context, op, atespace, id, uid string) {
	if s.SnapshotStore == nil {
		return
	}
	rmCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	defer cancel()
	rec, found, err := s.SnapshotStore.Read(rmCtx, atespace, id)
	if err != nil {
		log.Printf("apiservice: %s %s/%s: %v; the orphan sweep removes the object", op, atespace, id, err)
		return
	}
	if !found {
		return
	}
	if rec.UID == "" {
		log.Printf("apiservice: %s %s/%s: snapshot store record is unreadable and stays in place; the orphan sweep removes only labeled snapshot objects", op, atespace, id)
		return
	}
	if rec.UID != uid {
		return
	}
	if err := s.SnapshotStore.Delete(rmCtx, rec); err != nil {
		log.Printf("apiservice: %s %s/%s: %v; the orphan sweep removes the object", op, atespace, id, err)
	}
}

// deleteSnapshotObject removes a snapshot ConfigMap whose tag is gone or
// replaced, using the object UID and resource version of record. Failures are
// logged and left for the next sweep or SweepOrphans.
func (s *Server) deleteSnapshotObject(ctx context.Context, record snapstore.Record) {
	delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	defer cancel()
	if err := s.SnapshotStore.Delete(delCtx, record); err != nil {
		log.Printf("snapshot store: deleting record %s/%s: %v; the orphan sweep removes the object", record.Atespace, record.ID, err)
	}
}

// TagUIDs returns the UID of each Substrate Tag in atespace, keyed by ID, for
// snapstore.Store.SweepOrphans.
func (s *Server) TagUIDs(ctx context.Context, atespace string) (map[string]string, error) {
	tags, err := s.client.ListTags(ctx, atespace)
	if err != nil {
		return nil, err
	}
	uids := make(map[string]string, len(tags))
	for _, t := range tags {
		uids[t.GetMetadata().GetName()] = t.GetMetadata().GetUid()
	}
	return uids, nil
}

type snapshotDeleteCandidate struct {
	atespace string
	id       string
	liveUID  string
	version  int64
	tagURI   string
}

func isDueDeleting(r snapstore.Record, now time.Time) bool {
	return r.UID != "" && !r.DeletingSince.IsZero() && !r.DeleteFailed &&
		!r.DeletingSince.Add(DefaultSnapshotDeleteGrace).After(now)
}

func (s *Server) readDueSnapshotRecord(ctx context.Context, atespace, id string, now time.Time) (snapstore.Record, bool, error) {
	readCtx, cancel := context.WithTimeout(ctx, snapshotSweepRPCTimeout)
	defer cancel()
	r, found, err := s.SnapshotStore.Read(readCtx, atespace, id)
	if err != nil {
		return snapstore.Record{}, false, err
	}
	if !found || !isDueDeleting(r, now) {
		return snapstore.Record{}, false, nil
	}
	return r, true, nil
}

// SweepSnapshots transitions expired active snapshots into deferred deletion
// (SN-10) and deletes each snapshot marked deleting in SnapshotStore whose
// DefaultSnapshotDeleteGrace has elapsed at now and that has zero borrowing
// actors (SN-7, SN-16). It returns the number of Substrate tags deleted and
// any errors joined. Without SnapshotStore it does nothing.
//
// Expired active records are shuffled per atespace, rotated across ticks, and
// interleaved across atespaces with up to snapshotSweepWorkers workers. Each
// worker re-reads the ConfigMap from the API server (EM-F, 5 s cap) and updates
// it to deleting with DeletingSince set to the later of now and the wall clock
// (10 s cap, preserving labels and expire_time). When the client rate limiter
// refuses to wait within the deadline, expiry stops dispatching new items and
// returns one summary error plus a sweep timeout. When ctx has a deadline and
// due-deleting records also exist, expiry gets half of the remaining time so an
// expiry backlog cannot starve deferred deletes. When no due-deleting records
// exist, SweepSnapshots calls ListActors zero times and leaves the delete-phase
// atespace cursor unchanged.
//
// Atespaces rotate and candidates shuffle across ticks so a backlog or stalled
// RPC cannot starve later items. When ctx has a deadline, each atespace gets a
// fair share of the remaining time (at least snapshotSweepMinSpaceBudget when
// available), and the prepare phase gets half of that share so ready
// candidates still reach ListActors and deletion.
//
// For each atespace with due candidates, SweepSnapshots reads each live
// Substrate Tag via GetTag before calling ListActors once for that atespace (0
// times when no eligible live tag remains). Capturing the tag's version and
// durable URI before ListActors ensures a concurrent PENDING-to-READY
// finalization or scope promotion fails DeleteTag with Aborted. It re-reads
// the ConfigMap from the Kubernetes API server (EM-F) only for unborrowed
// candidates before DeleteTag, and before deleting a stale record or counting
// a refusal, so borrowed tags send no Kubernetes reads. Permanent refusals
// (FailedPrecondition from DeleteTag, a golden tag, or a scope other than
// TAG_SCOPE_ATESPACE) are counted in the ConfigMap with a 15 s deduplication
// window; after snapshotDeleteTries the record is marked
// ate-env.dev/snapshot-state=failed (and ate-env.dev/snapshot-deadline=failed
// when expire_time is set) and reported once in a log line and in
// ate_env_api_snapshot_delete_failed_total (EM-I).
func (s *Server) SweepSnapshots(ctx context.Context, now time.Time) (int, error) {
	if s.SnapshotStore == nil {
		return 0, nil
	}
	if !s.SnapshotStore.HasSynced() {
		return 0, errors.New("apiservice: snapshot store has not synced yet")
	}
	expired := s.SnapshotStore.Expired(now)
	due := s.SnapshotStore.DeletingDue(DefaultSnapshotDeleteGrace, now)
	if len(expired) == 0 && len(due) == 0 {
		return 0, nil
	}

	tick := s.snapshotSweepTick.Add(1) - 1
	rng := rand.New(rand.NewPCG(tick, 1))

	var (
		deleted    int
		started    int
		errs       []error
		timeoutErr error
	)
	noteTimeout := func(err error) {
		if err == nil {
			return
		}
		if cerr := ctx.Err(); cerr != nil {
			timeoutErr = cerr
			return
		}
		if timeoutErr == nil {
			timeoutErr = err
		}
	}

	if len(expired) > 0 {
		if err := ctx.Err(); err != nil {
			noteTimeout(err)
		} else if expireCtx, cancelExpire, ok := snapshotExpireContext(ctx, len(due) > 0); !ok {
			noteTimeout(context.DeadlineExceeded)
		} else {
			expired = orderExpiredSnapshots(expired, tick, rng)
			expErrs, expTimeout := s.expireSnapshots(expireCtx, expired, now)
			cancelExpire()
			errs = append(errs, expErrs...)
			noteTimeout(expTimeout)
		}
	}
	if len(due) == 0 {
		if timeoutErr != nil {
			errs = append(errs, snapshotSweepTimeoutErr(timeoutErr))
		}
		return 0, errors.Join(errs...)
	}

	bySpace := make(map[string][]snapstore.Record)
	for _, r := range due {
		bySpace[r.Atespace] = append(bySpace[r.Atespace], r)
	}
	spaces := slices.Sorted(maps.Keys(bySpace))
	rotateStrings(spaces, s.snapshotSweepSpaceCursor.Load())

	for i, atespace := range spaces {
		if err := ctx.Err(); err != nil {
			noteTimeout(err)
			break
		}
		spaceCtx, cancelSpace, prepCtx, cancelPrep, ok := snapshotSpaceContexts(ctx, len(spaces)-i)
		if !ok {
			noteTimeout(context.DeadlineExceeded)
			break
		}
		started++

		seen := bySpace[atespace]
		rng.Shuffle(len(seen), func(a, b int) { seen[a], seen[b] = seen[b], seen[a] })
		eligible, prepErrs, prepTimeout := s.prepareSnapshotDeletes(prepCtx, seen, now)
		cancelPrep()
		errs = append(errs, prepErrs...)
		noteTimeout(prepTimeout)
		if len(eligible) == 0 {
			cancelSpace()
			continue
		}
		if err := spaceCtx.Err(); err != nil {
			noteTimeout(err)
			cancelSpace()
			if ctx.Err() != nil {
				break
			}
			continue
		}

		actors, err := s.client.List(spaceCtx, atespace)
		if err != nil {
			log.Printf("snapshot store: listing actors in %q failed; skipping %d snapshot deletes: %v", atespace, len(eligible), err)
			errs = append(errs, fmt.Errorf("snapshot sweep: listing actors in %q: %w", atespace, err))
			cancelSpace()
			continue
		}
		borrowed := borrowedTagURIs(actors)
		var unborrowed []snapshotDeleteCandidate
		for _, c := range eligible {
			if c.tagURI != "" && borrowed[c.tagURI] {
				continue
			}
			unborrowed = append(unborrowed, c)
		}
		if len(unborrowed) == 0 {
			cancelSpace()
			continue
		}

		rng.Shuffle(len(unborrowed), func(a, b int) { unborrowed[a], unborrowed[b] = unborrowed[b], unborrowed[a] })
		n, delErrs, delTimeout := s.deleteUnborrowedSnapshots(spaceCtx, unborrowed, now)
		cancelSpace()
		deleted += n
		errs = append(errs, delErrs...)
		noteTimeout(delTimeout)
	}

	if started > 0 && len(spaces) > 1 {
		step := uint64(1)
		if started < len(spaces) {
			step = uint64(started)
		}
		s.snapshotSweepSpaceCursor.Add(step)
	}
	if timeoutErr != nil {
		noteTimeout(ctx.Err())
		errs = append(errs, snapshotSweepTimeoutErr(timeoutErr))
	}
	return deleted, errors.Join(errs...)
}

func snapshotExpireContext(ctx context.Context, hasDue bool) (context.Context, context.CancelFunc, bool) {
	noop := func() {}
	dl, hasDL := ctx.Deadline()
	if !hasDL {
		return ctx, noop, true
	}
	rem := time.Until(dl)
	if rem <= 0 {
		return nil, nil, false
	}
	if !hasDue {
		return ctx, noop, true
	}
	expireCtx, cancel := context.WithTimeout(ctx, max(rem/2, time.Nanosecond))
	return expireCtx, cancel, true
}

// orderExpiredSnapshots shuffles expired records within each atespace, rotates
// the sorted atespace order by tick, and interleaves one record per atespace
// per round so one atespace's backlog cannot bury another's.
func orderExpiredSnapshots(expired []snapstore.Record, tick uint64, rng *rand.Rand) []snapstore.Record {
	bySpace := make(map[string][]snapstore.Record)
	for _, r := range expired {
		bySpace[r.Atespace] = append(bySpace[r.Atespace], r)
	}
	spaces := slices.Sorted(maps.Keys(bySpace))
	rotateStrings(spaces, tick)
	queues := make([][]snapstore.Record, len(spaces))
	for i, space := range spaces {
		q := bySpace[space]
		rng.Shuffle(len(q), func(a, b int) { q[a], q[b] = q[b], q[a] })
		queues[i] = q
	}
	if len(queues) == 1 {
		return queues[0]
	}
	out := make([]snapstore.Record, 0, len(expired))
	for len(queues) > 0 {
		next := queues[:0]
		for _, q := range queues {
			out = append(out, q[0])
			if len(q) > 1 {
				next = append(next, q[1:])
			}
		}
		queues = next
	}
	return out
}

// isRateLimitDeadlineErr reports whether err is golang.org/x/time/rate's
// deadline refusal (also wrapped by client-go's rest.Request), which does not
// wrap context.DeadlineExceeded.
func isRateLimitDeadlineErr(err error) bool {
	if err == nil {
		return false
	}
	_, rest, ok := strings.Cut(err.Error(), "rate: Wait(n=")
	return ok && strings.Contains(rest, ") would exceed context deadline")
}

func (s *Server) expireSnapshots(ctx context.Context, expired []snapstore.Record, now time.Time) ([]error, error) {
	// Cancel only dispatchCtx on a rate-limiter deadline refusal so in-flight
	// workers that already reserved a token can still finish within ctx.
	dispatchCtx, stopDispatch := context.WithCancel(ctx)
	defer stopDispatch()
	var (
		wg           sync.WaitGroup
		mu           sync.Mutex
		errs         []error
		timeoutErr   error
		firstRateErr error
		rateLimited  int
		skipped      int
		slots        = make(chan struct{}, min(len(expired), snapshotSweepWorkers))
	)
	for i, seen := range expired {
		if !acquireSweepSlot(dispatchCtx, slots) {
			skipped = len(expired) - i
			if cerr := ctx.Err(); cerr != nil {
				timeoutErr = cerr
			}
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := s.expireSnapshot(ctx, seen, now); err != nil {
				mu.Lock()
				if isRateLimitDeadlineErr(err) {
					rateLimited++
					if firstRateErr == nil {
						firstRateErr = err
					}
					stopDispatch()
				} else {
					errs = append(errs, err)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if rateLimited > 0 {
		errs = append(errs, fmt.Errorf("snapshot sweep: client rate limiter refused %d expiry call(s) within the deadline and skipped %d remaining: %w", rateLimited, skipped, firstRateErr))
		if timeoutErr == nil {
			timeoutErr = context.DeadlineExceeded
		}
	}
	return errs, timeoutErr
}

func (s *Server) expireSnapshot(ctx context.Context, seen snapstore.Record, now time.Time) error {
	// EM-F: re-read from the API server so a recent SetSnapshotTimeToLive
	// extension or clear, UID replacement, or deletion wins over a late cache.
	readCtx, cancelRead := context.WithTimeout(ctx, snapshotSweepRPCTimeout)
	r, found, err := s.SnapshotStore.Read(readCtx, seen.Atespace, seen.ID)
	cancelRead()
	if err != nil {
		return err
	}
	if !found || r.UID == "" || r.UID != seen.UID || !r.DeletingSince.IsZero() || r.DeleteFailed ||
		r.ExpireTime.IsZero() || r.ExpireTime.After(now) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deletingSince := now
	if wall := s.wallNow(); wall.After(deletingSince) {
		deletingSince = wall
	}
	next := r
	next.DeletingSince = deletingSince.UTC()
	next.DeleteFailures = 0
	next.LastDeleteFailure = time.Time{}
	next.DeleteFailed = false
	// Derive from ctx (without WithoutCancel) so a stalled Update stops at the
	// expiry sub-deadline and cannot starve deferred deletes.
	if err := s.updateSnapshotRecord(ctx, next, r); err != nil {
		if errors.Is(err, snapstore.ErrObjectChanged) {
			return nil
		}
		return err
	}
	return nil
}

func snapshotSpaceContexts(ctx context.Context, remainingSpaces int) (context.Context, context.CancelFunc, context.Context, context.CancelFunc, bool) {
	dl, hasDL := ctx.Deadline()
	if !hasDL {
		noop := func() {}
		return ctx, noop, ctx, noop, true
	}
	rem := time.Until(dl)
	if rem <= 0 {
		return nil, nil, nil, nil, false
	}
	spaceBudget := rem
	if remainingSpaces > 1 {
		share := rem / time.Duration(remainingSpaces)
		spaceBudget = min(rem, max(share, snapshotSweepMinSpaceBudget))
	}
	spaceCtx, cancelSpace := context.WithTimeout(ctx, spaceBudget)
	prepCtx, cancelPrep := context.WithTimeout(spaceCtx, max(spaceBudget/2, time.Nanosecond))
	return spaceCtx, cancelSpace, prepCtx, cancelPrep, true
}

func rotateStrings(items []string, offset uint64) {
	if len(items) <= 1 {
		return
	}
	k := int(offset % uint64(len(items)))
	if k == 0 {
		return
	}
	slices.Reverse(items[:k])
	slices.Reverse(items[k:])
	slices.Reverse(items)
}

func snapshotSweepTimeoutErr(err error) error {
	return fmt.Errorf("the snapshot sweep ran out of time; the snapshots it did not reach wait for the next one: %w", err)
}

func borrowedTagURIs(actors []*ateapipb.Actor) map[string]bool {
	borrowed := make(map[string]bool)
	for _, a := range actors {
		if uri := borrowedTagURI(a); uri != "" {
			borrowed[uri] = true
		}
	}
	return borrowed
}

func (s *Server) prepareSnapshotDeletes(ctx context.Context, seen []snapstore.Record, now time.Time) ([]snapshotDeleteCandidate, []error, error) {
	var (
		wg         sync.WaitGroup
		mu         sync.Mutex
		eligible   []snapshotDeleteCandidate
		errs       []error
		timeoutErr error
		slots      = make(chan struct{}, min(len(seen), snapshotSweepWorkers))
	)
	for _, item := range seen {
		if !acquireSweepSlot(ctx, slots) {
			timeoutErr = ctx.Err()
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			cand, ok, err := s.prepareSnapshotDelete(ctx, item, now)
			mu.Lock()
			defer mu.Unlock()
			if ok {
				eligible = append(eligible, cand)
			}
			if err != nil {
				errs = append(errs, err)
			}
		})
	}
	wg.Wait()
	slices.SortFunc(eligible, func(a, b snapshotDeleteCandidate) int {
		return strings.Compare(a.id, b.id)
	})
	return eligible, errs, timeoutErr
}

func (s *Server) prepareSnapshotDelete(ctx context.Context, seen snapstore.Record, now time.Time) (snapshotDeleteCandidate, bool, error) {
	getCtx, cancelGet := context.WithTimeout(ctx, snapshotSweepRPCTimeout)
	tag, err := s.client.GetTag(getCtx, seen.Atespace, seen.ID)
	cancelGet()
	if errors.Is(err, ate.ErrNotFound) {
		// EM-F: re-read before deleting, and remove only the UID observed
		// before GetTag so a tag recreated afterward keeps its record.
		r, ok, readErr := s.readDueSnapshotRecord(ctx, seen.Atespace, seen.ID, now)
		if readErr != nil {
			return snapshotDeleteCandidate{}, false, readErr
		}
		if ok && r.UID == seen.UID {
			s.deleteSnapshotObject(ctx, r)
		}
		return snapshotDeleteCandidate{}, false, nil
	}
	if err != nil {
		log.Printf("snapshot store: reading tag %s/%s failed; skipping for this sweep: %v", seen.Atespace, seen.ID, err)
		return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: reading tag %s/%s: %w", seen.Atespace, seen.ID, err)
	}

	liveUID := tag.GetMetadata().GetUid()
	if liveUID == "" {
		log.Printf("snapshot store: tag %s/%s has no uid; skipping for this sweep", seen.Atespace, seen.ID)
		return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: tag %s/%s has no uid", seen.Atespace, seen.ID)
	}
	if liveUID != seen.UID {
		r, ok, readErr := s.readDueSnapshotRecord(ctx, seen.Atespace, seen.ID, now)
		if readErr != nil {
			return snapshotDeleteCandidate{}, false, readErr
		}
		if !ok {
			return snapshotDeleteCandidate{}, false, nil
		}
		if r.UID == seen.UID {
			s.deleteSnapshotObject(ctx, r)
			return snapshotDeleteCandidate{}, false, nil
		}
		if r.UID != liveUID {
			// Another UID appeared after GetTag; leave it for the next sweep.
			return snapshotDeleteCandidate{}, false, nil
		}
		seen = r
	}
	if err := checkDeletableTag(seen.Atespace, seen.ID, tag); err != nil {
		if ctx.Err() != nil {
			return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: refusing tag %s/%s: %w", seen.Atespace, seen.ID, err)
		}
		r, ok, readErr := s.readDueSnapshotRecord(ctx, seen.Atespace, seen.ID, now)
		if readErr != nil {
			return snapshotDeleteCandidate{}, false, readErr
		}
		if !ok || r.UID != liveUID {
			return snapshotDeleteCandidate{}, false, nil
		}
		if ctx.Err() != nil {
			return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: refusing tag %s/%s: %w", seen.Atespace, seen.ID, err)
		}
		return snapshotDeleteCandidate{}, false, s.recordSnapshotDeleteRefusal(ctx, r, now, err)
	}

	version := tag.GetMetadata().GetVersion()
	if version <= 0 {
		// Substrate assigns version >= 1, and DeleteOptions.version == 0 skips
		// the version guard against concurrent finalization or promotion.
		log.Printf("snapshot store: tag %s/%s (uid %s) has non-positive version %d; skipping for this sweep", seen.Atespace, seen.ID, liveUID, version)
		return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: tag %s/%s has non-positive version %d", seen.Atespace, seen.ID, version)
	}

	return snapshotDeleteCandidate{
		atespace: seen.Atespace,
		id:       seen.ID,
		liveUID:  liveUID,
		version:  version,
		tagURI:   tag.GetStatus().GetSnapshot().GetDurableSnapshot().GetObject().GetSnapshotUri(),
	}, true, nil
}

func (s *Server) deleteUnborrowedSnapshots(ctx context.Context, candidates []snapshotDeleteCandidate, now time.Time) (int, []error, error) {
	var (
		wg         sync.WaitGroup
		mu         sync.Mutex
		deleted    int
		errs       []error
		timeoutErr error
		slots      = make(chan struct{}, min(len(candidates), snapshotSweepWorkers))
	)
	for _, c := range candidates {
		if !acquireSweepSlot(ctx, slots) {
			timeoutErr = ctx.Err()
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			done, err := s.deleteSnapshotCandidate(ctx, c, now)
			mu.Lock()
			defer mu.Unlock()
			if done {
				deleted++
			}
			if err != nil {
				errs = append(errs, err)
			}
		})
	}
	wg.Wait()
	return deleted, errs, timeoutErr
}

func (s *Server) deleteSnapshotCandidate(ctx context.Context, c snapshotDeleteCandidate, now time.Time) (bool, error) {
	// EM-F: the API server's copy decides, because the informer can lag.
	// Skip when r.UID differs from c.liveUID because a newer tag may have
	// replaced it after GetTag.
	r, ok, err := s.readDueSnapshotRecord(ctx, c.atespace, c.id, now)
	if err != nil {
		return false, err
	}
	if !ok || r.UID != c.liveUID {
		return false, nil
	}

	delCtx, cancelDel := context.WithTimeout(ctx, storeWriteTimeout)
	err = s.client.DeleteTagWithPrecondition(delCtx, r.Atespace, r.ID, r.UID, c.version)
	cancelDel()
	switch code := status.Code(err); {
	case err == nil:
		s.deleteSnapshotObject(ctx, r)
		return true, nil
	case errors.Is(err, ate.ErrNotFound):
		s.deleteSnapshotObject(ctx, r)
		return false, nil
	case code == codes.Aborted:
		log.Printf("snapshot store: delete of %s/%s (tag %s, version %d) aborted; the next sweep tries again: %v",
			r.Atespace, r.ID, r.UID, c.version, err)
		return false, nil
	case ctx.Err() != nil, code != codes.FailedPrecondition:
		log.Printf("snapshot store: delete of %s/%s (tag %s) failed; the next sweep tries again: %v",
			r.Atespace, r.ID, r.UID, err)
		return false, fmt.Errorf("the deferred delete of snapshot %s/%s failed, and the next sweep tries again: %w", r.Atespace, r.ID, err)
	default:
		return false, s.recordSnapshotDeleteRefusal(ctx, r, now, err)
	}
}

func (s *Server) recordSnapshotDeleteRefusal(ctx context.Context, r snapstore.Record, now time.Time, reason error) error {
	recordedAt := now
	if wall := s.wallNow(); wall.After(recordedAt) {
		recordedAt = wall
	}
	if r.DeleteFailures > 0 && !r.LastDeleteFailure.IsZero() && recordedAt.Sub(r.LastDeleteFailure) < snapshotDeleteTryInterval {
		return nil
	}
	next := r
	if next.DeleteFailures < math.MaxInt {
		next.DeleteFailures++
	}
	next.LastDeleteFailure = recordedAt.UTC()
	next.DeleteFailed = next.DeleteFailures >= snapshotDeleteTries
	countCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	defer cancel()
	if countErr := s.SnapshotStore.Update(countCtx, next, r); countErr != nil {
		if errors.Is(countErr, snapstore.ErrObjectChanged) {
			return nil
		}
		return fmt.Errorf("the deferred delete of snapshot %s/%s was refused (%w), and the try was not counted: %w", r.Atespace, r.ID, reason, countErr)
	}
	if next.DeleteFailed {
		// Only the replica whose update wrote the failed mark reports it.
		labels := fmt.Sprintf("the label %s=%s", snapstore.LabelState, snapstore.StateFailed)
		if !next.ExpireTime.IsZero() {
			labels = fmt.Sprintf("the labels %s=%s and %s=%s", snapstore.LabelState, snapstore.StateFailed, snapstore.LabelDeadline, snapstore.DeadlineFailed)
		}
		log.Printf("snapshot store: the delete sweep stops for %s/%s (tag %s, deleting since %s) after %d refused deletes, the last with: %v. The snapshot is not deleted and its object stays, with %s. A DeleteSnapshot call (once deletable) resets or clears the mark",
			r.Atespace, r.ID, r.UID, r.DeletingSince.UTC().Format(time.RFC3339), next.DeleteFailures, reason, labels)
		s.Metrics.CountSnapshotDeleteFailed(r.Atespace)
		return nil
	}
	return fmt.Errorf("the deferred delete of snapshot %s/%s was refused, try %d of %d: %w", r.Atespace, r.ID, next.DeleteFailures, snapshotDeleteTries, reason)
}

func acquireSweepSlot(ctx context.Context, slots chan struct{}) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case slots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}
