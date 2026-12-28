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

// withSnapshotMetadata applies the informer's deleting tombstone to snap when
// the cached record matches uid (EM-D, SN-16). A stale record for another UID
// is ignored. An unreadable record is logged and ignored so reads stay usable;
// SweepOrphans deletes and reports it after its grace period.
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
	if !r.DeletingSince.IsZero() {
		snap.Status = ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING
	}
	return snap
}

// checkSnapshotNotDeleting refuses clones of a snapshot whose informer record
// for uid is marked deleting or failed (SN-16). It makes no Kubernetes API
// call (EM-D) and fails closed with Unavailable when the store is unsynced or
// the cached record cannot be decoded.
func (s *Server) checkSnapshotNotDeleting(atespace, id, uid string) error {
	if s.SnapshotStore == nil {
		return nil
	}
	if !s.SnapshotStore.HasSynced() {
		return errSnapshotStoreUnsynced()
	}
	if uid == "" {
		return nil
	}
	r, ok, err := s.SnapshotStore.Get(atespace, id)
	if err != nil {
		return status.Errorf(codes.Unavailable, "snapshot %q record is invalid: %v", id, err)
	}
	if ok && r.UID == uid && !r.DeletingSince.IsZero() {
		return status.Errorf(codes.FailedPrecondition, "snapshot %q is not ready (status %s)", id, ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING)
	}
	return nil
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

// markSnapshotDeleting writes or updates the deleting tombstone for desired
// (SN-7, SN-16). When the API server already holds a non-failed deleting
// record for desired.UID, it keeps the earlier DeletingSince so repeated calls
// do not stall cleanup. When the existing record for desired.UID is active or
// failed, it updates the record in place to deleting with a fresh
// DeletingSince and zeroed refusal counts (mirroring SetEnvironmentTimeToLive,
// EM-15). When an existing object holds another UID or is unreadable, it
// re-reads the tag before replacing with UID and resource version
// preconditions (EM-14).
func (s *Server) markSnapshotDeleting(ctx context.Context, desired snapstore.Record) error {
	for try := range storeWriteTries {
		if try > 0 {
			if err := s.confirmDeletableTagUID(ctx, desired.Atespace, desired.ID, desired.UID); err != nil {
				return err
			}
			desired.DeletingSince = s.wallNow().UTC()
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
				putErr := s.SnapshotStore.Put(ctx, desired)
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
		// decision that writes nothing (already deleting), another UID, an
		// unreadable object, and every retry read from the API server.
		trustedUpdate := try == 0 && err == nil && found && existing.UID == desired.UID &&
			(existing.DeletingSince.IsZero() || existing.DeleteFailed)
		if !fromAPI && !trustedUpdate {
			existing, found, err = s.SnapshotStore.Read(ctx, desired.Atespace, desired.ID)
			if err != nil {
				return snapshotStoreWriteErr(ctx, desired.ID, err)
			}
			if !found {
				putErr := s.SnapshotStore.Put(ctx, desired)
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
		if !existing.DeletingSince.IsZero() && !existing.DeleteFailed {
			return false, nil
		}
		next := existing
		next.DeletingSince = desired.DeletingSince
		next.DeleteFailures = 0
		next.LastDeleteFailure = time.Time{}
		next.DeleteFailed = false
		if desired.GCWhenUnreferenced {
			next.GCWhenUnreferenced = true
		}
		if next.TemplateName == "" && desired.TemplateName != "" {
			next.TemplateName = desired.TemplateName
		}
		err = s.SnapshotStore.Update(ctx, next, existing)
	} else {
		// EM-14: confirm our tag still owns the name after reading the
		// conflicting object, so a late write never overwrites a newer tag.
		if err := s.confirmDeletableTagUID(ctx, desired.Atespace, desired.ID, desired.UID); err != nil {
			return false, err
		}
		err = s.SnapshotStore.Replace(ctx, desired, existing)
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

// recordForkTag writes the snapstore GC record for an ephemeral fork-* tag
// once the last coalesced ForkEnvironment holder releases it and at least one
// caller succeeded (SN-7). It runs on a bounded detached context so a canceled
// last holder still records the tag. Failures are logged as warnings; the
// created copies and tag stay intact.
func (s *Server) recordForkTag(ctx context.Context, atespace, tagName, tagUID, sourceID, templateName, templateUID string) {
	if s.SnapshotStore == nil {
		return
	}
	if tagUID == "" {
		log.Printf("apiservice: ForkEnvironment: warning: leaving fork tag %s/%s without a snapshot store record because it has no uid", atespace, tagName)
		return
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	defer cancel()
	rec := snapstore.Record{
		Atespace:           atespace,
		ID:                 tagName,
		UID:                tagUID,
		TemplateName:       templateName,
		TemplateUID:        templateUID,
		SourceEnvID:        sourceID,
		Origin:             snapstore.OriginFork,
		GCWhenUnreferenced: true,
		DeletingSince:      s.wallNow().UTC(),
	}
	if err := s.markSnapshotDeleting(writeCtx, rec); err != nil && status.Code(err) != codes.NotFound {
		log.Printf("apiservice: ForkEnvironment: warning: recording fork tag %s/%s (uid %s) for cleanup failed: %v; the tag stays until deleted manually",
			atespace, tagName, tagUID, err)
	}
}

// removeSnapshotObjectForUID removes the snapshot ConfigMap after a forced
// DeleteTag succeeds, only when the API server's copy still holds uid (SN-16).
// Reading from the API server catches records not yet delivered to this
// replica's informer and avoids stale resource versions; Delete's UID and
// resource version preconditions protect any newer record written afterward.
// Failures are logged and left for SweepOrphans (mirroring EM-6).
func (s *Server) removeSnapshotObjectForUID(ctx context.Context, atespace, id, uid string) {
	if s.SnapshotStore == nil {
		return
	}
	rmCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	defer cancel()
	rec, found, err := s.SnapshotStore.Read(rmCtx, atespace, id)
	if err != nil {
		log.Printf("apiservice: DeleteSnapshot %s/%s: %v; the orphan sweep removes the object", atespace, id, err)
		return
	}
	if !found {
		return
	}
	if rec.UID == "" {
		log.Printf("apiservice: DeleteSnapshot %s/%s: snapshot store record is unreadable; the orphan sweep removes the object", atespace, id)
		return
	}
	if rec.UID != uid {
		return
	}
	if err := s.SnapshotStore.Delete(rmCtx, rec); err != nil {
		log.Printf("apiservice: DeleteSnapshot %s/%s: %v; the orphan sweep removes the object", atespace, id, err)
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
	rec     snapstore.Record
	version int64
	tagURI  string
}

// SweepSnapshots deletes each snapshot marked deleting in SnapshotStore whose
// DefaultSnapshotDeleteGrace has elapsed at now and that has zero borrowing
// actors (SN-7, SN-16). It returns the number of Substrate tags deleted and
// any errors joined. Without SnapshotStore it does nothing.
//
// For each atespace with due candidates, SweepSnapshots re-reads each
// candidate ConfigMap from the Kubernetes API server (EM-F) and reads its live
// Substrate Tag before calling ListActors once for that atespace. Capturing
// the tag's version and durable URI before ListActors ensures a concurrent
// PENDING-to-READY finalization or scope promotion fails DeleteTag with
// Aborted. Permanent refusals (FailedPrecondition from DeleteTag, a golden
// tag, or a scope other than TAG_SCOPE_ATESPACE) are counted in the ConfigMap
// with a 15 s deduplication window; after snapshotDeleteTries the record is
// marked ate-env.dev/snapshot-state=failed and reported once in a log line and
// in ate_env_api_snapshot_delete_failed_total (EM-I).
func (s *Server) SweepSnapshots(ctx context.Context, now time.Time) (int, error) {
	if s.SnapshotStore == nil {
		return 0, nil
	}
	if !s.SnapshotStore.HasSynced() {
		return 0, errors.New("apiservice: snapshot store has not synced yet")
	}
	due := s.SnapshotStore.DeletingDue(DefaultSnapshotDeleteGrace, now)
	if len(due) == 0 {
		return 0, nil
	}

	bySpace := make(map[string][]snapstore.Record)
	for _, r := range due {
		bySpace[r.Atespace] = append(bySpace[r.Atespace], r)
	}

	var (
		deleted int
		errs    []error
	)
	for _, atespace := range slices.Sorted(maps.Keys(bySpace)) {
		if ctx.Err() != nil {
			errs = append(errs, snapshotSweepTimeoutErr(ctx.Err()))
			break
		}
		eligible, prepErrs := s.prepareSnapshotDeletes(ctx, bySpace[atespace], now)
		errs = append(errs, prepErrs...)
		if len(eligible) == 0 {
			continue
		}
		if ctx.Err() != nil {
			errs = append(errs, snapshotSweepTimeoutErr(ctx.Err()))
			break
		}

		actors, err := s.client.List(ctx, atespace)
		if err != nil {
			log.Printf("snapshot store: listing actors in %q failed; skipping %d snapshot deletes: %v", atespace, len(eligible), err)
			errs = append(errs, fmt.Errorf("snapshot sweep: listing actors in %q: %w", atespace, err))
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
			continue
		}

		n, delErrs := s.deleteUnborrowedSnapshots(ctx, unborrowed, now)
		deleted += n
		errs = append(errs, delErrs...)
	}
	return deleted, errors.Join(errs...)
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

func (s *Server) prepareSnapshotDeletes(ctx context.Context, seen []snapstore.Record, now time.Time) ([]snapshotDeleteCandidate, []error) {
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		eligible []snapshotDeleteCandidate
		errs     []error
		slots    = make(chan struct{}, min(len(seen), snapshotSweepWorkers))
	)
	for _, item := range seen {
		if !acquireSweepSlot(ctx, slots) {
			mu.Lock()
			errs = append(errs, snapshotSweepTimeoutErr(ctx.Err()))
			mu.Unlock()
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
		return strings.Compare(a.rec.ID, b.rec.ID)
	})
	return eligible, errs
}

func (s *Server) prepareSnapshotDelete(ctx context.Context, seen snapstore.Record, now time.Time) (snapshotDeleteCandidate, bool, error) {
	// EM-F: the API server's copy decides, because the informer can lag.
	r, found, err := s.SnapshotStore.Read(ctx, seen.Atespace, seen.ID)
	if err != nil {
		return snapshotDeleteCandidate{}, false, err
	}
	if !found || r.UID == "" || r.DeletingSince.IsZero() || r.DeleteFailed || r.DeletingSince.Add(DefaultSnapshotDeleteGrace).After(now) {
		return snapshotDeleteCandidate{}, false, nil
	}

	tag, err := s.client.GetTag(ctx, r.Atespace, r.ID)
	if errors.Is(err, ate.ErrNotFound) {
		s.deleteSnapshotObject(ctx, r)
		return snapshotDeleteCandidate{}, false, nil
	}
	if err != nil {
		log.Printf("snapshot store: reading tag %s/%s failed; skipping for this sweep: %v", r.Atespace, r.ID, err)
		return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: reading tag %s/%s: %w", r.Atespace, r.ID, err)
	}

	liveUID := tag.GetMetadata().GetUid()
	if liveUID == "" {
		log.Printf("snapshot store: tag %s/%s has no uid; skipping for this sweep", r.Atespace, r.ID)
		return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: tag %s/%s has no uid", r.Atespace, r.ID)
	}
	if liveUID != r.UID {
		s.deleteSnapshotObject(ctx, r)
		return snapshotDeleteCandidate{}, false, nil
	}
	if err := checkDeletableTag(r.Atespace, r.ID, tag); err != nil {
		if ctx.Err() != nil {
			return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: refusing tag %s/%s: %w", r.Atespace, r.ID, err)
		}
		return snapshotDeleteCandidate{}, false, s.recordSnapshotDeleteRefusal(ctx, r, now, err)
	}

	version := tag.GetMetadata().GetVersion()
	if version <= 0 {
		// Substrate assigns version >= 1, and DeleteOptions.version == 0 skips
		// the version guard against concurrent finalization or promotion.
		log.Printf("snapshot store: tag %s/%s (uid %s) has non-positive version %d; skipping for this sweep", r.Atespace, r.ID, r.UID, version)
		return snapshotDeleteCandidate{}, false, fmt.Errorf("snapshot sweep: tag %s/%s has non-positive version %d", r.Atespace, r.ID, version)
	}

	return snapshotDeleteCandidate{
		rec:     r,
		version: version,
		tagURI:  tag.GetStatus().GetSnapshot().GetDurableSnapshot().GetObject().GetSnapshotUri(),
	}, true, nil
}

func (s *Server) deleteUnborrowedSnapshots(ctx context.Context, candidates []snapshotDeleteCandidate, now time.Time) (int, []error) {
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		deleted int
		errs    []error
		slots   = make(chan struct{}, min(len(candidates), snapshotSweepWorkers))
	)
	for _, c := range candidates {
		if !acquireSweepSlot(ctx, slots) {
			mu.Lock()
			errs = append(errs, snapshotSweepTimeoutErr(ctx.Err()))
			mu.Unlock()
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
	return deleted, errs
}

func (s *Server) deleteSnapshotCandidate(ctx context.Context, c snapshotDeleteCandidate, now time.Time) (bool, error) {
	r := c.rec
	err := s.client.DeleteTagWithPrecondition(ctx, r.Atespace, r.ID, r.UID, c.version)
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
	if !r.LastDeleteFailure.IsZero() && now.Sub(r.LastDeleteFailure) < snapshotDeleteTryInterval {
		return nil
	}
	next := r
	next.DeleteFailures++
	next.LastDeleteFailure = now.UTC()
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
		log.Printf("snapshot store: the delete sweep stops for %s/%s (tag %s, deleting since %s) after %d refused deletes, the last with: %v. The snapshot is not deleted and its object stays, with the label %s=%s. A DeleteSnapshot call (once deletable) resets or clears the mark",
			r.Atespace, r.ID, r.UID, r.DeletingSince.UTC().Format(time.RFC3339), next.DeleteFailures, reason, snapstore.LabelState, snapstore.StateFailed)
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
