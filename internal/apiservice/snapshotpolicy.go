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
	"log"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/portproxy"
	"github.com/agent-substrate/env/internal/snapstore"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// snapshotTimeToLive parses a snapshot TTL field. Unset returns zero. It
// rejects invalid, negative, and overflowing durations (above math.MaxInt64
// nanoseconds) so durationpb.Duration.AsDuration never silently saturates.
func snapshotTimeToLive(field string, d *durationpb.Duration) (time.Duration, error) {
	if d == nil {
		return 0, nil
	}
	if err := d.CheckValid(); err != nil {
		return 0, status.Errorf(codes.InvalidArgument, "%s: %v", field, err)
	}
	sec, nanos := d.GetSeconds(), d.GetNanos()
	if sec < 0 || nanos < 0 {
		return 0, status.Errorf(codes.InvalidArgument, "%s is negative", field)
	}
	const (
		maxSec   = math.MaxInt64 / int64(time.Second)
		maxNanos = int32(math.MaxInt64 % int64(time.Second))
	)
	if sec > maxSec || (sec == maxSec && nanos > maxNanos) {
		return 0, status.Errorf(codes.InvalidArgument, "%s exceeds maximum duration %s", field, time.Duration(math.MaxInt64))
	}
	return d.AsDuration(), nil
}

// snapshotExpireTime adds a positive ttl to base in UTC and checks that the
// result is non-zero and fits the protobuf Timestamp range (years 0001 through
// 9999). A zero time (0001-01-01T00:00:00Z) means no deadline in snapstore, so
// a positive ttl that lands on it is rejected.
func snapshotExpireTime(field string, base time.Time, ttl time.Duration) (time.Time, error) {
	expire := base.UTC().Add(ttl)
	if (ttl > 0 && expire.IsZero()) || !timestamppb.New(expire).IsValid() {
		return time.Time{}, status.Errorf(codes.InvalidArgument, "%s produces an expire_time outside the valid non-zero timestamp range (after 0001-01-01T00:00:00Z through 9999-12-31T23:59:59.999999999Z)", field)
	}
	return expire, nil
}

func errSnapshotDeleting(id string) error {
	return status.Errorf(codes.FailedPrecondition, "snapshot %q is deleting (status %s)", id, ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING)
}

func checkMutableSnapshotTag(atespace, id string, tag *ateapipb.Tag) error {
	if isGoldenTag(tag) {
		return status.Errorf(codes.FailedPrecondition, "snapshot %q is a Substrate golden tag and cannot have its deadline changed", id)
	}
	if !isAtespaceScopedTag(tag) {
		return status.Errorf(codes.FailedPrecondition, "snapshot %q has scope %s (only TAG_SCOPE_ATESPACE can have its deadline changed through ate-env-api)", id, tag.GetScope())
	}
	if tag.GetMetadata().GetUid() == "" {
		return status.Errorf(codes.Internal, "snapshot %q in atespace %q has no uid", id, atespace)
	}
	if tag.GetMetadata().GetDeleteTime() != nil {
		return errSnapshotDeleting(id)
	}
	return nil
}

// checkSnapshotQuota enforces MaxSnapshotsPerAtespace as a soft cap on
// non-golden tags in atespace before suspending or creating a tag (SN-11). It
// counts user tags, fork-* tags, pending and deleting tags still returned by
// ListTags, and non-golden tags of any scope, and fails closed on ListTags
// errors.
func (s *Server) checkSnapshotQuota(ctx context.Context, atespace string) error {
	if s.MaxSnapshotsPerAtespace <= 0 {
		return nil
	}
	tags, err := s.client.ListTags(ctx, atespace)
	if err != nil {
		return toGRPCError(err)
	}
	count := 0
	for _, tag := range tags {
		if !isGoldenTag(tag) {
			count++
		}
	}
	if count >= s.MaxSnapshotsPerAtespace {
		return status.Errorf(codes.ResourceExhausted,
			"atespace %q has %d non-golden snapshots, at or above the limit of %d (-max-snapshots-per-atespace)",
			atespace, count, s.MaxSnapshotsPerAtespace)
	}
	return nil
}

func (s *Server) putSnapshotRecord(ctx context.Context, r snapstore.Record) error {
	writeCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	defer cancel()
	return s.SnapshotStore.Put(writeCtx, r)
}

func (s *Server) updateSnapshotRecord(ctx context.Context, r, existing snapstore.Record) error {
	writeCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	defer cancel()
	return s.SnapshotStore.Update(writeCtx, r, existing)
}

func (s *Server) replaceSnapshotRecord(ctx context.Context, r, existing snapstore.Record) error {
	writeCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	defer cancel()
	return s.SnapshotStore.Replace(writeCtx, r, existing)
}

// writeSnapshotCreateRecord writes the initial SnapshotStore record for a newly
// created tag following EM-14. Every store call is bounded by
// storeWriteTimeout. On a same-UID ExistsError, it preserves any existing
// deleting tombstone, refusal counters, and concurrent non-zero deadline. On a
// different-UID or unreadable ExistsError, it re-reads GetTag and replaces
// only while r.UID still owns the name. It returns late=true when GetTag
// confirms r.UID is already gone or replaced by another non-empty UID, so the
// caller skips rollback. An empty UID from GetTag returns Internal with
// late=false so the caller can roll back r.UID using its UID and version.
func (s *Server) writeSnapshotCreateRecord(ctx context.Context, r snapstore.Record) (snapstore.Record, bool, error) {
	for range storeWriteTries {
		err := s.putSnapshotRecord(ctx, r)
		if err == nil {
			return r, false, nil
		}
		var exists *snapstore.ExistsError
		if !errors.As(err, &exists) {
			return snapstore.Record{}, false, snapshotStoreWriteErr(ctx, r.ID, err)
		}

		var written snapstore.Record
		if exists.Existing.UID == r.UID {
			written = exists.Existing
			if written.TemplateName == "" && r.TemplateName != "" {
				written.TemplateName = r.TemplateName
			}
			if written.TemplateUID == "" && r.TemplateUID != "" {
				written.TemplateUID = r.TemplateUID
			}
			if written.SourceEnvID == "" && r.SourceEnvID != "" {
				written.SourceEnvID = r.SourceEnvID
			}
			if len(r.Labels) > 0 {
				written.Labels = maps.Clone(r.Labels)
			}
			if !r.ExpireTime.IsZero() && written.ExpireTime.IsZero() {
				written.ExpireTime = r.ExpireTime
			}
			err = s.updateSnapshotRecord(ctx, written, exists.Existing)
		} else {
			cur, getErr := s.client.GetTag(ctx, r.Atespace, r.ID)
			if errors.Is(getErr, ate.ErrNotFound) {
				return snapstore.Record{}, true, status.Errorf(codes.NotFound, "snapshot %q was deleted before its record was written", r.ID)
			}
			if getErr != nil {
				return snapstore.Record{}, false, toGRPCError(getErr)
			}
			liveUID := cur.GetMetadata().GetUid()
			if liveUID == "" {
				return snapstore.Record{}, false, status.Errorf(codes.Internal, "snapshot %q in atespace %q has no uid", r.ID, r.Atespace)
			}
			if liveUID != r.UID {
				return snapstore.Record{}, true, status.Errorf(codes.Aborted, "snapshot %q changed before its record was written", r.ID)
			}
			written = r
			err = s.replaceSnapshotRecord(ctx, written, exists.Existing)
		}
		if err == nil {
			return written, false, nil
		}
		if !errors.Is(err, snapstore.ErrObjectChanged) && !errors.As(err, &exists) {
			return snapstore.Record{}, false, snapshotStoreWriteErr(ctx, r.ID, err)
		}
	}
	return snapstore.Record{}, false, status.Errorf(codes.Aborted, "the snapshot store record of %q changed on each of %d tries; try again", r.ID, storeWriteTries)
}

// writeCreateSnapshotMetadata writes labels and/or expire_time for a newly
// created named snapshot tag (EM-E, EM-6, EM-14, SN-9, SN-10). It derives
// expire_time from tag.metadata.create_time when present and valid, falling
// back to the server clock otherwise. On failure it rolls back the tag via
// DeleteTagWithPrecondition on a detached context bounded by
// storeWriteTimeout, skipping DeleteTag when the tag has no UID, when the tag
// has a non-positive version (returning Internal), or when a re-read confirmed
// the tag is already gone or replaced by another non-empty UID. When rollback
// returns Aborted, it re-reads GetTag on the rollback context and returns
// writeErr only when the tag is gone or holds another non-empty UID; otherwise
// it returns Internal warning that the snapshot can remain without metadata.
func (s *Server) writeCreateSnapshotMetadata(
	ctx context.Context,
	op, ttlField, atespace, reqID, reqSourceID, templateName string,
	tag *ateapipb.Tag,
	ttl time.Duration,
	labels map[string]string,
) (snapstore.Record, error) {
	id := tag.GetMetadata().GetName()
	if id == "" {
		id = reqID
	}
	uid := tag.GetMetadata().GetUid()
	if uid == "" {
		log.Printf("apiservice: %s %s/%s: the control plane returned the tag with no uid; the snapshot stays without its requested metadata", op, atespace, id)
		return snapstore.Record{}, status.Errorf(codes.Internal,
			"the snapshot store record of %q was not written because the tag has no uid; the snapshot exists without its requested metadata: delete it", id)
	}

	var (
		expire   time.Time
		writeErr error
		late     bool
	)
	if ttl > 0 {
		base := s.wallNow().UTC()
		if ct := tag.GetMetadata().GetCreateTime(); ct != nil && ct.IsValid() {
			base = ct.AsTime().UTC()
		}
		expire, writeErr = snapshotExpireTime(ttlField, base, ttl)
	}
	if writeErr == nil {
		sourceEnvID := tag.GetSourceActor().GetName()
		if sourceEnvID == "" {
			sourceEnvID = reqSourceID
		}
		var written snapstore.Record
		written, late, writeErr = s.writeSnapshotCreateRecord(ctx, snapstore.Record{
			Atespace:     atespace,
			ID:           id,
			UID:          uid,
			TemplateName: templateName,
			TemplateUID:  tag.GetStatus().GetActorTemplateUid(),
			SourceEnvID:  sourceEnvID,
			Origin:       snapshotStoreOrigin(id),
			Labels:       maps.Clone(labels),
			ExpireTime:   expire,
		})
		if writeErr == nil {
			return written, nil
		}
	}
	if late {
		return snapstore.Record{}, writeErr
	}

	st := status.Convert(writeErr)
	version := tag.GetMetadata().GetVersion()
	if version <= 0 {
		// Substrate assigns version >= 1, and DeleteOptions.version == 0 skips
		// the version guard against concurrent finalization or promotion.
		log.Printf("apiservice: %s %s/%s: the snapshot store record was not written (%v) and the tag has non-positive version %d; skipping rollback delete, the snapshot can remain without its requested metadata", op, atespace, id, writeErr, version)
		return snapstore.Record{}, status.Errorf(codes.Internal,
			"%s, and rollback delete of snapshot %q was skipped because the tag has non-positive version %d; the snapshot can remain without its requested metadata: inspect or delete it", st.Message(), id, version)
	}

	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	defer cancel()
	delErr := s.client.DeleteTagWithPrecondition(rollbackCtx, atespace, id, uid, version)
	switch {
	case delErr == nil, errors.Is(delErr, ate.ErrNotFound):
		return snapstore.Record{}, status.Errorf(st.Code(), "%s (snapshot %q was deleted)", st.Message(), id)
	case status.Code(delErr) == codes.Aborted:
		cur, getErr := s.client.GetTag(rollbackCtx, atespace, id)
		if errors.Is(getErr, ate.ErrNotFound) {
			log.Printf("apiservice: %s %s/%s: the snapshot store record was not written (%v) and rollback delete aborted (%v); the tag is already gone", op, atespace, id, writeErr, delErr)
			return snapstore.Record{}, writeErr
		}
		if getErr == nil {
			liveUID := cur.GetMetadata().GetUid()
			if liveUID != "" && liveUID != uid {
				log.Printf("apiservice: %s %s/%s: the snapshot store record was not written (%v) and rollback delete aborted (%v); the tag was replaced by uid %s", op, atespace, id, writeErr, delErr, liveUID)
				return snapstore.Record{}, writeErr
			}
			if liveUID == "" {
				log.Printf("apiservice: %s %s/%s: the snapshot store record was not written (%v), rollback delete aborted (%v), and re-reading the tag returned no uid; the snapshot can remain without its requested metadata", op, atespace, id, writeErr, delErr)
				return snapstore.Record{}, status.Errorf(codes.Internal,
					"%s, and deleting snapshot %q aborted (%v) while re-reading the tag returned no uid; the snapshot can remain without its requested metadata: inspect or delete it", st.Message(), id, delErr)
			}
			log.Printf("apiservice: %s %s/%s: the snapshot store record was not written (%v) and rollback delete aborted (%v) while tag uid %s still exists; the snapshot can remain without its requested metadata", op, atespace, id, writeErr, delErr, uid)
			return snapstore.Record{}, status.Errorf(codes.Internal,
				"%s, and deleting snapshot %q aborted (%v); the snapshot can remain without its requested metadata: inspect or delete it", st.Message(), id, delErr)
		}
		log.Printf("apiservice: %s %s/%s: the snapshot store record was not written (%v), rollback delete aborted (%v), and re-reading the tag failed (%v); the snapshot can remain without its requested metadata", op, atespace, id, writeErr, delErr, getErr)
		return snapstore.Record{}, status.Errorf(codes.Internal,
			"%s, and deleting snapshot %q aborted (%v; re-read failed: %v); the snapshot can remain without its requested metadata: inspect or delete it", st.Message(), id, delErr, getErr)
	default:
		log.Printf("apiservice: %s %s/%s: the snapshot store record was not written (%v) and deleting the tag failed (%v); the snapshot stays without its requested metadata", op, atespace, id, writeErr, delErr)
		return snapstore.Record{}, status.Errorf(codes.Internal,
			"%s, and deleting snapshot %q failed (%v); the snapshot exists without its requested metadata: delete it", st.Message(), id, delErr)
	}
}

// listSnapshotsByLabels implements SN-9 / EM-G for ListSnapshots with a
// non-empty label_selector. It validates pageToken as a DNS-1123 label, checks
// HasSynced, reads matching records in ascending ID order from the informer,
// omits fork-* IDs before slicing unless includeInternal is true, slices up to
// size strictly after pageToken, and fetches each tag with up to
// listByLabelWorkers concurrent GetTag calls. It skips missing, empty-UID,
// UID-mismatched, golden, and non-TAG_SCOPE_ATESPACE tags, resolves
// ListActorTemplates at most once, and makes no Kubernetes API calls.
func (s *Server) listSnapshotsByLabels(
	ctx context.Context,
	atespace string,
	selector map[string]string,
	size int32,
	pageToken string,
	includeInternal bool,
) (*ateenvv1alpha.ListSnapshotsResponse, error) {
	if pageToken != "" && !portproxy.IsDNSLabel(pageToken) {
		if len(pageToken) > maxShortNameLen {
			return nil, status.Errorf(codes.InvalidArgument, "page_token %q (%d bytes) is not a valid snapshot id", truncateForError(pageToken, maxShortNameLen), len(pageToken))
		}
		return nil, status.Errorf(codes.InvalidArgument, "page_token %q is not a valid snapshot id", pageToken)
	}
	if !s.SnapshotStore.HasSynced() {
		return nil, errSnapshotStoreUnsynced()
	}

	matches := s.SnapshotStore.Match(atespace, selector)
	if !includeInternal {
		matches = slices.DeleteFunc(matches, func(r snapstore.Record) bool {
			return strings.HasPrefix(r.ID, forkTagPrefix)
		})
	}
	if pageToken != "" {
		idx := sort.Search(len(matches), func(i int) bool {
			return matches[i].ID > pageToken
		})
		matches = matches[idx:]
	}
	if len(matches) == 0 {
		return &ateenvv1alpha.ListSnapshotsResponse{}, nil
	}

	limit := min(len(matches), int(size))
	page := matches[:limit]
	var next string
	if len(matches) > limit {
		next = page[len(page)-1].ID
	}

	tags := make([]*ateapipb.Tag, len(page))
	errs := make([]error, len(page))
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, min(len(page), listByLabelWorkers))
	var wg sync.WaitGroup
	for i, r := range page {
		wg.Go(func() {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-fetchCtx.Done():
				errs[i] = status.FromContextError(fetchCtx.Err()).Err()
				return
			}
			tag, err := s.client.GetTag(fetchCtx, atespace, r.ID)
			if err != nil {
				if errors.Is(err, ate.ErrNotFound) {
					return
				}
				errs[i] = err
				cancel()
				return
			}
			tagUID := tag.GetMetadata().GetUid()
			if tagUID == "" || tagUID != r.UID || isGoldenTag(tag) || !isAtespaceScopedTag(tag) {
				return
			}
			tags[i] = tag
		})
	}
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	var firstErr error
	for _, err := range errs {
		if err == nil {
			continue
		}
		if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		firstErr = err
		break
	}
	if firstErr != nil {
		return nil, toGRPCError(firstErr)
	}

	needTemplates := false
	for _, tag := range tags {
		if tag != nil && tag.GetStatus().GetActorTemplateUid() != "" {
			needTemplates = true
			break
		}
	}
	var byUID map[string]*ateapipb.ActorTemplate
	if needTemplates {
		var err error
		byUID, err = s.listTemplatesByUID(ctx, atespace)
		if err != nil {
			return nil, err
		}
	}

	resp := &ateenvv1alpha.ListSnapshotsResponse{NextPageToken: next}
	for i, r := range page {
		tag := tags[i]
		if tag == nil {
			continue
		}
		snap := tagToSnapshot(atespace, tag, byUID[tag.GetStatus().GetActorTemplateUid()])
		attachSnapshotRecord(snap, r)
		resp.Snapshots = append(resp.Snapshots, snap)
	}
	return resp, nil
}

// SetSnapshotTimeToLive sets a snapshot's deadline to the server clock
// (stamped before GetTag, ListActorTemplates, and retries) plus time_to_live,
// or clears the deadline when time_to_live is unset or zero (SN-10, EM-10,
// EM-14). It pins the tag UID from the first read across retries. It refuses
// golden tags, tags outside TAG_SCOPE_ATESPACE, and snapshots with
// delete_time set or a readable deleting or failed store record
// (DeleteSnapshot resets a failed deferred delete). An unreadable store record
// is kept on clear and replaced with an active record on a positive TTL,
// matching SetEnvironmentTimeToLive. Clearing keeps an existing ConfigMap and
// its labels, and writes no ConfigMap when the API server holds no
// matching-UID record. Any decision that writes nothing reads from the
// Kubernetes API server so a stale informer cannot hide a deadline or a
// deleting tombstone. Every store read and write is bounded by
// storeWriteTimeout.
//
// Errors: InvalidArgument for an empty or non-DNS-label id or atespace, or an
// invalid, negative, or out-of-range time_to_live. FailedPrecondition when
// SnapshotStore is nil, or when the snapshot is golden, outside
// TAG_SCOPE_ATESPACE, or deleting or failed (with delete_time set or a
// readable store record). NotFound when the snapshot does not exist
// or is deleted before its record is written. Aborted when the tag changed
// concurrently or the store record changed on each of 3 tries. Unavailable
// when a store read or write fails or times out. Internal when Substrate
// returns a tag with no UID. Other control plane failures are mapped by
// toGRPCError.
func (s *Server) SetSnapshotTimeToLive(ctx context.Context, req *ateenvv1alpha.SetSnapshotTimeToLiveRequest) (*ateenvv1alpha.SetSnapshotTimeToLiveResponse, error) {
	atespace, spaceErr := resolveSnapshotAtespace(req.GetAtespace())
	setSpanAtespaceAttribute(ctx, atespace)
	if err := validateSnapshotDNSLabel("id", req.GetId()); err != nil {
		return nil, err
	}
	if spaceErr != nil {
		return nil, spaceErr
	}
	ttl, err := snapshotTimeToLive("time_to_live", req.GetTimeToLive())
	if err != nil {
		return nil, err
	}
	if s.SnapshotStore == nil {
		return nil, errStoreOff("SetSnapshotTimeToLive", FeatureSnapshotPolicy)
	}
	var expire time.Time
	if ttl > 0 {
		expire, err = snapshotExpireTime("time_to_live", s.wallNow(), ttl)
		if err != nil {
			return nil, err
		}
	}

	var (
		firstUID        string
		templates       []*ateapipb.ActorTemplate
		listedTemplates bool
	)
	respond := func(tag *ateapipb.Tag, tmpl *ateapipb.ActorTemplate, written snapstore.Record) *ateenvv1alpha.SetSnapshotTimeToLiveResponse {
		snap := tagToSnapshot(atespace, tag, tmpl)
		attachSnapshotRecord(snap, written)
		return &ateenvv1alpha.SetSnapshotTimeToLiveResponse{Snapshot: snap}
	}

	for try := range storeWriteTries {
		tag, err := s.client.GetTag(ctx, atespace, req.GetId())
		if err != nil {
			return nil, toGRPCError(err)
		}
		uid := tag.GetMetadata().GetUid()
		if try > 0 && uid != "" && uid != firstUID {
			return nil, status.Errorf(codes.Aborted, "snapshot %q changed before its record was written", req.GetId())
		}
		if err := checkMutableSnapshotTag(atespace, req.GetId(), tag); err != nil {
			return nil, err
		}
		if try == 0 {
			firstUID = uid
		}
		tmplUID := tag.GetStatus().GetActorTemplateUid()
		if tmplUID != "" && !listedTemplates {
			// Resolve before mutating the store so a failed template list
			// never reports a written deadline as failed.
			templates, err = s.client.ListActorTemplates(ctx, atespace)
			if err != nil {
				return nil, toGRPCError(err)
			}
			listedTemplates = true
		}
		tmpl := findTemplateByUID(templates, tmplUID)
		desired := snapstore.Record{
			Atespace:     atespace,
			ID:           req.GetId(),
			UID:          uid,
			TemplateName: tmpl.GetMetadata().GetName(),
			TemplateUID:  tmplUID,
			SourceEnvID:  tag.GetSourceActor().GetName(),
			Origin:       snapshotStoreOrigin(req.GetId()),
			ExpireTime:   expire,
		}

		var (
			existing snapstore.Record
			found    bool
			fromAPI  bool
		)
		if try == 0 {
			existing, found, err = s.SnapshotStore.Get(atespace, req.GetId())
			if err == nil && !found && !expire.IsZero() {
				putErr := s.putSnapshotRecord(ctx, desired)
				if putErr == nil {
					return respond(tag, tmpl, desired), nil
				}
				var exists *snapstore.ExistsError
				if !errors.As(putErr, &exists) {
					return nil, snapshotStoreWriteErr(ctx, req.GetId(), putErr)
				}
				existing, found, fromAPI = exists.Existing, true, true
			}
		}

		// Trust the informer only when Update will check the same-UID active
		// object's UID and resource version. Clears with no cached deadline,
		// deleting records, other UIDs, unreadable objects, and retries read
		// from the API server.
		trustedUpdate := try == 0 && err == nil && found && existing.UID == uid &&
			existing.DeletingSince.IsZero() && !(expire.IsZero() && existing.ExpireTime.IsZero())
		if !fromAPI && !trustedUpdate {
			existing, found, err = s.readSnapshotRecord(ctx, atespace, req.GetId())
			if err != nil {
				return nil, snapshotStoreReadErr(ctx, req.GetId(), err)
			}
			if !found {
				if expire.IsZero() {
					return respond(tag, tmpl, snapstore.Record{}), nil
				}
				putErr := s.putSnapshotRecord(ctx, desired)
				if putErr == nil {
					return respond(tag, tmpl, desired), nil
				}
				var exists *snapstore.ExistsError
				if !errors.As(putErr, &exists) {
					return nil, snapshotStoreWriteErr(ctx, req.GetId(), putErr)
				}
				existing = exists.Existing
			}
		}

		written, retry, err := s.applyExistingSnapshotTTL(ctx, desired, existing)
		if retry {
			continue
		}
		if err != nil {
			return nil, err
		}
		return respond(tag, tmpl, written), nil
	}
	return nil, status.Errorf(codes.Aborted, "the snapshot store record of %q changed on each of %d tries; try again", req.GetId(), storeWriteTries)
}

func (s *Server) applyExistingSnapshotTTL(ctx context.Context, desired, existing snapstore.Record) (snapstore.Record, bool, error) {
	var (
		written snapstore.Record
		err     error
	)
	if existing.UID == desired.UID {
		if !existing.DeletingSince.IsZero() {
			return snapstore.Record{}, false, errSnapshotDeleting(desired.ID)
		}
		if desired.ExpireTime.IsZero() && existing.ExpireTime.IsZero() {
			return existing, false, nil
		}
		written = existing
		written.ExpireTime = desired.ExpireTime
		if written.TemplateName == "" && desired.TemplateName != "" {
			written.TemplateName = desired.TemplateName
		}
		err = s.updateSnapshotRecord(ctx, written, existing)
	} else {
		if desired.ExpireTime.IsZero() {
			return snapstore.Record{}, false, nil
		}
		// EM-14: confirm our tag still owns the name and remains mutable
		// before replacing an older-UID or unreadable object.
		cur, getErr := s.client.GetTag(ctx, desired.Atespace, desired.ID)
		if errors.Is(getErr, ate.ErrNotFound) {
			return snapstore.Record{}, false, status.Errorf(codes.NotFound, "snapshot %q was deleted before its record was written", desired.ID)
		}
		if getErr != nil {
			return snapstore.Record{}, false, toGRPCError(getErr)
		}
		if liveUID := cur.GetMetadata().GetUid(); liveUID != "" && liveUID != desired.UID {
			return snapstore.Record{}, false, status.Errorf(codes.Aborted, "snapshot %q changed before its record was written", desired.ID)
		}
		if err := checkMutableSnapshotTag(desired.Atespace, desired.ID, cur); err != nil {
			return snapstore.Record{}, false, err
		}
		written = desired
		err = s.replaceSnapshotRecord(ctx, written, existing)
	}
	if err == nil {
		return written, false, nil
	}
	var exists *snapstore.ExistsError
	if errors.Is(err, snapstore.ErrObjectChanged) || errors.As(err, &exists) {
		return snapstore.Record{}, true, nil
	}
	return snapstore.Record{}, false, snapshotStoreWriteErr(ctx, desired.ID, err)
}
