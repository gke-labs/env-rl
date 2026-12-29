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
	"slices"
	"strings"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/portproxy"
	"github.com/agent-substrate/env/internal/snapstore"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// forkTagPrefix starts internal tags created by ForkEnvironment without
// snapshot_id. Caller-chosen snapshot names may not start with it.
const forkTagPrefix = "fork-"

// maxSnapshotBorrowersInError caps how many borrowing environment IDs a
// DeleteSnapshot FailedPrecondition message lists, keeping grpc-message well
// within HTTP/2 header limits.
const maxSnapshotBorrowersInError = 16

// CreateSnapshot saves the state of source_environment_id as a named
// TAG_SCOPE_ATESPACE Substrate Tag in the same atespace (SN-1, SN-9, SN-10,
// SN-11). It validates id, source_environment_id, atespace, time_to_live, and
// labels syntax first, then rejects an id matching any ActorTemplate UID in
// atespace, then refuses a positive time_to_live or non-empty labels when
// SnapshotStore is nil, then checks GetTag for an existing tag, and then
// checks MaxSnapshotsPerAtespace via ListTags when positive, all before
// reading, suspending, or tagging the source. A cut-off CreateTag
// (createOutcomeUnknown) returns the error and leaves any stored tag in place,
// because nothing ties that tag to this request. When the tag's template UID
// was absent from the initial ListActorTemplates and the fallback
// GetActorTemplate fails after CreateTag succeeds, CreateSnapshot logs the
// error and leaves Template unset. With a positive time_to_live or non-empty
// labels, it writes the SnapshotStore record (rolling back the new tag on
// failure) and attaches the written record immediately. Otherwise it writes no
// record and returns the status from CreateTag without reading SnapshotStore,
// so if another caller marks the tag deleting while CreateTag runs,
// CreateSnapshot can still return SNAPSHOT_STATUS_READY while a later
// GetSnapshot returns SNAPSHOT_STATUS_DELETING.
//
// Errors: InvalidArgument for an empty or non-DNS-label id,
// source_environment_id, or atespace, an id starting with "fork-", an id
// matching an ActorTemplate UID in atespace, invalid labels (EM-4), or an
// invalid, negative, or out-of-range time_to_live. FailedPrecondition when
// SnapshotStore is nil and time_to_live is positive or labels is non-empty.
// AlreadyExists when a tag with id already exists (including a tag with a
// scope other than TAG_SCOPE_ATESPACE). ResourceExhausted when
// MaxSnapshotsPerAtespace is positive and the atespace is at or above the
// limit. NotFound when the source environment does not exist or the new tag
// was deleted before its record was written. Aborted after 3 store conflicts
// or when the new tag was replaced before its record was written. Unavailable
// when the store write fails or times out. Internal when metadata is requested
// and the tag (or a conflict re-read) has no UID, rollback is skipped for a
// non-positive version, or rollback deletion fails or aborts without
// confirming the tag is gone or replaced. Other control plane
// failures are mapped by toGRPCError.
func (s *Server) CreateSnapshot(ctx context.Context, req *ateenvv1alpha.CreateSnapshotRequest) (*ateenvv1alpha.CreateSnapshotResponse, error) {
	atespace, spaceErr := resolveSnapshotAtespace(req.GetAtespace())
	setSpanEnvAttributes(ctx, atespace, req.GetSourceEnvironmentId())
	if err := validateNewSnapshotName("id", req.GetId()); err != nil {
		return nil, err
	}
	if err := validateSnapshotDNSLabel("source_environment_id", req.GetSourceEnvironmentId()); err != nil {
		return nil, err
	}
	if spaceErr != nil {
		return nil, spaceErr
	}
	ttl, err := snapshotTimeToLive("time_to_live", req.GetTimeToLive())
	if err != nil {
		return nil, err
	}
	labels := req.GetLabels()
	if err := validateLabels("labels", labels); err != nil {
		return nil, err
	}

	templates, err := s.checkNewSnapshotNotTemplateUID(ctx, "id", atespace, req.GetId())
	if err != nil {
		return nil, err
	}
	if ttl > 0 && s.SnapshotStore == nil {
		return nil, errStoreOff("time_to_live", FeatureSnapshotPolicy)
	}
	if len(labels) > 0 && s.SnapshotStore == nil {
		return nil, errStoreOff("labels", FeatureSnapshotPolicy)
	}
	if err := s.checkNewSnapshotAbsent(ctx, atespace, req.GetId()); err != nil {
		return nil, err
	}
	if err := s.checkSnapshotQuota(ctx, atespace); err != nil {
		return nil, err
	}
	// Substrate's CreateTag maps a missing source actor to FailedPrecondition,
	// so read the source first to return NotFound and stamp its span identity.
	source, err := s.client.Get(ctx, atespace, req.GetSourceEnvironmentId())
	if err != nil {
		return nil, toGRPCError(err)
	}
	setSpanActorAttributes(ctx, source)

	tag, err := s.suspendAndCreateNamedTag(ctx, "CreateSnapshot", atespace, req.GetSourceEnvironmentId(), req.GetId())
	if err != nil {
		return nil, err
	}

	tmplUID := tag.GetStatus().GetActorTemplateUid()
	tmpl := findTemplateByUID(templates, tmplUID)
	if tmpl == nil && tmplUID != "" {
		if ref := source.GetActorTemplate(); ref.GetName() != "" && (ref.GetAtespace() == "" || ref.GetAtespace() == atespace) {
			got, err := s.client.GetActorTemplate(ctx, atespace, ref.GetName())
			if err != nil {
				if !errors.Is(err, ate.ErrNotFound) {
					log.Printf("apiservice: CreateSnapshot: reading template %s/%s for snapshot %q: %v", atespace, ref.GetName(), req.GetId(), err)
				}
			} else if got.GetMetadata().GetUid() == tmplUID {
				tmpl = got
			}
		}
	}
	snap := tagToSnapshot(atespace, tag, tmpl)
	if ttl > 0 || len(labels) > 0 {
		written, err := s.writeCreateSnapshotMetadata(
			ctx, "CreateSnapshot", "time_to_live", atespace, req.GetId(),
			req.GetSourceEnvironmentId(), tmpl.GetMetadata().GetName(), tag, ttl, labels,
		)
		if err != nil {
			return nil, err
		}
		attachSnapshotRecord(snap, written)
	}
	return &ateenvv1alpha.CreateSnapshotResponse{Snapshot: snap}, nil
}

// GetSnapshot returns one snapshot in atespace with its template resolved when
// an ActorTemplate in atespace still holds the tag's template UID (SN-4). When
// SnapshotStore is set, a matching-UID record in the informer supplies
// expire_time, labels, and SNAPSHOT_STATUS_DELETING when deleting or failed
// (SN-9, SN-10, SN-16).
//
// Errors: InvalidArgument for an empty or non-DNS-label id or atespace.
// NotFound when the tag does not exist, is a Substrate golden tag, or has a
// scope other than TAG_SCOPE_ATESPACE. Unavailable when SnapshotStore is set
// and has not synced yet. Other control plane failures are mapped by
// toGRPCError.
func (s *Server) GetSnapshot(ctx context.Context, req *ateenvv1alpha.GetSnapshotRequest) (*ateenvv1alpha.GetSnapshotResponse, error) {
	atespace, spaceErr := resolveSnapshotAtespace(req.GetAtespace())
	setSpanAtespaceAttribute(ctx, atespace)
	if err := validateSnapshotDNSLabel("id", req.GetId()); err != nil {
		return nil, err
	}
	if spaceErr != nil {
		return nil, spaceErr
	}

	tag, err := s.client.GetTag(ctx, atespace, req.GetId())
	if err != nil {
		return nil, toGRPCError(err)
	}
	if isGoldenTag(tag) || !isAtespaceScopedTag(tag) {
		return nil, status.Errorf(codes.NotFound, "snapshot %q not found in atespace %q", req.GetId(), atespace)
	}
	if s.SnapshotStore != nil && !s.SnapshotStore.HasSynced() {
		return nil, errSnapshotStoreUnsynced()
	}

	var tmpl *ateapipb.ActorTemplate
	if tmplUID := tag.GetStatus().GetActorTemplateUid(); tmplUID != "" {
		templates, err := s.client.ListActorTemplates(ctx, atespace)
		if err != nil {
			return nil, toGRPCError(err)
		}
		tmpl = findTemplateByUID(templates, tmplUID)
	}
	snap := s.withSnapshotMetadata(tagToSnapshot(atespace, tag, tmpl), tag.GetMetadata().GetUid())
	return &ateenvv1alpha.GetSnapshotResponse{Snapshot: snap}, nil
}

// ListSnapshots returns one page of snapshots in atespace (SN-4, SN-9).
// Without label_selector, it reads one page of Substrate tags and omits
// Substrate golden tags, tags with a scope other than TAG_SCOPE_ATESPACE, and
// (unless include_internal is true) internal fork-* tags. With a non-empty
// label_selector, it pages matching records from SnapshotStore's informer in
// ascending ID order with no Kubernetes API calls (EM-G). Because filtering
// runs after the read, a page can be shorter than page_size, or empty with a
// non-empty next_page_token. When SnapshotStore is set, a matching-UID record
// in the informer supplies expire_time, labels, and SNAPSHOT_STATUS_DELETING
// when deleting or failed (SN-9, SN-10, SN-16).
//
// Errors: InvalidArgument for a non-DNS-label atespace, a negative page_size,
// an invalid label_selector, a non-DNS-label page_token with label_selector,
// or a page_token Substrate refuses. FailedPrecondition when label_selector is
// non-empty and SnapshotStore is nil. Unavailable when SnapshotStore is set
// and has not synced yet. Other control plane failures are mapped by
// toGRPCError.
func (s *Server) ListSnapshots(ctx context.Context, req *ateenvv1alpha.ListSnapshotsRequest) (*ateenvv1alpha.ListSnapshotsResponse, error) {
	atespace, spaceErr := resolveSnapshotAtespace(req.GetAtespace())
	setSpanAtespaceAttribute(ctx, atespace)
	if spaceErr != nil {
		return nil, spaceErr
	}
	size, err := normalizeListPageSize(req.GetPageSize())
	if err != nil {
		return nil, err
	}
	selector := req.GetLabelSelector()
	if err := validateLabels("label_selector", selector); err != nil {
		return nil, err
	}
	if len(selector) > 0 {
		if s.SnapshotStore == nil {
			return nil, errStoreOff("label_selector", FeatureSnapshotPolicy)
		}
		return s.listSnapshotsByLabels(ctx, atespace, selector, size, req.GetPageToken(), req.GetIncludeInternal())
	}
	if s.SnapshotStore != nil && !s.SnapshotStore.HasSynced() {
		return nil, errSnapshotStoreUnsynced()
	}

	tags, next, err := s.client.ListTagsPage(ctx, atespace, size, req.GetPageToken())
	if err != nil {
		return nil, toGRPCError(err)
	}
	kept := make([]*ateapipb.Tag, 0, len(tags))
	needTemplates := false
	for _, tag := range tags {
		if isGoldenTag(tag) || !isAtespaceScopedTag(tag) {
			continue
		}
		if !req.GetIncludeInternal() && strings.HasPrefix(tag.GetMetadata().GetName(), forkTagPrefix) {
			continue
		}
		if tag.GetStatus().GetActorTemplateUid() != "" {
			needTemplates = true
		}
		kept = append(kept, tag)
	}

	var byUID map[string]*ateapipb.ActorTemplate
	if needTemplates {
		byUID, err = s.listTemplatesByUID(ctx, atespace)
		if err != nil {
			return nil, err
		}
	}

	resp := &ateenvv1alpha.ListSnapshotsResponse{
		Snapshots:     make([]*ateenvv1alpha.Snapshot, 0, len(kept)),
		NextPageToken: next,
	}
	for _, tag := range kept {
		snap := tagToSnapshot(atespace, tag, byUID[tag.GetStatus().GetActorTemplateUid()])
		resp.Snapshots = append(resp.Snapshots, s.withSnapshotMetadata(snap, tag.GetMetadata().GetUid()))
	}
	return resp, nil
}

// DeleteSnapshot deletes one snapshot in atespace, or marks it for deferred
// deletion when SnapshotStore is set and force is false (SN-4, SN-6, SN-16).
// Every Substrate DeleteTag call sends the tag's UID and version as
// preconditions. Without force and with SnapshotStore nil, it scans
// ListActors(atespace) synchronously and refuses the delete when any actor
// still borrows the tag's durable snapshot URI. Without force and with
// SnapshotStore set, it always writes a deleting record (even with zero
// borrowers) without calling ListActors or DeleteTag synchronously;
// SweepSnapshots deletes the tag after DefaultSnapshotDeleteGrace once no actor
// borrows it. A repeat call on an already-deleting record for the same UID
// keeps the earlier deleting_since; a repeat call on a failed record resets it
// to deleting with a fresh deleting_since and zeroed refusal count. With force,
// it skips the borrower scan, calls DeleteTagWithPrecondition directly, and
// removes any matching-UID SnapshotStore record after DeleteTag succeeds
// (logging and still returning OK if record removal fails, mirroring EM-6).
//
// Errors: InvalidArgument for an empty or non-DNS-label id or atespace.
// NotFound when the tag does not exist (or was deleted before its record was
// written). FailedPrecondition for a Substrate golden tag or a tag with a
// scope other than TAG_SCOPE_ATESPACE (also with force), or when force is
// false, SnapshotStore is nil, and at least one actor borrows the tag. Aborted
// when the tag's UID or version changed concurrently, or when the snapshot
// store record changed on every retry. Unavailable when writing the snapshot
// store record fails (with force=false; the tag stays). Internal when
// Substrate returns a tag with no UID. Other control plane failures are mapped
// by toGRPCError.
func (s *Server) DeleteSnapshot(ctx context.Context, req *ateenvv1alpha.DeleteSnapshotRequest) (*ateenvv1alpha.DeleteSnapshotResponse, error) {
	atespace, spaceErr := resolveSnapshotAtespace(req.GetAtespace())
	setSpanAtespaceAttribute(ctx, atespace)
	if err := validateSnapshotDNSLabel("id", req.GetId()); err != nil {
		return nil, err
	}
	if spaceErr != nil {
		return nil, spaceErr
	}

	tag, err := s.client.GetTag(ctx, atespace, req.GetId())
	if err != nil {
		return nil, toGRPCError(err)
	}
	if err := checkDeletableTag(atespace, req.GetId(), tag); err != nil {
		return nil, err
	}
	uid := tag.GetMetadata().GetUid()

	if !req.GetForce() {
		if s.SnapshotStore != nil {
			desired := snapstore.Record{
				Atespace:    atespace,
				ID:          req.GetId(),
				UID:         uid,
				TemplateUID: tag.GetStatus().GetActorTemplateUid(),
				SourceEnvID: tag.GetSourceActor().GetName(),
				Origin:      snapshotStoreOrigin(req.GetId()),
			}
			if err := s.markSnapshotDeleting(ctx, desired); err != nil {
				return nil, err
			}
			return &ateenvv1alpha.DeleteSnapshotResponse{}, nil
		}
		actors, err := s.client.List(ctx, atespace)
		if err != nil {
			return nil, toGRPCError(err)
		}
		tagURI := tag.GetStatus().GetSnapshot().GetDurableSnapshot().GetObject().GetSnapshotUri()
		var borrowers []string
		for _, a := range actors {
			if actorBorrowsTag(a, tagURI) {
				borrowers = append(borrowers, a.GetMetadata().GetName())
			}
		}
		if len(borrowers) > 0 {
			slices.Sort(borrowers)
			listed := strings.Join(borrowers[:min(len(borrowers), maxSnapshotBorrowersInError)], ", ")
			if extra := len(borrowers) - maxSnapshotBorrowersInError; extra > 0 {
				listed = fmt.Sprintf("%s, and %d more", listed, extra)
			}
			return nil, status.Errorf(codes.FailedPrecondition,
				"snapshot %q is still borrowed by %s; durably suspend running clones, wake and durably suspend suspended clones, wait for pending uploads, or delete them first, or pass force=true", req.GetId(), listed)
		}
	}

	if err := s.client.DeleteTagWithPrecondition(ctx, atespace, req.GetId(), uid, tag.GetMetadata().GetVersion()); err != nil {
		return nil, toGRPCError(err)
	}
	if s.SnapshotStore != nil {
		s.removeSnapshotObjectForUID(ctx, "DeleteSnapshot", atespace, req.GetId(), uid)
	}
	return &ateenvv1alpha.DeleteSnapshotResponse{}, nil
}

// checkDeletableTag rejects golden tags, tags outside TAG_SCOPE_ATESPACE, and
// tags without a UID.
func checkDeletableTag(atespace, id string, tag *ateapipb.Tag) error {
	if isGoldenTag(tag) {
		return status.Errorf(codes.FailedPrecondition, "snapshot %q is a Substrate golden tag and cannot be deleted", id)
	}
	if !isAtespaceScopedTag(tag) {
		return status.Errorf(codes.FailedPrecondition, "snapshot %q has scope %s (only TAG_SCOPE_ATESPACE can be deleted through ate-env-api)", id, tag.GetScope())
	}
	if tag.GetMetadata().GetUid() == "" {
		return status.Errorf(codes.Internal, "snapshot %q in atespace %q has no uid", id, atespace)
	}
	return nil
}

// resolveSnapshotAtespace defaults an empty atespace to DefaultAtespace and
// validates that it is a DNS label.
func resolveSnapshotAtespace(raw string) (string, error) {
	if raw == "" {
		return DefaultAtespace, nil
	}
	if err := validateSnapshotDNSLabel("atespace", raw); err != nil {
		return raw, err
	}
	return raw, nil
}

// validateSnapshotDNSLabel checks that val is a non-empty DNS-1123 label.
func validateSnapshotDNSLabel(field, val string) error {
	if val == "" {
		return status.Errorf(codes.InvalidArgument, "%s is required", field)
	}
	if !portproxy.IsDNSLabel(val) {
		return status.Errorf(codes.InvalidArgument, "%s %q is not a DNS label (lowercase alphanumerics and '-', at most %d characters)",
			field, truncateForError(val, maxShortNameLen), maxShortNameLen)
	}
	return nil
}

// validateNewSnapshotName checks the syntax of a caller-chosen snapshot ID and
// rejects the reserved "fork-" prefix before any Substrate call.
func validateNewSnapshotName(field, id string) error {
	if err := validateSnapshotDNSLabel(field, id); err != nil {
		return err
	}
	if strings.HasPrefix(id, forkTagPrefix) {
		return status.Errorf(codes.InvalidArgument, "%s %q must not start with %q (reserved for internal fork tags)", field, id, forkTagPrefix)
	}
	return nil
}

// checkNewSnapshotNotTemplateUID rejects id if it matches any ActorTemplate
// UID in atespace (InvalidArgument). It returns the listed templates so
// CreateSnapshot can reuse them to resolve the new snapshot's template.
func (s *Server) checkNewSnapshotNotTemplateUID(ctx context.Context, field, atespace, id string) ([]*ateapipb.ActorTemplate, error) {
	templates, err := s.client.ListActorTemplates(ctx, atespace)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if tmpl := findTemplateByUID(templates, id); tmpl != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%s %q matches the UID of actor template %q in atespace %q",
			field, id, tmpl.GetMetadata().GetName(), atespace)
	}
	return templates, nil
}

// checkNewSnapshotAbsent calls GetTag and rejects an existing tag with
// AlreadyExists.
func (s *Server) checkNewSnapshotAbsent(ctx context.Context, atespace, id string) error {
	_, err := s.client.GetTag(ctx, atespace, id)
	if err == nil {
		return status.Errorf(codes.AlreadyExists, "snapshot %q already exists in atespace %q", id, atespace)
	}
	if !errors.Is(err, ate.ErrNotFound) {
		return toGRPCError(err)
	}
	return nil
}

func (s *Server) listTemplatesByUID(ctx context.Context, atespace string) (map[string]*ateapipb.ActorTemplate, error) {
	templates, err := s.client.ListActorTemplates(ctx, atespace)
	if err != nil {
		return nil, toGRPCError(err)
	}
	byUID := make(map[string]*ateapipb.ActorTemplate, len(templates))
	for _, t := range templates {
		if uid := t.GetMetadata().GetUid(); uid != "" {
			byUID[uid] = t
		}
	}
	return byUID, nil
}

// suspendAndCreateNamedTag suspends sourceID locally, evicts it from the
// reactive-wake cache, and creates a caller-named TAG_SCOPE_ATESPACE tag. On
// an uncertain CreateTag failure it logs and leaves any stored tag in place:
// a tag of that name with the same source can be a concurrent caller's
// successful create, and Substrate records nothing that ties a tag to this
// request, so deleting it could remove the winner's snapshot.
func (s *Server) suspendAndCreateNamedTag(ctx context.Context, op, atespace, sourceID, name string) (*ateapipb.Tag, error) {
	if err := s.client.SuspendLocal(ctx, atespace, sourceID); err != nil {
		return nil, toGRPCError(err)
	}
	if s.ReactiveWake && s.awakeEnvs != nil {
		s.awakeEnvs.Remove(atespace + "/" + sourceID)
	}
	tag, err := s.client.CreateTag(ctx, atespace, sourceID, name)
	if err != nil {
		if createOutcomeUnknown(err) {
			log.Printf("apiservice: %s: leaving any tag %s/%s after uncertain create from %q: %v", op, atespace, name, sourceID, err)
		}
		return nil, toGRPCError(err)
	}
	return tag, nil
}

// resolveReadySnapshot reads a snapshot tag, confirms it is non-golden,
// TAG_SCOPE_ATESPACE, and SNAPSHOT_STATUS_READY (including checking
// SnapshotStore's informer for a deleting tombstone when set), and resolves
// the non-deleting ActorTemplate in atespace matching its actor_template_uid
// (SN-2, SN-3, SN-16).
func (s *Server) resolveReadySnapshot(ctx context.Context, atespace, id string) (*ateapipb.Tag, *ateapipb.ActorTemplate, error) {
	tag, err := s.client.GetTag(ctx, atespace, id)
	if err != nil {
		return nil, nil, toGRPCError(err)
	}
	if err := s.checkReadySnapshotTag(atespace, id, tag); err != nil {
		return nil, nil, err
	}
	tmplUID := tag.GetStatus().GetActorTemplateUid()
	if tmplUID == "" {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "snapshot %q has no actor template UID", id)
	}
	templates, err := s.client.ListActorTemplates(ctx, atespace)
	if err != nil {
		return nil, nil, toGRPCError(err)
	}
	tmpl := findTemplateByUID(templates, tmplUID)
	if tmpl == nil {
		return nil, nil, status.Errorf(codes.FailedPrecondition,
			"snapshot %q requires actor template UID %q, which has no matching template in atespace %q", id, tmplUID, atespace)
	}
	if templateDeleting(tmpl) {
		return nil, nil, status.Errorf(codes.FailedPrecondition,
			"snapshot %q requires actor template %q (UID %q), which is being deleted in atespace %q", id, tmpl.GetMetadata().GetName(), tmplUID, atespace)
	}
	if err := s.recheckSnapshotNotDeleting(ctx, atespace, id, tag.GetMetadata().GetUid()); err != nil {
		return nil, nil, err
	}
	return tag, tmpl, nil
}

// checkReadySnapshotTag verifies that tag is visible, not marked deleting in
// Substrate or SnapshotStore, and in SNAPSHOT_STATUS_READY.
func (s *Server) checkReadySnapshotTag(atespace, id string, tag *ateapipb.Tag) error {
	if isGoldenTag(tag) || !isAtespaceScopedTag(tag) {
		return status.Errorf(codes.NotFound, "snapshot %q not found in atespace %q", id, atespace)
	}
	st := snapshotStatus(tag)
	if st == ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING {
		return status.Errorf(codes.FailedPrecondition, "snapshot %q is not ready (status %s)", id, st)
	}
	if err := s.checkSnapshotNotDeleting(atespace, id, tag.GetMetadata().GetUid()); err != nil {
		return err
	}
	if st != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY {
		return status.Errorf(codes.FailedPrecondition, "snapshot %q is not ready (status %s)", id, st)
	}
	return nil
}

// normalizeListPageSize applies DefaultListPageSize and MaxListPageSize,
// rejecting negative values with InvalidArgument.
func normalizeListPageSize(size int32) (int32, error) {
	switch {
	case size < 0:
		return 0, status.Errorf(codes.InvalidArgument, "page_size %d is negative", size)
	case size == 0:
		return DefaultListPageSize, nil
	case size > MaxListPageSize:
		return MaxListPageSize, nil
	default:
		return size, nil
	}
}

// isGoldenTag reports whether tag is a Substrate golden snapshot tag (SN-4).
func isGoldenTag(tag *ateapipb.Tag) bool {
	uid := tag.GetStatus().GetActorTemplateUid()
	return uid != "" && tag.GetMetadata().GetName() == uid && tag.GetSourceActor().GetName() == uid
}

// isAtespaceScopedTag reports whether tag has scope TAG_SCOPE_ATESPACE.
// Snapshot RPCs fail closed on TAG_SCOPE_UNSPECIFIED, TAG_SCOPE_PUBLISHED, and
// any unknown scope because DeleteSnapshot scans only one atespace for
// borrowers.
func isAtespaceScopedTag(tag *ateapipb.Tag) bool {
	return tag.GetScope() == ateapipb.TagScope_TAG_SCOPE_ATESPACE
}

// snapshotStatus maps a Substrate Tag to its SnapshotStatus, matching
// Substrate's tag-readiness check (delete_time unset, durable snapshot
// COMPLETED, and non-empty snapshot_uri).
func snapshotStatus(tag *ateapipb.Tag) ateenvv1alpha.SnapshotStatus {
	if tag.GetMetadata().GetDeleteTime() != nil {
		return ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_DELETING
	}
	ds := tag.GetStatus().GetSnapshot().GetDurableSnapshot()
	if ds.GetState() == ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED && ds.GetObject().GetSnapshotUri() != "" {
		return ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY
	}
	return ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_PENDING
}

// snapshotOrigin classifies a tag as internal fork or user-named.
func snapshotOrigin(tag *ateapipb.Tag) ateenvv1alpha.SnapshotOrigin {
	if strings.HasPrefix(tag.GetMetadata().GetName(), forkTagPrefix) {
		return ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_FORK
	}
	return ateenvv1alpha.SnapshotOrigin_SNAPSHOT_ORIGIN_USER
}

// tagToSnapshot converts a Substrate Tag and its optional resolved
// ActorTemplate into an API Snapshot.
func tagToSnapshot(atespace string, tag *ateapipb.Tag, tmpl *ateapipb.ActorTemplate) *ateenvv1alpha.Snapshot {
	md := tag.GetMetadata()
	space := md.GetAtespace()
	if space == "" {
		space = atespace
	}
	out := &ateenvv1alpha.Snapshot{
		Id:                  md.GetName(),
		Atespace:            space,
		SourceEnvironmentId: tag.GetSourceActor().GetName(),
		TemplateUid:         tag.GetStatus().GetActorTemplateUid(),
		Status:              snapshotStatus(tag),
		Origin:              snapshotOrigin(tag),
		CreateTime:          md.GetCreateTime(),
	}
	if tmpl != nil {
		tmplSpace := tmpl.GetMetadata().GetAtespace()
		if tmplSpace == "" {
			tmplSpace = space
		}
		out.Template = &ateenvv1alpha.Template{
			Name:     tmpl.GetMetadata().GetName(),
			Atespace: tmplSpace,
		}
	}
	return out
}

// findTemplateByUID returns the first template in templates with metadata.uid
// equal to uid, or nil when uid is empty or no template matches.
func findTemplateByUID(templates []*ateapipb.ActorTemplate, uid string) *ateapipb.ActorTemplate {
	if uid == "" {
		return nil
	}
	for _, t := range templates {
		if t.GetMetadata().GetUid() == uid {
			return t
		}
	}
	return nil
}

// latestCompletedDurableSnapshot returns the snapshot in a.status.snapshots
// with the highest generation whose durable_snapshot.state is COMPLETED, or
// nil when none is COMPLETED.
func latestCompletedDurableSnapshot(a *ateapipb.Actor) *ateapipb.Snapshot {
	var best *ateapipb.Snapshot
	for _, snap := range a.GetStatus().GetSnapshots() {
		if snap.GetDurableSnapshot().GetState() != ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
			continue
		}
		if best == nil || snap.GetGeneration() > best.GetGeneration() {
			best = snap
		}
	}
	return best
}

// borrowedTagURI returns the durable snapshot URI of a's highest-generation
// COMPLETED durable snapshot when it is owned by a tag, or "" otherwise
// (SN-6).
func borrowedTagURI(a *ateapipb.Actor) string {
	snap := latestCompletedDurableSnapshot(a)
	if snap == nil || snap.GetOwner() != ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG {
		return ""
	}
	return snap.GetDurableSnapshot().GetObject().GetSnapshotUri()
}

// actorBorrowsTag reports whether a's highest-generation COMPLETED durable
// snapshot is owned by a tag and points at tagURI (SN-6).
func actorBorrowsTag(a *ateapipb.Actor, tagURI string) bool {
	return tagURI != "" && borrowedTagURI(a) == tagURI
}

// deleteTagWithPrecondition deletes a tag by UID and version on a detached
// context bounded by forkCleanupTimeout, refusing to send an unguarded delete
// when uid is empty. It reports whether the tag is gone.
func (s *Server) deleteTagWithPrecondition(ctx context.Context, op, atespace, name, uid string, version int64) bool {
	if uid == "" {
		log.Printf("apiservice: %s: leaving tag %s/%s, which has no uid to delete by", op, atespace, name)
		return false
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), forkCleanupTimeout)
	defer cancel()
	if err := s.client.DeleteTagWithPrecondition(ctx, atespace, name, uid, version); err != nil && !errors.Is(err, ate.ErrNotFound) {
		log.Printf("apiservice: %s: deleting tag %s/%s: %v", op, atespace, name, err)
		return false
	}
	return true
}
