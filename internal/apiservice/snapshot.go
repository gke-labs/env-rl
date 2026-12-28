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
// TAG_SCOPE_ATESPACE Substrate Tag in the same atespace (SN-1). It validates
// id, source_environment_id, and atespace syntax first, then rejects an id
// matching any ActorTemplate UID in atespace, then checks GetTag for an
// existing tag, all before reading, suspending, or tagging the source. A
// cut-off CreateTag (createOutcomeUnknown) is cleaned up best-effort when the
// stored tag is TAG_SCOPE_ATESPACE, non-golden, matches the source actor, and
// carries a UID. When the tag's template UID was absent from the initial
// ListActorTemplates and the fallback GetActorTemplate fails after CreateTag
// succeeds, CreateSnapshot logs the error and returns the snapshot with
// Template unset so the created tag is not reported as failed.
//
// Errors: InvalidArgument for an empty or non-DNS-label id,
// source_environment_id, or atespace, an id starting with "fork-", or an id
// matching an ActorTemplate UID in atespace. AlreadyExists when a tag with id
// already exists (including a tag with a scope other than TAG_SCOPE_ATESPACE).
// NotFound when the source environment does not exist. Other control plane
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

	templates, err := s.checkNewSnapshotAvailable(ctx, "id", atespace, req.GetId())
	if err != nil {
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
	return &ateenvv1alpha.CreateSnapshotResponse{Snapshot: tagToSnapshot(atespace, tag, tmpl)}, nil
}

// GetSnapshot returns one snapshot in atespace with its template resolved when
// an ActorTemplate in atespace still holds the tag's template UID (SN-4).
//
// Errors: InvalidArgument for an empty or non-DNS-label id or atespace.
// NotFound when the tag does not exist, is a Substrate golden tag, or has a
// scope other than TAG_SCOPE_ATESPACE. Other control plane failures are mapped
// by toGRPCError.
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

	var tmpl *ateapipb.ActorTemplate
	if tmplUID := tag.GetStatus().GetActorTemplateUid(); tmplUID != "" {
		templates, err := s.client.ListActorTemplates(ctx, atespace)
		if err != nil {
			return nil, toGRPCError(err)
		}
		tmpl = findTemplateByUID(templates, tmplUID)
	}
	return &ateenvv1alpha.GetSnapshotResponse{Snapshot: tagToSnapshot(atespace, tag, tmpl)}, nil
}

// ListSnapshots returns one page of snapshots in atespace (SN-4). It reads one
// page of Substrate tags and omits Substrate golden tags, tags with a scope
// other than TAG_SCOPE_ATESPACE, and (unless include_internal is true)
// internal fork-* tags. Because
// filtering runs after the read, a page can be shorter than page_size, or
// empty with a non-empty next_page_token.
//
// Errors: InvalidArgument for a non-DNS-label atespace, a negative page_size,
// or a page_token Substrate refuses. Other control plane failures are mapped
// by toGRPCError.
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
		templates, err := s.client.ListActorTemplates(ctx, atespace)
		if err != nil {
			return nil, toGRPCError(err)
		}
		byUID = make(map[string]*ateapipb.ActorTemplate, len(templates))
		for _, t := range templates {
			if uid := t.GetMetadata().GetUid(); uid != "" {
				byUID[uid] = t
			}
		}
	}

	resp := &ateenvv1alpha.ListSnapshotsResponse{
		Snapshots:     make([]*ateenvv1alpha.Snapshot, 0, len(kept)),
		NextPageToken: next,
	}
	for _, tag := range kept {
		resp.Snapshots = append(resp.Snapshots, tagToSnapshot(atespace, tag, byUID[tag.GetStatus().GetActorTemplateUid()]))
	}
	return resp, nil
}

// DeleteSnapshot deletes one snapshot in atespace using the tag's UID and
// version as the Substrate delete precondition (SN-4, SN-6). Without force, it
// scans ListActors(atespace) synchronously and refuses the delete when any
// actor still borrows the tag's durable snapshot URI (including when s.Store
// is set, until deferred snapshot deletion is implemented). With force, it
// skips the borrower scan and calls DeleteTagWithPrecondition directly.
//
// Errors: InvalidArgument for an empty or non-DNS-label id or atespace.
// NotFound when the tag does not exist. FailedPrecondition for a Substrate
// golden tag or a tag with a scope other than TAG_SCOPE_ATESPACE (also with
// force), or when force is false and at least one actor borrows the tag.
// Aborted when the tag's UID or version changed between GetTag and DeleteTag.
// Internal when Substrate returns a tag with no UID. Other control plane
// failures are mapped by toGRPCError.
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
	if isGoldenTag(tag) {
		return nil, status.Errorf(codes.FailedPrecondition, "snapshot %q is a Substrate golden tag and cannot be deleted", req.GetId())
	}
	if !isAtespaceScopedTag(tag) {
		return nil, status.Errorf(codes.FailedPrecondition, "snapshot %q has scope %s (only TAG_SCOPE_ATESPACE can be deleted through ate-env-api)", req.GetId(), tag.GetScope())
	}
	uid := tag.GetMetadata().GetUid()
	if uid == "" {
		return nil, status.Errorf(codes.Internal, "snapshot %q in atespace %q has no uid", req.GetId(), atespace)
	}

	if !req.GetForce() {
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
	return &ateenvv1alpha.DeleteSnapshotResponse{}, nil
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

// checkNewSnapshotAvailable rejects id if it matches any ActorTemplate UID in
// atespace (InvalidArgument), then calls GetTag and rejects an existing tag
// (AlreadyExists). It returns the listed templates so CreateSnapshot can reuse
// them to resolve the new snapshot's template.
func (s *Server) checkNewSnapshotAvailable(ctx context.Context, field, atespace, id string) ([]*ateapipb.ActorTemplate, error) {
	templates, err := s.client.ListActorTemplates(ctx, atespace)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if tmpl := findTemplateByUID(templates, id); tmpl != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%s %q matches the UID of actor template %q in atespace %q",
			field, id, tmpl.GetMetadata().GetName(), atespace)
	}
	_, err = s.client.GetTag(ctx, atespace, id)
	if err == nil {
		return nil, status.Errorf(codes.AlreadyExists, "snapshot %q already exists in atespace %q", id, atespace)
	}
	if !errors.Is(err, ate.ErrNotFound) {
		return nil, toGRPCError(err)
	}
	return templates, nil
}

// suspendAndCreateNamedTag suspends sourceID locally, evicts it from the
// reactive-wake cache, and creates a caller-named TAG_SCOPE_ATESPACE tag. On
// an uncertain CreateTag failure it cleans up the tag best-effort.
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
			s.deleteCutOffTag(ctx, op, atespace, name, sourceID)
		}
		return nil, toGRPCError(err)
	}
	return tag, nil
}

// resolveReadySnapshot reads a snapshot tag, confirms it is non-golden,
// TAG_SCOPE_ATESPACE, and SNAPSHOT_STATUS_READY, and resolves the
// non-deleting ActorTemplate in atespace matching its actor_template_uid
// (SN-2, SN-3).
func (s *Server) resolveReadySnapshot(ctx context.Context, atespace, id string) (*ateapipb.Tag, *ateapipb.ActorTemplate, error) {
	tag, err := s.client.GetTag(ctx, atespace, id)
	if err != nil {
		return nil, nil, toGRPCError(err)
	}
	if isGoldenTag(tag) || !isAtespaceScopedTag(tag) {
		return nil, nil, status.Errorf(codes.NotFound, "snapshot %q not found in atespace %q", id, atespace)
	}
	if st := snapshotStatus(tag); st != ateenvv1alpha.SnapshotStatus_SNAPSHOT_STATUS_READY {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "snapshot %q is not ready (status %s)", id, st)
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
	return tag, tmpl, nil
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

// actorBorrowsTag reports whether a's highest-generation COMPLETED durable
// snapshot is owned by a tag and points at tagURI (SN-6).
func actorBorrowsTag(a *ateapipb.Actor, tagURI string) bool {
	if tagURI == "" {
		return false
	}
	snap := latestCompletedDurableSnapshot(a)
	if snap == nil {
		return false
	}
	return snap.GetOwner() == ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG &&
		snap.GetDurableSnapshot().GetObject().GetSnapshotUri() == tagURI
}

// deleteCutOffTag removes a caller-named tag after a CreateTag whose outcome
// is unknown, on a detached context bounded by forkCleanupTimeout. It reads
// the tag first and deletes it by UID and version only when it is non-golden,
// has scope TAG_SCOPE_ATESPACE, and its source_actor matches
// (atespace, sourceID), so a concurrent caller's tag from another source or a
// tag promoted or finalized concurrently is left untouched.
func (s *Server) deleteCutOffTag(ctx context.Context, op, atespace, name, sourceID string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), forkCleanupTimeout)
	defer cancel()
	got, err := s.client.GetTag(ctx, atespace, name)
	if errors.Is(err, ate.ErrNotFound) {
		return
	}
	if err != nil {
		log.Printf("apiservice: %s: reading tag %s/%s after uncertain create: %v", op, atespace, name, err)
		return
	}
	if isGoldenTag(got) || !isAtespaceScopedTag(got) {
		log.Printf("apiservice: %s: leaving tag %s/%s after uncertain create: golden=%t scope=%s", op, atespace, name, isGoldenTag(got), got.GetScope())
		return
	}
	src := got.GetSourceActor()
	if src.GetName() != sourceID || src.GetAtespace() != atespace {
		log.Printf("apiservice: %s: leaving tag %s/%s after uncertain create: source_actor is %s/%s, want %s/%s",
			op, atespace, name, src.GetAtespace(), src.GetName(), atespace, sourceID)
		return
	}
	uid := got.GetMetadata().GetUid()
	if uid == "" {
		log.Printf("apiservice: %s: leaving tag %s/%s after uncertain create: no uid to delete by", op, atespace, name)
		return
	}
	if err := s.client.DeleteTagWithPrecondition(ctx, atespace, name, uid, got.GetMetadata().GetVersion()); err != nil && !errors.Is(err, ate.ErrNotFound) {
		log.Printf("apiservice: %s: deleting tag %s/%s: %v", op, atespace, name, err)
	}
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
