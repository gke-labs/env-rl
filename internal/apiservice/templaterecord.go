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
	"log/slog"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// MinTemplateGCIdle is the smallest non-zero Server.TemplateGCIdle (TG-D,
	// TG-37).
	MinTemplateGCIdle = time.Hour
	// DefaultTemplateGCFailedIdle is the Server.TemplateGCFailedIdle used when
	// TemplateGCIdle is positive and TemplateGCFailedIdle is zero (TG-G).
	DefaultTemplateGCFailedIdle = time.Hour
	// MinTemplateGCFailedIdle is the smallest non-zero
	// Server.TemplateGCFailedIdle when TemplateGCIdle is positive (TG-G,
	// TG-43). It keeps T - G >= 18m and T - T/4 >= 15m, above templateUseCap
	// (10m) plus the 30 s clock-skew allowance.
	MinTemplateGCFailedIdle = 20 * time.Minute

	templateLastUseMaxGranularity = time.Hour
	// templateMarkStaleAfter is the age past which a gc=deleting mark is stale
	// and may be cleared when the template has no delete_time (TG-19).
	templateMarkStaleAfter = 2 * time.Minute
	// templateUseCap bounds the time from a use's record check to its
	// CreateActor when template GC is on (TG-22).
	templateUseCap = 10 * time.Minute
	// templateGCDeleteTries is the refusal count reported in the gc=failed
	// error message (TG-H, TG-45).
	templateGCDeleteTries = 5
	// maxTemplateUseRechecks caps consecutive retries when a template changes
	// uid or disappears between reading it and confirming it before replacing
	// another uid's record or clearing a stale mark.
	maxTemplateUseRechecks = 8
)

type templateGCConfig struct {
	store          *envstore.TemplateStore
	idle           time.Duration // D
	failedIdle     time.Duration // F
	dryRun         bool
	writeInterval  time.Duration // G = min(T/10, 1h), T = min(D, F)
	writeFailLimit time.Duration // T/4
	now            func() time.Time
}

// templateGCConfig validates and resolves Server's template GC settings. It
// returns (zero, false, nil) when TemplateGCIdle is zero, and a codes.Internal
// error on invalid configuration so the server never runs silently with a
// missing store or unsafe thresholds.
func (s *Server) templateGCConfig() (templateGCConfig, bool, error) {
	if s.TemplateGCIdle == 0 {
		return templateGCConfig{}, false, nil
	}
	if s.TemplateGCIdle < MinTemplateGCIdle {
		return templateGCConfig{}, false, status.Errorf(codes.Internal,
			"invalid Server.TemplateGCIdle %s: must be 0 or at least %s", s.TemplateGCIdle, MinTemplateGCIdle)
	}
	failed := s.TemplateGCFailedIdle
	if failed == 0 {
		failed = DefaultTemplateGCFailedIdle
	}
	if failed < MinTemplateGCFailedIdle {
		return templateGCConfig{}, false, status.Errorf(codes.Internal,
			"invalid Server.TemplateGCFailedIdle %s: must be 0 (default %s) or at least %s",
			s.TemplateGCFailedIdle, DefaultTemplateGCFailedIdle, MinTemplateGCFailedIdle)
	}
	if s.TemplateStore == nil {
		return templateGCConfig{}, false, status.Error(codes.Internal,
			"Server.TemplateGCIdle is set without Server.TemplateStore")
	}
	now := s.now
	if now == nil {
		now = time.Now
	}
	t := min(s.TemplateGCIdle, failed)
	return templateGCConfig{
		store:          s.TemplateStore,
		idle:           s.TemplateGCIdle,
		failedIdle:     failed,
		dryRun:         s.TemplateGCDryRun,
		writeInterval:  min(t/10, templateLastUseMaxGranularity),
		writeFailLimit: t / 4,
		now:            now,
	}, true, nil
}

func errTemplateGCFailed(atespace, name string) error {
	return status.Errorf(codes.FailedPrecondition,
		"derived template %q could not be deleted after %d tries; delete the template or its record (%s)",
		name, templateGCDeleteTries, envstore.TemplateObjectName(atespace, name))
}

func errDirectTemplateGone(atespace, name string) error {
	return status.Errorf(codes.FailedPrecondition, "actor template %q not found in atespace %q", name, atespace)
}

func errTemplateUseCap(name string) error {
	return status.Errorf(codes.DeadlineExceeded, "template %q record check exceeded %s before the create call", name, templateUseCap)
}

func errTemplateNoUID(name string) error {
	return status.Errorf(codes.Internal, "actor template %q has no uid", name)
}

func errTemplateRecordInvalid(name string, err error) error {
	return status.Errorf(codes.Unavailable, "template %q record is invalid: %v", name, err)
}

func errTemplateStoreUnsynced() error {
	return status.Error(codes.Unavailable, "template record store has not synced yet")
}

// isMarkStale reports whether a gc=deleting record's gc_time is strictly older
// than templateMarkStaleAfter (2 minutes) at now (TG-19). A zero gc_time is
// never treated as stale.
func isMarkStale(rec envstore.TemplateRecord, now time.Time) bool {
	return !rec.GCTime.IsZero() && rec.GCTime.Before(now.Add(-templateMarkStaleAfter))
}

func isActiveMark(rec envstore.TemplateRecord, now time.Time) bool {
	return rec.GC == envstore.TemplateGCFailed ||
		(rec.GC == envstore.TemplateGCDeleting && !isMarkStale(rec, now))
}

func informerMarksFailed(cfg templateGCConfig, atespace, name, uid string) bool {
	if uid == "" {
		return false
	}
	rec, found, err := cfg.store.Get(atespace, name)
	return err == nil && found && rec.UID == uid && rec.GC == envstore.TemplateGCFailed
}

// templateMarkSnapshot captures the informer's active mark (or decode failure)
// so lock-wait loops break out only when a different mark arrives, avoiding a
// spin on a lagging informer or a mark of another uid.
type templateMarkSnapshot struct {
	active  bool
	invalid bool
	rec     envstore.TemplateRecord
}

func snapshotMark(cfg templateGCConfig, atespace, name string, now time.Time) templateMarkSnapshot {
	rec, found, err := cfg.store.Get(atespace, name)
	if err != nil {
		return templateMarkSnapshot{invalid: true}
	}
	if !found || !isActiveMark(rec, now) {
		return templateMarkSnapshot{}
	}
	return templateMarkSnapshot{active: true, rec: rec}
}

func (s templateMarkSnapshot) equal(other templateMarkSnapshot) bool {
	if s.invalid != other.invalid || s.active != other.active {
		return false
	}
	if !s.active {
		return true
	}
	return s.rec.SameVersion(other.rec) &&
		s.rec.UID == other.rec.UID &&
		s.rec.GC == other.rec.GC &&
		s.rec.GCTime.Equal(other.rec.GCTime)
}

// templateRecordSnapshot captures the informer's template record immediately
// before reading the ActorTemplate from Substrate, so recordTemplateUse can
// tell whether a record may have been written or removed after that read.
type templateRecordSnapshot struct {
	found   bool
	invalid bool
	rec     envstore.TemplateRecord
}

func snapshotRecord(cfg templateGCConfig, atespace, name string) templateRecordSnapshot {
	rec, found, err := cfg.store.Get(atespace, name)
	if err != nil {
		return templateRecordSnapshot{invalid: true}
	}
	if !found {
		return templateRecordSnapshot{}
	}
	return templateRecordSnapshot{found: true, rec: rec}
}

func (s templateRecordSnapshot) matches(rec envstore.TemplateRecord) bool {
	return s.found &&
		s.rec.SameVersion(rec) &&
		s.rec.UID == rec.UID &&
		s.rec.GC == rec.GC &&
		s.rec.LastUsed.Equal(rec.LastUsed)
}

// lockCheckingMark retries tryLock every lockPoll until it succeeds, ctx ends,
// or a new active mark (or unreadable record) appears in the informer. It
// returns (true, nil) without holding l.mu when the caller should re-check the
// record.
func (l *imageTemplateLock) lockCheckingMark(ctx context.Context, tryLock func() bool, cfg templateGCConfig, atespace, name string, seen templateMarkSnapshot) (recheck bool, err error) {
	for {
		if cerr := callerContextErr(ctx); cerr != nil {
			return false, cerr
		}
		if tryLock() {
			return false, nil
		}
		if cur := snapshotMark(cfg, atespace, name, cfg.now()); (cur.active || cur.invalid) && !cur.equal(seen) {
			return true, nil
		}
		if err := waitWithContext(ctx, lockPoll); err != nil {
			return false, err
		}
	}
}

func cappedReadDeadline(now, deadline time.Time) time.Time {
	if capEnd := now.Add(DefaultWakeStateReadCap); capEnd.Before(deadline) {
		return capEnd
	}
	return deadline
}

func logTransientTemplateWaitErr(ctx context.Context, logged *bool, name string, err error, deadline time.Time) {
	if !*logged && time.Now().Before(deadline) {
		*logged = true
		slog.WarnContext(ctx, "waiting for deleting actor template: transient record read error; retrying",
			slog.String("template", name), slog.Any("err", err))
	}
}

// errRecreateWaitMark tells ensureImageTemplate that recreateFailedImageTemplate
// saw a fresh gc=deleting mark for waitUID (on a replaced live template, or a
// new mark on the failed template itself before a delete), so the caller must
// drop lock.mu and wait outside the lock.
var errRecreateWaitMark = errors.New("apiservice: template marked deleting during recreate")

// recreateGC carries template GC state into recreateFailedImageTemplate.
type recreateGC struct {
	cfg         templateGCConfig
	expectedUID string
	seen        templateMarkSnapshot
}

// marksFailed reports whether the informer carries a gc=failed mark for uid
// that was not already captured in g.seen (and therefore not already disproven
// by an earlier API-server read).
func (g *recreateGC) marksFailed(atespace, name, uid string) bool {
	if g == nil || uid == "" {
		return false
	}
	snap := snapshotMark(g.cfg, atespace, name, g.cfg.now())
	return snap.active && !snap.equal(g.seen) && snap.rec.UID == uid && snap.rec.GC == envstore.TemplateGCFailed
}

// marksDeleting reports whether the informer carries a fresh gc=deleting mark
// for uid that was not already captured in g.seen, so a recreate never deletes
// through a sweep's new mark (TG-18). A mark already in g.seen was disproved
// or handled by an earlier API-server read and is ignored. Like marksFailed,
// it reads only the informer, so a mark not yet delivered by the watch when
// DeleteActorTemplate runs is not seen.
func (g *recreateGC) marksDeleting(atespace, name, uid string) bool {
	if g == nil || uid == "" {
		return false
	}
	snap := snapshotMark(g.cfg, atespace, name, g.cfg.now())
	return snap.active && !snap.equal(g.seen) && snap.rec.UID == uid && snap.rec.GC == envstore.TemplateGCDeleting
}

type templateWaitOpts struct {
	// initialUID is the uid of the template just observed.
	initialUID string
	// initialDeleting reports whether the observed template already had
	// delete_time set in Substrate.
	initialDeleting bool
	// initialSeen is the informer mark snapshot taken before entering the wait.
	initialSeen templateMarkSnapshot
	// checkRecordFirst reads the record from the API server before the first
	// sleep so a gc=failed mark returns at once and a cleared informer mark
	// skips waiting.
	checkRecordFirst bool
	// trustInformerFailed lets checkRecordFirst return FailedPrecondition from
	// an informer gc=failed record without first calling the API server.
	trustInformerFailed bool
	// deferLock keeps waitForTemplate from trying to acquire lock until a poll
	// reads the record from the API server and confirms no fresh gc=deleting
	// mark (and no gc=failed mark) for the template's uid.
	deferLock bool
}

type templateWaitResult struct {
	locked    bool
	confirmed bool
	// seen is the informer mark snapshot taken immediately before the
	// API-server read (or NotFound template read) that ended the wait or last
	// allowed acquiring lock. Marks arriving after that read remain distinct.
	seen templateMarkSnapshot
}

// checkInitialTemplateWaitRecord checks the template record before the first
// sleep of waitForTemplate. It returns done=true when the caller no longer
// needs to wait, with the informer snapshot captured right before the read.
func (s *Server) checkInitialTemplateWaitRecord(
	ctx context.Context,
	cfg templateGCConfig,
	atespace, name string,
	deadline time.Time,
	opts templateWaitOpts,
	logged *bool,
) (done bool, seen templateMarkSnapshot, err error) {
	seen = opts.initialSeen
	if cerr := callerContextErr(ctx); cerr != nil {
		return false, seen, cerr
	}
	if opts.trustInformerFailed && informerMarksFailed(cfg, atespace, name, opts.initialUID) {
		return false, seen, errTemplateGCFailed(atespace, name)
	}
	now := time.Now()
	if !now.Before(deadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return false, seen, cerr
		}
		if informerMarksFailed(cfg, atespace, name, opts.initialUID) {
			return false, seen, errTemplateGCFailed(atespace, name)
		}
		return false, seen, errTemplateDeleting(name)
	}
	readSnap := snapshotMark(cfg, atespace, name, cfg.now())
	readBy := cappedReadDeadline(now, deadline)
	readCtx, cancelRead := context.WithDeadline(ctx, readBy)
	rec, found, rerr := cfg.store.Read(readCtx, atespace, name)
	cancelRead()
	if cerr := callerContextErr(ctx); cerr != nil {
		return false, seen, cerr
	}
	if errors.Is(rerr, envstore.ErrInvalidRecord) {
		return false, seen, errTemplateRecordInvalid(name, rerr)
	}
	if rerr != nil {
		if informerMarksFailed(cfg, atespace, name, opts.initialUID) {
			return false, seen, errTemplateGCFailed(atespace, name)
		}
		logTransientTemplateWaitErr(ctx, logged, name, rerr, deadline)
		return false, seen, nil
	}
	if found && rec.UID == opts.initialUID && rec.GC == envstore.TemplateGCFailed {
		return false, seen, errTemplateGCFailed(atespace, name)
	}
	if !opts.initialDeleting && (!found || rec.UID != opts.initialUID || rec.GC != envstore.TemplateGCDeleting || isMarkStale(rec, cfg.now())) {
		return true, readSnap, nil
	}
	return false, seen, nil
}

// pollTemplateWaitRecord inspects the API-server template record for cur
// during one poll of waitForTemplate. It returns done=true when cur is live
// and has no fresh gc=deleting mark for its uid, holdLock=true when cur
// carries a fresh gc=deleting mark for its uid or the record read failed (so a
// caller waiting to acquire the recreate write lock waits until the record is
// confirmed free of an active mark), and readSnap captured immediately before
// the API-server read.
func (s *Server) pollTemplateWaitRecord(
	ctx context.Context,
	cfg templateGCConfig,
	atespace, name string,
	cur *ateapipb.ActorTemplate,
	deadline time.Time,
	logged *bool,
) (done bool, holdLock bool, readSnap templateMarkSnapshot, err error) {
	curUID := cur.GetMetadata().GetUid()
	if curUID == "" {
		return false, false, readSnap, errTemplateNoUID(name)
	}
	now := time.Now()
	if !now.Before(deadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return false, false, readSnap, cerr
		}
		if informerMarksFailed(cfg, atespace, name, curUID) {
			return false, false, readSnap, errTemplateGCFailed(atespace, name)
		}
		return false, false, readSnap, errTemplateDeleting(name)
	}
	readSnap = snapshotMark(cfg, atespace, name, cfg.now())
	readBy := cappedReadDeadline(now, deadline)
	readCtx, cancelRead := context.WithDeadline(ctx, readBy)
	rec, found, rerr := cfg.store.Read(readCtx, atespace, name)
	cancelRead()
	if cerr := callerContextErr(ctx); cerr != nil {
		return false, false, readSnap, cerr
	}
	if errors.Is(rerr, envstore.ErrInvalidRecord) {
		return false, false, readSnap, errTemplateRecordInvalid(name, rerr)
	}
	if rerr != nil {
		if informerMarksFailed(cfg, atespace, name, curUID) {
			return false, false, readSnap, errTemplateGCFailed(atespace, name)
		}
		logTransientTemplateWaitErr(ctx, logged, name, rerr, deadline)
		return false, true, readSnap, nil
	}
	if found && rec.UID == curUID && rec.GC == envstore.TemplateGCFailed {
		return false, false, readSnap, errTemplateGCFailed(atespace, name)
	}
	freshMark := found && rec.UID == curUID && rec.GC == envstore.TemplateGCDeleting && !isMarkStale(rec, cfg.now())
	if templateDeleting(cur) || freshMark {
		return false, freshMark, readSnap, nil
	}
	return true, false, readSnap, nil
}

// getTemplateBeforeDeadline reads name from Substrate within deadline and
// verifies its digest against image (when non-empty). It starts no read at or
// after deadline, preserves earlier or equal caller deadlines and cancellation,
// and returns (nil, false, nil) on NotFound so the caller can create a
// replacement with ctx.
func (s *Server) getTemplateBeforeDeadline(ctx context.Context, atespace, name, image string, deadline time.Time) (*ateapipb.ActorTemplate, bool, error) {
	if cerr := callerContextErr(ctx); cerr != nil {
		return nil, false, cerr
	}
	if !time.Now().Before(deadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return nil, false, cerr
		}
		return nil, false, errTemplateDeleting(name)
	}
	getCtx, cancel := context.WithDeadline(ctx, deadline)
	tmpl, err := s.client.GetActorTemplate(getCtx, atespace, name)
	getCtxErr := getCtx.Err()
	cancel()
	if cerr := callerContextErr(ctx); cerr != nil {
		return nil, false, cerr
	}
	if errors.Is(err, ate.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		stErr := toGRPCError(err)
		if (getCtxErr != nil || !time.Now().Before(deadline)) &&
			(deadlineEndedCall(err, stErr, getCtxErr, deadline) || transientControlPlaneError(stErr)) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return nil, false, cerr
			}
			return nil, false, errTemplateDeleting(name)
		}
		return nil, false, stErr
	}
	if image != "" {
		if err := checkImageTemplateDigest(tmpl, name, image); err != nil {
			return nil, false, err
		}
	}
	return tmpl, true, nil
}

type preLockResult struct {
	seen           templateMarkSnapshot
	deadline       time.Time
	waited         bool
	forceAPIRead   bool
	activeDeleting bool
}

// preLockTemplateCheck inspects the template record before a use takes the
// per-template read lock (TG-F, TG-18, TG-21, TG-45). The caller holds no
// imageTemplateLock. When the informer has no active mark, it makes no
// Kubernetes or Substrate call. When activeDeleting is true, delete_time was
// already observed and not yet cleared, so any read stays bounded by
// deleteDeadline (TG-8).
func (s *Server) preLockTemplateCheck(
	ctx context.Context,
	cfg templateGCConfig,
	atespace, name, image string,
	directName, activeDeleting bool,
	deleteDeadline time.Time,
	waitOrigin func() time.Time,
) (preLockResult, error) {
	out := preLockResult{deadline: deleteDeadline, activeDeleting: activeDeleting}
	now := time.Now()
	rec, found, getErr := cfg.store.Get(atespace, name)
	fromAPI := false
	if getErr != nil {
		out.seen = templateMarkSnapshot{invalid: true}
		readCtx, cancelRead := ctx, func() {}
		if !deleteDeadline.IsZero() {
			if !now.Before(deleteDeadline) {
				if cerr := callerContextErr(ctx); cerr != nil {
					return out, cerr
				}
				return out, errTemplateDeleting(name)
			}
			readCtx, cancelRead = context.WithDeadline(ctx, deleteDeadline)
		}
		var rerr error
		rec, found, rerr = cfg.store.Read(readCtx, atespace, name)
		readCtxErr := readCtx.Err()
		cancelRead()
		if cerr := callerContextErr(ctx); cerr != nil {
			return out, cerr
		}
		if rerr != nil {
			if !deleteDeadline.IsZero() && deadlineEndedCall(rerr, toGRPCError(rerr), readCtxErr, deleteDeadline) {
				if cerr := callerContextErr(ctx); cerr != nil {
					return out, cerr
				}
				return out, errTemplateDeleting(name)
			}
			if errors.Is(rerr, envstore.ErrInvalidRecord) {
				return out, errTemplateRecordInvalid(name, rerr)
			}
			return out, status.Errorf(codes.Unavailable, "reading template %q record: %v", name, rerr)
		}
		out.forceAPIRead = true
		fromAPI = true
		now = time.Now()
	}
	if !found || !isActiveMark(rec, cfg.now()) {
		return out, nil
	}
	if !fromAPI {
		out.seen = templateMarkSnapshot{active: true, rec: rec}
	}

	// Verify the template's uid before waiting on a mark or refusing on
	// gc=failed: a mark for another uid or a gone template does not block.
	candidate := templateWaitDeadline(deleteDeadline, waitOrigin())
	getCtx, cancelGet := ctx, func() {}
	var getBound time.Time
	if rec.GC == envstore.TemplateGCDeleting || (activeDeleting && !deleteDeadline.IsZero()) {
		if !deleteDeadline.IsZero() && !now.Before(deleteDeadline) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return out, cerr
			}
			return out, errTemplateDeleting(name)
		}
		if now.Before(candidate) {
			getBound = candidate
		} else {
			// An earlier lock wait consumed candidate before any delete was
			// confirmed; cap one uid check so a stale-uid mark does not
			// refuse a recreated template.
			getBound = now.Add(DefaultWakeStateReadCap)
		}
		getCtx, cancelGet = context.WithDeadline(ctx, getBound)
	}
	tmpl, gerr := s.client.GetActorTemplate(getCtx, atespace, name)
	getCtxErr := getCtx.Err()
	cancelGet()
	if cerr := callerContextErr(ctx); cerr != nil {
		return out, cerr
	}
	if errors.Is(gerr, ate.ErrNotFound) {
		out.activeDeleting = false
		if directName {
			return out, errDirectTemplateGone(atespace, name)
		}
		return out, nil
	}
	if gerr != nil {
		stErr := toGRPCError(gerr)
		if !getBound.IsZero() && (getCtxErr != nil || !time.Now().Before(getBound)) &&
			(deadlineEndedCall(gerr, stErr, getCtxErr, getBound) || transientControlPlaneError(stErr)) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return out, cerr
			}
			return out, errTemplateDeleting(name)
		}
		return out, stErr
	}
	if image != "" {
		if err := checkImageTemplateDigest(tmpl, name, image); err != nil {
			return out, err
		}
	}
	uid := tmpl.GetMetadata().GetUid()
	if uid == "" {
		return out, errTemplateNoUID(name)
	}
	if uid != rec.UID {
		if !templateDeleting(tmpl) {
			out.activeDeleting = false
			return out, nil
		}
		// Keep candidate as the shared 30 s deadline for the deleting
		// replacement template so the follow-up cannot start a second 30 s
		// wait or run an unbounded lock/read (TG-8, TG-44).
		out.deadline = candidate
		if !directName {
			out.activeDeleting = true
			return out, nil
		}
		wres, err := s.waitForTemplate(ctx, nil, atespace, name, candidate, &cfg, templateWaitOpts{
			initialUID:       uid,
			initialDeleting:  true,
			initialSeen:      out.seen,
			checkRecordFirst: true,
		})
		if err != nil {
			return out, err
		}
		out.seen = wres.seen
		out.waited = true
		out.forceAPIRead = true
		out.activeDeleting = false
		return out, nil
	}
	if rec.GC == envstore.TemplateGCFailed {
		return out, errTemplateGCFailed(atespace, name)
	}

	wres, err := s.waitForTemplate(ctx, nil, atespace, name, candidate, &cfg, templateWaitOpts{
		initialUID:          uid,
		initialDeleting:     templateDeleting(tmpl),
		initialSeen:         out.seen,
		checkRecordFirst:    !fromAPI,
		trustInformerFailed: !fromAPI,
	})
	if err != nil {
		return out, err
	}
	out.seen = wres.seen
	if wres.confirmed {
		out.deadline = candidate
	}
	out.waited = wres.confirmed
	out.forceAPIRead = true
	out.activeDeleting = false
	return out, nil
}

type recreateMarkCheck struct {
	seen         templateMarkSnapshot
	waitMark     bool
	skipRecreate bool
	deadline     time.Time
	forceAPIRead bool
}

// checkMarkBeforeRecreate checks whether a failed template due for AE-5
// recreate is marked gc=failed or freshly gc=deleting for its uid, so a use
// never recreates over gc=failed (TG-20, TG-45) or races a live sweep's mark
// (TG-18). It never waits on a mark, so callers may invoke it unlocked or
// while holding lock.mu (dropping lock.mu before waiting when waitMark is set).
func (s *Server) checkMarkBeforeRecreate(
	ctx context.Context,
	cfg templateGCConfig,
	atespace, name string,
	tmpl *ateapipb.ActorTemplate,
	forceAPIRead, seenDeleting bool,
	deleteDeadline time.Time,
	waitOrigin func() time.Time,
) (recreateMarkCheck, error) {
	out := recreateMarkCheck{deadline: deleteDeadline, forceAPIRead: forceAPIRead}
	uid := tmpl.GetMetadata().GetUid()
	if uid == "" {
		return out, errTemplateNoUID(name)
	}
	if cerr := callerContextErr(ctx); cerr != nil {
		return out, cerr
	}
	now := time.Now()
	wallNow := cfg.now()
	irec, ifound, ierr := cfg.store.Get(atespace, name)
	if ierr != nil {
		out.seen = templateMarkSnapshot{invalid: true}
	} else if ifound && isActiveMark(irec, wallNow) {
		out.seen = templateMarkSnapshot{active: true, rec: irec}
	}
	if !forceAPIRead && ierr == nil && ifound && irec.UID == uid && irec.GC == envstore.TemplateGCFailed {
		return out, errTemplateGCFailed(atespace, name)
	}
	// A fresh unmarked same-uid record on a template without delete_time
	// cannot be marked by a sweep yet (T - G >= 18m).
	needAPIRead := forceAPIRead || seenDeleting || ierr != nil || !ifound ||
		irec.UID != uid || irec.GC != "" || irec.LastUsed.Before(wallNow.Add(-cfg.writeInterval))
	if !needAPIRead {
		return out, nil
	}

	informerFreshDeleting := !forceAPIRead && ierr == nil && ifound && irec.UID == uid &&
		irec.GC == envstore.TemplateGCDeleting && !isMarkStale(irec, wallNow)
	candidate := deleteDeadline
	readCtx, cancelRead := ctx, func() {}
	if seenDeleting || informerFreshDeleting {
		candidate = templateWaitDeadline(deleteDeadline, waitOrigin())
		if !now.Before(candidate) {
			out.deadline = candidate
			if cerr := callerContextErr(ctx); cerr != nil {
				return out, cerr
			}
			if informerMarksFailed(cfg, atespace, name, uid) {
				return out, errTemplateGCFailed(atespace, name)
			}
			return out, errTemplateDeleting(name)
		}
		readCtx, cancelRead = context.WithDeadline(ctx, cappedReadDeadline(now, candidate))
	}
	rec, found, rerr := cfg.store.Read(readCtx, atespace, name)
	cancelRead()
	if cerr := callerContextErr(ctx); cerr != nil {
		return out, cerr
	}
	if errors.Is(rerr, envstore.ErrInvalidRecord) {
		return out, errTemplateRecordInvalid(name, rerr)
	}
	if rerr != nil {
		if informerMarksFailed(cfg, atespace, name, uid) {
			return out, errTemplateGCFailed(atespace, name)
		}
		if informerFreshDeleting {
			logged := false
			logTransientTemplateWaitErr(ctx, &logged, name, rerr, candidate)
			out.waitMark = true
			out.deadline = candidate
			out.forceAPIRead = true
			return out, nil
		}
		if seenDeleting {
			out.deadline = candidate
			if !time.Now().Before(candidate) {
				if cerr := callerContextErr(ctx); cerr != nil {
					return out, cerr
				}
				return out, errTemplateDeleting(name)
			}
			// Wait for a successful record read before recreating, so a
			// transient read error cannot recreate over a gc=failed or fresh
			// gc=deleting record the informer has not seen yet.
			logged := false
			logTransientTemplateWaitErr(ctx, &logged, name, rerr, candidate)
			out.waitMark = true
			out.forceAPIRead = true
			return out, nil
		}
		// For a live failed template whose informer record is unmarked,
		// same-uid, and at most T/4 old by last_used, no sweep can mark it
		// yet (T - T/4 >= 15m). Skip recreate so recordTemplateUse can apply
		// TG-14 instead of failing early or creating a new uid whose record
		// cannot be written.
		if !forceAPIRead && ierr == nil && ifound && irec.UID == uid && irec.GC == "" &&
			!irec.LastUsed.Before(cfg.now().Add(-cfg.writeFailLimit)) {
			out.skipRecreate = true
			return out, nil
		}
		return out, status.Errorf(codes.Unavailable, "reading template %q record: %v", name, rerr)
	}
	if found && rec.UID == uid {
		if rec.GC == envstore.TemplateGCFailed {
			out.forceAPIRead = true
			return out, errTemplateGCFailed(atespace, name)
		}
		if rec.GC == envstore.TemplateGCDeleting && !isMarkStale(rec, cfg.now()) {
			if candidate.IsZero() {
				candidate = templateWaitDeadline(deleteDeadline, waitOrigin())
			}
			out.waitMark = true
			out.deadline = candidate
			out.forceAPIRead = true
			return out, nil
		}
	}
	if out.seen.active || out.seen.invalid {
		out.forceAPIRead = true
	}
	return out, nil
}

type recreateLockResult struct {
	locked        bool
	skipRecreate  bool
	seen          templateMarkSnapshot
	deadline      time.Time
	lockWaitStart time.Time
	forceAPIRead  bool
}

// acquireRecreateLockGC checks GC marks and acquires lock.mu for writing for an
// AE-5 recreate when template GC is on. When seenDeleting is true, a new mark
// observed after taking lock.mu stays inside this loop so every check and lock
// wait remains bounded by deleteDeadline until removal or replacement is
// observed (TG-8). It returns locked=true holding lock.mu for writing, or
// locked=false without holding lock.mu.
func (s *Server) acquireRecreateLockGC(
	ctx context.Context,
	cfg templateGCConfig,
	lock *imageTemplateLock,
	atespace, name string,
	tmpl *ateapipb.ActorTemplate,
	forceAPIRead, seenDeleting bool,
	deleteDeadline, lockWaitStart time.Time,
) (recreateLockResult, error) {
	out := recreateLockResult{
		deadline:      deleteDeadline,
		lockWaitStart: lockWaitStart,
		forceAPIRead:  forceAPIRead,
	}
	waitOrigin := func() time.Time {
		if !out.lockWaitStart.IsZero() {
			return out.lockWaitStart
		}
		return time.Now()
	}
	uid := tmpl.GetMetadata().GetUid()
	for {
		chk, err := s.checkMarkBeforeRecreate(ctx, cfg, atespace, name, tmpl, out.forceAPIRead, seenDeleting, out.deadline, waitOrigin)
		out.seen = chk.seen
		out.deadline = chk.deadline
		out.forceAPIRead = chk.forceAPIRead
		if err != nil {
			return out, err
		}
		if chk.skipRecreate {
			out.skipRecreate = true
			return out, nil
		}
		haveWriteLock := false
		if chk.waitMark {
			var waitLock *imageTemplateLock
			if seenDeleting {
				waitLock = lock
			}
			wres, err := s.waitForTemplate(ctx, waitLock, atespace, name, out.deadline, &cfg, templateWaitOpts{
				initialUID:      uid,
				initialDeleting: seenDeleting,
				initialSeen:     out.seen,
				deferLock:       seenDeleting,
			})
			if err != nil {
				return out, err
			}
			out.seen = wres.seen
			if !wres.locked {
				out.forceAPIRead = true
				return out, nil
			}
			haveWriteLock = true
		}

		waitedForLiveLock := false
		if !haveWriteLock && !lock.mu.TryLock() {
			if out.lockWaitStart.IsZero() {
				out.lockWaitStart = time.Now()
			}
			if seenDeleting {
				wres, err := s.waitForTemplate(ctx, lock, atespace, name, out.deadline, &cfg, templateWaitOpts{
					initialSeen: out.seen,
				})
				if err != nil {
					return out, err
				}
				out.seen = wres.seen
				if !wres.locked {
					out.forceAPIRead = true
					return out, nil
				}
			} else {
				recheck, err := lock.lockCheckingMark(ctx, lock.mu.TryLock, cfg, atespace, name, out.seen)
				if err != nil {
					return out, err
				}
				if recheck {
					out.forceAPIRead = false
					return out, nil
				}
				waitedForLiveLock = true
			}
		}

		snap := snapshotMark(cfg, atespace, name, cfg.now())
		if !snap.equal(out.seen) && (snap.invalid || snap.active) {
			lock.mu.Unlock()
			out.forceAPIRead = false
			if seenDeleting {
				continue
			}
			return out, nil
		}
		if waitedForLiveLock {
			// Re-check after a live write-lock wait in case a lagging informer
			// missed a mark written while waiting for lock.mu.
			chk, err := s.checkMarkBeforeRecreate(ctx, cfg, atespace, name, tmpl, out.forceAPIRead, false, out.deadline, waitOrigin)
			out.seen = chk.seen
			out.deadline = chk.deadline
			out.forceAPIRead = chk.forceAPIRead
			if err != nil {
				lock.mu.Unlock()
				return out, err
			}
			if chk.skipRecreate {
				lock.mu.Unlock()
				out.skipRecreate = true
				return out, nil
			}
			if chk.waitMark {
				lock.mu.Unlock()
				wres, err := s.waitForTemplate(ctx, nil, atespace, name, out.deadline, &cfg, templateWaitOpts{
					initialUID:  uid,
					initialSeen: out.seen,
				})
				if err != nil {
					return out, err
				}
				out.seen = wres.seen
				out.forceAPIRead = true
				return out, nil
			}
		}
		out.locked = true
		return out, nil
	}
}

type templateUseResult struct {
	checkedAt time.Time
	wait      bool
	fromAPI   bool
	deleting  bool
	recheck   bool
	// waitUID and observedAt are set when the record check found the
	// template replaced by another uid that already has delete_time: the
	// wait follows that uid, and its 30 s deadline counts from observedAt
	// (TG-8, TG-44).
	waitUID    string
	observedAt time.Time
}

// recordTemplateUse performs the post-lock record check and write-on-use for a
// live template (TG-10, TG-14, TG-18, TG-19, TG-20, TG-22, TG-45). The caller
// holds the template's read lock, captured pre immediately before reading tmpl
// from Substrate, and verified !templateDeleting(tmpl). When capCreate is
// true, operations and the returned checkedAt are bounded by
// checkedAt + templateUseCap (10 minutes).
func (s *Server) recordTemplateUse(
	ctx context.Context,
	cfg templateGCConfig,
	atespace, name string,
	tmpl *ateapipb.ActorTemplate,
	pre templateRecordSnapshot,
	forceAPIRead, capCreate bool,
) (templateUseResult, error) {
	uid := tmpl.GetMetadata().GetUid()
	if uid == "" {
		return templateUseResult{}, errTemplateNoUID(name)
	}
	checkedAt := time.Now()
	var capDeadline time.Time
	opCtx, cancelOp := ctx, func() {}
	if capCreate {
		capDeadline = checkedAt.Add(templateUseCap)
		opCtx, cancelOp = context.WithDeadline(ctx, capDeadline)
		defer cancelOp()
	}
	checkCapOrCaller := func() error {
		if cerr := callerContextErr(ctx); cerr != nil {
			return cerr
		}
		if capCreate && (opCtx.Err() != nil || !time.Now().Before(capDeadline)) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return cerr
			}
			return errTemplateUseCap(name)
		}
		return nil
	}
	if err := checkCapOrCaller(); err != nil {
		return templateUseResult{}, err
	}

	var (
		rec     envstore.TemplateRecord
		found   bool
		readErr error
		fromAPI = forceAPIRead
	)
	if !forceAPIRead {
		rec, found, readErr = cfg.store.Get(atespace, name)
		if readErr != nil {
			// Re-read from the API server in case the informer holds an older
			// malformed copy that an operator already replaced or removed.
			fromAPI = true
		}
	}
	if fromAPI {
		rec, found, readErr = cfg.store.Read(opCtx, atespace, name)
		if err := checkCapOrCaller(); err != nil {
			return templateUseResult{}, err
		}
		if readErr != nil {
			if errors.Is(readErr, envstore.ErrInvalidRecord) {
				return templateUseResult{}, errTemplateRecordInvalid(name, readErr)
			}
			return templateUseResult{}, status.Errorf(codes.Unavailable, "reading template %q record: %v", name, readErr)
		}
	}

	confirmLiveUID := func() (templateUseResult, bool, error) {
		cur, gerr := s.client.GetActorTemplate(opCtx, atespace, name)
		if err := checkCapOrCaller(); err != nil {
			return templateUseResult{}, false, err
		}
		if errors.Is(gerr, ate.ErrNotFound) {
			return templateUseResult{recheck: true}, false, nil
		}
		if gerr != nil {
			return templateUseResult{}, false, toGRPCError(gerr)
		}
		curUID := cur.GetMetadata().GetUid()
		if curUID == "" {
			return templateUseResult{}, false, errTemplateNoUID(name)
		}
		if curUID != uid {
			if templateDeleting(cur) {
				// A replacement already being deleted: wait on it at most
				// 30 s from now (or until an earlier shared deadline) instead
				// of re-reading without a deadline (TG-8).
				return templateUseResult{wait: true, deleting: true, waitUID: curUID, observedAt: time.Now()}, false, nil
			}
			return templateUseResult{recheck: true}, false, nil
		}
		if templateDeleting(cur) {
			return templateUseResult{wait: true, deleting: true}, false, nil
		}
		return templateUseResult{}, true, nil
	}

	// Try at most two writes (initial write plus one retry after a conflict).
	// A final read-only pass (attempt == maxWrites) inspects the record
	// re-read after a second conflict so TG-14 never acts on a superseded copy.
	const maxWrites = 2
	var writeErr error
	for attempt := range maxWrites + 1 {
		now := cfg.now()
		if err := checkCapOrCaller(); err != nil {
			return templateUseResult{}, err
		}
		var next envstore.TemplateRecord
		switch {
		case found && rec.UID == uid:
			switch rec.GC {
			case envstore.TemplateGCFailed:
				return templateUseResult{}, errTemplateGCFailed(atespace, name)
			case envstore.TemplateGCDeleting:
				if !isMarkStale(rec, now) {
					return templateUseResult{wait: true, fromAPI: fromAPI}, nil
				}
				// Confirm delete_time is still unset before clearing a stale
				// mark (TG-19).
				if out, ok, err := confirmLiveUID(); err != nil || !ok {
					return out, err
				}
				now = cfg.now()
				next = envstore.TemplateRecord{
					Atespace:          atespace,
					Template:          name,
					UID:               uid,
					LastUsed:          now,
					DeleteFailures:    rec.DeleteFailures,
					LastDeleteFailure: rec.LastDeleteFailure,
				}
			case "":
				// When rec may have been written after tmpl was read (for
				// example, a sweep set delete_time and then cleared its mark
				// after a failed delete, or adopted a deleting template),
				// confirm uid is still live before trusting or refreshing rec.
				if fromAPI || !pre.matches(rec) {
					if out, ok, err := confirmLiveUID(); err != nil || !ok {
						return out, err
					}
					now = cfg.now()
				}
				if !rec.LastUsed.Before(now.Add(-cfg.writeInterval)) {
					return templateUseResult{checkedAt: checkedAt}, nil
				}
				next = envstore.TemplateRecord{
					Atespace:          atespace,
					Template:          name,
					UID:               uid,
					LastUsed:          now,
					DeleteFailures:    rec.DeleteFailures,
					LastDeleteFailure: rec.LastDeleteFailure,
				}
			default:
				return templateUseResult{}, errTemplateRecordInvalid(name, fmt.Errorf("unknown gc state %q", rec.GC))
			}
		case found && rec.UID != uid:
			// Confirm uid is still the live template so a late write does not
			// overwrite a newer template's record or mark (as in EM-14).
			if out, ok, err := confirmLiveUID(); err != nil || !ok {
				return out, err
			}
			now = cfg.now()
			next = envstore.TemplateRecord{
				Atespace: atespace,
				Template: name,
				UID:      uid,
				LastUsed: now,
			}
		default:
			// When a record existed before tmpl was read (or disappeared on an
			// API read/conflict), confirm uid was not deleted or marked with
			// delete_time in the meantime.
			if pre.found || pre.invalid || fromAPI || attempt > 0 {
				if out, ok, err := confirmLiveUID(); err != nil || !ok {
					return out, err
				}
				now = cfg.now()
			}
			next = envstore.TemplateRecord{
				Atespace: atespace,
				Template: name,
				UID:      uid,
				LastUsed: now,
			}
		}

		if attempt == maxWrites {
			break
		}
		if found {
			_, writeErr = cfg.store.Update(opCtx, next, rec)
		} else {
			createCtx, cancelCreate := context.WithTimeout(opCtx, storeWriteTimeout)
			_, writeErr = cfg.store.Create(createCtx, next)
			cancelCreate()
		}
		if err := checkCapOrCaller(); err != nil {
			return templateUseResult{}, err
		}
		if writeErr == nil {
			return templateUseResult{checkedAt: checkedAt}, nil
		}
		if !errors.Is(writeErr, envstore.ErrObjectChanged) {
			break
		}
		reread, refound, rerr := cfg.store.Read(opCtx, atespace, name)
		if err := checkCapOrCaller(); err != nil {
			return templateUseResult{}, err
		}
		if rerr != nil {
			if errors.Is(rerr, envstore.ErrInvalidRecord) {
				return templateUseResult{}, errTemplateRecordInvalid(name, rerr)
			}
			// rec is known to be superseded or deleted; fail closed instead of
			// letting TG-14 proceed on the stale pre-conflict copy.
			return templateUseResult{}, status.Errorf(codes.Unavailable, "reading template %q record after conflict: %v", name, rerr)
		}
		rec, found, fromAPI = reread, refound, true
	}

	// TG-14: fail closed when the record is missing, belongs to another uid,
	// still carries a GC mark, or has an effective last use older than T/4.
	if !found || rec.UID != uid || rec.GC != "" {
		return templateUseResult{}, status.Errorf(codes.Unavailable, "writing template %q record: %v", name, writeErr)
	}
	now := cfg.now()
	effective := rec.LastUsed
	usedEpoch := false
	if effective.Before(now.Add(-cfg.writeFailLimit)) {
		usedEpoch = true
		epochCtx, cancelEpoch := context.WithTimeout(opCtx, DefaultWakeStateReadCap)
		ep, epFound, epErr := cfg.store.ReadEpoch(epochCtx)
		cancelEpoch()
		if err := checkCapOrCaller(); err != nil {
			return templateUseResult{}, err
		}
		switch {
		case epErr == nil:
			if epFound {
				effective = envstore.EffectiveLastUse(rec.LastUsed, ep.EnabledSince)
			}
		case !errors.Is(epErr, envstore.ErrInvalidRecord):
			if cached, ok := cfg.store.CachedEpoch(); ok {
				effective = envstore.EffectiveLastUse(rec.LastUsed, cached.EnabledSince)
			}
		}
		now = cfg.now()
	} else if cached, ok := cfg.store.CachedEpoch(); ok {
		effective = envstore.EffectiveLastUse(rec.LastUsed, cached.EnabledSince)
	}
	if effective.Before(now.Add(-cfg.writeFailLimit)) {
		return templateUseResult{}, status.Errorf(codes.Unavailable,
			"writing template %q record (effective last use %s is older than %s): %v",
			name, effective.UTC().Format(time.RFC3339Nano), cfg.writeFailLimit, writeErr)
	}
	if usedEpoch {
		// An epoch reset after a slow GetActorTemplate can hide a delete_time
		// set under the previous epoch; confirm uid is still live.
		if out, ok, err := confirmLiveUID(); err != nil || !ok {
			return out, err
		}
	}
	slog.WarnContext(ctx, "template last_used write failed; continuing on young record",
		slog.String("atespace", atespace),
		slog.String("template", name),
		slog.String("uid", uid),
		slog.Time("effective_last_use", effective.UTC()),
		slog.Any("err", writeErr))
	s.Metrics.CountTemplateLastUseWriteFailed()
	return templateUseResult{checkedAt: checkedAt}, nil
}

func (s *Server) waitAfterRecordUse(
	ctx context.Context,
	cfg templateGCConfig,
	atespace, name, uid string,
	res templateUseResult,
	initialSeen templateMarkSnapshot,
	deleteDeadline time.Time,
	waitOrigin func() time.Time,
) (time.Time, templateMarkSnapshot, error) {
	origin := waitOrigin()
	if !res.observedAt.IsZero() && res.observedAt.Before(origin) {
		origin = res.observedAt
	}
	if res.waitUID != "" {
		uid = res.waitUID
	}
	candidate := templateWaitDeadline(deleteDeadline, origin)
	wres, err := s.waitForTemplate(ctx, nil, atespace, name, candidate, &cfg, templateWaitOpts{
		initialUID:          uid,
		initialDeleting:     res.deleting,
		initialSeen:         initialSeen,
		checkRecordFirst:    res.deleting || !res.fromAPI,
		trustInformerFailed: !res.fromAPI && !res.deleting,
	})
	if err != nil {
		return deleteDeadline, initialSeen, err
	}
	if wres.confirmed {
		return candidate, wres.seen, nil
	}
	return deleteDeadline, wres.seen, nil
}

func (s *Server) waitForTemplateDeletingGC(
	ctx context.Context,
	cfg templateGCConfig,
	atespace, name, uid string,
	forceAPIRead bool,
	initialSeen templateMarkSnapshot,
	deadline time.Time,
) (templateMarkSnapshot, error) {
	if uid == "" {
		return initialSeen, errTemplateNoUID(name)
	}
	wres, err := s.waitForTemplate(ctx, nil, atespace, name, deadline, &cfg, templateWaitOpts{
		initialUID:          uid,
		initialDeleting:     true,
		initialSeen:         initialSeen,
		checkRecordFirst:    true,
		trustInformerFailed: !forceAPIRead,
	})
	if err != nil {
		return initialSeen, err
	}
	return wres.seen, nil
}

// useDirectTemplate guards a CreateEnvironment that names a template directly
// without rootfs_image (TG-11, TG-22, TG-44, TG-45). When template GC is off,
// it returns a no-op release and zero checkedAt. When template GC is on and
// the informer holds no record for (atespace, name), it makes no Kubernetes or
// GetActorTemplate call and returns a no-op release with checkedAt set to the
// informer-check time so CreateActor still stays within templateUseCap (TG-22,
// preventing a stalled create from outliving adoption plus one idle period).
// When a record exists, it checks marks before and after taking the
// per-template read lock, reads the template for uid and delete_time, obeys
// TG-10/TG-14/TG-18 to TG-22/TG-45, and returns FailedPrecondition naming the
// template when the template is gone.
func (s *Server) useDirectTemplate(ctx context.Context, atespace, name string, guardCrossReplica bool) (release func(), checkedAt time.Time, readerDeadline time.Time, err error) {
	cfg, on, err := s.templateGCConfig()
	if err != nil {
		return nil, time.Time{}, time.Time{}, err
	}
	if !on {
		if guardCrossReplica {
			rel, readerDL, err := s.guardDirectFailedTemplate(ctx, atespace, name)
			return rel, time.Time{}, readerDL, err
		}
		return func() {}, time.Time{}, time.Time{}, nil
	}
	if !cfg.store.HasSynced() {
		return nil, time.Time{}, time.Time{}, errTemplateStoreUnsynced()
	}
	initialCheck := time.Now()
	if _, found, err := cfg.store.Get(atespace, name); err == nil && !found {
		return func() {}, initialCheck, time.Time{}, nil
	}

	lock := s.imageTemplates.get(atespace, name)
	var (
		deleteDeadline time.Time
		lockWaitStart  time.Time
		forceAPIRead   bool
		seen           templateMarkSnapshot
		rechecks       int
	)
	waitOrigin := func() time.Time {
		if !lockWaitStart.IsZero() {
			return lockWaitStart
		}
		return time.Now()
	}
	for {
		if !forceAPIRead {
			pre, err := s.preLockTemplateCheck(ctx, cfg, atespace, name, "", true, false, deleteDeadline, waitOrigin)
			if err != nil {
				return nil, time.Time{}, time.Time{}, err
			}
			seen = pre.seen
			deleteDeadline = pre.deadline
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
			recheck, err := lock.lockCheckingMark(ctx, lock.mu.TryRLock, cfg, atespace, name, seen)
			if err != nil {
				return nil, time.Time{}, time.Time{}, err
			}
			if recheck {
				forceAPIRead = false
				continue
			}
		}
		preRec := snapshotRecord(cfg, atespace, name)
		tmpl, err := s.client.GetActorTemplate(ctx, atespace, name)
		if err != nil {
			lock.mu.RUnlock()
			if errors.Is(err, ate.ErrNotFound) {
				if guardCrossReplica && s.Store != nil {
					rctx, cancelR := context.WithTimeout(ctx, storeWriteTimeout)
					st, found, rerr := s.Store.ReadRecreateState(rctx, atespace, name)
					cancelR()
					if cerr := callerContextErr(ctx); cerr != nil {
						return nil, time.Time{}, time.Time{}, cerr
					}
					if errors.Is(rerr, envstore.ErrInvalidRecord) {
						return nil, time.Time{}, time.Time{}, status.Errorf(codes.Unavailable, "recreate guard for derived template %q is invalid: %v", name, rerr)
					}
					if rerr == nil && found && st.RecreatingOwner != "" && s.nowTime().Before(st.RecreatingUntil) {
						deleteDeadline = templateWaitDeadline(deleteDeadline, waitOrigin())
						if werr := s.waitForCrossReplicaRecreate(ctx, atespace, name, deleteDeadline, &cfg, ""); werr != nil {
							return nil, time.Time{}, time.Time{}, werr
						}
						forceAPIRead = true
						continue
					}
				}
				return nil, time.Time{}, time.Time{}, errDirectTemplateGone(atespace, name)
			}
			return nil, time.Time{}, time.Time{}, toGRPCError(err)
		}
		if templateDeleting(tmpl) {
			lock.mu.RUnlock()
			seen = snapshotMark(cfg, atespace, name, cfg.now())
			deleteDeadline = templateWaitDeadline(deleteDeadline, waitOrigin())
			seen, err = s.waitForTemplateDeletingGC(ctx, cfg, atespace, name, tmpl.GetMetadata().GetUid(), forceAPIRead, seen, deleteDeadline)
			if err != nil {
				return nil, time.Time{}, time.Time{}, err
			}
			forceAPIRead = true
			continue
		}
		var (
			relGuard func()
			readerDL time.Time
		)
		if guardCrossReplica && s.Store != nil && templateCanFailGolden(tmpl) {
			tmplUID := tmpl.GetMetadata().GetUid()
			rg, rDL, wait, rerr := s.acquireCrossReplicaReader(ctx, lock, atespace, name, tmplUID)
			if rerr != nil {
				lock.mu.RUnlock()
				return nil, time.Time{}, time.Time{}, rerr
			}
			if wait {
				lock.mu.RUnlock()
				deleteDeadline = templateWaitDeadline(deleteDeadline, waitOrigin())
				if werr := s.waitForCrossReplicaRecreate(ctx, atespace, name, deleteDeadline, &cfg, tmplUID); werr != nil {
					return nil, time.Time{}, time.Time{}, werr
				}
				forceAPIRead = true
				continue
			}
			relGuard = rg
			readerDL = rDL
		}
		res, err := s.recordTemplateUse(ctx, cfg, atespace, name, tmpl, preRec, forceAPIRead, true)
		if err != nil {
			lock.mu.RUnlock()
			if relGuard != nil {
				relGuard()
			}
			return nil, time.Time{}, time.Time{}, err
		}
		if res.recheck {
			lock.mu.RUnlock()
			if relGuard != nil {
				relGuard()
			}
			rechecks++
			if rechecks > maxTemplateUseRechecks {
				return nil, time.Time{}, time.Time{}, status.Errorf(codes.Unavailable, "derived template %q changed repeatedly; try again", name)
			}
			forceAPIRead = true
			continue
		}
		if res.wait {
			lock.mu.RUnlock()
			if relGuard != nil {
				relGuard()
			}
			seen = snapshotMark(cfg, atespace, name, cfg.now())
			deleteDeadline, seen, err = s.waitAfterRecordUse(ctx, cfg, atespace, name, tmpl.GetMetadata().GetUid(), res, seen, deleteDeadline, waitOrigin)
			if err != nil {
				return nil, time.Time{}, time.Time{}, err
			}
			forceAPIRead = true
			continue
		}
		if relGuard != nil {
			return func() {
				lock.mu.RUnlock()
				relGuard()
			}, res.checkedAt, readerDL, nil
		}
		return lock.mu.RUnlock, res.checkedAt, time.Time{}, nil
	}
}

// checkTemplateUseCap returns ctx's status error when ctx has ended (including
// an earlier or equal deadline), or DeadlineExceeded when capDeadline has
// arrived (TG-22).
func checkTemplateUseCap(ctx context.Context, templateName string, capDeadline time.Time) error {
	if cerr := callerContextErr(ctx); cerr != nil {
		return cerr
	}
	if !capDeadline.IsZero() && !time.Now().Before(capDeadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return cerr
		}
		return errTemplateUseCap(templateName)
	}
	return nil
}

func mapTemplateUseCapErr(ctx context.Context, capCtxErr error, capDeadline time.Time, templateName string, err error) error {
	if cerr := callerContextErr(ctx); cerr != nil {
		return cerr
	}
	gerr := toGRPCError(err)
	if deadlineEndedCall(err, gerr, capCtxErr, capDeadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return cerr
		}
		return errTemplateUseCap(templateName)
	}
	return gerr
}

// checkCreateDeadline checks capDeadline (with readerFenced selecting between
// errRecreateReaderFence and errTemplateUseCap) while preserving earlier or
// equal caller deadlines and cancellation.
func checkCreateDeadline(ctx context.Context, templateName string, capDeadline time.Time, readerFenced bool) error {
	if cerr := callerContextErr(ctx); cerr != nil {
		return cerr
	}
	if !capDeadline.IsZero() && !time.Now().Before(capDeadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return cerr
		}
		if readerFenced {
			return errRecreateReaderFence(templateName)
		}
		return errTemplateUseCap(templateName)
	}
	return nil
}

func mapCreateDeadlineErr(ctx context.Context, capCtxErr error, capDeadline time.Time, templateName string, readerFenced bool, err error) error {
	if cerr := callerContextErr(ctx); cerr != nil {
		return cerr
	}
	gerr := toGRPCError(err)
	if deadlineEndedCall(err, gerr, capCtxErr, capDeadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return cerr
		}
		if readerFenced {
			return errRecreateReaderFence(templateName)
		}
		return errTemplateUseCap(templateName)
	}
	return gerr
}

// createActorWithCap creates an actor within checkedAt + templateUseCap (TG-22)
// and readerDeadline (AE-5 cross-replica reader fence) when either is non-zero.
// It checks the tighter deadline before EnsureAtespace and again right before
// CreateActor, and bounds both calls' context deadline while preserving earlier
// or equal caller deadlines and cancellation.
func (s *Server) createActorWithCap(ctx context.Context, opts ate.CreateOptions, checkedAt, readerDeadline time.Time) (*ateapipb.Actor, error) {
	var useCap time.Time
	if !checkedAt.IsZero() {
		useCap = checkedAt.Add(templateUseCap)
	}
	capDeadline := earliestDeadline(useCap, readerDeadline)
	if capDeadline.IsZero() {
		actor, err := s.client.Create(ctx, opts)
		if err != nil {
			return nil, toGRPCError(err)
		}
		return actor, nil
	}
	readerFenced := !readerDeadline.IsZero() && (useCap.IsZero() || !useCap.Before(readerDeadline))
	if err := checkCreateDeadline(ctx, opts.Template, capDeadline, readerFenced); err != nil {
		return nil, err
	}
	createCtx, cancel := context.WithDeadline(ctx, capDeadline)
	defer cancel()
	if err := s.client.EnsureAtespace(createCtx, opts.Atespace); err != nil {
		return nil, mapCreateDeadlineErr(ctx, createCtx.Err(), capDeadline, opts.Template, readerFenced, fmt.Errorf("ate: creating %q: %w", opts.ID, err))
	}
	if err := checkCreateDeadline(ctx, opts.Template, capDeadline, readerFenced); err != nil {
		return nil, err
	}
	actor, err := s.client.CreateActor(createCtx, opts)
	if err != nil {
		return nil, mapCreateDeadlineErr(ctx, createCtx.Err(), capDeadline, opts.Template, readerFenced, err)
	}
	return actor, nil
}

// SweepTemplateRecords runs the record-maintenance part of one template GC
// sweep: it waits for the template informer to sync, updates the epoch object
// (TG-16), lists all ActorTemplates across every atespace, adopts each derived
// template without a record (TG-15), and deletes orphan template records whose
// last_used (and gc_time when set) are strictly more than envstore.OrphanGrace
// older than when the template list call started (TG-17). It deletes no
// ActorTemplate, and when TemplateGCDryRun is true it also skips deleting
// orphan records (TG-32). When TemplateGCIdle is zero it does nothing and
// returns (0, 0, nil).
//
// Adoption includes derived templates with delete_time set so direct-name
// creates observe them via TG-44; the deleting sweep selects deleting
// templates regardless of last_used (TG-D). If listing templates fails or
// returns an entry with incomplete metadata, no orphan record is deleted.
func (s *Server) SweepTemplateRecords(ctx context.Context) (adopted, deleted int, err error) {
	cfg, on, err := s.templateGCConfig()
	if err != nil || !on {
		return 0, 0, err
	}
	if err := cfg.store.WaitForSync(ctx); err != nil {
		return 0, 0, err
	}
	if _, err := cfg.store.TouchEpoch(ctx, cfg.now()); err != nil {
		return 0, 0, err
	}
	listStartedAt := cfg.now()
	templates, err := s.client.ListAllActorTemplates(ctx)
	if err != nil {
		return 0, 0, err
	}
	idx := indexActorTemplates(templates)
	errs := idx.errs
	adopted, adoptErr := adoptDerivedTemplates(ctx, cfg.store, templates, idx.ambiguous, cfg.now, true)
	if adoptErr != nil {
		errs = append(errs, adoptErr)
	}
	if idx.incomplete {
		errs = append(errs, errors.New("apiservice: skipping orphan template record sweep because the template list had incomplete metadata"))
		return adopted, 0, errors.Join(errs...)
	}
	if len(idx.ambiguous) > 0 {
		errs = append(errs, errors.New("apiservice: skipping orphan template record sweep because the template list had conflicting uids for the same template"))
		return adopted, 0, errors.Join(errs...)
	}
	if cfg.dryRun {
		return adopted, 0, errors.Join(errs...)
	}
	deleted, sweepErr := cfg.store.SweepOrphans(ctx, idx.live, listStartedAt)
	if sweepErr != nil {
		errs = append(errs, sweepErr)
	}
	return adopted, deleted, errors.Join(errs...)
}

type actorTemplateIndex struct {
	live       map[string]map[string]string
	byKey      map[string]map[string]*ateapipb.ActorTemplate
	ambiguous  map[string]map[string]bool
	incomplete bool
	errs       []error
}

func indexActorTemplates(templates []*ateapipb.ActorTemplate) actorTemplateIndex {
	idx := actorTemplateIndex{
		live:      make(map[string]map[string]string),
		byKey:     make(map[string]map[string]*ateapipb.ActorTemplate),
		ambiguous: make(map[string]map[string]bool),
	}
	for _, tmpl := range templates {
		md := tmpl.GetMetadata()
		space, name, uid := md.GetAtespace(), md.GetName(), md.GetUid()
		if space == "" || name == "" || uid == "" {
			idx.incomplete = true
			idx.errs = append(idx.errs, fmt.Errorf("apiservice: template list returned an entry with incomplete metadata (atespace=%q name=%q uid=%q)", space, name, uid))
			continue
		}
		if idx.live[space] == nil {
			idx.live[space] = make(map[string]string)
			idx.byKey[space] = make(map[string]*ateapipb.ActorTemplate)
		}
		if prev, ok := idx.live[space][name]; ok && prev != uid {
			if idx.ambiguous[space] == nil {
				idx.ambiguous[space] = make(map[string]bool)
			}
			idx.ambiguous[space][name] = true
		}
		idx.live[space][name] = uid
		idx.byKey[space][name] = tmpl
	}
	return idx
}

func adoptDerivedTemplates(ctx context.Context, store *envstore.TemplateStore, templates []*ateapipb.ActorTemplate, ambiguous map[string]map[string]bool, now func() time.Time, includeDeleting bool) (int, error) {
	adopted := 0
	var errs []error
	for _, tmpl := range templates {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if !ate.IsDerivedTemplate(tmpl) {
			continue
		}
		if !includeDeleting && templateDeleting(tmpl) {
			continue
		}
		md := tmpl.GetMetadata()
		space, name, uid := md.GetAtespace(), md.GetName(), md.GetUid()
		if space == "" || name == "" || uid == "" || ambiguous[space][name] {
			continue
		}
		if _, found, err := store.Get(space, name); err != nil || found {
			// Leave an existing record (including another uid or a malformed
			// object) untouched. SweepOrphans reports malformed objects and
			// deletes stale records of another uid after OrphanGrace.
			continue
		}
		adoptCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
		ok, err := store.Adopt(adoptCtx, space, name, uid, now())
		cancel()
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if ok {
			adopted++
		}
	}
	return adopted, errors.Join(errs...)
}
