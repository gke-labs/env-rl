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
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	// failedTemplateRecreateAfter is how long a derived template stays
	// after its golden snapshot build failed before a create recreates it
	// for the same repository. A bake takes the warmup plus the wakeup probe
	// (about 2 minutes), thus within one replica each failing repository
	// bakes at most once in this interval, and an operator has time to see
	// the ERROR template (see imageTemplateLock.failedRepos).
	failedTemplateRecreateAfter = 10 * time.Minute
	// templateRecreateTimeout bounds the wait for a deleting derived template
	// to disappear, and for the replacement template after a failed one is
	// deleted.
	templateRecreateTimeout = 30 * time.Second
	// templateRecreatePoll is the initial wait between two reads in those loops.
	templateRecreatePoll = 200 * time.Millisecond
)

const (
	// templateDeletePollMax caps the exponential backoff between polls in
	// waitForTemplateDelete and recreateFailedImageTemplate, matching
	// wakeRetryMaxBackoff and warmPollMax.
	templateDeletePollMax = 2 * time.Second
	// lockPoll is the wait between two tries of a lock; see rlock and wlock.
	lockPoll = 10 * time.Millisecond
	// recreateClockSkew is the documented 30 s clock-skew allowance across
	// ate-env-api replicas (docs/deployment.md). Local monotonic operation
	// deadlines are strictly shorter than the ConfigMap TTL by this margin so
	// client-side RPC deadlines fire before the ConfigMap lease expires under
	// up to 30 s of inter-replica clock skew. Note that Substrate has no
	// fencing token on CreateActor or DeleteActorTemplate, so this deadline
	// is a best-effort client-side fence rather than a hard server-side lock.
	recreateClockSkew = 30 * time.Second
	// recreateReaderTTL bounds a cross-replica reader entry in
	// ate-env-recreate.<atespace>.<name> for an in-flight CreateActor on a
	// pending or failed derived template (60 s local monotonic cap + 30 s skew
	// margin).
	recreateReaderTTL = 90 * time.Second
	// recreateReaderLocalTTL is the local monotonic client-side deadline for
	// CreateActor under a cross-replica reader lease (60 s).
	recreateReaderLocalTTL = recreateReaderTTL - recreateClockSkew
	// recreateReaderRenewLead triggers a coalesced renewal of the replica's
	// shared reader token when less than 30 s remain on its local fence.
	recreateReaderRenewLead = 30 * time.Second
	// recreateWriterTTL bounds a cross-replica recreate write lock in
	// ate-env-recreate.<atespace>.<name> (60 s local monotonic cap + 30 s skew
	// margin, exceeding templateRecreateTimeout = 30 s while ensuring a
	// crashed replica's lock expires automatically).
	recreateWriterTTL = 90 * time.Second
	// recreateReleaseTimeout bounds best-effort ConfigMap release calls on
	// deferred cleanup.
	recreateReleaseTimeout = 5 * time.Second
)

func errRecreateReaderFence(name string) error {
	return status.Errorf(codes.DeadlineExceeded,
		"derived template %q create exceeded the cross-replica recreate reader fence (up to %s, %s to %s for coalesced readers) before CreateActor; retry",
		name, recreateReaderLocalTTL, recreateReaderLocalTTL-recreateReaderRenewLead, recreateReaderLocalTTL)
}

// looksLikeDerivedTemplateName reports whether name ends with "-<12 lowercase hex>",
// the derived-template naming convention (AE-3). Used to skip Kubernetes guard
// lookups on ordinary base templates during direct-name CreateEnvironment.
func looksLikeDerivedTemplateName(name string) bool {
	const suffixLen = 1 + ate.ImageTemplateDigestLen
	if len(name) <= suffixLen {
		return false
	}
	cut := len(name) - suffixLen
	return name[cut] == '-' && isLowerHex(name[cut+1:])
}

// earliestDeadline returns the earlier of a and b, ignoring zero times.
func earliestDeadline(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b
	case b.IsZero():
		return a
	case a.Before(b):
		return a
	default:
		return b
	}
}

// templateCanFailGolden reports whether tmpl's golden snapshot is failed or
// still pending (non-terminal), so another replica could decide to delete and
// recreate it under AE-5 before CreateActor finishes. A non-empty ErrorMessage
// always returns true (matching recreateDue, even when GoldenSnapshotMode is
// DISABLED). Otherwise, templates whose golden snapshot is provably stable
// (DISABLED, or READY with a non-empty golden tag and no error message) return
// false and skip extra AE-5 guard Kubernetes calls.
func templateCanFailGolden(tmpl *ateapipb.ActorTemplate) bool {
	if tmpl == nil {
		return false
	}
	golden := tmpl.GetStatus().GetGoldenSnapshotStatus()
	if golden.GetErrorMessage() != "" {
		return true
	}
	if tmpl.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() == ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
		return false
	}
	return golden.GetGoldenTag().GetName() == ""
}

// derivedTemplateMatchesName reports whether name matches
// ate.ImageTemplateName(base, firstContainerImage(tmpl)), ensuring both
// DNS-1123 name validity and a matching 12-hex sha256 digest suffix.
func derivedTemplateMatchesName(tmpl *ateapipb.ActorTemplate, name string) bool {
	if tmpl == nil || !looksLikeDerivedTemplateName(name) {
		return false
	}
	const suffixLen = 1 + ate.ImageTemplateDigestLen
	if len(name) <= suffixLen {
		return false
	}
	base := name[:len(name)-suffixLen]
	want, err := ate.ImageTemplateName(base, firstContainerImage(tmpl))
	return err == nil && want == name
}

func validateGuardAtespace(atespace string) error {
	if len(atespace) > maxShortNameLen || !shortName.MatchString(atespace) {
		return status.Errorf(codes.InvalidArgument, "atespace %q is not a valid resource name (lowercase alphanumerics and '-', at most %d characters)", atespace, maxShortNameLen)
	}
	return nil
}

// readerFlight represents one in-flight leader AcquireRecreateReader +
// GetActorTemplate re-confirm on a replica lock. Each flight carries its own
// outcome so concurrent generations cannot overwrite one another.
type readerFlight struct {
	done chan struct{}
	err  error
	recr bool
}

// acquireCrossReplicaReader registers (or coalesces onto) an active
// cross-replica reader lease on a failed or pending derived template
// (atespace, name) when s.Store != nil. Multiple concurrent callers on the
// same replica share one refcounted, renewed reader token on lock so a burst
// of creates costs O(1) Kubernetes writes instead of contending on CAS.
//
// If another replica holds an active recreate write lock, it returns (cleanup,
// zero, true, nil) so the caller releases its local lock, runs cleanup (when
// non-nil), and waits. After every leader acquire or renewal CAS, it
// re-confirms that uid is still the live non-deleting template in Substrate.
// Any returned cleanup/release function must be called AFTER lock.mu.RUnlock()
// so Kubernetes release RPCs never run while holding lock.mu.
func (s *Server) acquireCrossReplicaReader(ctx context.Context, lock *imageTemplateLock, atespace, name, uid string) (release func(), readerDeadline time.Time, wait bool, err error) {
	return s.acquireCrossReplicaReaderUnwind(ctx, lock, atespace, name, uid, nil)
}

func (s *Server) acquireCrossReplicaReaderUnwind(ctx context.Context, lock *imageTemplateLock, atespace, name, uid string, unlockR func()) (release func(), readerDeadline time.Time, wait bool, err error) {
	if s.Store == nil {
		return func() {}, time.Time{}, false, nil
	}
	if uid == "" {
		return nil, time.Time{}, false, errTemplateNoUID(name)
	}
	if err := validateGuardAtespace(atespace); err != nil {
		return nil, time.Time{}, false, err
	}
	releaseToken := func(tok string) {
		if tok == "" {
			return
		}
		relCtx, cancelRel := context.WithTimeout(context.WithoutCancel(ctx), recreateReleaseTimeout)
		defer cancelRel()
		if relErr := s.Store.ReleaseRecreateReader(relCtx, atespace, name, tok, failedTemplateRecreateAfter, s.nowTime()); relErr != nil {
			slog.WarnContext(ctx, "releasing cross-replica recreate reader failed",
				slog.String("template", name), slog.String("uid", uid), slog.Any("err", relErr))
		}
	}
	makeCleanup := func(tok string) func() {
		if tok == "" {
			return nil
		}
		var once sync.Once
		return func() {
			once.Do(func() { releaseToken(tok) })
		}
	}
	takeOrphanLocked := func() string {
		if lock.readerRefs == 0 && lock.readerWaiters == 0 && lock.readerFlight == nil && lock.readerToken != "" {
			tok := lock.readerToken
			lock.readerToken = ""
			lock.readerUID = ""
			lock.readerExpiry = time.Time{}
			return tok
		}
		return ""
	}
	makeRelease := func(tok string) func() {
		var once sync.Once
		return func() {
			once.Do(func() {
				lock.readerMu.Lock()
				if lock.readerToken != tok {
					lock.readerMu.Unlock()
					return
				}
				lock.readerRefs--
				orphan := takeOrphanLocked()
				lock.readerMu.Unlock()
				releaseToken(orphan)
			})
		}
	}

	lock.readerMu.Lock()
	for {
		if cerr := callerContextErr(ctx); cerr != nil {
			orphan := takeOrphanLocked()
			lock.readerMu.Unlock()
			return makeCleanup(orphan), time.Time{}, false, cerr
		}
		if lock.readerFlight != nil {
			flight := lock.readerFlight
			lock.readerWaiters++
			lock.readerMu.Unlock()
			var canceledErr error
			select {
			case <-ctx.Done():
				canceledErr = callerContextErr(ctx)
			case <-flight.done:
			}
			lock.readerMu.Lock()
			lock.readerWaiters--
			if canceledErr == nil {
				canceledErr = callerContextErr(ctx)
			}
			if canceledErr != nil {
				orphan := takeOrphanLocked()
				lock.readerMu.Unlock()
				return makeCleanup(orphan), time.Time{}, false, canceledErr
			}
			if flight.recr {
				orphan := takeOrphanLocked()
				lock.readerMu.Unlock()
				return makeCleanup(orphan), time.Time{}, true, nil
			}
			if flight.err != nil {
				orphan := takeOrphanLocked()
				lock.readerMu.Unlock()
				return makeCleanup(orphan), time.Time{}, false, flight.err
			}
			// Flight succeeded; stay under readerMu to join immediately.
			if lock.readerToken != "" && lock.readerUID == uid && lock.readerExpiry.Sub(time.Now()) > recreateReaderRenewLead {
				lock.readerRefs++
				tok := lock.readerToken
				exp := lock.readerExpiry
				lock.readerMu.Unlock()
				return makeRelease(tok), exp, false, nil
			}
			continue
		}
		if lock.readerToken != "" && lock.readerUID == uid && lock.readerExpiry.Sub(time.Now()) > recreateReaderRenewLead {
			lock.readerRefs++
			tok := lock.readerToken
			exp := lock.readerExpiry
			lock.readerMu.Unlock()
			return makeRelease(tok), exp, false, nil
		}

		// Become the single leader to acquire or renew the replica's reader token.
		hadToken := lock.readerToken != ""
		tok := lock.readerToken
		if tok == "" {
			tok = newRecreateToken()
		}
		flight := &readerFlight{done: make(chan struct{})}
		lock.readerFlight = flight
		lock.readerMu.Unlock()

		var (
			flightDone bool
			cleanupTok string
		)
		finishLeader := func(rerr error, recr bool, committed bool) {
			if flightDone {
				return
			}
			flightDone = true
			lock.readerMu.Lock()
			flight.err = rerr
			flight.recr = recr
			if lock.readerFlight == flight {
				lock.readerFlight = nil
			}
			if recr {
				// Prevent stale-UID fast-path joins even while existing refs drain.
				lock.readerUID = ""
			}
			if lock.readerRefs == 0 && lock.readerWaiters == 0 {
				if lock.readerToken == tok {
					lock.readerToken = ""
					lock.readerUID = ""
					lock.readerExpiry = time.Time{}
				}
				if hadToken || committed {
					cleanupTok = tok
				}
			} else if !hadToken && committed {
				// Fresh token committed on server before failure/cancel while waiters exist:
				// store it so the last exiting waiter releases it if refs stay 0.
				if lock.readerToken == "" {
					lock.readerToken = tok
				}
			}
			close(flight.done)
			lock.readerMu.Unlock()
		}
		defer func() {
			if !flightDone {
				finishLeader(status.Errorf(codes.Internal, "cross-replica reader acquisition panicked for derived template %q", name), false, true)
				if unlockR != nil {
					unlockR()
				}
				if cleanupTok != "" {
					// Best-effort cleanup after lock.mu.RUnlock(); recover any
					// secondary panic from a broken client so the original
					// panic still propagates.
					func() {
						defer func() { _ = recover() }()
						releaseToken(cleanupTok)
					}()
				}
			}
		}()

		acquireStart := time.Now()
		rctx, cancelR := context.WithTimeout(ctx, storeWriteTimeout)
		rres, rerr := s.Store.AcquireRecreateReader(rctx, atespace, name, uid, tok, recreateReaderTTL, failedTemplateRecreateAfter, s.nowTime())
		cancelR()
		if rerr != nil {
			if cerr := callerContextErr(ctx); cerr != nil {
				finishLeader(nil, false, true)
				return makeCleanup(cleanupTok), time.Time{}, false, cerr
			}
			slog.WarnContext(ctx, "acquiring cross-replica recreate guard failed",
				slog.String("template", name), slog.String("uid", uid), slog.Any("err", rerr))
			mapped := status.Errorf(codes.Unavailable, "acquiring cross-replica guard for derived template %q failed; try again", name)
			finishLeader(mapped, false, true)
			return makeCleanup(cleanupTok), time.Time{}, false, mapped
		}
		if rres.Recreating {
			finishLeader(nil, true, false)
			return makeCleanup(cleanupTok), time.Time{}, true, nil
		}

		// Always re-confirm that our UID is still the live non-deleting
		// template after every leader acquire or renewal CAS (a stalled CAS
		// that finishes past the prior lease's expiry can land after another
		// replica replaced the template).
		reconfirmDL := time.Now().Add(storeWriteTimeout)
		gctx, cancelG := context.WithDeadline(ctx, reconfirmDL)
		cur, gerr := s.client.GetActorTemplate(gctx, atespace, name)
		gctxErr := gctx.Err()
		cancelG()
		if gerr != nil {
			if cerr := callerContextErr(ctx); cerr != nil {
				finishLeader(nil, false, true)
				return makeCleanup(cleanupTok), time.Time{}, false, cerr
			}
			if errors.Is(gerr, ate.ErrNotFound) {
				finishLeader(nil, true, true)
				return makeCleanup(cleanupTok), time.Time{}, true, nil
			}
			gMapped := toGRPCError(gerr)
			if deadlineEndedCall(gerr, gMapped, gctxErr, reconfirmDL) {
				slog.WarnContext(ctx, "re-confirming derived template after acquiring cross-replica guard timed out",
					slog.String("template", name), slog.String("uid", uid), slog.Any("err", gerr))
				gMapped = status.Errorf(codes.Unavailable, "re-confirming derived template %q after acquiring cross-replica guard timed out; try again", name)
			}
			finishLeader(gMapped, false, true)
			return makeCleanup(cleanupTok), time.Time{}, false, gMapped
		}
		if cur.GetMetadata().GetUid() != uid || templateDeleting(cur) {
			finishLeader(nil, true, true)
			return makeCleanup(cleanupTok), time.Time{}, true, nil
		}

		exp := acquireStart.Add(recreateReaderLocalTTL)
		flightDone = true
		lock.readerMu.Lock()
		lock.readerToken = tok
		lock.readerUID = uid
		lock.readerExpiry = exp
		lock.readerRefs++
		if lock.readerFlight == flight {
			lock.readerFlight = nil
		}
		close(flight.done)
		lock.readerMu.Unlock()
		return makeRelease(tok), exp, false, nil
	}
}

// waitOrGoneOnDirectNotFound handles GetActorTemplate returning NotFound on a
// direct-name CreateEnvironment (both GC-on tracked names and GC-off derived
// names). It bounds ReadRecreateState by earliestDeadline(now+storeWriteTimeout,
// deleteDeadline), returns errTemplateDeleting when an existing deleteDeadline
// expires, returns Unavailable on any transient or invalid guard read error,
// waits when another replica holds an active recreate lock, and otherwise
// returns errDirectTemplateGone.
func (s *Server) waitOrGoneOnDirectNotFound(ctx context.Context, atespace, name string, deleteDeadline time.Time, gc *templateGCConfig, waitOrigin func() time.Time) (waited bool, nextDeadline time.Time, err error) {
	if s.Store == nil {
		return false, deleteDeadline, errDirectTemplateGone(atespace, name)
	}
	if cerr := callerContextErr(ctx); cerr != nil {
		return false, deleteDeadline, cerr
	}
	now := time.Now()
	if !deleteDeadline.IsZero() && !now.Before(deleteDeadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return false, deleteDeadline, cerr
		}
		return false, deleteDeadline, errTemplateDeleting(name)
	}
	readBound := earliestDeadline(now.Add(storeWriteTimeout), deleteDeadline)
	rctx, cancelR := context.WithDeadline(ctx, readBound)
	st, found, rerr := s.Store.ReadRecreateState(rctx, atespace, name)
	cancelR()
	if cerr := callerContextErr(ctx); cerr != nil {
		return false, deleteDeadline, cerr
	}
	if rerr != nil {
		if !deleteDeadline.IsZero() && !time.Now().Before(deleteDeadline) {
			return false, deleteDeadline, errTemplateDeleting(name)
		}
		slog.WarnContext(ctx, "reading cross-replica recreate guard after direct template NotFound failed",
			slog.String("template", name), slog.Any("err", rerr))
		if errors.Is(rerr, envstore.ErrInvalidRecord) {
			return false, deleteDeadline, status.Errorf(codes.Unavailable, "recreate guard for derived template %q is invalid; try again", name)
		}
		return false, deleteDeadline, status.Errorf(codes.Unavailable, "recreate guard for derived template %q is unavailable; try again", name)
	}
	if found && st.RecreatingOwner != "" && s.nowTime().Before(st.RecreatingUntil) {
		deleteDeadline = templateWaitDeadline(deleteDeadline, waitOrigin())
		if werr := s.waitForCrossReplicaRecreate(ctx, atespace, name, deleteDeadline, gc, ""); werr != nil {
			return false, deleteDeadline, werr
		}
		return true, deleteDeadline, nil
	}
	return false, deleteDeadline, errDirectTemplateGone(atespace, name)
}

// guardDirectFailedTemplate guards a direct-name CreateEnvironment when
// TemplateGCIdle is zero on a derived template against concurrent
// cross-replica AE-5 recreates. Ordinary base templates (including non-derived
// templates whose name happens to end in -<12 hex> with a mismatched image
// digest or invalid name) and derived templates with a stable (ready or
// disabled without error) golden snapshot make no extra AE-5 guard Kubernetes
// calls.
func (s *Server) guardDirectFailedTemplate(ctx context.Context, atespace, name string) (func(), time.Time, error) {
	if s.Store == nil || !looksLikeDerivedTemplateName(name) {
		return func() {}, time.Time{}, nil
	}
	if err := validateGuardAtespace(atespace); err != nil {
		return nil, time.Time{}, err
	}
	lock := s.imageTemplates.get(atespace, name)
	var rLocked bool
	unlockR := func() {
		if rLocked {
			rLocked = false
			lock.mu.RUnlock()
		}
	}
	defer unlockR()
	var deleteDeadline time.Time
	for {
		if err := lock.rlock(ctx); err != nil {
			return nil, time.Time{}, err
		}
		rLocked = true
		tmpl, err := s.client.GetActorTemplate(ctx, atespace, name)
		if err != nil {
			unlockR()
			if cerr := callerContextErr(ctx); cerr != nil {
				return nil, time.Time{}, cerr
			}
			if errors.Is(err, ate.ErrNotFound) {
				waited, nextDL, werr := s.waitOrGoneOnDirectNotFound(ctx, atespace, name, deleteDeadline, nil, time.Now)
				deleteDeadline = nextDL
				if werr != nil {
					return nil, time.Time{}, werr
				}
				if waited {
					continue
				}
			}
			return nil, time.Time{}, toGRPCError(err)
		}
		if !derivedTemplateMatchesName(tmpl, name) {
			// Non-derived template whose name happens to end in -<12 hex>:
			// skip delete wait and AE-5 guard.
			rLocked = false
			return lock.mu.RUnlock, time.Time{}, nil
		}
		if templateDeleting(tmpl) {
			unlockR()
			deleteDeadline = templateWaitDeadline(deleteDeadline, time.Now())
			if err := s.waitForTemplateDelete(ctx, atespace, name, deleteDeadline); err != nil {
				return nil, time.Time{}, err
			}
			continue
		}
		if !templateCanFailGolden(tmpl) {
			// Provably stable golden snapshot: keep local RLock only until
			// CreateActor returns.
			rLocked = false
			return lock.mu.RUnlock, time.Time{}, nil
		}
		uid := tmpl.GetMetadata().GetUid()
		relGuard, readerDL, wait, err := s.acquireCrossReplicaReaderUnwind(ctx, lock, atespace, name, uid, unlockR)
		if err != nil {
			unlockR()
			if relGuard != nil {
				relGuard()
			}
			return nil, time.Time{}, err
		}
		if wait {
			unlockR()
			if relGuard != nil {
				relGuard()
			}
			deleteDeadline = templateWaitDeadline(deleteDeadline, time.Now())
			if werr := s.waitForCrossReplicaRecreate(ctx, atespace, name, deleteDeadline, nil, ""); werr != nil {
				return nil, time.Time{}, werr
			}
			continue
		}
		rLocked = false
		return func() {
			lock.mu.RUnlock()
			relGuard()
		}, readerDL, nil
	}
}

// errCrossReplicaRecreateBusy tells ensureImageTemplate that another replica
// holds the cross-replica recreate write lock for waitUID, so the caller must
// drop lock.mu and wait outside the lock.
var errCrossReplicaRecreateBusy = errors.New("apiservice: failed template recreate held by another replica")

func newRecreateToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (s *Server) nowTime() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// mergeSharedRecreateState imports cross-replica failedRepos from st into l.
// The caller holds l.mu for writing.
func (l *imageTemplateLock) mergeSharedRecreateState(st envstore.RecreateState, now time.Time) {
	for repo, at := range st.FailedRepos {
		l.recordFailedRepo(repo, at, now)
	}
}

// waitForCrossReplicaRecreate waits outside lock.mu until another replica's
// cross-replica recreate lock for (atespace, name) clears or expires, or until
// deadline or ctx ends. When gc is non-nil and uid is non-empty, it also
// checks for a same-uid gc=failed mark so TG-45 fails fast with
// FailedPrecondition.
func (s *Server) waitForCrossReplicaRecreate(ctx context.Context, atespace, name string, deadline time.Time, gc *templateGCConfig, uid string) error {
	backoff := templateRecreatePoll
	logged := false
	for {
		if cerr := callerContextErr(ctx); cerr != nil {
			return cerr
		}
		if gc != nil && uid != "" && informerMarksFailed(*gc, atespace, name, uid) {
			return errTemplateGCFailed(atespace, name)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if cerr := callerContextErr(ctx); cerr != nil {
				return cerr
			}
			if gc != nil && uid != "" && informerMarksFailed(*gc, atespace, name, uid) {
				return errTemplateGCFailed(atespace, name)
			}
			return errTemplateDeleting(name)
		}
		readCtx, cancel := context.WithDeadline(ctx, cappedReadDeadline(time.Now(), deadline))
		st, found, err := s.Store.ReadRecreateState(readCtx, atespace, name)
		cancel()
		if cerr := callerContextErr(ctx); cerr != nil {
			return cerr
		}
		if errors.Is(err, envstore.ErrInvalidRecord) {
			slog.WarnContext(ctx, "cross-replica recreate guard is invalid while waiting",
				slog.String("template", name), slog.Any("err", err))
			return status.Errorf(codes.Unavailable, "recreate guard for derived template %q is invalid; try again", name)
		}
		if err != nil {
			if !logged {
				logged = true
				slog.WarnContext(ctx, "reading cross-replica recreate guard failed while waiting",
					slog.String("template", name), slog.Any("err", err))
			}
		} else if !found || st.RecreatingOwner == "" || !s.nowTime().Before(st.RecreatingUntil) {
			return nil
		}
		if gc != nil && uid != "" {
			if informerMarksFailed(*gc, atespace, name, uid) {
				return errTemplateGCFailed(atespace, name)
			}
			if rem := time.Until(deadline); rem > 0 {
				gcReadCtx, cancelGC := context.WithDeadline(ctx, cappedReadDeadline(time.Now(), deadline))
				rec, recFound, recErr := gc.store.Read(gcReadCtx, atespace, name)
				cancelGC()
				if cerr := callerContextErr(ctx); cerr != nil {
					return cerr
				}
				if recErr == nil && recFound && rec.UID == uid && rec.GC == envstore.TemplateGCFailed {
					return errTemplateGCFailed(atespace, name)
				}
			}
		}
		remaining = time.Until(deadline)
		if remaining <= 0 {
			if cerr := callerContextErr(ctx); cerr != nil {
				return cerr
			}
			return errTemplateDeleting(name)
		}
		if err := waitWithContext(ctx, templatePollSleep(backoff, remaining)); err != nil {
			return err
		}
		backoff = min(backoff*2, templateDeletePollMax)
	}
}

// imageTemplateLocks holds one imageTemplateLock for each atespace and image
// that this process used. Entries are never removed: each is a few dozen
// bytes, thus even thousands of task images stay at kilobytes.
type imageTemplateLocks struct {
	mu sync.Mutex
	m  map[string]*imageTemplateLock
}

// imageTemplateLock serializes the recreate of one derived template (write
// lock) with the creates that use it (read lock, held until the actor is
// created). Thus, in one process, no actor is created on a template while it
// is deleted and recreated, and each actor created before the recreate is
// seen by the in-use check. Creates take the read lock with rlock, which
// gives up when the request's context ends. With Server.TemplateGCIdle zero,
// recreating a live failed template takes the write lock without a context, and
// waits only for the creates in flight, each one CreateActor call. With
// Server.TemplateGCIdle positive, it polls TryLock via lockCheckingMark so it
// respects the caller context and new GC marks; like wlock, TryLock does not
// queue ahead of new readers. Once a failed template is observed with
// delete_time set, ensureImageTemplate bounds write-lock acquisition by the
// caller context and the remaining templateRecreateTimeout deadline (see
// wlock and waitForTemplate).
type imageTemplateLock struct {
	mu sync.RWMutex
	// keptUID and keptAt record the failed template that was kept (actors
	// use it, or the recreate failed), so the next check of that template
	// waits for failedTemplateRecreateAfter. Written under the write lock.
	keptUID string
	keptAt  time.Time
	// failedRepos records each repository (reference without tag or digest)
	// whose golden snapshot build failed on this derived template and when
	// it failed, so alternating between two failing repositories cannot
	// bypass failedTemplateRecreateAfter on this replica. Expired entries
	// are pruned on write. Written under the write lock.
	failedRepos map[string]time.Time

	// Coalesced per-replica cross-replica AE-5 reader lease state, protected
	// by readerMu (never acquired before mu).
	readerMu      sync.Mutex
	readerToken   string
	readerRefs    int
	readerWaiters int
	readerUID     string
	readerExpiry  time.Time
	readerFlight  *readerFlight
}

// rlock takes l.mu for reading, or returns the context error when ctx ends
// first. TryRLock fails while a writer waits in Lock, thus when
// Server.TemplateGCIdle is zero a pending live-template recreate still goes
// before new creates.
func (l *imageTemplateLock) rlock(ctx context.Context) error {
	for !l.mu.TryRLock() {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-time.After(lockPoll):
		}
	}
	return nil
}

// wlock takes l.mu for writing before deadline, polling every lockPoll like
// rlock. It returns (false, nil) when deadline arrives while ctx is live, and
// ctx's status error when ctx ends first (including a deadline equal to
// deadline). Unlike sync.RWMutex.Lock, TryLock does not queue ahead of new
// readers.
func (l *imageTemplateLock) wlock(ctx context.Context, deadline time.Time) (bool, error) {
	for {
		if cerr := callerContextErr(ctx); cerr != nil {
			return false, cerr
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if cerr := callerContextErr(ctx); cerr != nil {
				return false, cerr
			}
			return false, nil
		}
		if l.mu.TryLock() {
			return true, nil
		}
		if err := waitWithContext(ctx, min(lockPoll, remaining)); err != nil {
			return false, err
		}
	}
}

func (l *imageTemplateLocks) get(atespace, name string) *imageTemplateLock {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.m == nil {
		l.m = make(map[string]*imageTemplateLock)
	}
	k := atespace + "/" + name
	lock, ok := l.m[k]
	if !ok {
		lock = &imageTemplateLock{}
		l.m[k] = lock
	}
	return lock
}

// recreateDue reports whether tmpl failed its golden snapshot build at least
// failedTemplateRecreateAfter ago, and was not kept for its actors in that
// interval. A template that is baking or ready is never due. The caller holds
// l.mu, in either mode.
//
// A failed template that runs image's digest from another repository (the
// reference without tag or digest) is due at once, unless it was kept or that
// repository already failed on this replica within failedTemplateRecreateAfter:
// the build may have failed because the nodes can't reach the old repository,
// and image names a source that may work. The derived name keeps only the
// digest, so without this a create naming a reachable repository would wait out
// the interval on the old one's failure.
//
// A failed template with delete_time set is due only once delete_time is at
// least failedTemplateRecreateAfter old, so a fresh delete in progress is left
// alone while a stuck partial delete (Substrate has no background finalizer)
// can resume on a later call.
func (l *imageTemplateLock) recreateDue(tmpl *ateapipb.ActorTemplate, image string, now time.Time) bool {
	if tmpl.GetStatus().GetGoldenSnapshotStatus().GetErrorMessage() == "" {
		return false
	}
	if l.keptUID == tmpl.GetMetadata().GetUid() && now.Sub(l.keptAt) < failedTemplateRecreateAfter {
		return false
	}
	if dt := tmpl.GetMetadata().GetDeleteTime(); dt != nil && (!dt.IsValid() || now.Sub(dt.AsTime()) < failedTemplateRecreateAfter) {
		return false
	}
	if got := firstContainerImage(tmpl); sameImageDigest(got, image) {
		if wantRepo := imageRepository(image); imageRepository(got) != wantRepo && !l.recentlyFailed(wantRepo, now) {
			return true
		}
	}
	failedAt := templateFailedAt(tmpl)
	return !failedAt.IsZero() && now.Sub(failedAt) >= failedTemplateRecreateAfter
}

// recentlyFailed reports whether repo was recorded as failed within
// failedTemplateRecreateAfter of now. The caller holds l.mu, in either mode.
func (l *imageTemplateLock) recentlyFailed(repo string, now time.Time) bool {
	at, ok := l.failedRepos[repo]
	return ok && now.Sub(at) < failedTemplateRecreateAfter
}

// recordFailedRepo records that repo failed at failedAt (falling back to now
// when zero) and drops entries older than failedTemplateRecreateAfter. The
// caller holds l.mu for writing.
func (l *imageTemplateLock) recordFailedRepo(repo string, failedAt, now time.Time) {
	if failedAt.IsZero() {
		failedAt = now
	}
	for r, at := range l.failedRepos {
		if now.Sub(at) >= failedTemplateRecreateAfter {
			delete(l.failedRepos, r)
		}
	}
	if now.Sub(failedAt) >= failedTemplateRecreateAfter {
		if len(l.failedRepos) == 0 {
			l.failedRepos = nil
		}
		return
	}
	if l.failedRepos == nil {
		l.failedRepos = make(map[string]time.Time)
	}
	if prev, ok := l.failedRepos[repo]; !ok || failedAt.After(prev) {
		l.failedRepos[repo] = failedAt
	}
}

// templateFailedAt returns the timestamp used to age a failed template:
// UpdateTime, falling back to CreateTime, or zero when neither is set.
func templateFailedAt(tmpl *ateapipb.ActorTemplate) time.Time {
	if t := tmpl.GetMetadata().GetUpdateTime(); t != nil {
		return t.AsTime()
	}
	if t := tmpl.GetMetadata().GetCreateTime(); t != nil {
		return t.AsTime()
	}
	return time.Time{}
}

// imageRepository returns ref without its @digest and optional :tag, preserving
// any registry port before the final '/'. It does not canonicalize registry
// aliases such as index.docker.io and docker.io.
func imageRepository(ref string) string {
	name, _, _ := strings.Cut(ref, "@")
	if i := strings.LastIndexByte(name, ':'); i > strings.LastIndexByte(name, '/') {
		name = name[:i]
	}
	return name
}

// templateDeleting reports whether Substrate has marked tmpl for deletion.
// Substrate's template delete is one way: once delete_time is set, the
// reconciler stops baking it and the row stays until a delete finishes.
func templateDeleting(tmpl *ateapipb.ActorTemplate) bool {
	return tmpl.GetMetadata().GetDeleteTime() != nil
}

func errTemplateDeleting(name string) error {
	return status.Errorf(codes.Unavailable, "derived template %q is being deleted; try again", name)
}

// templateWaitDeadline keeps existing when it is already set, so repeated
// waits in one ensureImageTemplate call share one templateRecreateTimeout
// budget.
func templateWaitDeadline(existing, now time.Time) time.Time {
	if !existing.IsZero() {
		return existing
	}
	return now.Add(templateRecreateTimeout)
}

// templatePollSleep returns the next sleep before deadline. When more than
// templateRecreatePoll remains, it stops at least templateRecreatePoll before
// deadline so one last poll runs near the bound.
func templatePollSleep(backoff, remaining time.Duration) time.Duration {
	if remaining > templateRecreatePoll {
		return min(backoff, remaining-templateRecreatePoll)
	}
	return remaining
}

// deadlineEndedCall reports whether a call bounded by deadline failed with a
// context error once that bound elapsed (including a wrapped context error or
// Canceled). Callers must check callerContextErr first so an earlier or equal
// caller deadline or cancellation wins.
func deadlineEndedCall(err, gerr, ctxErr error, deadline time.Time) bool {
	if ctxErr == nil && time.Now().Before(deadline) {
		return false
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		status.Code(gerr) == codes.DeadlineExceeded || status.Code(gerr) == codes.Canceled
}

// waitForTemplateDelete waits until the derived template name is gone or
// replaced by a template without delete_time, up to deadline and within ctx
// (TG-8). The caller must have just seen delete_time set on name and must
// hold no imageTemplateLock, so a writer can finish the delete while this
// call waits. Polls back off from templateRecreatePoll to
// templateDeletePollMax, and each read is capped at DefaultWakeStateReadCap
// (and deadline). No new poll is scheduled once templateRecreatePoll or less
// remains, and no read starts at or after deadline, so a removal after the
// last poll (including inside the final templateRecreatePoll window) returns
// Unavailable.
func (s *Server) waitForTemplateDelete(ctx context.Context, atespace, name string, deadline time.Time) error {
	_, err := s.waitForTemplate(ctx, nil, atespace, name, deadline, nil, templateWaitOpts{})
	return err
}

// waitForTemplate runs waitForTemplateDelete and, when lock is non-nil (and
// not deferred by opts.deferLock or an active/unreadable mark), tries to take
// lock.mu for writing during each sleep between polls (via wlock). It returns
// locked=true holding lock.mu for writing when it acquires the lock before
// deadline, locked=false without holding lock.mu when a poll observes name
// gone or live without an active mark, and an error without holding lock.mu
// otherwise. When gcCfg is non-nil, it also polls the template's record from
// the Kubernetes API server so gc=deleting and delete_time share one deadline
// (TG-18, TG-19, TG-44, TG-45). It returns confirmed=false only when
// opts.checkRecordFirst sees an informer gc=deleting mark already cleared on
// the API server before any sleep and opts.initialDeleting is false.
func (s *Server) waitForTemplate(
	ctx context.Context,
	lock *imageTemplateLock,
	atespace, name string,
	deadline time.Time,
	gcCfg *templateGCConfig,
	opts templateWaitOpts,
) (templateWaitResult, error) {
	backoff := templateRecreatePoll
	loggedReadErr := false
	canLock := !opts.deferLock
	seen := opts.initialSeen
	if gcCfg != nil && opts.checkRecordFirst {
		done, nextSeen, err := s.checkInitialTemplateWaitRecord(ctx, *gcCfg, atespace, name, deadline, opts, &loggedReadErr)
		if err != nil {
			return templateWaitResult{confirmed: true, seen: seen}, err
		}
		if done {
			return templateWaitResult{confirmed: opts.initialDeleting, seen: nextSeen}, nil
		}
	}
	for {
		if cerr := callerContextErr(ctx); cerr != nil {
			return templateWaitResult{confirmed: true, seen: seen}, cerr
		}
		now := time.Now()
		remaining := deadline.Sub(now)
		if remaining <= 0 {
			if cerr := callerContextErr(ctx); cerr != nil {
				return templateWaitResult{confirmed: true, seen: seen}, cerr
			}
			return templateWaitResult{confirmed: true, seen: seen}, errTemplateDeleting(name)
		}
		sleep := templatePollSleep(backoff, remaining)
		if lock != nil && canLock {
			waitUntil := deadline
			if sleep < remaining {
				waitUntil = now.Add(sleep)
			}
			locked, err := lock.wlock(ctx, waitUntil)
			if err != nil {
				return templateWaitResult{confirmed: true, seen: seen}, err
			}
			if locked {
				return templateWaitResult{locked: true, confirmed: true, seen: seen}, nil
			}
		} else if err := waitWithContext(ctx, sleep); err != nil {
			return templateWaitResult{confirmed: true, seen: seen}, err
		}
		backoff = min(backoff*2, templateDeletePollMax)
		if cerr := callerContextErr(ctx); cerr != nil {
			return templateWaitResult{confirmed: true, seen: seen}, cerr
		}
		now = time.Now()
		if !now.Before(deadline) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return templateWaitResult{confirmed: true, seen: seen}, cerr
			}
			return templateWaitResult{confirmed: true, seen: seen}, errTemplateDeleting(name)
		}
		var getSnap templateMarkSnapshot
		if gcCfg != nil {
			getSnap = snapshotMark(*gcCfg, atespace, name, gcCfg.now())
		}
		readBy := cappedReadDeadline(now, deadline)
		readCtx, cancelRead := context.WithDeadline(ctx, readBy)
		cur, err := s.client.GetActorTemplate(readCtx, atespace, name)
		readCtxErr := readCtx.Err()
		cancelRead()
		if cerr := callerContextErr(ctx); cerr != nil {
			return templateWaitResult{confirmed: true, seen: seen}, cerr
		}
		if err == nil {
			if gcCfg == nil {
				if !templateDeleting(cur) {
					return templateWaitResult{confirmed: true}, nil
				}
				continue
			}
			done, holdLock, readSnap, rerr := s.pollTemplateWaitRecord(ctx, *gcCfg, atespace, name, cur, deadline, &loggedReadErr)
			if rerr != nil {
				return templateWaitResult{confirmed: true, seen: seen}, rerr
			}
			if done {
				return templateWaitResult{confirmed: true, seen: readSnap}, nil
			}
			// Yield the recreate write lock while a fresh gc=deleting mark is
			// present or the record read failed; allow it once a poll confirms
			// no active mark.
			canLock = !holdLock
			if canLock {
				seen = readSnap
			}
			continue
		}
		if errors.Is(err, ate.ErrNotFound) {
			return templateWaitResult{confirmed: true, seen: getSnap}, nil
		}
		gerr := toGRPCError(err)
		readTimedOut := deadlineEndedCall(err, gerr, readCtxErr, readBy)
		if !readTimedOut && !transientControlPlaneError(gerr) {
			return templateWaitResult{confirmed: true, seen: seen}, gerr
		}
		if !loggedReadErr && (!readTimedOut || time.Now().Before(deadline)) {
			loggedReadErr = true
			slog.WarnContext(ctx, "waiting for deleting actor template: transient read error; retrying",
				slog.String("template", name), slog.Any("err", gerr))
		}
	}
}

// recreateWait tells ensureImageTemplate whether to wait for deletion outside
// lock.mu after recreateFailedImageTemplate returns without an error.
type recreateWait uint8

const (
	recreateNoWait recreateWait = iota
	// recreateWaitOnly waits for an existing deletion when the delete loop did
	// not run; any later create stays subject to the derived-template quota.
	recreateWaitOnly
	// recreateWaitReplace waits for deletion after the delete loop observed the
	// template deleting or gone without a live replacement and invalidated the
	// quota cache, so the same ensureImageTemplate call keeps its TG-5 quota
	// exemption once the template clears.
	recreateWaitReplace
)

// recreateFailedImageTemplate deletes the derived template name, whose golden
// snapshot build failed, and creates it again from base. Substrate does not
// retry a failed build (a nonempty golden_snapshot_status.error_message is
// terminal); creates on such a template still succeed, as cold boots without
// a snapshot.
//
// The template is kept when an actor uses it (see templateUsers) or when a
// non-golden Tag carries its uid (see templateTagUsers, SN-5, checking
// ListAllTags with fallback to ListTags(atespace) on PermissionDenied and
// keeping the template on any other list error). A recreate gives the template
// a new uid: Substrate resumes a suspended actor whose snapshot names another
// template uid from its volumes only (losing its rootfs and processes without
// an error), and refuses to create actors from a tag whose template uid no
// longer matches. Only the failed template is deleted, by its uid; base is
// never deleted.
//
// When the recreate fails (the delete fails, or the old template is still
// there after templateRecreateTimeout) and the template has no delete_time,
// the template is kept for failedTemplateRecreateAfter and the create goes
// on as a cold boot on it. When the template has delete_time set (TG-8), it
// is never kept for a cold boot: transient delete errors and Aborted keep
// retrying inside the loop, a non-transient failure records keptUID to back
// off retries and returns recreateWaitReplace so the caller waits outside
// lock.mu and keeps its TG-5 quota exemption (likewise when a concurrent
// winner already carries delete_time), and
// an expired loop records keptUID and returns Unavailable naming the
// template. A failed read-back or replacement create returns that error (and
// records keptUID after a non-Aborted delete error). Once the loop starts,
// the returned deadline is non-zero so the caller shares one
// templateRecreateTimeout budget across later delete waits. Before
// delete_time is observed, DeleteActorTemplate and its read-back keep ctx
// (bounded by writerLocalExpiry when holding the cross-replica write lock) so
// the deadline does not cut off an initial delete partway. When seenDeleting
// is true, the entry read is bounded by deadline; once delete_time is observed
// on the entry read or on a read-back of uid, List, tag lists,
// DeleteActorTemplate retries, and read-back GetActorTemplate calls are
// bounded by deadline (and by writerLocalExpiry when holding the cross-replica
// write lock),
// preserving earlier or equal caller deadlines and cancellation. When that
// budget ends while ctx is live, no read-back starts at or after deadline and
// the call returns Unavailable naming the template (including when List
// expires past deadline, or recreateWaitOnly on a non-expired List failure so
// the caller's wait returns Unavailable), recording keptUID when List fails or
// the loop expires. Once a read-back returns NotFound, createImageTemplate
// keeps ctx so the replacement create is not cut off partway.
//
// The caller holds lock.mu for writing and must call the returned
// releaseWriter function (when non-nil) AFTER releasing lock.mu so a slow
// Kubernetes guard release does not hold lock.mu. When Server.Store is set,
// cross-replica coordination runs via ate-env-recreate.<atespace>.<name>
// (AE-5). When gc is non-nil, waitUID names the template to wait on whenever
// wait is not recreateNoWait (or err is errRecreateWaitMark), a new same-uid
// gc=failed mark returns FailedPrecondition (TG-20, TG-45), and a new fresh
// same-uid gc=deleting mark seen before a delete returns errRecreateWaitMark
// so the caller waits outside lock.mu (TG-18).
func (s *Server) recreateFailedImageTemplate(ctx context.Context, lock *imageTemplateLock, atespace, base, name, image string, deleteDeadline time.Time, seenDeleting bool, gc *recreateGC) (deadline time.Time, wait recreateWait, waitUID string, releaseWriter func(), err error) {
	entryCtx, cancelEntry := ctx, func() {}
	if seenDeleting {
		if cerr := callerContextErr(ctx); cerr != nil {
			return time.Time{}, recreateNoWait, "", nil, cerr
		}
		deleteDeadline = templateWaitDeadline(deleteDeadline, time.Now())
		if !time.Now().Before(deleteDeadline) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return deleteDeadline, recreateNoWait, "", nil, cerr
			}
			return deleteDeadline, recreateNoWait, "", nil, errTemplateDeleting(name)
		}
		entryCtx, cancelEntry = context.WithDeadline(ctx, deleteDeadline)
	}
	failed, err := s.client.GetActorTemplate(entryCtx, atespace, name)
	entryCtxErr := entryCtx.Err()
	cancelEntry()
	if cerr := callerContextErr(ctx); cerr != nil {
		return time.Time{}, recreateNoWait, "", nil, cerr
	}
	if errors.Is(err, ate.ErrNotFound) {
		return time.Time{}, recreateNoWait, "", nil, nil
	}
	if err != nil {
		gerr := toGRPCError(err)
		if seenDeleting && (entryCtxErr != nil || !time.Now().Before(deleteDeadline)) &&
			(deadlineEndedCall(err, gerr, entryCtxErr, deleteDeadline) || transientControlPlaneError(gerr)) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return deleteDeadline, recreateNoWait, "", nil, cerr
			}
			return deleteDeadline, recreateNoWait, "", nil, errTemplateDeleting(name)
		}
		return time.Time{}, recreateNoWait, "", nil, gerr
	}
	if !sameImageDigest(firstContainerImage(failed), image) {
		return time.Time{}, recreateNoWait, "", nil, nil
	}
	uid := failed.GetMetadata().GetUid()
	if (gc != nil || s.Store != nil) && uid == "" {
		return time.Time{}, recreateNoWait, "", nil, errTemplateNoUID(name)
	}
	now := time.Now()
	if !lock.recreateDue(failed, image, now) {
		if templateDeleting(failed) {
			return deleteDeadline, recreateWaitOnly, uid, nil, nil
		}
		return time.Time{}, recreateNoWait, "", nil, nil
	}
	golden := failed.GetStatus().GetGoldenSnapshotStatus().GetErrorMessage()
	sawDeleting := templateDeleting(failed)
	if gc != nil {
		if uid != gc.expectedUID {
			chk, err := s.checkMarkBeforeRecreate(ctx, gc.cfg, atespace, name, failed, true, sawDeleting, deleteDeadline, func() time.Time { return now })
			if err != nil {
				return chk.deadline, recreateNoWait, "", nil, err
			}
			gc.seen = chk.seen
			if chk.waitMark {
				if sawDeleting {
					return chk.deadline, recreateWaitOnly, uid, nil, nil
				}
				return chk.deadline, recreateNoWait, uid, nil, errRecreateWaitMark
			}
		} else if gc.marksFailed(atespace, name, uid) {
			return deleteDeadline, recreateNoWait, "", nil, errTemplateGCFailed(atespace, name)
		} else if gc.marksDeleting(atespace, name, uid) {
			return deleteDeadline, recreateNoWait, uid, nil, errRecreateWaitMark
		}
	}
	if sawDeleting {
		deleteDeadline = templateWaitDeadline(deleteDeadline, now)
	}

	var (
		writerLocalExpiry time.Time
		failedRepoShared  string
		failedAtShared    time.Time
	)
	if s.Store != nil {
		if err := validateGuardAtespace(atespace); err != nil {
			return time.Time{}, recreateNoWait, "", nil, err
		}
		owner := newRecreateToken()
		acquireStart := time.Now()
		wallNow := s.nowTime()
		wBound := acquireStart.Add(storeWriteTimeout)
		if sawDeleting {
			wBound = earliestDeadline(wBound, deleteDeadline)
			if !acquireStart.Before(wBound) {
				if cerr := callerContextErr(ctx); cerr != nil {
					return deleteDeadline, recreateNoWait, "", nil, cerr
				}
				if gc.marksFailed(atespace, name, uid) {
					return deleteDeadline, recreateNoWait, "", nil, errTemplateGCFailed(atespace, name)
				}
				return deleteDeadline, recreateNoWait, "", nil, errTemplateDeleting(name)
			}
		}
		wctx, cancelW := context.WithDeadline(ctx, wBound)
		wres, werr := s.Store.AcquireRecreateWriter(wctx, atespace, name, uid, owner, recreateWriterTTL, failedTemplateRecreateAfter, wallNow)
		cancelW()
		if werr != nil {
			if cerr := callerContextErr(ctx); cerr != nil {
				return time.Time{}, recreateNoWait, "", nil, cerr
			}
			lock.keptUID, lock.keptAt = uid, time.Now()
			if sawDeleting && !time.Now().Before(deleteDeadline) {
				if cerr := callerContextErr(ctx); cerr != nil {
					return deleteDeadline, recreateNoWait, "", nil, cerr
				}
				if gc.marksFailed(atespace, name, uid) {
					return deleteDeadline, recreateNoWait, "", nil, errTemplateGCFailed(atespace, name)
				}
				return deleteDeadline, recreateNoWait, "", nil, errTemplateDeleting(name)
			}
			if sawDeleting {
				slog.WarnContext(ctx, "skipping delete retry for deleting failed actor template: cannot acquire cross-replica recreate guard",
					slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", werr))
				return deleteDeadline, recreateWaitOnly, uid, nil, nil
			}
			slog.WarnContext(ctx, "keeping actor template with a failed golden snapshot: cannot acquire cross-replica recreate guard",
				slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", werr))
			return time.Time{}, recreateNoWait, "", nil, nil
		}
		lock.mergeSharedRecreateState(wres.State, wallNow)
		if wres.Busy {
			return deleteDeadline, recreateNoWait, uid, nil, errCrossReplicaRecreateBusy
		}
		if wres.HasReaders {
			lock.keptUID, lock.keptAt = uid, time.Now()
			if sawDeleting {
				slog.WarnContext(ctx, "skipping delete retry for deleting failed actor template: another replica is creating an actor on it",
					slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden))
				return deleteDeadline, recreateWaitOnly, uid, nil, nil
			}
			slog.WarnContext(ctx, "keeping actor template with a failed golden snapshot: another replica is creating an actor on it",
				slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden))
			return time.Time{}, recreateNoWait, "", nil, nil
		}
		// Best-effort client-side deadline 30 s before RecreatingUntil.
		writerLocalExpiry = acquireStart.Add(recreateWriterTTL - recreateClockSkew)
		releaseWriter = func() {
			rctx, cancelR := context.WithTimeout(context.WithoutCancel(ctx), recreateReleaseTimeout)
			defer cancelR()
			if rerr := s.Store.ReleaseRecreateWriter(rctx, atespace, name, owner, failedRepoShared, failedAtShared, failedTemplateRecreateAfter, s.nowTime()); rerr != nil {
				slog.WarnContext(ctx, "releasing cross-replica recreate guard failed",
					slog.String("template", name), slog.String("uid", uid), slog.Any("err", rerr))
			}
		}
		// Re-check recreateDue after merging shared failedRepos from other
		// replicas (AE-5 cross-replica backoff).
		if !lock.recreateDue(failed, image, wallNow) {
			if sawDeleting {
				return deleteDeadline, recreateWaitOnly, uid, releaseWriter, nil
			}
			return time.Time{}, recreateNoWait, "", releaseWriter, nil
		}
	}

	if sawDeleting {
		deleteDeadline = templateWaitDeadline(deleteDeadline, now)
	}
	checkTags := func() (done bool, dl time.Time, w recreateWait, wUID string, err error) {
		if uid == "" {
			return false, time.Time{}, recreateNoWait, "", nil
		}
		tagCtx, cancelTags := ctx, func() {}
		tagNow := time.Now()
		var tagBound time.Time
		if sawDeleting {
			if !tagNow.Before(deleteDeadline) {
				if cerr := callerContextErr(ctx); cerr != nil {
					return true, deleteDeadline, recreateNoWait, "", cerr
				}
				if gc.marksFailed(atespace, name, uid) {
					return true, deleteDeadline, recreateNoWait, "", errTemplateGCFailed(atespace, name)
				}
				return true, deleteDeadline, recreateNoWait, "", errTemplateDeleting(name)
			}
			tagBound = deleteDeadline
		}
		tagBound = earliestDeadline(tagBound, writerLocalExpiry)
		if !writerLocalExpiry.IsZero() && !tagNow.Before(writerLocalExpiry) {
			if sawDeleting {
				return true, deleteDeadline, recreateWaitOnly, uid, nil
			}
			lock.keptUID, lock.keptAt = uid, tagNow
			return true, time.Time{}, recreateNoWait, "", nil
		}
		if !tagBound.IsZero() {
			tagCtx, cancelTags = context.WithDeadline(ctx, tagBound)
		}
		tags, err := s.listTagsForTemplateRecovery(tagCtx, atespace)
		cancelTags()
		if err != nil {
			if cerr := callerContextErr(ctx); cerr != nil {
				return true, time.Time{}, recreateNoWait, "", cerr
			}
			lock.keptUID, lock.keptAt = uid, time.Now()
			if sawDeleting {
				slog.WarnContext(ctx, "skipping delete retry for deleting failed actor template: cannot list tags",
					slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", err))
				return true, deleteDeadline, recreateWaitOnly, uid, nil
			}
			slog.WarnContext(ctx, "keeping actor template with a failed golden snapshot: cannot list tags",
				slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", err))
			return true, time.Time{}, recreateNoWait, "", nil
		}
		if n := templateTagUsers(tags, atespace, uid); n > 0 {
			lock.keptUID, lock.keptAt = uid, now
			if sawDeleting {
				slog.WarnContext(ctx, "skipping delete retry for deleting failed actor template: tags use it",
					slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Int("tags", n))
				return true, deleteDeadline, recreateWaitOnly, uid, nil
			}
			slog.WarnContext(ctx, "keeping actor template with a failed golden snapshot: tags use it; delete them when none is needed to rebake",
				slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Int("tags", n))
			return true, time.Time{}, recreateNoWait, "", nil
		}
		return false, time.Time{}, recreateNoWait, "", nil
	}

	// List tags before and after ListActors, matching SweepTemplates (TG-26):
	// the first read catches a tag cloned, durably suspended, and deleted
	// during ListActors; the second catches an actor tagged and deleted
	// between the first tag read and ListActors (SN-5).
	if done, dl, w, wUID, err := checkTags(); done {
		return dl, w, wUID, releaseWriter, err
	}

	listCtx, cancelList := ctx, func() {}
	listNow := time.Now()
	var listBound time.Time
	if sawDeleting {
		if !listNow.Before(deleteDeadline) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return deleteDeadline, recreateNoWait, "", releaseWriter, cerr
			}
			if gc.marksFailed(atespace, name, uid) {
				return deleteDeadline, recreateNoWait, "", releaseWriter, errTemplateGCFailed(atespace, name)
			}
			return deleteDeadline, recreateNoWait, "", releaseWriter, errTemplateDeleting(name)
		}
		listBound = deleteDeadline
	}
	listBound = earliestDeadline(listBound, writerLocalExpiry)
	if !writerLocalExpiry.IsZero() && !listNow.Before(writerLocalExpiry) {
		if sawDeleting {
			return deleteDeadline, recreateWaitOnly, uid, releaseWriter, nil
		}
		lock.keptUID, lock.keptAt = uid, listNow
		return time.Time{}, recreateNoWait, "", releaseWriter, nil
	}
	if !listBound.IsZero() {
		listCtx, cancelList = context.WithDeadline(ctx, listBound)
	}
	actors, err := s.client.List(listCtx, atespace)
	cancelList()
	if err != nil {
		if cerr := callerContextErr(ctx); cerr != nil {
			return time.Time{}, recreateNoWait, "", releaseWriter, cerr
		}
		lock.keptUID, lock.keptAt = uid, time.Now()
		if sawDeleting && !time.Now().Before(deleteDeadline) {
			if gc.marksFailed(atespace, name, uid) {
				return deleteDeadline, recreateNoWait, "", releaseWriter, errTemplateGCFailed(atespace, name)
			}
			return deleteDeadline, recreateNoWait, "", releaseWriter, errTemplateDeleting(name)
		}
		if sawDeleting {
			slog.WarnContext(ctx, "skipping delete retry for deleting failed actor template: cannot list its actors",
				slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", err))
			return deleteDeadline, recreateWaitOnly, uid, releaseWriter, nil
		}
		// The template stays usable for cold boots; try again later.
		slog.WarnContext(ctx, "keeping actor template with a failed golden snapshot: cannot list its actors",
			slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", err))
		return time.Time{}, recreateNoWait, "", releaseWriter, nil
	}
	if n := templateUsers(actors, atespace, name, uid); n > 0 {
		lock.keptUID, lock.keptAt = uid, time.Now()
		if sawDeleting {
			slog.WarnContext(ctx, "skipping delete retry for deleting failed actor template: actors use it",
				slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Int("actors", n))
			return deleteDeadline, recreateWaitOnly, uid, releaseWriter, nil
		}
		slog.WarnContext(ctx, "keeping actor template with a failed golden snapshot: actors use it; delete it when none does to rebake",
			slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Int("actors", n))
		return time.Time{}, recreateNoWait, "", releaseWriter, nil
	}
	if done, dl, w, wUID, err := checkTags(); done {
		return dl, w, wUID, releaseWriter, err
	}

	loopStart := time.Now()
	deadline = templateWaitDeadline(deleteDeadline, loopStart)
	if !loopStart.Before(deadline) {
		if cerr := callerContextErr(ctx); cerr != nil {
			return deadline, recreateNoWait, "", releaseWriter, cerr
		}
		if gc.marksFailed(atespace, name, uid) {
			return deadline, recreateNoWait, "", releaseWriter, errTemplateGCFailed(atespace, name)
		}
		if sawDeleting {
			return deadline, recreateNoWait, "", releaseWriter, errTemplateDeleting(name)
		}
		// An earlier delete wait spent the budget; leave keptUID unset so a
		// later call can recreate this live failed template.
		return deadline, recreateNoWait, "", releaseWriter, nil
	}

	if repo := imageRepository(firstContainerImage(failed)); repo != "" {
		failedAt := templateFailedAt(failed)
		lock.recordFailedRepo(repo, failedAt, now)
		failedRepoShared = repo
		failedAtShared = failedAt
	}
	slog.WarnContext(ctx, "recreating actor template with a failed golden snapshot",
		slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden))
	expireDeleting := func() error {
		// Re-check after observing deadline expiry so an equal caller deadline
		// or concurrent cancel wins and leaves keptUID unset.
		if cerr := callerContextErr(ctx); cerr != nil {
			return cerr
		}
		if gc.marksFailed(atespace, name, uid) {
			return errTemplateGCFailed(atespace, name)
		}
		lock.keptUID, lock.keptAt = uid, time.Now()
		slog.WarnContext(ctx, "actor template with a failed golden snapshot is still being deleted; refusing use",
			slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden),
			slog.Duration("waited", time.Since(loopStart)))
		return errTemplateDeleting(name)
	}
	deleted := false
	recreated := false
	newUID := ""
	track := s.DerivedTemplatesPerAtespace > 0
	if track {
		// An already-deleting (or otherwise uncounted) template may already be
		// omitted from a cached count; beginReplace invalidates and registers
		// under one cache lock so no refresh slips in between.
		s.templateCounts.beginReplace(atespace, name, isCountedDerivedTemplate(failed))
	}
	defer func() {
		if !track {
			return
		}
		s.templateCounts.finishCreate(atespace, name, newUID, recreated)
		if deleted && !recreated {
			// Drop the cached count so a retry or waiting sibling does not see
			// the deleted template as still occupying a quota slot.
			s.templateCounts.invalidate(atespace)
		}
	}()
	backoff := templateRecreatePoll
	loggedTransientDel := false
	for {
		if cerr := callerContextErr(ctx); cerr != nil {
			return deadline, recreateNoWait, "", releaseWriter, cerr
		}
		if gc.marksFailed(atespace, name, uid) {
			return deadline, recreateNoWait, "", releaseWriter, errTemplateGCFailed(atespace, name)
		}
		// A fresh same-uid gc=deleting mark that arrived after the pre-lock
		// check: drop lock.mu and wait for the sweep (TG-18).
		if gc.marksDeleting(atespace, name, uid) {
			return deadline, recreateNoWait, uid, releaseWriter, errRecreateWaitMark
		}
		// Do not start a new delete after the cross-replica recreate write
		// lock's local monotonic deadline expires (30 s before RecreatingUntil).
		if !writerLocalExpiry.IsZero() && !time.Now().Before(writerLocalExpiry) {
			if sawDeleting {
				if time.Now().Before(deadline) {
					return deadline, recreateWaitReplace, uid, releaseWriter, nil
				}
				return deadline, recreateNoWait, "", releaseWriter, expireDeleting()
			}
			lock.keptUID, lock.keptAt = uid, time.Now()
			return deadline, recreateNoWait, "", releaseWriter, nil
		}
		// NotFound: the delete is done. Aborted: another delete, or the
		// template reconciler, holds the template's lease; the uid
		// precondition also answers Aborted for a template created again.
		// For each, the read below decides. Once delete_time is observed,
		// bound DeleteActorTemplate by the remaining deadline; when holding a
		// cross-replica write lock, also fence DeleteActorTemplate by
		// writerLocalExpiry. The post-delete read-back GetActorTemplate is
		// bounded only by deadline (when sawDeleting) or ctx so a delete that
		// succeeded right at writerLocalExpiry can still be observed and
		// recreated.
		delCtx, cancelDel := ctx, func() {}
		var delBound time.Time
		if sawDeleting {
			delBound = deadline
		}
		delBound = earliestDeadline(delBound, writerLocalExpiry)
		if !delBound.IsZero() {
			delCtx, cancelDel = context.WithDeadline(ctx, delBound)
		}
		delErr := s.client.DeleteActorTemplate(delCtx, atespace, name, uid)
		delCtxErr := delCtx.Err()
		cancelDel()
		if delErr == nil || errors.Is(delErr, ate.ErrNotFound) || delCtxErr != nil {
			// Mark deleted on an uncertain delete timeout too so the quota
			// cache is invalidated if the server actually deleted the template.
			deleted = true
		}
		if cerr := callerContextErr(ctx); cerr != nil {
			return deadline, recreateNoWait, "", releaseWriter, cerr
		}
		if sawDeleting && !time.Now().Before(deadline) {
			return deadline, recreateNoWait, "", releaseWriter, expireDeleting()
		}
		delFailed := delErr != nil && !errors.Is(delErr, ate.ErrNotFound) && status.Code(delErr) != codes.Aborted
		// Substrate sets delete_time before deleting the golden actor and
		// tag, so a failed delete can leave the template deleting, or already
		// gone after a lost reply. Read it back before keeping it for cold
		// boots (TG-8). Keep ctx for the replacement create once the template
		// is observed gone.
		readCtx, cancelRead := ctx, func() {}
		if sawDeleting {
			readCtx, cancelRead = context.WithDeadline(ctx, deadline)
		}
		cur, err := s.client.GetActorTemplate(readCtx, atespace, name)
		readCtxErr := readCtx.Err()
		cancelRead()
		if errors.Is(err, ate.ErrNotFound) || (err == nil && templateDeleting(cur)) {
			deleted = true
		}
		if cerr := callerContextErr(ctx); cerr != nil {
			return deadline, recreateNoWait, "", releaseWriter, cerr
		}
		switch {
		case err == nil:
			err = checkImageTemplateDigest(cur, name, image)
		case errors.Is(err, ate.ErrNotFound):
			// quotaReplaceBracketed skips the derived-template quota check and
			// delegates cache reconciliation to this call's
			// beginReplace/finishCreate bracket so pre-existing warm counts
			// stay unchanged while refreshes during the replacement gap still
			// count the replacement (TG-5).
			cur, err = s.createImageTemplate(ctx, atespace, base, name, image, quotaReplaceBracketed)
			if err != nil {
				if cerr := callerContextErr(ctx); cerr != nil {
					return deadline, recreateNoWait, "", releaseWriter, cerr
				}
			}
		default:
			gerr := toGRPCError(err)
			if sawDeleting && (readCtxErr != nil || !time.Now().Before(deadline)) &&
				(deadlineEndedCall(err, gerr, readCtxErr, deadline) || transientControlPlaneError(gerr)) {
				return deadline, recreateNoWait, "", releaseWriter, expireDeleting()
			}
			err = gerr
		}
		if err != nil {
			if delFailed {
				lock.keptUID, lock.keptAt = uid, time.Now()
				slog.WarnContext(ctx, "cannot delete actor template with a failed golden snapshot or read or recreate it",
					slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden),
					slog.Any("err", delErr), slog.Any("read_err", err))
			}
			return deadline, recreateNoWait, "", releaseWriter, err
		}
		curUID := cur.GetMetadata().GetUid()
		if (gc != nil || s.Store != nil) && curUID == "" {
			return deadline, recreateNoWait, "", releaseWriter, errTemplateNoUID(name)
		}
		if curUID != uid {
			if templateDeleting(cur) {
				return deadline, recreateWaitReplace, curUID, releaseWriter, nil
			}
			recreated = true
			newUID = curUID
			return deadline, recreateNoWait, "", releaseWriter, nil
		}
		if templateDeleting(cur) {
			sawDeleting = true
		}
		if gc.marksFailed(atespace, name, uid) {
			if cerr := callerContextErr(ctx); cerr != nil {
				return deadline, recreateNoWait, "", releaseWriter, cerr
			}
			return deadline, recreateNoWait, "", releaseWriter, errTemplateGCFailed(atespace, name)
		}
		if delFailed {
			if templateDeleting(cur) {
				// Substrate has no background finalizer, so retry transient
				// errors while the template is already marked for deletion.
				if !transientControlPlaneError(delErr) {
					lock.keptUID, lock.keptAt = uid, time.Now()
					slog.WarnContext(ctx, "actor template with a failed golden snapshot is marked for deletion after failed delete; cannot cold-boot on it",
						slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", delErr))
					return deadline, recreateWaitReplace, uid, releaseWriter, nil
				}
				if !loggedTransientDel {
					loggedTransientDel = true
					slog.WarnContext(ctx, "retrying delete of actor template marked for deletion after transient error",
						slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", delErr))
				}
			} else {
				lock.keptUID, lock.keptAt = uid, now
				slog.WarnContext(ctx, "keeping actor template with a failed golden snapshot: cannot delete it; creates cold-boot on it",
					slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden), slog.Any("err", delErr))
				return deadline, recreateNoWait, "", releaseWriter, nil
			}
		}
		if cerr := callerContextErr(ctx); cerr != nil {
			return deadline, recreateNoWait, "", releaseWriter, cerr
		}
		if remaining := time.Until(deadline); remaining > 0 {
			if err := waitWithContext(ctx, templatePollSleep(backoff, remaining)); err != nil {
				return deadline, recreateNoWait, "", releaseWriter, err
			}
			backoff = min(backoff*2, templateDeletePollMax)
			if cerr := callerContextErr(ctx); cerr != nil {
				return deadline, recreateNoWait, "", releaseWriter, cerr
			}
		}
		if !time.Now().Before(deadline) {
			if templateDeleting(cur) {
				return deadline, recreateNoWait, "", releaseWriter, expireDeleting()
			}
			// The failed template has no delete_time: a create can use it.
			lock.keptUID, lock.keptAt = uid, now
			slog.WarnContext(ctx, "keeping actor template with a failed golden snapshot: still not deleted; creates cold-boot on it",
				slog.String("template", name), slog.String("uid", uid), slog.String("golden_error", golden),
				slog.Duration("waited", time.Since(loopStart)))
			return deadline, recreateNoWait, "", releaseWriter, nil
		}
	}
}

// templateUsers counts the actors in actors that use template name in
// atespace and that a recreate can harm. It skips:
//   - the golden actor, which Substrate names after the template uid and
//     deletes with the template;
//   - a CRASHED actor without a snapshot taken under uid. Substrate can
//     revert a CRASHED actor to its last durable snapshot and resume it, thus
//     a CRASHED actor with such a snapshot still counts.
//
// A RUNNING actor counts, although a suspend after the recreate is safe: in
// Substrate v0.6.0 the suspend resolves the template by name and stamps the
// snapshot with the uid of the template that exists then, the new one
// (workflow_suspend.go, ensureMarkedSuspending; snapshot_helpers.go,
// newDurableSnapshot). It counts because its earlier snapshots, under uid,
// stay its revert target.
func templateUsers(actors []*ateapipb.Actor, atespace, name, uid string) int {
	n := 0
	for _, a := range actors {
		ref := a.GetActorTemplate()
		if ref.GetName() != name || (ref.GetAtespace() != "" && ref.GetAtespace() != atespace) {
			continue
		}
		if a.GetMetadata().GetName() == uid {
			continue
		}
		if a.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_CRASHED && !hasSnapshotUnder(a, uid) {
			continue
		}
		n++
	}
	return n
}

// hasSnapshotUnder reports whether a holds a snapshot taken under the
// template with uid.
func hasSnapshotUnder(a *ateapipb.Actor, uid string) bool {
	for _, snap := range a.GetStatus().GetSnapshots() {
		if snap.GetActorTemplateUid() == uid {
			return true
		}
	}
	return false
}

// listTagsForTemplateRecovery lists tags across all atespaces (matching TG-26),
// falling back to atespace when the server lacks global ListTags permission
// (SN-5). Any other error, or a fallback failure (joined with the global
// denial), is returned so the caller keeps the template.
func (s *Server) listTagsForTemplateRecovery(ctx context.Context, atespace string) ([]*ateapipb.Tag, error) {
	tags, err := s.client.ListAllTags(ctx)
	if err == nil || status.Code(err) != codes.PermissionDenied {
		return tags, err
	}
	globalErr := err
	if cerr := ctx.Err(); cerr != nil {
		return nil, errors.Join(globalErr, cerr)
	}
	if dl, ok := ctx.Deadline(); ok && !time.Now().Before(dl) {
		return nil, errors.Join(globalErr, context.DeadlineExceeded)
	}
	tags, err = s.client.ListTags(ctx, atespace)
	if err != nil {
		return nil, errors.Join(globalErr, err)
	}
	return tags, nil
}

// templateTagUsers counts non-golden tags that reference template uid in
// atespace, reusing tagUsesTemplate (TG-26, SN-5).
func templateTagUsers(tags []*ateapipb.Tag, atespace, uid string) int {
	if uid == "" {
		return 0
	}
	n := 0
	for _, tag := range tags {
		if tagUsesTemplate(tag, atespace, uid) {
			n++
		}
	}
	return n
}
