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
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/telemetry"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
)

const (
	// templateGCBatchSize caps how many template records one sweep marks
	// gc=deleting at once (TG-D, TG-40).
	templateGCBatchSize = 25
	// templateMarkRenewInterval is how often a live sweep renews gc_time on
	// each marked record in the current batch (TG-19). It also bounds how long
	// the pre-delete mark update may take before step 7 starts
	// DeleteActorTemplate: 30 s + 60 s delete + 30 s clock skew stays below
	// templateMarkStaleAfter (2 m).
	templateMarkRenewInterval = 30 * time.Second
	// templateGCLockTimeout bounds step 5's TryLock wait for a template's
	// in-process write lock (TG-21).
	templateGCLockTimeout = 30 * time.Second
	// templateGCDeleteTimeout bounds each DeleteActorTemplate call in step 7
	// (TG-35, TG-40).
	templateGCDeleteTimeout = 60 * time.Second
	// templateGCDeleteTryInterval deduplicates counted delete failures less
	// than 15 s apart (TG-H, TG-35, matching EM-I). It is narrower than the
	// 30 s clock-skew allowance, so skewed replicas can count two close
	// failures or suppress one for up to 45 s.
	templateGCDeleteTryInterval = 15 * time.Second
	// templateGCListTimeout bounds each Substrate list call and the orphan
	// record sweep inside SweepTemplates.
	templateGCListTimeout = envstore.TemplateSweepInterval
	// templateGCEpochRefreshInterval refreshes the epoch heartbeat during a
	// slow sweep so no other replica resets enabled_since mid-sweep or while a
	// concurrent use is inside templateUseCap: 2 m + 10 s semaphore wait +
	// 30 s pre-delete update + 60 s delete + 10 m use cap + 30 s clock skew =
	// 14 m 10 s, below envstore.TemplateEpochStaleAfter (15 m). Fast sweeps
	// make no extra call.
	templateGCEpochRefreshInterval = 2 * time.Minute
	// templateGCEpochMaxAgeBeforeDelete caps how old epochTouchedAt may be when
	// step 7 starts DeleteActorTemplate on a live template.
	templateGCEpochMaxAgeBeforeDelete = templateGCEpochRefreshInterval + storeWriteTimeout + templateMarkRenewInterval
)

// RunTemplateGCSweep runs SweepTemplates at once and then every
// envstore.TemplateSweepInterval with ±10% jitter (4m30s to 5m30s) until ctx
// ends (TG-D, TG-23). When TemplateGCIdle is zero it returns immediately.
func (s *Server) RunTemplateGCSweep(ctx context.Context) {
	if s.TemplateGCIdle == 0 {
		return
	}
	envstore.RunTemplateSweep(ctx, func(sweepCtx context.Context) {
		deleted, err := s.SweepTemplates(sweepCtx)
		if err != nil && sweepCtx.Err() == nil {
			slog.WarnContext(sweepCtx, "template GC: sweep finished with errors",
				slog.Int("deleted", deleted), slog.Any("err", err))
		} else if deleted > 0 {
			slog.InfoContext(sweepCtx, "template GC: sweep finished",
				slog.Int("deleted", deleted))
		}
	})
}

// SweepTemplates runs one derived-template garbage collection sweep (TG-D to
// TG-H): it waits for the template informer to sync, updates the epoch object,
// lists all ActorTemplates across every atespace, adopts derived templates
// without a record, processes candidates in batches of at most 25, and deletes
// orphan template records. It returns the number of ActorTemplates deleted (0
// under TemplateGCDryRun) and any errors joined. When TemplateGCIdle is zero
// it does nothing and returns (0, nil).
func (s *Server) SweepTemplates(ctx context.Context) (int, error) {
	cfg, on, err := s.templateGCConfig()
	if err != nil || !on {
		return 0, err
	}
	if err := cfg.store.WaitForSync(ctx); err != nil {
		if callerContextErr(ctx) == nil {
			s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
		}
		return 0, err
	}

	st := &templateSweepState{
		s:                 s,
		cfg:               cfg,
		failedActorSpaces: make(map[string]bool),
	}
	if _, err := st.touchEpoch(ctx); err != nil {
		return 0, err
	}

	listStartedAt := cfg.now()
	listCtx, cancelList := context.WithTimeout(ctx, templateGCListTimeout)
	templates, err := s.client.ListAllActorTemplates(listCtx)
	cancelList()
	if err != nil {
		if callerContextErr(ctx) == nil {
			s.Metrics.CountTemplateGCSweepFailed(sweepFailureStep(err, telemetry.TemplateGCStepList))
			slog.WarnContext(ctx, "template GC: listing templates failed; deleting nothing", slog.Any("err", err))
		}
		return 0, err
	}

	idx := indexActorTemplates(templates)
	errs := idx.errs
	if idx.incomplete {
		s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepList)
		slog.WarnContext(ctx, "template GC: template list had incomplete metadata; deleting nothing",
			slog.Any("err", errors.Join(idx.errs...)))
	}

	// When the list is complete, deleting templates without a record are
	// created directly with gc=deleting in step 3. When the list is incomplete,
	// adopt them too so direct-name creates observe them via TG-44.
	if _, adoptErr := adoptDerivedTemplates(ctx, cfg.store, templates, idx.ambiguous, cfg.now, idx.incomplete); adoptErr != nil {
		if callerContextErr(ctx) == nil {
			s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
			slog.WarnContext(ctx, "template GC: adopting derived templates failed", slog.Any("err", adoptErr))
		}
		errs = append(errs, adoptErr)
	}
	if idx.incomplete {
		errs = append(errs, errors.New("apiservice: skipping template GC and orphan sweep because the template list had incomplete metadata"))
		return 0, errors.Join(errs...)
	}
	if err := ctx.Err(); err != nil {
		return 0, errors.Join(append(errs, err)...)
	}

	if _, err := st.ensureFreshEpoch(ctx); err != nil {
		errs = append(errs, err)
		if ctx.Err() != nil {
			return 0, errors.Join(errs...)
		}
		// Step 2 calls ensureFreshEpoch again, dropping live candidates on
		// failure while letting templates that already carry delete_time finish.
	}

	candidates, selErrs := st.selectCandidates(ctx, idx)
	errs = append(errs, selErrs...)

	deleted := 0
	cursor := 0
	for cursor < len(candidates) && ctx.Err() == nil {
		batch, nextCursor, batchErrs := st.readNextBatch(ctx, candidates, cursor)
		cursor = nextCursor
		errs = append(errs, batchErrs...)
		if len(batch) == 0 || ctx.Err() != nil {
			continue
		}
		n, procErrs := st.processBatch(ctx, batch)
		deleted += n
		errs = append(errs, procErrs...)
	}

	if len(idx.ambiguous) > 0 {
		slog.WarnContext(ctx, "template GC: template list had conflicting uids; skipping ambiguous templates and orphan sweep")
		errs = append(errs, errors.New("apiservice: skipping orphan template record sweep because the template list had conflicting uids for the same template"))
	} else if !cfg.dryRun && ctx.Err() == nil {
		if _, epErr := st.ensureFreshEpoch(ctx); epErr != nil {
			errs = append(errs, epErr)
		}
		if ctx.Err() == nil {
			orphanCtx, cancelOrphan := context.WithTimeout(ctx, templateGCListTimeout)
			orphans, sweepErr := cfg.store.SweepOrphans(orphanCtx, idx.live, listStartedAt)
			cancelOrphan()
			if orphans > 0 {
				slog.InfoContext(ctx, "template GC: deleted orphan template records", slog.Int("deleted", orphans))
			}
			if sweepErr != nil {
				if callerContextErr(ctx) == nil {
					s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
					slog.WarnContext(ctx, "template GC: orphan template record sweep failed", slog.Any("err", sweepErr))
				}
				errs = append(errs, sweepErr)
			}
		}
	}
	joined := errors.Join(errs...)
	if cerr := ctx.Err(); cerr != nil && !errors.Is(joined, cerr) {
		joined = errors.Join(joined, cerr)
	}
	return deleted, joined
}

type templateSweepState struct {
	s                 *Server
	cfg               templateGCConfig
	epoch             envstore.TemplateEpoch
	epochTouchedAt    time.Time // monotonic start of the latest successful TouchEpoch
	inUseListFailed   bool
	failedActorSpaces map[string]bool
}

type templateGCCandidate struct {
	atespace         string
	name             string
	uid              string
	image            string
	tmpl             *ateapipb.ActorTemplate
	deleting         bool
	staleMark        bool
	reason           string
	effectiveLastUse time.Time
	epochAtCheck     time.Time
	hasRec           bool
	rec              envstore.TemplateRecord
}

func (st *templateSweepState) touchEpoch(ctx context.Context) (envstore.TemplateEpoch, error) {
	start := time.Now()
	epCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	ep, err := st.cfg.store.TouchEpoch(epCtx, st.cfg.now())
	cancel()
	if err != nil {
		if callerContextErr(ctx) == nil {
			st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
			slog.WarnContext(ctx, "template GC: updating epoch failed", slog.Any("err", err))
		}
		return envstore.TemplateEpoch{}, err
	}
	if elapsed := time.Since(start); elapsed >= templateGCEpochRefreshInterval {
		err := fmt.Errorf("apiservice: updating template GC epoch took %s (limit %s)", elapsed, templateGCEpochRefreshInterval)
		if callerContextErr(ctx) == nil {
			st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
			slog.WarnContext(ctx, "template GC: updating epoch was too slow", slog.Any("err", err))
		}
		return envstore.TemplateEpoch{}, err
	}
	st.epoch = ep
	st.epochTouchedAt = start
	return ep, nil
}

func (st *templateSweepState) ensureFreshEpoch(ctx context.Context) (envstore.TemplateEpoch, error) {
	if !st.epochTouchedAt.IsZero() && time.Since(st.epochTouchedAt) < templateGCEpochRefreshInterval {
		return st.epoch, nil
	}
	return st.touchEpoch(ctx)
}

// classifyLiveTemplate returns the GC reason, idle threshold, and whether tmpl
// is eligible to be judged against its effective last use at now (TG-D, TG-G).
// A template still baking within cfg.failedIdle (or without a valid create_time)
// is ineligible even when cfg.idle is shorter than cfg.failedIdle (TG-34).
func classifyLiveTemplate(tmpl *ateapipb.ActorTemplate, cfg templateGCConfig, now time.Time) (reason string, threshold time.Duration, eligible bool) {
	golden := tmpl.GetStatus().GetGoldenSnapshotStatus()
	if golden.GetErrorMessage() != "" {
		return telemetry.TemplateGCReasonFailed, cfg.failedIdle, true
	}
	disabled := tmpl.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() == ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED
	if disabled || golden.GetGoldenTag().GetName() != "" {
		return telemetry.TemplateGCReasonIdle, cfg.idle, true
	}
	if templateCreateTimeOlderThan(tmpl, now, cfg.failedIdle) {
		return telemetry.TemplateGCReasonStuck, cfg.failedIdle, true
	}
	return "", 0, false
}

// classifyDeletingTemplate picks the reason label for a template that already
// has delete_time set (TG-41).
func classifyDeletingTemplate(tmpl *ateapipb.ActorTemplate, failedIdle time.Duration, now time.Time) string {
	golden := tmpl.GetStatus().GetGoldenSnapshotStatus()
	if golden.GetErrorMessage() != "" {
		return telemetry.TemplateGCReasonFailed
	}
	disabled := tmpl.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() == ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED
	if !disabled && golden.GetGoldenTag().GetName() == "" && templateCreateTimeOlderThan(tmpl, now, failedIdle) {
		return telemetry.TemplateGCReasonStuck
	}
	return telemetry.TemplateGCReasonIdle
}

func templateCreateTimeOlderThan(tmpl *ateapipb.ActorTemplate, now time.Time, d time.Duration) bool {
	ct := tmpl.GetMetadata().GetCreateTime()
	if ct == nil || !ct.IsValid() {
		return false
	}
	return ct.AsTime().Before(now.Add(-d))
}

func buildUsedAsBase(live map[string]map[string]string) map[string]map[string]bool {
	const suffixLen = 1 + ate.ImageTemplateDigestLen
	out := make(map[string]map[string]bool)
	for space, names := range live {
		for name := range names {
			if len(name) <= suffixLen {
				continue
			}
			cut := len(name) - suffixLen
			if name[cut] != '-' || !isLowerHex(name[cut+1:]) {
				continue
			}
			if out[space] == nil {
				out[space] = make(map[string]bool)
			}
			out[space][name[:cut]] = true
		}
	}
	return out
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		b := s[i]
		if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
			return false
		}
	}
	return true
}

// selectCandidates runs step 1 against the informer in sorted (atespace, name)
// order. It also includes live derived templates carrying a stale gc=deleting
// mark for the same uid, even when young, so step 2 clears the mark (TG-19).
func (st *templateSweepState) selectCandidates(ctx context.Context, idx actorTemplateIndex) ([]templateGCCandidate, []error) {
	now := st.cfg.now()
	var out []templateGCCandidate
	var errs []error
	for _, space := range slices.Sorted(maps.Keys(idx.byKey)) {
		byName := idx.byKey[space]
		for _, name := range slices.Sorted(maps.Keys(byName)) {
			if idx.ambiguous[space][name] {
				continue
			}
			tmpl := byName[name]
			if !ate.IsDerivedTemplate(tmpl) {
				continue
			}
			uid := tmpl.GetMetadata().GetUid()
			rec, found, err := st.cfg.store.Get(space, name)
			if err != nil {
				st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
				slog.WarnContext(ctx, "template GC: skipping template with unreadable cached record",
					slog.String("atespace", space), slog.String("template", name), slog.String("uid", uid), slog.Any("err", err))
				errs = append(errs, err)
				continue
			}
			cand := templateGCCandidate{
				atespace: space,
				name:     name,
				uid:      uid,
				image:    firstContainerImage(tmpl),
				tmpl:     tmpl,
				deleting: templateDeleting(tmpl),
			}
			if cand.deleting {
				if found && rec.UID == uid && isActiveMark(rec, now) {
					continue
				}
				cand.reason = classifyDeletingTemplate(tmpl, st.cfg.failedIdle, now)
				out = append(out, cand)
				continue
			}
			if !found || rec.UID != uid || rec.GC == envstore.TemplateGCFailed {
				continue
			}
			if rec.GC == envstore.TemplateGCDeleting {
				if isMarkStale(rec, now) {
					cand.staleMark = true
					out = append(out, cand)
				}
				continue
			}
			reason, threshold, eligible := classifyLiveTemplate(tmpl, st.cfg, now)
			if !eligible {
				continue
			}
			eff := envstore.EffectiveLastUse(rec.LastUsed, st.epoch.EnabledSince)
			if !eff.Before(now.Add(-threshold)) {
				continue
			}
			cand.reason = reason
			cand.effectiveLastUse = eff
			out = append(out, cand)
		}
	}
	return out, errs
}

// readNextBatch runs step 2 starting at cursor until it collects up to
// templateGCBatchSize candidates, reaches the end, or ctx ends.
func (st *templateSweepState) readNextBatch(ctx context.Context, candidates []templateGCCandidate, cursor int) ([]templateGCCandidate, int, []error) {
	var batch []templateGCCandidate
	var errs []error
	batchEpochFailed := false
	for cursor < len(candidates) && len(batch) < templateGCBatchSize {
		if ctx.Err() != nil {
			break
		}
		c := candidates[cursor]
		cursor++
		listBlocked := !c.deleting && (st.inUseListFailed || st.failedActorSpaces[c.atespace])
		if listBlocked && !c.staleMark {
			continue
		}
		var ep envstore.TemplateEpoch
		if !batchEpochFailed && !listBlocked {
			var epErr error
			ep, epErr = st.ensureFreshEpoch(ctx)
			if epErr != nil {
				errs = append(errs, epErr)
				if callerContextErr(ctx) != nil {
					break
				}
				batchEpochFailed = true
			}
		}
		liveBlocked := !c.deleting && (listBlocked || batchEpochFailed)
		if liveBlocked && !c.staleMark {
			continue
		}

		readCtx, cancelRead := context.WithTimeout(ctx, storeWriteTimeout)
		rec, found, err := st.cfg.store.Read(readCtx, c.atespace, c.name)
		cancelRead()
		if err != nil {
			if callerContextErr(ctx) != nil {
				errs = append(errs, err)
				break
			}
			st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
			slog.WarnContext(ctx, "template GC: reading template record failed; skipping",
				slog.String("atespace", c.atespace), slog.String("template", c.name), slog.String("uid", c.uid), slog.Any("err", err))
			errs = append(errs, err)
			continue
		}

		now := st.cfg.now()
		if c.deleting {
			if found && rec.UID == c.uid {
				if isActiveMark(rec, now) {
					continue
				}
				c.hasRec = true
				c.rec = rec
				c.effectiveLastUse = envstore.EffectiveLastUse(rec.LastUsed, st.epoch.EnabledSince)
			} else {
				// Confirm uid still exists with delete_time set so step 3
				// never overwrites a newer template's record or writes a
				// record for a template that is already gone.
				ok, gerr := st.confirmDeletingUID(ctx, c)
				if gerr != nil {
					errs = append(errs, gerr)
					if callerContextErr(ctx) != nil {
						break
					}
					continue
				}
				if !ok {
					continue
				}
				c.hasRec = found
				c.rec = rec
				c.effectiveLastUse = envstore.EffectiveLastUse(now, st.epoch.EnabledSince)
			}
			c.reason = classifyDeletingTemplate(c.tmpl, st.cfg.failedIdle, now)
			batch = append(batch, c)
			continue
		}

		if !found || rec.UID != c.uid || rec.GC == envstore.TemplateGCFailed {
			continue
		}
		if rec.GC == envstore.TemplateGCDeleting {
			if !isMarkStale(rec, now) {
				continue
			}
			// Clear the stale mark and leave deletion for the next sweep
			// (TG-19, TG-41).
			if cerr := st.clearStaleMark(ctx, c, rec); cerr != nil {
				errs = append(errs, cerr)
				if callerContextErr(ctx) != nil {
					break
				}
			}
			continue
		}
		if liveBlocked {
			continue
		}
		reason, threshold, eligible := classifyLiveTemplate(c.tmpl, st.cfg, now)
		if !eligible {
			continue
		}
		eff := envstore.EffectiveLastUse(rec.LastUsed, ep.EnabledSince)
		if !eff.Before(now.Add(-threshold)) {
			continue
		}
		c.reason = reason
		c.effectiveLastUse = eff
		c.epochAtCheck = ep.EnabledSince
		c.hasRec = true
		c.rec = rec
		batch = append(batch, c)
	}
	return batch, cursor, errs
}

func (st *templateSweepState) confirmDeletingUID(ctx context.Context, c templateGCCandidate) (bool, error) {
	getCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	cur, err := st.s.client.GetActorTemplate(getCtx, c.atespace, c.name)
	cancel()
	if err != nil {
		if isNotFoundErr(err) {
			return false, nil
		}
		if callerContextErr(ctx) == nil {
			st.s.Metrics.CountTemplateGCSweepFailed(sweepFailureStep(err, telemetry.TemplateGCStepList))
			slog.WarnContext(ctx, "template GC: reading deleting template failed; skipping",
				slog.String("atespace", c.atespace), slog.String("template", c.name), slog.String("uid", c.uid), slog.Any("err", err))
		}
		return false, err
	}
	return cur.GetMetadata().GetUid() == c.uid && templateDeleting(cur), nil
}

func (st *templateSweepState) clearStaleMark(ctx context.Context, c templateGCCandidate, rec envstore.TemplateRecord) error {
	// Re-read the template so a delete_time set after step 1 keeps its mark.
	getCtx, cancelGet := context.WithTimeout(ctx, storeWriteTimeout)
	cur, err := st.s.client.GetActorTemplate(getCtx, c.atespace, c.name)
	cancelGet()
	if err != nil {
		if isNotFoundErr(err) {
			return nil
		}
		if callerContextErr(ctx) == nil {
			st.s.Metrics.CountTemplateGCSweepFailed(sweepFailureStep(err, telemetry.TemplateGCStepList))
			slog.WarnContext(ctx, "template GC: reading template before clearing stale mark failed",
				slog.String("atespace", c.atespace), slog.String("template", c.name), slog.String("uid", c.uid), slog.Any("err", err))
		}
		return err
	}
	if cur.GetMetadata().GetUid() != c.uid || templateDeleting(cur) {
		return nil
	}
	next := unmarkedTemplateRecord(rec, rec.LastUsed)
	wctx, cancelWrite := context.WithTimeout(ctx, storeWriteTimeout)
	_, err = st.cfg.store.Update(wctx, next, rec)
	cancelWrite()
	if err == nil || errors.Is(err, envstore.ErrObjectChanged) {
		return nil
	}
	if callerContextErr(ctx) == nil {
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
		slog.WarnContext(ctx, "template GC: clearing stale mark failed",
			slog.String("atespace", c.atespace), slog.String("template", c.name), slog.String("uid", c.uid), slog.Any("err", err))
	}
	return err
}

func (st *templateSweepState) processBatch(ctx context.Context, batch []templateGCCandidate) (int, []error) {
	renewer := newTemplateMarkRenewer(ctx, st.cfg, st.s.Metrics)
	defer renewer.stop()

	var marked []*markedTemplate
	var errs []error

	// Step 3: mark each candidate in the batch gc=deleting.
	for _, c := range batch {
		if ctx.Err() != nil {
			return 0, errs
		}
		markNow := st.cfg.now()
		var next envstore.TemplateRecord
		if c.hasRec && c.rec.UID == c.uid {
			next = envstore.TemplateRecord{
				Atespace:          c.atespace,
				Template:          c.name,
				UID:               c.uid,
				LastUsed:          c.rec.LastUsed,
				GC:                envstore.TemplateGCDeleting,
				GCTime:            markNow,
				DeleteFailures:    c.rec.DeleteFailures,
				LastDeleteFailure: c.rec.LastDeleteFailure,
			}
		} else {
			next = envstore.TemplateRecord{
				Atespace: c.atespace,
				Template: c.name,
				UID:      c.uid,
				LastUsed: markNow,
				GC:       envstore.TemplateGCDeleting,
				GCTime:   markNow,
			}
			c.effectiveLastUse = envstore.EffectiveLastUse(markNow, st.epoch.EnabledSince)
		}
		wctx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
		var stored envstore.TemplateRecord
		var err error
		if c.hasRec {
			stored, err = st.cfg.store.Update(wctx, next, c.rec)
		} else {
			stored, err = st.cfg.store.Create(wctx, next)
		}
		cancel()
		if err != nil {
			if errors.Is(err, envstore.ErrObjectChanged) {
				continue
			}
			if callerContextErr(ctx) != nil {
				return 0, append(errs, err)
			}
			st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
			slog.WarnContext(ctx, "template GC: marking template failed; skipping",
				append(templateGCLogAttrs(c), slog.Any("err", err))...)
			errs = append(errs, err)
			continue
		}
		marked = append(marked, renewer.add(c, stored))
	}
	if len(marked) == 0 {
		return 0, errs
	}

	// Step 4: in-use checks for marked templates without delete_time.
	ready, filterErrs := st.filterUnused(ctx, marked)
	errs = append(errs, filterErrs...)
	if ctx.Err() != nil {
		return 0, errs
	}

	// Steps 5 to 8: lock, dry-run or pre-delete renew + delete, remove record.
	deleted := 0
	for _, m := range ready {
		if ctx.Err() != nil {
			break
		}
		done, err := st.finishCandidate(ctx, m)
		if done {
			deleted++
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	return deleted, errs
}

func (st *templateSweepState) filterUnused(ctx context.Context, marked []*markedTemplate) ([]*markedTemplate, []error) {
	liveSpaces := make(map[string]bool)
	for _, m := range marked {
		if !m.cand.deleting {
			liveSpaces[m.cand.atespace] = true
		}
	}
	if len(liveSpaces) == 0 {
		return marked, nil
	}

	var errs []error
	// List templates again after marking so a child derived from a marked
	// template after step 1 (for example during an earlier batch of a slow
	// sweep) keeps it: a derivation that refreshed last_used before the mark
	// made step 2 or step 3 drop the template, and one after the mark waits on
	// it, so any child that exists is in this list (TG-27).
	tmplCtx, cancelTmpl := context.WithTimeout(ctx, templateGCListTimeout)
	templates, err := st.s.client.ListAllActorTemplates(tmplCtx)
	cancelTmpl()
	if err != nil {
		if callerContextErr(ctx) != nil {
			return nil, []error{err}
		}
		return st.failInUseList(ctx, marked, "template GC: listing templates after marking failed; keeping live templates", err, errs)
	}
	tmplIdx := indexActorTemplates(templates)
	if tmplIdx.incomplete {
		return st.failInUseList(ctx, marked, "template GC: template list after marking had incomplete metadata; keeping live templates", errors.Join(tmplIdx.errs...), errs)
	}
	usedAsBase := buildUsedAsBase(tmplIdx.live)

	// Run ListTags across all atespaces before ListActors so an actor started
	// from a tag cannot slip past if the tag is deleted before the tag list
	// (TG-D, TG-26).
	tagCtx, cancelTags := context.WithTimeout(ctx, templateGCListTimeout)
	tags, err := st.s.client.ListAllTags(tagCtx)
	cancelTags()
	if err != nil {
		if callerContextErr(ctx) != nil {
			return nil, []error{err}
		}
		return st.failInUseList(ctx, marked, "template GC: listing tags failed; keeping live templates", err, errs)
	}

	actorsBySpace := make(map[string][]*ateapipb.Actor, len(liveSpaces))
	epochRefreshFailed := false
	for _, space := range slices.Sorted(maps.Keys(liveSpaces)) {
		if !epochRefreshFailed {
			if _, epErr := st.ensureFreshEpoch(ctx); epErr != nil {
				if callerContextErr(ctx) != nil {
					return nil, append(errs, epErr)
				}
				epochRefreshFailed = true
				errs = append(errs, epErr)
			}
		}
		actorCtx, cancelActors := context.WithTimeout(ctx, templateGCListTimeout)
		actors, err := st.s.client.List(actorCtx, space)
		cancelActors()
		if err != nil {
			if callerContextErr(ctx) != nil {
				return nil, append(errs, err)
			}
			st.failedActorSpaces[space] = true
			st.s.Metrics.CountTemplateGCSweepFailed(sweepFailureStep(err, telemetry.TemplateGCStepList))
			slog.WarnContext(ctx, "template GC: listing actors failed; keeping live templates in atespace",
				slog.String("atespace", space), slog.Any("err", err))
			errs = append(errs, err)
			continue
		}
		actorsBySpace[space] = actors
	}

	var ready []*markedTemplate
	hasLive := false
	for _, m := range marked {
		if ctx.Err() != nil {
			return nil, errs
		}
		c := m.cand
		if c.deleting {
			ready = append(ready, m)
			continue
		}
		if st.failedActorSpaces[c.atespace] {
			if cerr := st.clearMark(ctx, m, false); cerr != nil {
				errs = append(errs, cerr)
			}
			continue
		}
		if templateInUse(c, usedAsBase, tags, actorsBySpace[c.atespace]) {
			if cerr := st.clearMark(ctx, m, true); cerr != nil {
				errs = append(errs, cerr)
			}
			continue
		}
		if !m.isDropped() {
			hasLive = true
		}
		ready = append(ready, m)
	}
	if !hasLive {
		return ready, errs
	}

	// Re-list tags after ListActors to catch a tag created from a source actor
	// deleted between the first ListTags and ListActors (such as
	// ForkEnvironment paired with DeleteEnvironment). Substrate v1.1.0
	// serializes TagActorSnapshot (workflow_tag.go:60,428) and DeleteActor
	// (workflow_delete.go:37) on the actor lease, so a tag whose source
	// vanished before ListActors is already committed with actor_template_uid
	// before this call starts (TG-D, TG-26).
	if !epochRefreshFailed {
		if _, epErr := st.ensureFreshEpoch(ctx); epErr != nil {
			if callerContextErr(ctx) != nil {
				return nil, append(errs, epErr)
			}
			errs = append(errs, epErr)
		}
	}
	tagCtx2, cancelTags2 := context.WithTimeout(ctx, templateGCListTimeout)
	tags2, err := st.s.client.ListAllTags(tagCtx2)
	cancelTags2()
	if err != nil {
		if callerContextErr(ctx) != nil {
			return nil, append(errs, err)
		}
		return st.failInUseList(ctx, ready, "template GC: listing tags after actors failed; keeping live templates", err, errs)
	}

	final := ready[:0]
	for _, m := range ready {
		if ctx.Err() != nil {
			return nil, errs
		}
		c := m.cand
		if c.deleting {
			final = append(final, m)
			continue
		}
		if anyTagUsesTemplate(tags2, c.atespace, c.uid) {
			if cerr := st.clearMark(ctx, m, true); cerr != nil {
				errs = append(errs, cerr)
			}
			continue
		}
		final = append(final, m)
	}
	return final, errs
}

func (st *templateSweepState) failInUseList(ctx context.Context, candidates []*markedTemplate, msg string, listErr error, errs []error) ([]*markedTemplate, []error) {
	st.inUseListFailed = true
	st.s.Metrics.CountTemplateGCSweepFailed(sweepFailureStep(listErr, telemetry.TemplateGCStepList))
	slog.WarnContext(ctx, msg, slog.Any("err", listErr))
	errs = append(errs, listErr)
	var ready []*markedTemplate
	for _, m := range candidates {
		if m.cand.deleting {
			ready = append(ready, m)
			continue
		}
		if cerr := st.clearMark(ctx, m, false); cerr != nil {
			errs = append(errs, cerr)
		}
	}
	return ready, errs
}

func templateInUse(c templateGCCandidate, usedAsBase map[string]map[string]bool, tags []*ateapipb.Tag, actors []*ateapipb.Actor) bool {
	if usedAsBase[c.atespace][c.name] {
		return true
	}
	if anyTagUsesTemplate(tags, c.atespace, c.uid) {
		return true
	}
	for _, actor := range actors {
		if actorUsesTemplate(actor, c.atespace, c.name, c.uid) {
			return true
		}
	}
	return false
}

func anyTagUsesTemplate(tags []*ateapipb.Tag, atespace, uid string) bool {
	for _, tag := range tags {
		if tagUsesTemplate(tag, atespace, uid) {
			return true
		}
	}
	return false
}

func actorUsesTemplate(a *ateapipb.Actor, atespace, name, uid string) bool {
	ref := a.GetActorTemplate()
	if ref.GetName() != name || (ref.GetAtespace() != "" && ref.GetAtespace() != atespace) {
		return false
	}
	md := a.GetMetadata()
	// Only the golden actor (named after the template uid in the template's
	// atespace) is excluded; every other actor counts in any state (TG-25).
	if md.GetName() == uid && (md.GetAtespace() == "" || md.GetAtespace() == atespace) {
		return false
	}
	return true
}

func tagUsesTemplate(tag *ateapipb.Tag, atespace, uid string) bool {
	if tag.GetStatus().GetActorTemplateUid() != uid {
		return false
	}
	md := tag.GetMetadata()
	// Only the golden tag (named after the template uid in the template's
	// atespace) is excluded (TG-26). A tag with the same name in another
	// atespace keeps the template.
	if md.GetName() == uid && md.GetAtespace() == atespace {
		return false
	}
	return true
}

func (st *templateSweepState) finishCandidate(ctx context.Context, m *markedTemplate) (bool, error) {
	if m.isDropped() {
		m.cancelRenew()
		return false, nil
	}
	c := m.cand

	// Step 5: take the per-template write lock with a bounded TryLock (TG-21).
	lock := st.s.imageTemplates.get(c.atespace, c.name)
	locked, err := lock.wlock(ctx, time.Now().Add(templateGCLockTimeout))
	if err != nil {
		m.stopKeepMark()
		return false, err
	}
	if !locked {
		slog.WarnContext(ctx, "template GC: timed out waiting for template lock; clearing mark",
			append(templateGCLogAttrs(c), slog.Duration("timeout", templateGCLockTimeout))...)
		return false, st.clearMark(ctx, m, false)
	}

	// Keep the epoch fresh before step 6 and step 7 so a slow sweep never
	// reports or deletes a live template after another replica reset
	// enabled_since (TG-14, TG-16, TG-30).
	var extraErr error
	ep, epErr := st.ensureFreshEpoch(ctx)
	if epErr != nil {
		if callerContextErr(ctx) != nil {
			lock.mu.Unlock()
			m.stopKeepMark()
			return false, epErr
		}
		if !c.deleting {
			lock.mu.Unlock()
			return false, errors.Join(epErr, st.clearMark(ctx, m, false))
		}
		extraErr = epErr
	} else if !c.deleting && ep.EnabledSince.After(c.epochAtCheck) {
		lock.mu.Unlock()
		slog.InfoContext(ctx, "template GC: epoch reset during sweep; clearing mark",
			append(templateGCLogAttrs(c), slog.Time("enabled_since", ep.EnabledSince.UTC()))...)
		return false, st.clearMark(ctx, m, false)
	}

	// Step 6: dry run releases the lock, clears the mark, logs, and counts.
	if st.cfg.dryRun {
		lock.mu.Unlock()
		cleared, cerr := st.clearMarkResult(ctx, m, false)
		if cleared {
			slog.InfoContext(ctx, "template GC: would delete derived template (dry run)", templateGCLogAttrs(c)...)
			st.s.Metrics.CountTemplateGCDeleted(c.atespace, c.reason, true)
		}
		return false, errors.Join(extraErr, cerr)
	}

	// Step 7: refresh gc_time on the current resource version right before
	// DeleteActorTemplate (TG-40).
	outcome, writeStart, rerr := m.preDeleteRenew(ctx, st.cfg)
	if outcome == preDeleteConflict {
		lock.mu.Unlock()
		m.cancelRenew()
		return false, extraErr
	}
	delStart := time.Now()
	if outcome == preDeleteOK && delStart.Sub(writeStart) >= templateMarkRenewInterval {
		m.stopped.Store(true)
		outcome = preDeleteSlow
		rerr = fmt.Errorf("apiservice: pre-delete mark update for %s/%s aged %s before delete (limit %s)",
			c.atespace, c.name, delStart.Sub(writeStart), templateMarkRenewInterval)
	}
	if outcome == preDeleteOK && !c.deleting && delStart.Sub(st.epochTouchedAt) >= templateGCEpochMaxAgeBeforeDelete {
		m.stopped.Store(true)
		outcome = preDeleteSlow
		rerr = fmt.Errorf("apiservice: epoch heartbeat aged %s before deleting %s/%s (limit %s)",
			delStart.Sub(st.epochTouchedAt), c.atespace, c.name, templateGCEpochMaxAgeBeforeDelete)
	}
	if outcome != preDeleteOK {
		lock.mu.Unlock()
		if callerContextErr(ctx) != nil {
			m.stopKeepMark()
			return false, errors.Join(extraErr, rerr)
		}
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
		slog.WarnContext(ctx, "template GC: pre-delete mark update failed; skipping delete",
			append(templateGCLogAttrs(c), slog.Any("err", rerr))...)
		return false, errors.Join(extraErr, rerr, st.clearMark(ctx, m, false))
	}

	delDeadline := delStart.Add(templateGCDeleteTimeout)
	parentDL, hasParentDL := ctx.Deadline()
	fullDeleteBudget := !hasParentDL || parentDL.After(delDeadline)
	delCtx, cancelDel := context.WithDeadline(ctx, delDeadline)
	delErr := st.s.client.DeleteActorTemplate(delCtx, c.atespace, c.name, c.uid)
	delCtxErr := delCtx.Err()
	cancelDel()
	lock.mu.Unlock()

	if delErr == nil {
		slog.InfoContext(ctx, "template GC: deleted derived template", templateGCLogAttrs(c)...)
		st.s.Metrics.CountTemplateGCDeleted(c.atespace, c.reason, false)
		return true, errors.Join(extraErr, st.deleteRecord(ctx, m))
	}
	if isNotFoundErr(delErr) {
		return false, errors.Join(extraErr, st.deleteRecord(ctx, m))
	}
	if cerr := callerContextErr(ctx); cerr != nil {
		m.stopKeepMark()
		return false, errors.Join(extraErr, cerr)
	}

	code := grpcStatus(delErr).Code()
	if code == codes.Aborted {
		return false, errors.Join(extraErr, st.handleAbortedDelete(ctx, m, delErr))
	}

	// Under fullDeleteBudget, count any DeadlineExceeded so a server-side
	// grpc-timeout arriving slightly ahead of the client timer still counts.
	deadlineHit := deadlineEndedCall(delErr, toGRPCError(delErr), delCtxErr, delDeadline) ||
		code == codes.DeadlineExceeded || errors.Is(delErr, context.DeadlineExceeded)
	if deadlineHit && !fullDeleteBudget {
		// An earlier or equal parent deadline cut the call short before the
		// full 60 s budget elapsed; leave it uncounted and clear the mark if
		// ctx is still live (clearMark keeps it once ctx ends).
		clearErr := st.clearMark(ctx, m, false)
		return false, errors.Join(extraErr, delErr, clearErr)
	}
	if code == codes.FailedPrecondition || deadlineHit {
		return false, errors.Join(extraErr, st.recordDeleteRefusal(ctx, m, delErr, deadlineHit))
	}

	st.s.Metrics.CountTemplateGCSweepFailed(sweepFailureStep(delErr, telemetry.TemplateGCStepDelete))
	slog.WarnContext(ctx, "template GC: deleting derived template failed; clearing mark",
		append(templateGCLogAttrs(c), slog.Any("err", delErr))...)
	clearErr := st.clearMark(ctx, m, false)
	return false, errors.Join(extraErr, fmt.Errorf("apiservice: deleting template %s/%s: %w", c.atespace, c.name, delErr), clearErr)
}

func (st *templateSweepState) handleAbortedDelete(ctx context.Context, m *markedTemplate, delErr error) error {
	// Every branch below stops renewal; prevent a new 30 s tick from starting
	// while GetActorTemplate runs, while letting an in-flight renewal finish
	// so stopAndTake gets its committed ResourceVersion on other-uid/NotFound.
	m.stopped.Store(true)
	c := m.cand
	getCtx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	cur, gerr := st.s.client.GetActorTemplate(getCtx, c.atespace, c.name)
	cancel()
	if gerr != nil {
		if isNotFoundErr(gerr) {
			return st.deleteRecord(ctx, m)
		}
		if cerr := callerContextErr(ctx); cerr != nil {
			m.stopKeepMark()
			return cerr
		}
		st.s.Metrics.CountTemplateGCSweepFailed(sweepFailureStep(gerr, telemetry.TemplateGCStepDelete))
		slog.WarnContext(ctx, "template GC: reading template after Aborted delete failed; clearing mark",
			append(templateGCLogAttrs(c), slog.Any("err", gerr))...)
		return errors.Join(gerr, st.clearMark(ctx, m, false))
	}

	curUID := cur.GetMetadata().GetUid()
	if curUID == "" {
		// Keep the mark (without renewing) because a missing uid cannot prove
		// the template was replaced; it goes stale after 2 minutes.
		m.stopKeepMark()
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepDelete)
		err := fmt.Errorf("apiservice: template %s/%s read after Aborted has no uid", c.atespace, c.name)
		slog.WarnContext(ctx, "template GC: template read after Aborted has no uid; keeping mark",
			append(templateGCLogAttrs(c), slog.Any("err", err))...)
		return err
	}
	if curUID == c.uid {
		// Stop renewing at once so the mark goes stale for the next sweep (TG-19, TG-31).
		m.stopKeepMark()
		slog.InfoContext(ctx, "template GC: delete aborted on same uid; keeping mark for next sweep",
			append(templateGCLogAttrs(c), slog.Any("err", delErr))...)
		return nil
	}

	rec, ok := m.stopAndTake()
	if !ok {
		return nil
	}
	next := envstore.TemplateRecord{
		Atespace: c.atespace,
		Template: c.name,
		UID:      curUID,
		LastUsed: st.cfg.now(),
	}
	wctx, cancelWrite := context.WithTimeout(ctx, storeWriteTimeout)
	_, err := st.cfg.store.Update(wctx, next, rec)
	cancelWrite()
	if err == nil || errors.Is(err, envstore.ErrObjectChanged) {
		return nil
	}
	if callerContextErr(ctx) == nil {
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
		slog.WarnContext(ctx, "template GC: refreshing record after Aborted delete failed",
			append(templateGCLogAttrs(c), slog.String("new_uid", curUID), slog.Any("err", err))...)
	}
	return err
}

func (st *templateSweepState) recordDeleteRefusal(ctx context.Context, m *markedTemplate, delErr error, timedOut bool) error {
	c := m.cand
	if timedOut {
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepDelete)
	}
	rec, ok := m.stopAndTake()
	if !ok {
		return nil
	}
	now := st.cfg.now()
	if rec.DeleteFailures > 0 && !rec.LastDeleteFailure.IsZero() && now.Sub(rec.LastDeleteFailure) < templateGCDeleteTryInterval {
		next := unmarkedTemplateRecord(rec, rec.LastUsed)
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
		_, err := st.cfg.store.Update(wctx, next, rec)
		cancel()
		if err == nil || errors.Is(err, envstore.ErrObjectChanged) {
			slog.WarnContext(ctx, "template GC: derived template delete refused within dedup window; will retry",
				append(templateGCLogAttrs(c), slog.Int("delete_failures", rec.DeleteFailures), slog.Any("err", delErr))...)
			return nil
		}
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
		slog.WarnContext(ctx, "template GC: clearing mark after deduplicated delete refusal failed",
			append(templateGCLogAttrs(c), slog.Any("delete_err", delErr), slog.Any("err", err))...)
		return fmt.Errorf("apiservice: clearing mark after deduplicated delete refusal of %s/%s: %w", c.atespace, c.name, err)
	}

	next := envstore.TemplateRecord{
		Atespace:          c.atespace,
		Template:          c.name,
		UID:               c.uid,
		LastUsed:          rec.LastUsed,
		DeleteFailures:    rec.DeleteFailures + 1,
		LastDeleteFailure: now,
	}
	gaveUp := next.DeleteFailures >= templateGCDeleteTries
	if gaveUp {
		next.GC = envstore.TemplateGCFailed
		next.GCTime = now
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	_, err := st.cfg.store.Update(wctx, next, rec)
	cancel()
	if err != nil {
		if errors.Is(err, envstore.ErrObjectChanged) {
			return nil
		}
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
		slog.WarnContext(ctx, "template GC: recording delete refusal failed",
			append(templateGCLogAttrs(c), slog.Any("delete_err", delErr), slog.Any("err", err))...)
		return fmt.Errorf("apiservice: delete of template %s/%s failed (%w), and the try was not counted: %w", c.atespace, c.name, delErr, err)
	}
	if gaveUp {
		slog.ErrorContext(ctx, "template GC: stopping deletes for derived template after repeated failures",
			append(templateGCLogAttrs(c),
				slog.Int("delete_failures", next.DeleteFailures),
				slog.String("record", envstore.TemplateObjectName(c.atespace, c.name)),
				slog.Any("err", delErr))...)
		st.s.Metrics.CountTemplateGCDeleteFailed(c.atespace)
		return nil
	}
	slog.WarnContext(ctx, "template GC: derived template delete refused; will retry",
		append(templateGCLogAttrs(c),
			slog.Int("delete_failures", next.DeleteFailures),
			slog.Int("max_tries", templateGCDeleteTries),
			slog.Any("err", delErr))...)
	return fmt.Errorf("apiservice: delete of template %s/%s refused (try %d of %d): %w",
		c.atespace, c.name, next.DeleteFailures, templateGCDeleteTries, delErr)
}

func (st *templateSweepState) clearMark(ctx context.Context, m *markedTemplate, bumpLastUsed bool) error {
	_, err := st.clearMarkResult(ctx, m, bumpLastUsed)
	return err
}

func (st *templateSweepState) clearMarkResult(ctx context.Context, m *markedTemplate, bumpLastUsed bool) (bool, error) {
	if callerContextErr(ctx) != nil {
		m.stopKeepMark()
		return false, nil
	}
	rec, ok := m.stopAndTake()
	if !ok {
		return false, nil
	}
	lastUsed := rec.LastUsed
	if bumpLastUsed {
		lastUsed = st.cfg.now()
	}
	next := unmarkedTemplateRecord(rec, lastUsed)
	wctx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	_, err := st.cfg.store.Update(wctx, next, rec)
	cancel()
	if err == nil {
		return true, nil
	}
	if errors.Is(err, envstore.ErrObjectChanged) {
		return false, nil
	}
	if callerContextErr(ctx) == nil {
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
		slog.WarnContext(ctx, "template GC: clearing mark failed",
			append(templateGCLogAttrs(m.cand), slog.Any("err", err))...)
	}
	return false, err
}

func (st *templateSweepState) deleteRecord(ctx context.Context, m *markedTemplate) error {
	rec, ok := m.stopAndTake()
	if !ok {
		return nil
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeWriteTimeout)
	err := st.cfg.store.Delete(dctx, rec)
	cancel()
	if err != nil {
		st.s.Metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
		slog.WarnContext(ctx, "template GC: deleting template record failed",
			append(templateGCLogAttrs(m.cand), slog.Any("err", err))...)
	}
	return err
}

func unmarkedTemplateRecord(rec envstore.TemplateRecord, lastUsed time.Time) envstore.TemplateRecord {
	return envstore.TemplateRecord{
		Atespace:          rec.Atespace,
		Template:          rec.Template,
		UID:               rec.UID,
		LastUsed:          lastUsed,
		DeleteFailures:    rec.DeleteFailures,
		LastDeleteFailure: rec.LastDeleteFailure,
	}
}

func templateGCLogAttrs(c templateGCCandidate) []any {
	attrs := []any{
		slog.String("atespace", c.atespace),
		slog.String("template", c.name),
		slog.String("uid", c.uid),
		slog.String("image", truncateUTF8(c.image, maxLoggedImageBytes)),
		slog.Time("effective_last_use", c.effectiveLastUse.UTC()),
		slog.String("reason", c.reason),
	}
	if len(c.image) > maxLoggedImageBytes {
		attrs = append(attrs, slog.Bool("image_truncated", true))
	}
	return attrs
}

func isNotFoundErr(err error) bool {
	return errors.Is(err, ate.ErrNotFound) || grpcStatus(err).Code() == codes.NotFound
}

func sweepFailureStep(err error, fallback string) string {
	if grpcStatus(err).Code() == codes.PermissionDenied {
		return telemetry.TemplateGCStepPermission
	}
	return fallback
}

type preDeleteOutcome int

const (
	preDeleteOK preDeleteOutcome = iota
	preDeleteConflict
	preDeleteError
	preDeleteSlow
)

// markedTemplate coordinates a batch's 30 s background gc_time renewal with the
// sweep's own pre-delete update, mark clear, and record delete so two writes
// from the same sweep never race on ResourceVersion. It uses a 1-slot channel
// semaphore so callers never hold a sync.Mutex across a Kubernetes API call and
// preDeleteRenew can abort while waiting if ctx ends.
type markedTemplate struct {
	cand        templateGCCandidate
	renewCtx    context.Context
	cancelRenew context.CancelFunc
	stopped     atomic.Bool
	dropped     atomic.Bool

	sem    chan struct{} // capacity 1; guards rec and active
	rec    envstore.TemplateRecord
	active bool
}

func (m *markedTemplate) isDropped() bool {
	return m.dropped.Load()
}

// stopAndTake halts future renewals, waits for any in-flight renewal to finish
// so the caller gets its committed ResourceVersion, and returns the latest
// record. It returns ok=false when the entry was already stopped or dropped by
// a conflict.
func (m *markedTemplate) stopAndTake() (envstore.TemplateRecord, bool) {
	m.stopped.Store(true)
	m.sem <- struct{}{}
	rec := m.rec
	ok := m.active && !m.dropped.Load()
	m.active = false
	<-m.sem
	m.cancelRenew()
	return rec, ok
}

// stopKeepMark cancels any in-flight renewal at once and stops future renewals
// while leaving the record's gc=deleting mark in the store.
func (m *markedTemplate) stopKeepMark() {
	m.stopped.Store(true)
	m.cancelRenew()
	m.sem <- struct{}{}
	m.active = false
	<-m.sem
}

func (m *markedTemplate) preDeleteRenew(ctx context.Context, cfg templateGCConfig) (preDeleteOutcome, time.Time, error) {
	select {
	case m.sem <- struct{}{}:
	case <-ctx.Done():
		return preDeleteError, time.Time{}, ctx.Err()
	}
	defer func() { <-m.sem }()
	if !m.active || m.dropped.Load() {
		m.stopped.Store(true)
		return preDeleteConflict, time.Time{}, nil
	}
	writeStart := time.Now()
	gcTime := cfg.now()
	next := m.rec
	next.GC = envstore.TemplateGCDeleting
	next.GCTime = gcTime
	wctx, cancel := context.WithTimeout(ctx, storeWriteTimeout)
	updated, err := cfg.store.Update(wctx, next, m.rec)
	cancel()
	if err != nil {
		m.stopped.Store(true)
		if errors.Is(err, envstore.ErrObjectChanged) {
			m.active = false
			m.dropped.Store(true)
			return preDeleteConflict, time.Time{}, nil
		}
		return preDeleteError, time.Time{}, err
	}
	m.rec = updated
	if elapsed := time.Since(writeStart); elapsed >= templateMarkRenewInterval {
		m.stopped.Store(true)
		return preDeleteSlow, writeStart, fmt.Errorf("apiservice: pre-delete mark update for %s/%s took %s (limit %s)",
			m.cand.atespace, m.cand.name, elapsed, templateMarkRenewInterval)
	}
	return preDeleteOK, writeStart, nil
}

func (m *markedTemplate) renewOnce(cfg templateGCConfig, metrics *telemetry.Metrics) {
	if m.stopped.Load() {
		return
	}
	select {
	case m.sem <- struct{}{}:
	default:
		return
	}
	defer func() { <-m.sem }()
	if !m.active || m.dropped.Load() || m.stopped.Load() || m.renewCtx.Err() != nil {
		return
	}
	next := m.rec
	next.GC = envstore.TemplateGCDeleting
	next.GCTime = cfg.now()
	wctx, cancel := context.WithTimeout(m.renewCtx, storeWriteTimeout)
	updated, err := cfg.store.Update(wctx, next, m.rec)
	cancel()
	if err != nil {
		if errors.Is(err, envstore.ErrObjectChanged) {
			m.active = false
			m.dropped.Store(true)
			m.stopped.Store(true)
			return
		}
		if m.renewCtx.Err() == nil {
			metrics.CountTemplateGCSweepFailed(telemetry.TemplateGCStepStore)
			slog.WarnContext(m.renewCtx, "template GC: renewing mark failed",
				append(templateGCLogAttrs(m.cand), slog.Any("err", err))...)
		}
		return
	}
	m.rec = updated
}

type templateMarkRenewer struct {
	ctx     context.Context
	cancel  context.CancelFunc
	cfg     templateGCConfig
	metrics *telemetry.Metrics

	mu      sync.Mutex
	entries []*markedTemplate
	done    chan struct{}
}

func newTemplateMarkRenewer(parent context.Context, cfg templateGCConfig, metrics *telemetry.Metrics) *templateMarkRenewer {
	ctx, cancel := context.WithCancel(parent)
	return &templateMarkRenewer{
		ctx:     ctx,
		cancel:  cancel,
		cfg:     cfg,
		metrics: metrics,
	}
}

func (r *templateMarkRenewer) add(c templateGCCandidate, rec envstore.TemplateRecord) *markedTemplate {
	renewCtx, cancelRenew := context.WithCancel(r.ctx)
	m := &markedTemplate{
		cand:        c,
		renewCtx:    renewCtx,
		cancelRenew: cancelRenew,
		sem:         make(chan struct{}, 1),
		rec:         rec,
		active:      true,
	}
	r.mu.Lock()
	r.entries = append(r.entries, m)
	if r.done == nil {
		r.done = make(chan struct{})
		go r.loop(r.done)
	}
	r.mu.Unlock()
	return m
}

func (r *templateMarkRenewer) loop(done chan struct{}) {
	defer close(done)
	var active sync.WaitGroup
	defer active.Wait()

	ticker := time.NewTicker(templateMarkRenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			if r.ctx.Err() != nil {
				return
			}
			r.mu.Lock()
			snapshot := make([]*markedTemplate, 0, len(r.entries))
			for _, m := range r.entries {
				if !m.stopped.Load() {
					snapshot = append(snapshot, m)
				}
			}
			r.mu.Unlock()
			for _, m := range snapshot {
				active.Add(1)
				go func() {
					defer active.Done()
					m.renewOnce(r.cfg, r.metrics)
				}()
			}
		}
	}
}

func (r *templateMarkRenewer) stop() {
	r.cancel()
	r.mu.Lock()
	done := r.done
	r.mu.Unlock()
	if done != nil {
		<-done
	}
}
