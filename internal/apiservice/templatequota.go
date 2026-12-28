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
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// derivedTemplateCountTTL is how long one ListActorTemplates count stays
	// cached per atespace (TG-2).
	derivedTemplateCountTTL = 10 * time.Second
	// derivedTemplateListTimeout bounds one shared ListActorTemplates refresh
	// so a caller without a deadline cannot pin a stuck refresh for an atespace.
	derivedTemplateListTimeout = 30 * time.Second
	// maxTemplateCountEntries bounds the cached atespaces in one
	// templateCountCache.
	maxTemplateCountEntries = 1024
	// maxInflightTemplateCreates bounds the local creates recorded per
	// atespace while a ListActorTemplates call is in flight.
	maxInflightTemplateCreates = 4096
	// maxLoggedImageBytes caps the caller-supplied rootfs_image logged on a
	// quota refusal. It matches Substrate's Container.image maxLength=512 so
	// every valid image logs intact.
	maxLoggedImageBytes = 512
)

type seenTemplate struct {
	live bool
	uid  string
}

type templateCountEntry struct {
	count       int
	expiresAt   time.Time
	seq         uint64                  // start sequence of the list that produced count
	seenPending map[string]seenTemplate // pending local creates already seen by this list
}

type createdTemplate struct {
	seq  uint64
	name string
	uid  string
}

type templateCountRefresh struct {
	seq       uint64
	startedAt time.Time
	done      chan struct{}
	cancel    context.CancelFunc

	// Guarded by templateCountCache.mu.
	waiters  int
	finished bool

	// Immutable once done is closed.
	count    int
	err      error
	panicked bool
	panicVal any
}

type templateCountFlight struct {
	shared      *templateCountRefresh
	active      map[uint64]struct{}
	created     []createdTemplate // ascending seq; live entries are created[head:]
	head        int
	overflowSeq uint64 // latest seq evicted past maxInflightTemplateCreates
	invalidSeq  uint64 // latest seq of an invalidate call
}

// appendCreated appends ct and evicts the oldest entry when at capacity, so a
// stuck earlier list cannot drop creates belonging to a later refresh.
func (f *templateCountFlight) appendCreated(ct createdTemplate) {
	if len(f.created)-f.head >= maxInflightTemplateCreates {
		f.overflowSeq = f.created[f.head].seq
		f.created[f.head] = createdTemplate{}
		f.head++
		if f.head >= maxInflightTemplateCreates {
			n := copy(f.created, f.created[f.head:])
			clear(f.created[n:])
			f.created = f.created[:n]
			f.head = 0
		}
	}
	f.created = append(f.created, ct)
}

// templateCountCache caches the count of derived ActorTemplates without
// delete_time per atespace for derivedTemplateCountTTL. The zero value is
// ready to use.
//
// Callers never hold mu across ListActorTemplates. Concurrent misses on one
// atespace share one refresh that cancels when its last waiter leaves or after
// derivedTemplateListTimeout. Each refresh gets a monotonic start sequence so
// an earlier-started list cannot overwrite a later-started refresh. Local
// creates tracked via beginCreate and finishCreate merge into in-flight lists
// that omitted them and skip incrementing a cached list that already saw them,
// so overlapping lists and creates neither drop nor double-count a create.
type templateCountCache struct {
	mu       sync.Mutex
	nextSeq  uint64
	entries  map[string]*templateCountEntry
	inflight map[string]*templateCountFlight
	pending  map[string]map[string]int // atespace -> template name -> active creates
}

// get returns the fresh cached count for atespace, or joins or starts a shared
// ListActorTemplates refresh on a miss.
func (c *templateCountCache) get(
	ctx context.Context,
	atespace string,
	list func(context.Context, string) ([]*ateapipb.ActorTemplate, error),
) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, status.FromContextError(err).Err()
	}

	c.mu.Lock()
	now := time.Now()
	if e, ok := c.entries[atespace]; ok {
		if now.Before(e.expiresAt) {
			count := e.count
			c.mu.Unlock()
			return count, nil
		}
		delete(c.entries, atespace)
	}
	if f := c.inflight[atespace]; f != nil && f.shared != nil {
		r := f.shared
		r.waiters++
		c.mu.Unlock()
		return c.waitRefresh(ctx, atespace, r)
	}

	seq, f := c.beginFlightLocked(atespace)
	listCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), derivedTemplateListTimeout)
	r := &templateCountRefresh{
		seq:       seq,
		startedAt: now,
		done:      make(chan struct{}),
		cancel:    cancel,
		waiters:   1,
	}
	f.shared = r
	c.mu.Unlock()

	go c.runRefresh(listCtx, atespace, r, list)
	return c.waitRefresh(ctx, atespace, r)
}

func (c *templateCountCache) runRefresh(
	ctx context.Context,
	atespace string,
	r *templateCountRefresh,
	list func(context.Context, string) ([]*ateapipb.ActorTemplate, error),
) {
	var (
		count  int
		err    error
		stored bool
	)
	defer func() {
		repanic := false
		if p := recover(); p != nil {
			r.panicked = true
			r.panicVal = p
		}
		if !stored {
			if err == nil && !r.panicked {
				err = status.Error(codes.Internal, "template count refresh exited without a result")
			}
			c.mu.Lock()
			c.detachSharedLocked(atespace, r)
			c.endFlightLocked(atespace, r.seq)
			r.finished = true
			repanic = r.panicked && r.waiters == 0
			c.mu.Unlock()
		}
		r.count = count
		r.err = err
		close(r.done)
		r.cancel()
		if repanic {
			panic(r.panicVal)
		}
	}()

	templates, listErr := list(ctx, atespace)
	if listErr != nil {
		err = toGRPCError(listErr)
		return
	}
	counted := countDerivedTemplates(templates)
	c.mu.Lock()
	c.detachSharedLocked(atespace, r)
	count = c.storeLocked(atespace, r.seq, r.startedAt, counted, templates)
	r.finished = true
	c.mu.Unlock()
	stored = true
}

func (c *templateCountCache) waitRefresh(ctx context.Context, atespace string, r *templateCountRefresh) (int, error) {
	select {
	case <-r.done:
		c.mu.Lock()
		r.waiters--
		c.mu.Unlock()
		if r.panicked {
			panic(r.panicVal)
		}
		return r.count, r.err
	case <-ctx.Done():
		// Detach under c.mu before canceling so a later caller never joins a
		// canceled refresh.
		c.mu.Lock()
		r.waiters--
		cancelNow := r.waiters == 0 && !r.finished
		if cancelNow {
			c.detachSharedLocked(atespace, r)
		}
		c.mu.Unlock()
		if cancelNow {
			r.cancel()
		}
		return 0, status.FromContextError(ctx.Err()).Err()
	}
}

func (c *templateCountCache) beginFlightLocked(atespace string) (uint64, *templateCountFlight) {
	c.nextSeq++
	seq := c.nextSeq
	if c.inflight == nil {
		c.inflight = make(map[string]*templateCountFlight)
	}
	f, ok := c.inflight[atespace]
	if !ok {
		f = &templateCountFlight{active: make(map[uint64]struct{})}
		c.inflight[atespace] = f
	}
	f.active[seq] = struct{}{}
	return seq, f
}

func (c *templateCountCache) detachSharedLocked(atespace string, r *templateCountRefresh) {
	if f := c.inflight[atespace]; f != nil && f.shared == r {
		f.shared = nil
	}
}

// storeLocked finishes an in-flight list with its counted derived templates and
// the full listed slice, and returns the count callers should enforce.
func (c *templateCountCache) storeLocked(atespace string, seq uint64, startedAt time.Time, count int, templates []*ateapipb.ActorTemplate) int {
	now := time.Now()
	created, overflowed, invalidated := c.endFlightLocked(atespace, seq)

	e, ok := c.entries[atespace]
	if ok && !now.Before(e.expiresAt) {
		delete(c.entries, atespace)
		ok = false
	}
	if ok && e.seq > seq {
		return e.count
	}

	if len(created) > 0 {
		count += countUnseenCreates(templates, created)
	}
	if overflowed {
		// Some local creates after seq were evicted, so keep any fresh entry
		// and leave this result uncached so the next call refreshes.
		if ok {
			return max(count, e.count)
		}
		return count
	}
	if invalidated {
		// An invalidate ran after seq started, so leave this snapshot uncached
		// and let the next call read the newer state.
		return count
	}

	expiresAt := startedAt.Add(derivedTemplateCountTTL)
	if !now.Before(expiresAt) {
		return count
	}
	var seenPending map[string]seenTemplate
	if pending := c.pending[atespace]; len(pending) > 0 {
		seenPending = collectSeenPending(templates, pending)
	}
	if !ok {
		c.pruneLocked(now)
	}
	if c.entries == nil {
		c.entries = make(map[string]*templateCountEntry)
	}
	c.entries[atespace] = &templateCountEntry{
		count:       count,
		expiresAt:   expiresAt,
		seq:         seq,
		seenPending: seenPending,
	}
	return count
}

// invalidate drops any cached count for atespace, detaches any shared refresh
// so later callers start a fresh list, and marks earlier in-flight lists so
// they cannot re-cache a snapshot taken before the invalidation.
func (c *templateCountCache) invalidate(atespace string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.invalidateLocked(atespace)
}

func (c *templateCountCache) invalidateLocked(atespace string) {
	delete(c.entries, atespace)
	if f, ok := c.inflight[atespace]; ok {
		c.nextSeq++
		f.invalidSeq = c.nextSeq
		f.shared = nil
	}
}

// beginCreate marks a CreateActorTemplate outside a beginReplace bracket as in
// flight so a concurrent list that stores before finishCreate can note whether
// it already observed name. Every call must be paired with finishCreate.
func (c *templateCountCache) beginCreate(atespace, name string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.beginPendingLocked(atespace, name)
}

// beginReplace marks a replacement of an existing derived template name as
// pending. When wasCounted is true, it records name as already counted in any
// still-fresh cached entry so a warm cache from before the replacement is
// preserved without double-counting. When wasCounted is false (for example, the
// old template already carries delete_time), it invalidates the cache under the
// same lock instead of marking any entry as counted, so no concurrent refresh
// can store a count between invalidation and registration. Any list that
// refreshes during the replacement gap reconciles the new template on
// finishCreate. Every call must be paired with finishCreate.
func (c *templateCountCache) beginReplace(atespace, name string, wasCounted bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.beginPendingLocked(atespace, name)
	if !wasCounted {
		c.invalidateLocked(atespace)
		return
	}
	now := time.Now()
	if e, ok := c.entries[atespace]; ok {
		if !now.Before(e.expiresAt) {
			delete(c.entries, atespace)
			return
		}
		if e.seenPending == nil {
			e.seenPending = make(map[string]seenTemplate)
		}
		e.seenPending[name] = seenTemplate{live: true}
	}
}

func (c *templateCountCache) beginPendingLocked(atespace, name string) {
	if c.pending == nil {
		c.pending = make(map[string]map[string]int)
	}
	p := c.pending[atespace]
	if p == nil {
		p = make(map[string]int)
		c.pending[atespace] = p
	}
	p[name]++
}

// finishCreate closes a beginCreate or beginReplace. When created is true, it
// raises a fresh cached count by one (without extending its expiry) unless that
// cached list already observed the template, and records it for any list still
// in flight.
func (c *templateCountCache) finishCreate(atespace, name, uid string, created bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	stillPending := false
	if p := c.pending[atespace]; p != nil {
		if n := p[name]; n > 1 {
			p[name] = n - 1
			stillPending = true
		} else {
			delete(p, name)
			if len(p) == 0 {
				delete(c.pending, atespace)
			}
		}
	}

	now := time.Now()
	if e, ok := c.entries[atespace]; ok {
		if !now.Before(e.expiresAt) {
			delete(c.entries, atespace)
		} else {
			if created {
				seen := e.seenPending[name]
				if !seen.live && (uid == "" || seen.uid != uid) {
					e.count++
				}
			}
			if !stillPending && e.seenPending != nil {
				delete(e.seenPending, name)
				if len(e.seenPending) == 0 {
					e.seenPending = nil
				}
			}
		}
	}

	if !created {
		return
	}
	if f, ok := c.inflight[atespace]; ok {
		c.nextSeq++
		f.appendCreated(createdTemplate{seq: c.nextSeq, name: name, uid: uid})
	}
}

// endFlightLocked removes seq from atespace's in-flight lists and returns the
// local creates recorded after seq, whether any create after seq was evicted
// for space, and whether invalidate ran after seq started.
func (c *templateCountCache) endFlightLocked(atespace string, seq uint64) (created []createdTemplate, overflowed, invalidated bool) {
	f, ok := c.inflight[atespace]
	if !ok {
		return nil, false, false
	}
	overflowed = f.overflowSeq > seq
	invalidated = f.invalidSeq > seq
	live := f.created[f.head:]
	if idx := firstCreatedAfter(live, seq); idx < len(live) {
		created = live[idx:]
	}
	delete(f.active, seq)
	if len(f.active) == 0 {
		delete(c.inflight, atespace)
		return created, overflowed, invalidated
	}
	var minSeq uint64
	for s := range f.active {
		if minSeq == 0 || s < minSeq {
			minSeq = s
		}
	}
	if keep := firstCreatedAfter(live, minSeq); keep > 0 {
		f.created = slices.Clone(live[keep:])
		f.head = 0
	}
	if f.overflowSeq <= minSeq {
		f.overflowSeq = 0
	}
	if f.invalidSeq <= minSeq {
		f.invalidSeq = 0
	}
	return created, overflowed, invalidated
}

func firstCreatedAfter(created []createdTemplate, seq uint64) int {
	for i, ct := range created {
		if ct.seq > seq {
			return i
		}
	}
	return len(created)
}

// pruneLocked removes expired entries and, when still at capacity, evicts the
// entry with the earliest expiry (oldest start sequence on a tie).
func (c *templateCountCache) pruneLocked(now time.Time) {
	for k, e := range c.entries {
		if !now.Before(e.expiresAt) {
			delete(c.entries, k)
		}
	}
	for len(c.entries) >= maxTemplateCountEntries {
		var oldestKey string
		var oldest *templateCountEntry
		for k, e := range c.entries {
			if oldest == nil || e.expiresAt.Before(oldest.expiresAt) ||
				(e.expiresAt.Equal(oldest.expiresAt) && e.seq < oldest.seq) {
				oldestKey, oldest = k, e
			}
		}
		delete(c.entries, oldestKey)
	}
}

func isCountedDerivedTemplate(tmpl *ateapipb.ActorTemplate) bool {
	return !templateDeleting(tmpl) && ate.IsDerivedTemplate(tmpl)
}

func countDerivedTemplates(templates []*ateapipb.ActorTemplate) int {
	n := 0
	for _, t := range templates {
		if isCountedDerivedTemplate(t) {
			n++
		}
	}
	return n
}

// countUnseenCreates counts entries in created that templates did not already
// account for. A name already counted as a live derived template is skipped,
// and a template whose uid appears in templates (for example, already marked
// with delete_time) is skipped. An older deleting template with the same name
// and a different uid does not mask a newly created one.
func countUnseenCreates(templates []*ateapipb.ActorTemplate, created []createdTemplate) int {
	wantNames := make(map[string]bool, len(created)) // true once seen live or counted
	wantUIDs := make(map[string]bool, len(created))  // true once seen in templates
	for _, ct := range created {
		wantNames[ct.name] = false
		if ct.uid != "" {
			wantUIDs[ct.uid] = false
		}
	}
	for _, t := range templates {
		md := t.GetMetadata()
		if uid := md.GetUid(); uid != "" {
			if _, ok := wantUIDs[uid]; ok {
				wantUIDs[uid] = true
			}
		}
		name := md.GetName()
		if live, ok := wantNames[name]; ok && !live && isCountedDerivedTemplate(t) {
			wantNames[name] = true
		}
	}
	added := 0
	for _, ct := range created {
		if wantNames[ct.name] {
			continue
		}
		if ct.uid != "" && wantUIDs[ct.uid] {
			continue
		}
		wantNames[ct.name] = true
		added++
	}
	return added
}

// collectSeenPending records rows of templates whose name is in pending, so a
// pending create that already committed before the list does not increment the
// stored count a second time.
func collectSeenPending(templates []*ateapipb.ActorTemplate, pending map[string]int) map[string]seenTemplate {
	var seen map[string]seenTemplate
	for _, t := range templates {
		md := t.GetMetadata()
		name := md.GetName()
		if pending[name] == 0 {
			continue
		}
		if seen == nil {
			seen = make(map[string]seenTemplate, len(pending))
		}
		s := seen[name]
		if !s.live && isCountedDerivedTemplate(t) {
			s.live = true
		}
		if uid := md.GetUid(); uid != "" {
			s.uid = uid
		}
		seen[name] = s
	}
	return seen
}

// templateQuotaMode selects quota enforcement and cache tracking for
// createImageTemplate.
type templateQuotaMode uint8

const (
	// quotaEnforce checks the derived-template quota and tracks a created
	// template with beginCreate/finishCreate.
	quotaEnforce templateQuotaMode = iota
	// quotaReplaceTracked skips the quota check (TG-5) and tracks a created
	// template with beginCreate/finishCreate. Used after
	// recreateFailedImageTemplate invalidated the cache and returned
	// recreateWaitReplace outside its beginReplace bracket.
	quotaReplaceTracked
	// quotaReplaceBracketed skips the quota check (TG-5) and leaves count
	// reconciliation to the caller's beginReplace/finishCreate bracket.
	quotaReplaceBracketed
)

// createDerivedTemplate calls CreateActorTemplate and, when track is true,
// brackets the call with beginCreate and finishCreate so concurrent refreshes
// neither drop nor double-count it.
func (s *Server) createDerivedTemplate(ctx context.Context, atespace, name string, derived *ateapipb.ActorTemplate, track bool) (*ateapipb.ActorTemplate, error) {
	if !track {
		return s.client.CreateActorTemplate(ctx, derived)
	}
	s.templateCounts.beginCreate(atespace, name)
	var (
		uid string
		ok  bool
	)
	defer func() {
		s.templateCounts.finishCreate(atespace, name, uid, ok)
	}()
	created, err := s.client.CreateActorTemplate(ctx, derived)
	if err == nil {
		uid = created.GetMetadata().GetUid()
		ok = true
	}
	return created, err
}

// checkDerivedTemplateQuota checks whether atespace may create a new derived
// template when DerivedTemplatesPerAtespace is positive. At or above the limit,
// it re-reads name so a concurrent caller that just created it is reused (or
// rejected with FailedPrecondition on a digest collision). A returned template
// may have delete_time set; callers must check templateDeleting before using
// it. When name is still missing, it records and logs the refusal and returns
// ResourceExhausted with no ate-env-start-failure trailer.
func (s *Server) checkDerivedTemplateQuota(ctx context.Context, atespace, name, image string) (*ateapipb.ActorTemplate, error) {
	limit := s.DerivedTemplatesPerAtespace
	if limit <= 0 {
		return nil, nil
	}
	count, err := s.templateCounts.get(ctx, atespace, s.client.ListActorTemplates)
	if err != nil {
		return nil, err
	}
	if count < limit {
		return nil, nil
	}
	// Re-read before refusing so a concurrent winner at the last slot is reused
	// without counting a refusal.
	existing, err := s.client.GetActorTemplate(ctx, atespace, name)
	switch {
	case err == nil:
		if err := checkImageTemplateDigest(existing, name, image); err != nil {
			return nil, err
		}
		return existing, nil
	case !errors.Is(err, ate.ErrNotFound):
		return nil, toGRPCError(err)
	}
	s.Metrics.CountTemplateQuotaRefused(atespace)
	// The refused template was never created, so it has no uid or effective
	// last use.
	attrs := []any{
		slog.String("atespace", atespace),
		slog.String("template", name),
		slog.String("image", truncateUTF8(image, maxLoggedImageBytes)),
		slog.String("reason", "quota"),
		slog.Int("count", count),
		slog.Int("limit", limit),
	}
	if len(image) > maxLoggedImageBytes {
		attrs = append(attrs, slog.Bool("image_truncated", true))
	}
	slog.WarnContext(ctx, "refusing derived actor template: atespace at quota", attrs...)
	return nil, status.Errorf(codes.ResourceExhausted,
		"atespace %q has %d derived templates, the limit (--derived-templates-per-atespace) is %d; delete unused ones or turn on --template-gc-idle",
		atespace, count, limit)
}
