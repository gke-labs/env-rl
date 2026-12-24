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
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func derivedTemplateProto(name, uid, image string, deleting bool) *ateapipb.ActorTemplate {
	md := &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: name, Uid: uid}
	if deleting {
		md.DeleteTime = timestamppb.New(time.Now())
	}
	return &ateapipb.ActorTemplate{
		Metadata:   md,
		Containers: []*ateapipb.Container{{Name: "guest", Image: image}},
		Volumes: []*ateapipb.Volume{{
			Name:  GuestVolumeName,
			Image: &ateapipb.ImageVolumeSource{Reference: "example.com/guest@sha256:" + strings.Repeat("a", 64)},
		}},
	}
}

func beginTestFlight(c *templateCountCache, atespace string) (uint64, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	seq, _ := c.beginFlightLocked(atespace)
	return seq, time.Now()
}

func abortTestFlight(c *templateCountCache, atespace string, seq uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endFlightLocked(atespace, seq)
}

func storeTestFlight(c *templateCountCache, atespace string, seq uint64, startedAt time.Time, count int, templates []*ateapipb.ActorTemplate) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.storeLocked(atespace, seq, startedAt, count, templates)
}

func recordTestCreate(c *templateCountCache, atespace, name, uid string) {
	c.beginCreate(atespace, name)
	c.finishCreate(atespace, name, uid, true)
}

func mustGetCached(t *testing.T, c *templateCountCache, atespace string) int {
	t.Helper()
	got, err := c.get(context.Background(), atespace, func(context.Context, string) ([]*ateapipb.ActorTemplate, error) {
		return nil, errors.New("unexpected cache miss")
	})
	if err != nil {
		t.Fatalf("get(%q): %v", atespace, err)
	}
	return got
}

type panicCreateControlClient struct {
	ateapipb.ControlClient
}

func (panicCreateControlClient) CreateActorTemplate(context.Context, *ateapipb.CreateActorTemplateRequest, ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	panic("boom-create")
}

// TestTG2TemplateCountCacheEvictionAndBounds checks TG-2 cache expiry,
// capacity eviction, pending-create deduplication, invalidation, panic cleanup,
// and overflow bounds.
func TestTG2TemplateCountCacheEvictionAndBounds(t *testing.T) {
	t.Run("expired_entries_pruned_on_get_finish_and_store", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			for _, space := range []string{"a", "b", "c"} {
				seq, started := beginTestFlight(&c, space)
				storeTestFlight(&c, space, seq, started, 1, nil)
			}
			time.Sleep(derivedTemplateCountTTL)

			// get deletes an expired entry on miss; a failed list leaves no flight.
			_, err := c.get(context.Background(), "a", func(context.Context, string) ([]*ateapipb.ActorTemplate, error) {
				return nil, status.Error(codes.Unavailable, "down")
			})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("get(a) err = %v, want Unavailable", err)
			}
			if _, ok := c.entries["a"]; ok {
				t.Error("get kept expired entry a")
			}
			if len(c.inflight) != 0 {
				t.Errorf("inflight len = %d after failed get, want 0", len(c.inflight))
			}

			// finishCreate deletes an expired entry without resurrecting it.
			recordTestCreate(&c, "b", "default-template-111111111111", "u1")
			if _, ok := c.entries["b"]; ok {
				t.Error("finishCreate kept expired entry b")
			}
			if len(c.pending) != 0 {
				t.Errorf("pending len = %d, want 0", len(c.pending))
			}

			// store of a new key prunes remaining expired entries before capacity.
			seq, started := beginTestFlight(&c, "d")
			storeTestFlight(&c, "d", seq, started, 2, nil)
			if _, ok := c.entries["c"]; ok {
				t.Error("store kept expired entry c")
			}
			if len(c.entries) != 1 {
				t.Errorf("entries len = %d, want 1", len(c.entries))
			}
		})
	})

	t.Run("capacity_evicts_earliest_expiry_then_oldest_seq", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			// Start s-0 and s-1 at t=0 (tie on expiresAt, s-0 has smaller seq),
			// then start s-2..s-(cap-1) at t=1s. Store s-1 before s-0 so
			// eviction cannot depend on store order.
			seq0, start0 := beginTestFlight(&c, "s-0")
			seq1, start1 := beginTestFlight(&c, "s-1")
			time.Sleep(time.Second)
			for i := 2; i < maxTemplateCountEntries; i++ {
				space := fmt.Sprintf("s-%d", i)
				seq, started := beginTestFlight(&c, space)
				storeTestFlight(&c, space, seq, started, i, nil)
			}
			// Store s-1 and s-0 now, filling the cache to maxTemplateCountEntries.
			storeTestFlight(&c, "s-1", seq1, start1, 1, nil)
			storeTestFlight(&c, "s-0", seq0, start0, 0, nil)
			if len(c.entries) != maxTemplateCountEntries {
				t.Fatalf("entries len = %d, want %d", len(c.entries), maxTemplateCountEntries)
			}

			// Insert one more key: s-0 (earliest expiry, smallest seq) is evicted.
			seq, started := beginTestFlight(&c, "extra-1")
			storeTestFlight(&c, "extra-1", seq, started, 9, nil)
			if len(c.entries) != maxTemplateCountEntries {
				t.Fatalf("entries len = %d, want %d", len(c.entries), maxTemplateCountEntries)
			}
			if _, ok := c.entries["s-0"]; ok {
				t.Error("s-0 stayed; want earliest expiry and oldest seq evicted")
			}
			if _, ok := c.entries["s-1"]; !ok {
				t.Error("s-1 was evicted before s-0")
			}

			// Insert another key: s-1 (t=0) is evicted before s-2 (t=1s).
			seq, started = beginTestFlight(&c, "extra-2")
			storeTestFlight(&c, "extra-2", seq, started, 10, nil)
			if _, ok := c.entries["s-1"]; ok {
				t.Error("s-1 stayed; want earliest expiry evicted")
			}
			if _, ok := c.entries["s-2"]; !ok {
				t.Error("s-2 was evicted before s-1")
			}

			// Updating an existing fresh key at capacity evicts no other key.
			// Open two flights on extra-3, store the first (evicting s-2),
			// then store the second (updating extra-3 in place).
			seqA, startA := beginTestFlight(&c, "extra-3")
			seqB, startB := beginTestFlight(&c, "extra-3")
			storeTestFlight(&c, "extra-3", seqA, startA, 3, nil)
			storeTestFlight(&c, "extra-3", seqB, startB, 4, nil)
			if len(c.entries) != maxTemplateCountEntries {
				t.Errorf("entries len after in-place update = %d, want %d", len(c.entries), maxTemplateCountEntries)
			}
			if _, ok := c.entries["s-3"]; !ok {
				t.Error("in-place update evicted s-3")
			}
			if got := c.entries["extra-3"].count; got != 4 {
				t.Errorf("extra-3 count = %d, want 4", got)
			}
		})
	})

	t.Run("abort_preserves_fresh_entry_and_stale_store_returns_newer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			seq0, start0 := beginTestFlight(&c, "ate-env")
			seq1, start1 := beginTestFlight(&c, "ate-env")
			seq2, _ := beginTestFlight(&c, "ate-env")
			storeTestFlight(&c, "ate-env", seq1, start1, 1, nil)
			recordTestCreate(&c, "ate-env", "default-template-111111111111", "u1")
			abortTestFlight(&c, "ate-env", seq2)

			if got := storeTestFlight(&c, "ate-env", seq0, start0, 0, nil); got != 2 {
				t.Errorf("stale store = %d, want 2", got)
			}
			if len(c.inflight) != 0 {
				t.Errorf("inflight len = %d, want 0", len(c.inflight))
			}
			if got := mustGetCached(t, &c, "ate-env"); got != 2 {
				t.Errorf("cached = %d, want 2", got)
			}
		})
	})

	t.Run("slow_list_past_ttl_is_not_cached", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			seq, started := beginTestFlight(&c, "ate-env")
			recordTestCreate(&c, "ate-env", "default-template-111111111111", "u1")
			time.Sleep(derivedTemplateCountTTL)
			if got := storeTestFlight(&c, "ate-env", seq, started, 1, nil); got != 2 {
				t.Errorf("store = %d, want 2 (1 listed + 1 unseen create)", got)
			}
			if len(c.entries) != 0 {
				t.Errorf("entries len = %d, want 0 for list finished at TTL", len(c.entries))
			}
			if len(c.inflight) != 0 {
				t.Errorf("inflight len = %d, want 0", len(c.inflight))
			}
		})
	})

	t.Run("unseen_creates_handles_uid_delete_time_and_duplicates", func(t *testing.T) {
		img1 := "example.com/t@sha256:" + strings.Repeat("1", 64)
		img2 := "example.com/t@sha256:" + strings.Repeat("2", 64)
		img3 := "example.com/t@sha256:" + strings.Repeat("3", 64)
		n1 := "base-" + strings.Repeat("1", 12)
		n2 := "base-" + strings.Repeat("2", 12)
		n3 := "base-" + strings.Repeat("3", 12)
		n4 := "base-" + strings.Repeat("4", 12)

		listed := []*ateapipb.ActorTemplate{
			derivedTemplateProto(n1, "old-1", img1, true),  // old deleting row: must not mask new-1
			derivedTemplateProto(n2, "same-2", img2, true), // same uid already deleting: skip
			derivedTemplateProto(n3, "old-3", img3, false), // live row already counted: skip
		}
		created := []createdTemplate{
			{seq: 2, name: n1, uid: "new-1"},
			{seq: 3, name: n2, uid: "same-2"},
			{seq: 4, name: n3, uid: "new-3"},
			{seq: 5, name: n4, uid: "u4-a"},
			{seq: 6, name: n4, uid: "u4-b"}, // duplicate name: count once
		}
		if got := countUnseenCreates(listed, created); got != 2 {
			t.Errorf("countUnseenCreates = %d, want 2 (n1 and n4)", got)
		}
	})

	t.Run("pending_create_dedup_sibling_and_deleting_uid", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			img1 := "example.com/t@sha256:" + strings.Repeat("1", 64)
			img2 := "example.com/t@sha256:" + strings.Repeat("2", 64)
			img3 := "example.com/t@sha256:" + strings.Repeat("3", 64)
			n1 := "base-" + strings.Repeat("1", 12)
			n2 := "base-" + strings.Repeat("2", 12)
			n3 := "base-" + strings.Repeat("3", 12)

			// Two siblings race on n1; n2 has an older deleting uid; n3 has
			// the same uid already marked deleting.
			c.beginCreate("ate-env", n1)
			c.beginCreate("ate-env", n1)
			c.beginCreate("ate-env", n2)
			c.beginCreate("ate-env", n3)

			seq, started := beginTestFlight(&c, "ate-env")
			listed := []*ateapipb.ActorTemplate{
				derivedTemplateProto(n1, "u1", img1, false),
				derivedTemplateProto(n2, "old-2", img2, true),
				derivedTemplateProto(n3, "same-3", img3, true),
			}
			storeTestFlight(&c, "ate-env", seq, started, countDerivedTemplates(listed), listed)

			// Also keep a later flight open to confirm finishCreate still
			// records a successful create that skipped incrementing e.count.
			seqLater, startLater := beginTestFlight(&c, "ate-env")

			// Loser (AlreadyExists) finishes first: seenPending[n1] must stay
			// for the winning sibling.
			c.finishCreate("ate-env", n1, "", false)
			c.finishCreate("ate-env", n1, "u1", true)
			if got := c.entries["ate-env"].count; got != 1 {
				t.Errorf("count after n1 winner = %d, want 1", got)
			}

			// New uid past an older deleting row increments 1 -> 2.
			c.finishCreate("ate-env", n2, "new-2", true)
			if got := c.entries["ate-env"].count; got != 2 {
				t.Errorf("count after n2 new uid = %d, want 2", got)
			}

			// Same uid already marked deleting skips increment (stays 2).
			c.finishCreate("ate-env", n3, "same-3", true)
			if got := c.entries["ate-env"].count; got != 2 {
				t.Errorf("count after n3 same deleting uid = %d, want 2", got)
			}

			if len(c.pending) != 0 {
				t.Errorf("pending len = %d, want 0", len(c.pending))
			}
			if c.entries["ate-env"].seenPending != nil {
				t.Errorf("seenPending = %v, want nil", c.entries["ate-env"].seenPending)
			}

			// Later flight that omitted n1 and n2 (and saw n3 deleting) merges
			// both n1 and n2.
			if got := storeTestFlight(&c, "ate-env", seqLater, startLater, 0, []*ateapipb.ActorTemplate{
				derivedTemplateProto(n3, "same-3", img3, true),
			}); got != 2 {
				t.Errorf("later store = %d, want 2", got)
			}
		})
	})

	t.Run("begin_replace_reconciles_gap_and_preserves_warm_cache", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			img1 := "example.com/t@sha256:" + strings.Repeat("1", 64)
			n1 := "base-" + strings.Repeat("1", 12)
			oldLive := []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "old-1", img1, false)}
			oldDeleting := []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "old-1", img1, true)}
			newLive := []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "new-1", img1, false)}

			// Warm cache before beginReplace already includes a counted n1.
			var warm templateCountCache
			seqW, startW := beginTestFlight(&warm, "ate-env")
			storeTestFlight(&warm, "ate-env", seqW, startW, 1, oldLive)
			warm.beginReplace("ate-env", n1, true)
			warm.finishCreate("ate-env", n1, "new-1", true)
			if got := mustGetCached(t, &warm, "ate-env"); got != 1 {
				t.Errorf("warm cache after replace = %d, want 1", got)
			}
			if len(warm.pending) != 0 || warm.entries["ate-env"].seenPending != nil {
				t.Errorf("warm cleanup pending=%v seen=%v", warm.pending, warm.entries["ate-env"].seenPending)
			}

			// Expired entry is dropped on beginReplace and a gap refresh reconciles to 1.
			var expired templateCountCache
			seqE, startE := beginTestFlight(&expired, "ate-env")
			storeTestFlight(&expired, "ate-env", seqE, startE, 1, oldLive)
			time.Sleep(derivedTemplateCountTTL)
			expired.beginReplace("ate-env", n1, true)
			if _, ok := expired.entries["ate-env"]; ok {
				t.Error("beginReplace kept expired entry")
			}
			seqE2, startE2 := beginTestFlight(&expired, "ate-env")
			storeTestFlight(&expired, "ate-env", seqE2, startE2, 0, nil)
			expired.finishCreate("ate-env", n1, "new-1", true)
			if got := mustGetCached(t, &expired, "ate-env"); got != 1 {
				t.Errorf("expired cache after gap refresh and replace = %d, want 1", got)
			}

			// Each stored-during-gap case uses its own cache instance.
			for _, tc := range []struct {
				name       string
				listed     []*ateapipb.ActorTemplate
				wantStored int
			}{
				{name: "omitted", listed: nil, wantStored: 0},
				{name: "old_deleting", listed: oldDeleting, wantStored: 0},
				{name: "old_live", listed: oldLive, wantStored: 1},
				{name: "new_live", listed: newLive, wantStored: 1},
			} {
				var c templateCountCache
				c.beginReplace("ate-env", n1, true)
				seq, start := beginTestFlight(&c, "ate-env")
				if got := storeTestFlight(&c, "ate-env", seq, start, countDerivedTemplates(tc.listed), tc.listed); got != tc.wantStored {
					t.Fatalf("stored %s count = %d, want %d", tc.name, got, tc.wantStored)
				}
				c.finishCreate("ate-env", n1, "new-1", true)
				if got := mustGetCached(t, &c, "ate-env"); got != 1 {
					t.Errorf("stored %s after finishCreate = %d, want 1", tc.name, got)
				}
				if len(c.pending) != 0 || c.entries["ate-env"].seenPending != nil {
					t.Errorf("stored %s cleanup pending=%v seen=%v", tc.name, c.pending, c.entries["ate-env"].seenPending)
				}
			}

			// Each in-flight case uses its own cache instance so no newer
			// cached entry short-circuits storeLocked before countUnseenCreates.
			for _, tc := range []struct {
				name          string
				listed        []*ateapipb.ActorTemplate
				startedBefore bool
			}{
				{name: "omitted", listed: nil},
				{name: "omitted_started_before", listed: nil, startedBefore: true},
				{name: "old_deleting", listed: oldDeleting},
				{name: "old_live", listed: oldLive},
				{name: "new_live", listed: newLive},
			} {
				var c templateCountCache
				var seq uint64
				var start time.Time
				if tc.startedBefore {
					seq, start = beginTestFlight(&c, "ate-env")
					c.beginReplace("ate-env", n1, true)
				} else {
					c.beginReplace("ate-env", n1, true)
					seq, start = beginTestFlight(&c, "ate-env")
				}
				c.finishCreate("ate-env", n1, "new-1", true)
				if got := storeTestFlight(&c, "ate-env", seq, start, countDerivedTemplates(tc.listed), tc.listed); got != 1 {
					t.Errorf("inflight %s store = %d, want 1", tc.name, got)
				}
				if got := mustGetCached(t, &c, "ate-env"); got != 1 {
					t.Errorf("inflight %s cached = %d, want 1", tc.name, got)
				}
				if len(c.inflight) != 0 || len(c.pending) != 0 {
					t.Errorf("inflight %s cleanup inflight=%v pending=%v", tc.name, c.inflight, c.pending)
				}
			}
		})
	})

	t.Run("begin_replace_uncounted_invalidates_and_reconciles", func(t *testing.T) {
		img1 := "example.com/t@sha256:" + strings.Repeat("1", 64)
		n1 := "base-" + strings.Repeat("1", 12)

		synctest.Test(t, func(t *testing.T) {
			oldLive := []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "old-1", img1, false)}
			oldDeleting := []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "old-1", img1, true)}
			newLive := []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "new-1", img1, false)}

			// A fresh zero count containing the old deleting row stored before
			// beginReplace (even right after an earlier invalidate) is dropped
			// instead of being marked counted, so the next get re-lists.
			var preStored templateCountCache
			preStored.invalidate("ate-env")
			seq0, start0 := beginTestFlight(&preStored, "ate-env")
			if got := storeTestFlight(&preStored, "ate-env", seq0, start0, 0, oldDeleting); got != 0 {
				t.Fatalf("preStored store = %d, want 0", got)
			}
			preStored.beginReplace("ate-env", n1, false)
			if _, ok := preStored.entries["ate-env"]; ok {
				t.Error("beginReplace(wasCounted=false) kept cached zero entry")
			}
			if got := preStored.pending["ate-env"][n1]; got != 1 {
				t.Errorf("pending[%s] = %d, want 1", n1, got)
			}
			preStored.finishCreate("ate-env", n1, "new-1", true)
			if _, ok := preStored.entries["ate-env"]; ok {
				t.Error("finishCreate resurrected dropped entry")
			}
			if len(preStored.pending) != 0 {
				t.Errorf("preStored pending = %v, want empty", preStored.pending)
			}
			got, err := preStored.get(context.Background(), "ate-env", func(context.Context, string) ([]*ateapipb.ActorTemplate, error) {
				return newLive, nil
			})
			if err != nil || got != 1 {
				t.Errorf("preStored get after replace = (%d, %v), want (1, nil)", got, err)
			}

			// A fresh list stored after beginReplace(wasCounted=false) and
			// before finishCreate reconciles to 1 without double-counting a
			// concurrent winner.
			for _, tc := range []struct {
				name       string
				listed     []*ateapipb.ActorTemplate
				wantStored int
			}{
				{name: "old_deleting", listed: oldDeleting, wantStored: 0},
				{name: "omitted", listed: nil, wantStored: 0},
				{name: "new_live", listed: newLive, wantStored: 1},
			} {
				var c templateCountCache
				seqW, startW := beginTestFlight(&c, "ate-env")
				storeTestFlight(&c, "ate-env", seqW, startW, 1, oldLive)
				c.beginReplace("ate-env", n1, false)
				seq, start := beginTestFlight(&c, "ate-env")
				if got := storeTestFlight(&c, "ate-env", seq, start, countDerivedTemplates(tc.listed), tc.listed); got != tc.wantStored {
					t.Fatalf("postStored %s store = %d, want %d", tc.name, got, tc.wantStored)
				}
				c.finishCreate("ate-env", n1, "new-1", true)
				if got := mustGetCached(t, &c, "ate-env"); got != 1 {
					t.Errorf("postStored %s cached = %d, want 1", tc.name, got)
				}
				if len(c.pending) != 0 || c.entries["ate-env"].seenPending != nil {
					t.Errorf("postStored %s cleanup pending=%v seen=%v", tc.name, c.pending, c.entries["ate-env"].seenPending)
				}
			}

			// A flight started before beginReplace(wasCounted=false) stays
			// uncached whether it finishes before or after finishCreate.
			var preBefore templateCountCache
			seqPB, startPB := beginTestFlight(&preBefore, "ate-env")
			preBefore.beginReplace("ate-env", n1, false)
			if got := storeTestFlight(&preBefore, "ate-env", seqPB, startPB, 0, oldDeleting); got != 0 {
				t.Errorf("preBefore store = %d, want 0", got)
			}
			if _, ok := preBefore.entries["ate-env"]; ok {
				t.Error("preBefore cached an invalidated zero entry")
			}
			preBefore.finishCreate("ate-env", n1, "new-1", true)
			if _, ok := preBefore.entries["ate-env"]; ok {
				t.Error("preBefore cached an entry after finishCreate")
			}

			var preAfter templateCountCache
			seqPA, startPA := beginTestFlight(&preAfter, "ate-env")
			preAfter.beginReplace("ate-env", n1, false)
			preAfter.finishCreate("ate-env", n1, "new-1", true)
			if got := storeTestFlight(&preAfter, "ate-env", seqPA, startPA, 0, oldDeleting); got != 1 {
				t.Errorf("preAfter store = %d, want 1", got)
			}
			if _, ok := preAfter.entries["ate-env"]; ok {
				t.Error("preAfter cached an invalidated entry")
			}

			// A flight started after beginReplace(wasCounted=false) and stored
			// after finishCreate reconciles and caches 1.
			var postAfter templateCountCache
			postAfter.beginReplace("ate-env", n1, false)
			seqPost, startPost := beginTestFlight(&postAfter, "ate-env")
			postAfter.finishCreate("ate-env", n1, "new-1", true)
			if got := storeTestFlight(&postAfter, "ate-env", seqPost, startPost, 0, oldDeleting); got != 1 {
				t.Errorf("postAfter store = %d, want 1", got)
			}
			if got := mustGetCached(t, &postAfter, "ate-env"); got != 1 {
				t.Errorf("postAfter cached = %d, want 1", got)
			}
		})

		// Race a refresh against beginReplace(wasCounted=false): once the
		// seeded entry disappears, store a fresh snapshot once. Because
		// invalidation and registration share one lock, the snapshot cannot
		// land between them, so any cached count after finishCreate must equal
		// 1 (never 0 for an old deleting row and never 2 for a live winner).
		oldLive := []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "old-1", img1, false)}
		for _, tc := range []struct {
			name   string
			listed []*ateapipb.ActorTemplate
		}{
			{name: "old_deleting", listed: []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "old-1", img1, true)}},
			{name: "new_live", listed: []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "new-1", img1, false)}},
		} {
			counted := countDerivedTemplates(tc.listed)
			for i := range 50 {
				var c templateCountCache
				seqW, startW := beginTestFlight(&c, "ate-env")
				storeTestFlight(&c, "ate-env", seqW, startW, 1, oldLive)

				var done atomic.Bool
				var wg sync.WaitGroup
				watching := make(chan struct{})
				wg.Go(func() {
					close(watching)
					for {
						c.mu.Lock()
						_, present := c.entries["ate-env"]
						if !present {
							seq, _ := c.beginFlightLocked("ate-env")
							c.storeLocked("ate-env", seq, time.Now(), counted, tc.listed)
							c.mu.Unlock()
							return
						}
						c.mu.Unlock()
						if done.Load() {
							return
						}
						runtime.Gosched()
					}
				})
				<-watching
				c.beginReplace("ate-env", n1, false)
				done.Store(true)
				wg.Wait()
				c.finishCreate("ate-env", n1, "new-1", true)
				if e, ok := c.entries["ate-env"]; ok && e.count != 1 {
					t.Fatalf("race %s iter %d: cached count = %d, want 1", tc.name, i, e.count)
				}
			}
		}
	})

	t.Run("invalidate_drops_entry_blocks_older_flight_and_detaches_shared", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			// Invalidating with no active flight allocates nothing.
			c.invalidate("idle")
			if len(c.inflight) != 0 {
				t.Errorf("inflight len after idle invalidate = %d, want 0", len(c.inflight))
			}

			seq0, start0 := beginTestFlight(&c, "ate-env")
			storeTestFlight(&c, "ate-env", seq0, start0, 1, nil)
			seq1, start1 := beginTestFlight(&c, "ate-env")
			c.invalidate("ate-env")
			if _, ok := c.entries["ate-env"]; ok {
				t.Error("invalidate kept cached entry")
			}

			seq2, start2 := beginTestFlight(&c, "ate-env")
			// seq1 started before invalidate: returns its count, stays uncached,
			// and clears invalidSeq for seq2.
			if got := storeTestFlight(&c, "ate-env", seq1, start1, 1, nil); got != 1 {
				t.Errorf("seq1 store = %d, want 1", got)
			}
			if _, ok := c.entries["ate-env"]; ok {
				t.Error("invalidated seq1 cached an entry")
			}
			if got := c.inflight["ate-env"].invalidSeq; got != 0 {
				t.Errorf("invalidSeq after seq1 = %d, want 0", got)
			}
			storeTestFlight(&c, "ate-env", seq2, start2, 0, nil)
			if got := mustGetCached(t, &c, "ate-env"); got != 0 {
				t.Errorf("cached after seq2 = %d, want 0", got)
			}

			// Detaching a shared refresh lets a post-invalidate caller start a
			// fresh list while the earlier waiter still finishes.
			c.invalidate("ate-env")
			img1 := "example.com/t@sha256:" + strings.Repeat("1", 64)
			n1 := "base-" + strings.Repeat("1", 12)
			entered1 := make(chan struct{})
			release1 := make(chan struct{})
			closeRelease1 := sync.OnceFunc(func() { close(release1) })
			defer closeRelease1()
			var calls atomic.Int32
			listFn := func(context.Context, string) ([]*ateapipb.ActorTemplate, error) {
				if calls.Add(1) == 1 {
					close(entered1)
					<-release1
					return []*ateapipb.ActorTemplate{derivedTemplateProto(n1, "u1", img1, false)}, nil
				}
				return nil, nil
			}
			res1 := make(chan int, 1)
			go func() {
				got, err := c.get(context.Background(), "ate-env", listFn)
				if err != nil {
					t.Errorf("get1: %v", err)
				}
				res1 <- got
			}()
			<-entered1
			c.invalidate("ate-env")
			got2, err := c.get(context.Background(), "ate-env", listFn)
			if err != nil || got2 != 0 {
				t.Fatalf("get2 = (%d, %v), want (0, nil)", got2, err)
			}
			if got := calls.Load(); got != 2 {
				t.Fatalf("list calls = %d, want 2 (post-invalidate started fresh)", got)
			}
			closeRelease1()
			if got1 := <-res1; got1 != 0 {
				t.Errorf("get1 = %d, want 0 (newer cached entry)", got1)
			}
			if got := mustGetCached(t, &c, "ate-env"); got != 0 {
				t.Errorf("cached after get1 = %d, want 0", got)
			}
		})
	})

	t.Run("overlapping_flights_prune_and_overflow_stays_uncached", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const prefix = maxInflightTemplateCreates / 4
			var c templateCountCache
			seq1, start1 := beginTestFlight(&c, "ate-env")
			for i := range prefix {
				recordTestCreate(&c, "ate-env", fmt.Sprintf("t-%d", i), fmt.Sprintf("u-%d", i))
			}
			seq2, start2 := beginTestFlight(&c, "ate-env")
			// Push maxInflightTemplateCreates + 1 creates after seq2 so both
			// seq1 and seq2 overflow.
			for i := range maxInflightTemplateCreates + 1 {
				id := prefix + i
				recordTestCreate(&c, "ate-env", fmt.Sprintf("t-%d", id), fmt.Sprintf("u-%d", id))
			}
			// seq3 starts after the overflow, while seq1 and seq2 are still active.
			seq3, start3 := beginTestFlight(&c, "ate-env")

			f := c.inflight["ate-env"]
			if f == nil {
				t.Fatal("missing inflight entry")
			}
			if got := len(f.created) - f.head; got != maxInflightTemplateCreates {
				t.Errorf("live created = %d, want %d", got, maxInflightTemplateCreates)
			}
			if len(f.created) >= 2*maxInflightTemplateCreates {
				t.Errorf("created len = %d, want < %d", len(f.created), 2*maxInflightTemplateCreates)
			}

			// seq1 saw overflow: returns listed + tracked creates, does not cache,
			// and keeps overflowSeq for seq2.
			if got := storeTestFlight(&c, "ate-env", seq1, start1, 0, nil); got != maxInflightTemplateCreates {
				t.Errorf("seq1 store = %d, want %d", got, maxInflightTemplateCreates)
			}
			if _, ok := c.entries["ate-env"]; ok {
				t.Error("overflowed seq1 cached an entry")
			}

			// A create after seq3 evicts the oldest entry (still < seq3), so
			// seq3 stays unoverflowed.
			recordTestCreate(&c, "ate-env", "after-seq3", "u-after")

			// seq2 also saw overflow: stays uncached, prunes down to
			// after-seq3, and clears overflowSeq for seq3.
			if got := storeTestFlight(&c, "ate-env", seq2, start2, 0, nil); got != maxInflightTemplateCreates {
				t.Errorf("seq2 store = %d, want %d", got, maxInflightTemplateCreates)
			}
			if _, ok := c.entries["ate-env"]; ok {
				t.Error("overflowed seq2 cached an entry")
			}
			if f.overflowSeq != 0 {
				t.Errorf("overflowSeq = %d after seq2 ended, want 0", f.overflowSeq)
			}
			if len(f.created) != 1 || f.head != 0 {
				t.Errorf("created (len=%d, head=%d) after seq2 ended, want (1, 0)", len(f.created), f.head)
			}

			// seq3 started after all evicted entries: merges after-seq3 and caches.
			if got := storeTestFlight(&c, "ate-env", seq3, start3, 10, nil); got != 11 {
				t.Errorf("seq3 store = %d, want 11", got)
			}
			if got := mustGetCached(t, &c, "ate-env"); got != 11 {
				t.Errorf("cached after seq3 = %d, want 11", got)
			}
			if len(c.inflight) != 0 {
				t.Errorf("inflight len = %d, want 0", len(c.inflight))
			}
		})
	})

	t.Run("stuck_flight_does_not_poison_newer_refresh_and_compacts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			seq1, start1 := beginTestFlight(&c, "ate-env")
			for i := range maxInflightTemplateCreates {
				recordTestCreate(&c, "ate-env", fmt.Sprintf("t-%d", i), fmt.Sprintf("u-%d", i))
			}
			time.Sleep(15 * time.Second)

			seq2, start2 := beginTestFlight(&c, "ate-env")
			recordTestCreate(&c, "ate-env", "new-2", "u-new-2")
			if got := storeTestFlight(&c, "ate-env", seq2, start2, maxInflightTemplateCreates, nil); got != maxInflightTemplateCreates+1 {
				t.Errorf("seq2 store = %d, want %d", got, maxInflightTemplateCreates+1)
			}
			if got := mustGetCached(t, &c, "ate-env"); got != maxInflightTemplateCreates+1 {
				t.Errorf("cached after seq2 = %d, want %d", got, maxInflightTemplateCreates+1)
			}

			// Push past another full window to force head compaction.
			for i := range maxInflightTemplateCreates - 1 {
				recordTestCreate(&c, "ate-env", fmt.Sprintf("m-%d", i), fmt.Sprintf("um-%d", i))
			}
			f := c.inflight["ate-env"]
			if f.head != 0 || len(f.created) != maxInflightTemplateCreates {
				t.Errorf("after compaction (len=%d, head=%d), want (%d, 0)", len(f.created), f.head, maxInflightTemplateCreates)
			}

			time.Sleep(derivedTemplateCountTTL)
			seq3, start3 := beginTestFlight(&c, "ate-env")
			recordTestCreate(&c, "ate-env", "new-3", "u-new-3")
			base := 2 * maxInflightTemplateCreates
			if got := storeTestFlight(&c, "ate-env", seq3, start3, base, nil); got != base+1 {
				t.Errorf("seq3 store = %d, want %d", got, base+1)
			}
			if got := mustGetCached(t, &c, "ate-env"); got != base+1 {
				t.Errorf("cached after seq3 = %d, want %d", got, base+1)
			}

			// Stuck seq1 finally returns: cannot overwrite seq3 and cleans up.
			if got := storeTestFlight(&c, "ate-env", seq1, start1, 0, nil); got != base+1 {
				t.Errorf("seq1 store = %d, want %d", got, base+1)
			}
			if len(c.inflight) != 0 {
				t.Errorf("inflight len = %d, want 0", len(c.inflight))
			}
		})
	})

	t.Run("overflow_keeps_fresh_entry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			seq1, start1 := beginTestFlight(&c, "ate-env")
			seq2, start2 := beginTestFlight(&c, "ate-env")
			storeTestFlight(&c, "ate-env", seq1, start1, 0, nil)
			for i := range maxInflightTemplateCreates + 5 {
				recordTestCreate(&c, "ate-env", fmt.Sprintf("t-%d", i), fmt.Sprintf("u-%d", i))
			}
			want := maxInflightTemplateCreates + 5
			if got := storeTestFlight(&c, "ate-env", seq2, start2, 0, nil); got != want {
				t.Errorf("overflowed seq2 store = %d, want %d (fresh entry count)", got, want)
			}
			if got := mustGetCached(t, &c, "ate-env"); got != want {
				t.Errorf("cached = %d, want %d", got, want)
			}
		})
	})

	t.Run("panic_cleans_up_inflight_and_pending", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c templateCountCache
			var gotListPanic any
			func() {
				defer func() { gotListPanic = recover() }()
				_, _ = c.get(context.Background(), "ate-env", func(context.Context, string) ([]*ateapipb.ActorTemplate, error) {
					panic("boom-list")
				})
			}()
			if gotListPanic != "boom-list" {
				t.Fatalf("list panic = %v, want boom-list", gotListPanic)
			}
			if len(c.inflight) != 0 {
				t.Errorf("inflight len after panic = %d, want 0", len(c.inflight))
			}

			srv := New(ate.NewControlClient(panicCreateControlClient{}), "127.0.0.1:1", "")
			defer srv.Close()
			var gotCreatePanic any
			func() {
				defer func() { gotCreatePanic = recover() }()
				_, _ = srv.createDerivedTemplate(context.Background(), "ate-env", "base-111111111111", &ateapipb.ActorTemplate{
					Metadata: &ateapipb.ResourceMetadata{Atespace: "ate-env", Name: "base-111111111111"},
				}, true)
			}()
			if gotCreatePanic != "boom-create" {
				t.Fatalf("create panic = %v, want boom-create", gotCreatePanic)
			}
			if len(srv.templateCounts.pending) != 0 {
				t.Errorf("pending len after panic = %d, want 0", len(srv.templateCounts.pending))
			}
		})
	})
}
