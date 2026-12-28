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

package envstore

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestRecreateGuardReaderWriterMutualExclusion(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute

	// Reader acquires on u1.
	r1, err := store.AcquireRecreateReader(ctx, "ate-env", "tmpl-a", "u1", "tok-1", 90*time.Second, keep, now)
	if err != nil || !r1.Acquired || r1.Recreating {
		t.Fatalf("AcquireRecreateReader = (%+v, %v), want Acquired=true", r1, err)
	}

	// Writer cannot acquire while reader tok-1 is live — even if presenting another UID u2.
	w1, err := store.AcquireRecreateWriter(ctx, "ate-env", "tmpl-a", "u2", "own-1", 90*time.Second, keep, now.Add(time.Second))
	if err != nil || w1.Acquired || !w1.HasReaders {
		t.Fatalf("AcquireRecreateWriter with live reader (different UID) = (%+v, %v), want HasReaders=true", w1, err)
	}

	// Release reader; now writer can acquire on u2.
	if err := store.ReleaseRecreateReader(ctx, "ate-env", "tmpl-a", "tok-1", keep, now.Add(2*time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateReader: %v", err)
	}
	w2, err := store.AcquireRecreateWriter(ctx, "ate-env", "tmpl-a", "u2", "own-1", 90*time.Second, keep, now.Add(3*time.Second))
	if err != nil || !w2.Acquired || w2.LockExpiry.IsZero() {
		t.Fatalf("AcquireRecreateWriter after release = (%+v, %v), want Acquired=true", w2, err)
	}

	// Stale reader presenting old UID u1 MUST NOT overwrite live u2 writer lock.
	rStale, err := store.AcquireRecreateReader(ctx, "ate-env", "tmpl-a", "u1", "tok-stale", 90*time.Second, keep, now.Add(4*time.Second))
	if err != nil || rStale.Acquired || !rStale.Recreating || rStale.PrevUID != "u2" {
		t.Fatalf("stale reader while u2 recreating = (%+v, %v), want Recreating=true PrevUID=u2", rStale, err)
	}
	// Second writer presenting u1 also sees Busy.
	w3, err := store.AcquireRecreateWriter(ctx, "ate-env", "tmpl-a", "u1", "own-2", 90*time.Second, keep, now.Add(4*time.Second))
	if err != nil || w3.Acquired || !w3.Busy {
		t.Fatalf("second AcquireRecreateWriter (different UID) = (%+v, %v), want Busy=true", w3, err)
	}

	// Release writer recording failedRepo; ConfigMap stays to share failedRepo.
	if err := store.ReleaseRecreateWriter(ctx, "ate-env", "tmpl-a", "own-1", "docker.io/library/python", now.Add(5*time.Second), keep, now.Add(5*time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateWriter: %v", err)
	}
	st, found, err := store.ReadRecreateState(ctx, "ate-env", "tmpl-a")
	if err != nil || !found || st.RecreatingOwner != "" || st.FailedRepos["docker.io/library/python"].IsZero() {
		t.Fatalf("ReadRecreateState after release = (%+v, %v, %v), want owner cleared and failedRepo persisted", st, found, err)
	}

	// Sweep before keepWindow expires keeps the ConfigMap.
	n, err := store.SweepRecreateGuards(ctx, keep, now.Add(keep-time.Minute))
	if err != nil || n != 0 {
		t.Fatalf("SweepRecreateGuards(before expiry) = (%d, %v), want (0, nil)", n, err)
	}
	// Sweep after keepWindow expires deletes the ConfigMap even with no later use.
	n, err = store.SweepRecreateGuards(ctx, keep, now.Add(keep+time.Minute))
	if err != nil || n != 1 {
		t.Fatalf("SweepRecreateGuards(after expiry) = (%d, %v), want (1, nil)", n, err)
	}
	_, found, err = store.ReadRecreateState(ctx, "ate-env", "tmpl-a")
	if err != nil || found {
		t.Fatalf("ReadRecreateState after sweep = (found=%v, err=%v), want deleted", found, err)
	}
}

func TestRecreateGuardExpiredLockAndReaderTableCap(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute

	// Writer crashes without releasing; after TTL expires, another writer takes over.
	w1, err := store.AcquireRecreateWriter(ctx, "ate-env", "tmpl-b", "u1", "crashed", 90*time.Second, keep, now)
	if err != nil || !w1.Acquired {
		t.Fatalf("AcquireRecreateWriter(crashed) = (%+v, %v)", w1, err)
	}
	w2, err := store.AcquireRecreateWriter(ctx, "ate-env", "tmpl-b", "u1", "healthy", 90*time.Second, keep, now.Add(90*time.Second))
	if err != nil || !w2.Acquired {
		t.Fatalf("AcquireRecreateWriter after crash expiry = (%+v, %v), want Acquired=true", w2, err)
	}
	if err := store.ReleaseRecreateWriter(ctx, "ate-env", "tmpl-b", "healthy", "", time.Time{}, keep, now.Add(91*time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateWriter: %v", err)
	}

	// Reader table cap fails closed at maxRecreateReaders.
	for i := range maxRecreateReaders {
		res, err := store.AcquireRecreateReader(ctx, "ate-env", "tmpl-cap", "u1", fmt.Sprintf("r-%d", i), 90*time.Second, keep, now)
		if err != nil || !res.Acquired {
			t.Fatalf("reader %d: (%+v, %v)", i, res, err)
		}
	}
	_, err = store.AcquireRecreateReader(ctx, "ate-env", "tmpl-cap", "u1", "r-overflow", 90*time.Second, keep, now)
	if !errors.Is(err, ErrRecreateReadersFull) {
		t.Fatalf("overflow reader err = %v, want ErrRecreateReadersFull", err)
	}
}
