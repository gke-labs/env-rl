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

package swebench

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"log/slog"
	"slices"
	"sync"
	"time"

	env "github.com/gke-labs/env-rl/clients/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// snapshotKey identifies one rendered setup state in a -snapshot-after-setup
// run. Including the rendered setup digest keeps two trajectories that share a
// name with different setup steps or variables from sharing a snapshot.
type snapshotKey struct {
	instanceID string
	image      string
	trajectory string
	setupHash  string
}

func writeHashUint64(h hash.Hash, v uint64) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], v)
	_, _ = h.Write(n[:])
}

func writeHashBool(h hash.Hash, b bool) {
	if b {
		_, _ = h.Write([]byte{1})
		return
	}
	_, _ = h.Write([]byte{0})
}

func writeHashString(h hash.Hash, s string) {
	writeHashUint64(h, uint64(len(s)))
	_, _ = h.Write([]byte(s))
}

// makeSnapshotKey hashes every Step field as length-prefixed raw bytes so
// non-UTF-8 binary write.file payloads stay distinct (json.Marshal would
// replace invalid UTF-8 bytes with U+FFFD). Keep in sync with Step, WriteSpec,
// and ReadSpec in trajectory.go.
func makeSnapshotKey(inst Instance, traj *Trajectory) snapshotKey {
	h := sha256.New()
	writeHashUint64(h, uint64(len(traj.Setup)))
	for _, s := range traj.Setup {
		writeHashString(h, s.Name)
		writeHashString(h, s.Run)
		writeHashBool(h, s.Write != nil)
		if s.Write != nil {
			writeHashString(h, s.Write.Path)
			writeHashString(h, s.Write.Content)
			writeHashString(h, s.Write.File)
			writeHashString(h, s.Write.Mode)
			writeHashBool(h, s.Write.raw)
		}
		writeHashBool(h, s.Read != nil)
		if s.Read != nil {
			writeHashString(h, s.Read.Path)
		}
		writeHashUint64(h, uint64(s.Think))
		writeHashUint64(h, uint64(s.Timeout))
		writeHashBool(h, s.ExpectExit != nil)
		if s.ExpectExit != nil {
			writeHashUint64(h, uint64(int64(*s.ExpectExit)))
		}
		writeHashBool(h, s.Reward)
		writeHashString(h, s.Phase)
		writeHashString(h, s.thinkTemplate)
	}
	return snapshotKey{
		instanceID: inst.InstanceID,
		image:      inst.Image,
		trajectory: traj.Name,
		setupHash:  hex.EncodeToString(h.Sum(nil)),
	}
}

// newSnapshotID mints a fresh DNS-1123 snapshot ID of the form
// snap-<runID>-<12 hex>-<16 random hex>. With runID capped at maxRunIDLen (20),
// the result is at most 55 characters (within maxNameLen, 63) and never starts
// with "fork-", even when runID does. The 16 random hex digits come from
// crypto/rand so each attempt owns a unique name across runs and retries.
func newSnapshotID(runID string, key snapshotKey) string {
	h := sha256.New()
	for _, part := range []string{key.instanceID, key.image, key.trajectory, key.setupHash} {
		writeHashString(h, part)
	}
	digest := hex.EncodeToString(h.Sum(nil)[:6])
	var rnd [8]byte
	// Since Go 1.24, crypto/rand.Read never returns an error; it aborts on failure.
	_, _ = cryptorand.Read(rnd[:])
	return fmt.Sprintf("snap-%s-%s-%s", runID, digest, hex.EncodeToString(rnd[:]))
}

type snapshotState int

const (
	snapPending snapshotState = iota
	snapReady
	snapFailed
)

type snapshotRole int

const (
	snapshotWait snapshotRole = iota
	snapshotLead
	snapshotSeeded
	snapshotFallback
)

type snapshotEntry struct {
	state snapshotState
	id    string
}

type snapshotClaim struct {
	key   snapshotKey
	entry *snapshotEntry
}

type ownedSnapshot struct {
	id        string
	instance  string
	uncertain bool
}

// snapshotCache coordinates one setup snapshot per snapshotKey across a run.
// Ready snapshots stay cached for the whole run. Failed entries stay marked for
// the current step so remaining rollouts run fresh setup in parallel, and
// resetStep clears them before the next fresh step.
type snapshotCache struct {
	mu      sync.Mutex
	entries map[snapshotKey]*snapshotEntry
	owned   []ownedSnapshot
	woken   []snapshotKey
	notify  chan struct{}
}

func newSnapshotCache() *snapshotCache {
	return &snapshotCache{
		entries: make(map[snapshotKey]*snapshotEntry),
		notify:  make(chan struct{}),
	}
}

func (s *snapshotCache) resetStep() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, ent := range s.entries {
		if ent.state != snapReady {
			delete(s.entries, k)
		}
	}
	s.woken = nil
}

func (s *snapshotCache) claim(key snapshotKey) (snapshotRole, string, *snapshotClaim) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ent, ok := s.entries[key]
	if !ok {
		ent = &snapshotEntry{state: snapPending}
		s.entries[key] = ent
		return snapshotLead, "", &snapshotClaim{key: key, entry: ent}
	}
	switch ent.state {
	case snapReady:
		return snapshotSeeded, ent.id, nil
	case snapFailed:
		return snapshotFallback, "", nil
	default:
		return snapshotWait, "", nil
	}
}

func (s *snapshotCache) drainWoken() ([]snapshotKey, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.woken) > 0 {
		out := s.woken
		s.woken = nil
		return out, nil
	}
	return nil, s.notify
}

func (s *snapshotCache) wakeLocked(key snapshotKey) {
	s.woken = append(s.woken, key)
	close(s.notify)
	s.notify = make(chan struct{})
}

func (s *snapshotCache) succeed(key snapshotKey, ent *snapshotEntry, id, instance string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ent.state != snapPending {
		return
	}
	ent.state = snapReady
	ent.id = id
	s.owned = append(s.owned, ownedSnapshot{id: id, instance: instance})
	s.wakeLocked(key)
}

func (s *snapshotCache) fail(key snapshotKey, ent *snapshotEntry) bool {
	return s.failWithSnapshot(key, ent, "", "", false)
}

func (s *snapshotCache) failWithSnapshot(key snapshotKey, ent *snapshotEntry, id, instance string, uncertain bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ent.state != snapPending {
		return false
	}
	ent.state = snapFailed
	if uncertain && id != "" {
		s.owned = append(s.owned, ownedSnapshot{id: id, instance: instance, uncertain: true})
	}
	s.wakeLocked(key)
	return true
}

func (s *snapshotCache) ownedSnapshots() []ownedSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.owned)
}

// rpcOutcomeUnknown reports whether a mutating RPC error leaves it unknown
// whether the server completed the change. Outright refusals (including
// AlreadyExists, InvalidArgument, NotFound, FailedPrecondition,
// PermissionDenied, ResourceExhausted, and Unimplemented) return false,
// checking isNotFound and status.FromError before context errors so a refusal
// joined with context.Canceled or context.DeadlineExceeded stays a refusal.
func rpcOutcomeUnknown(err error) bool {
	if err == nil || isNotFound(err) ||
		errors.Is(err, env.ErrInvalidArgument) ||
		errors.Is(err, env.ErrPermissionDenied) ||
		errors.Is(err, env.ErrFailedPrecondition) {
		return false
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Unknown, codes.Internal, codes.Aborted:
			return true
		}
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// snapshotOutcomeUnknown reports whether a CreateSnapshot, DeleteSnapshot, or
// CreateFromSnapshot error leaves it unknown whether the server completed the
// change. Outright refusals return false so teardown never deletes a snapshot
// this attempt did not create, a refused CreateFromSnapshot never deletes an
// environment by name, and DeleteSnapshot preserves a later NotFound.
func snapshotOutcomeUnknown(err error) bool {
	return rpcOutcomeUnknown(err)
}

// forEachStepEnv dispatches a step's environments with at most Width in flight.
// On a fresh step under -snapshot-after-setup it uses forEachSnapshotReady so
// followers wait for their leader's snapshot without holding any slot.
func (r *runner) forEachStepEnv(ctx context.Context, envs []*environment, step int, fn func(e *environment)) {
	if r.cfg.SnapshotAfterSetup && (step == 1 || r.cfg.Park == ParkDelete) {
		r.forEachSnapshotReady(ctx, envs, r.cfg.Width, fn)
		return
	}
	forEach(ctx, len(envs), r.cfg.Width, func(i int) { fn(envs[i]) })
}

// forEachSnapshotReady runs fn over every non-failed environment in envs with
// at most width in flight. Environments whose snapshot key already has a leader
// in flight stay queued in memory until that leader settles, so they hold no
// -width, -create-width, or -wake-width slot while waiting. It stops launching
// when ctx is done and waits for all launched goroutines before returning.
func (r *runner) forEachSnapshotReady(ctx context.Context, envs []*environment, width int, fn func(e *environment)) {
	r.snaps.resetStep()
	ready := make([]*environment, 0, len(envs))
	for _, e := range envs {
		if !e.failed {
			ready = append(ready, e)
		}
	}
	waiters := make(map[snapshotKey][]*environment)
	remaining := len(ready)
	head := 0
	inFlight := 0
	done := make(chan struct{}, width)
	var wg sync.WaitGroup

	for remaining > 0 {
		if ctx.Err() != nil {
			break
		}
		if inFlight == width {
			select {
			case <-ctx.Done():
				wg.Wait()
				return
			case <-done:
				inFlight--
			}
			continue
		}
		if head == len(ready) {
			woken, waitCh := r.snaps.drainWoken()
			if len(woken) > 0 {
				ready = ready[:0]
				head = 0
				for _, k := range woken {
					if ws := waiters[k]; len(ws) > 0 {
						ready = append(ready, ws...)
						delete(waiters, k)
					}
				}
				continue
			}
			select {
			case <-ctx.Done():
				wg.Wait()
				return
			case <-waitCh:
			case <-done:
				inFlight--
			}
			continue
		}
		e := ready[head]
		ready[head] = nil
		head++
		role, snapID, claim := r.snaps.claim(e.snapKey)
		if role == snapshotWait {
			waiters[e.snapKey] = append(waiters[e.snapKey], e)
			continue
		}
		remaining--
		inFlight++
		wg.Add(1)
		go func(e *environment, role snapshotRole, snapID string, claim *snapshotClaim) {
			defer wg.Done()
			defer func() { done <- struct{}{} }()
			e.sourceSnapshot = ""
			e.snapClaim = nil
			switch role {
			case snapshotLead:
				e.snapClaim = claim
				defer func() {
					r.failSnapshotLeader(ctx, e)
					e.snapClaim = nil
				}()
			case snapshotSeeded:
				e.sourceSnapshot = snapID
			}
			fn(e)
		}(e, role, snapID, claim)
	}
	wg.Wait()
}

// takeSetupSnapshot snapshots a leader environment right after Trajectory.Setup
// finishes, records snapshot_create, and settles the leader's claim so waiting
// rollouts unblock before the leader runs Trajectory.Steps.
func (r *runner) takeSetupSnapshot(ctx context.Context, e *environment, step int) error {
	claim := e.snapClaim
	snapID := newSnapshotID(r.cfg.RunID, claim.key)
	sctx, cancel := context.WithTimeout(ctx, r.cfg.CreateTimeout)
	start := time.Now()
	err := r.cfg.Backend.(Snapshotter).CreateSnapshot(sctx, e.id, snapID)
	cancel()
	ev := r.event(EventSnapshotCreate, e, step, time.Since(start), err)
	ev.Snapshot = snapID
	r.rec.Record(ev)
	if err != nil {
		uncertain := snapshotOutcomeUnknown(err)
		r.snaps.failWithSnapshot(claim.key, claim.entry, snapID, e.inst.InstanceID, uncertain)
		switch {
		case uncertain && r.cfg.Keep:
			r.log.Warn("snapshot create failed with unknown outcome; leaving any stored snapshot because -keep is set",
				slog.String("env", e.id), slog.String("snapshot", snapID), slog.String("err", err.Error()))
		case uncertain:
			r.log.Warn("snapshot create failed with unknown outcome; queued for teardown delete",
				slog.String("env", e.id), slog.String("snapshot", snapID), slog.String("err", err.Error()))
		default:
			r.log.Warn("snapshot create failed; remaining rollouts in this step run fresh setup",
				slog.String("env", e.id), slog.String("snapshot", snapID), slog.String("err", err.Error()))
		}
		return err
	}
	r.snaps.succeed(claim.key, claim.entry, snapID, e.inst.InstanceID)
	return nil
}

// failSnapshotLeader marks an unsettled leader claim failed and unblocks
// waiting rollouts of the same key. It is a no-op once the claim has settled.
func (r *runner) failSnapshotLeader(ctx context.Context, e *environment) {
	if e.snapClaim == nil || r.snaps == nil {
		return
	}
	if r.snaps.fail(e.snapClaim.key, e.snapClaim.entry) && ctx.Err() == nil {
		r.log.Warn("setup snapshot leader failed; remaining rollouts in this step run fresh setup",
			slog.String("env", e.id), slog.String("instance", e.inst.InstanceID))
	}
}

// deleteSnapshots deletes every snapshot owned by the run on its own detached
// context bounded by cleanupTimeout, separate from environment teardown's
// cleanupTimeout. Callers invoke it only after every environment delete has
// finished. When cleanupTimeout expires, it logs a warning naming any
// snapshots it skipped.
func (r *runner) deleteSnapshots(ctx context.Context, step int) {
	owned := r.snaps.ownedSnapshots()
	if len(owned) == 0 {
		return
	}
	sn := r.cfg.Backend.(Snapshotter)
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	attempted := make([]bool, len(owned))
	forEach(cleanup, len(owned), r.cfg.Width, func(i int) {
		if cleanup.Err() != nil {
			return
		}
		attempted[i] = true
		s := owned[i]
		start := time.Now()
		err := sn.DeleteSnapshot(cleanup, s.id)
		dur := time.Since(start)
		if isNotFound(err) {
			if s.uncertain {
				return
			}
			err = nil
		}
		ev := Event{
			RunID:    r.cfg.RunID,
			Event:    EventSnapshotDelete,
			Instance: s.instance,
			Step:     step,
			DurMS:    ms(dur),
			OK:       err == nil,
			Snapshot: s.id,
		}
		if err != nil {
			ev.Err = err.Error()
			r.log.Warn("snapshot delete failed",
				slog.String("snapshot", s.id),
				slog.String("instance", s.instance),
				slog.String("err", err.Error()))
		}
		r.rec.Record(ev)
	})
	if err := cleanup.Err(); err != nil {
		var skipped []string
		for i, s := range owned {
			if !attempted[i] {
				skipped = append(skipped, s.id)
			}
		}
		if len(skipped) > 0 {
			r.log.Warn("snapshot cleanup timed out; skipping remaining snapshots",
				slog.Any("snapshots", skipped),
				slog.String("err", err.Error()))
		}
	}
}
