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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// LabelRecreateGuard marks cross-replica AE-5 recreate guard ConfigMaps so
	// SweepRecreateGuards can list and clean expired guards without touching
	// environment, template-GC, or snapshot informers (which select
	// LabelAtespace, LabelTemplateAtespace, and LabelSnapshotAtespace
	// respectively).
	LabelRecreateGuard = "ate-env.dev/recreate-guard"

	// recreateSweepSelector is the canonical label selector of
	// SweepRecreateGuards. It excludes snapshot records, even one that also
	// carries LabelRecreateGuard (SN-8).
	recreateSweepSelector = LabelRecreateGuard + "=true,!" + LabelSnapshotAtespace

	recreateObjectPrefix     = "ate-env-recreate."
	dataRecreateState        = "state"
	recreateCASTries         = 16
	recreateCASBaseBackoff   = 2 * time.Millisecond
	recreateCASMaxBackoff    = 50 * time.Millisecond
	maxRecreateReaders       = 256
	maxRecreateFailedRepos   = 64
	maxRecreateFailedRepoLen = 512
	recreateSweepPageSize    = 500
	recreateClockSkew        = 30 * time.Second
)

// ErrRecreateReadersFull is returned by AcquireRecreateReader when the derived
// template already has maxRecreateReaders active concurrent readers.
var ErrRecreateReadersFull = errors.New("envstore: derived-template recreate reader table is full")

// RecreateState is the cross-replica AE-5 coordination state stored in a
// ConfigMap (ate-env-recreate.<atespace>.<template>, labeled only with
// LabelRecreateGuard) using Store's existing ConfigMaps client and Verbs.
// Because it carries none of LabelAtespace, LabelTemplateAtespace, or
// LabelSnapshotAtespace, neither Store's, TemplateStore's, nor snapstore's
// informer or orphan sweep reads or deletes it.
//
// Mutual exclusion is keyed by template (atespace, template) rather than UID
// because CreateActor binds by template name: a caller presenting a stale UID
// never overwrites an active recreate write lock or live readers for another
// UID.
type RecreateState struct {
	// UID is the latest derived ActorTemplate UID observed on this guard.
	UID string `json:"uid,omitempty"`
	// RecreatingOwner is the unique token of the replica holding the recreate
	// write lock for this template.
	RecreatingOwner string `json:"recreating_owner,omitempty"`
	// RecreatingUntil is when RecreatingOwner's recreate write lock expires.
	RecreatingUntil time.Time `json:"recreating_until,omitzero"`
	// Readers maps active reader tokens (in-flight CreateActor calls on this
	// derived template) to their expiry timestamps.
	Readers map[string]time.Time `json:"readers,omitempty"`
	// FailedRepos shares imageTemplateLock.failedRepos across replicas
	// (repository -> failedAt) so two failing repositories cannot alternate
	// rebakes across replicas within failedTemplateRecreateAfter.
	FailedRepos map[string]time.Time `json:"failed_repos,omitempty"`
}

// RecreateReaderResult is the outcome of AcquireRecreateReader.
type RecreateReaderResult struct {
	// Acquired is true when this reader token is recorded in Readers.
	Acquired bool
	// Recreating is true when another replica holds an active recreate lock
	// for this template and the caller must wait outside its local lock.
	Recreating bool
}

// RecreateWriterResult is the outcome of AcquireRecreateWriter.
type RecreateWriterResult struct {
	// Acquired is true when this owner now holds RecreatingOwner for this
	// template.
	Acquired bool
	// Busy is true when another replica holds an active recreate lock for this
	// template.
	Busy bool
	// HasReaders is true when at least one active reader is creating an actor
	// on this template.
	HasReaders bool
	// State is the latest state observed or written.
	State RecreateState
}

// RecreateObjectName returns the ConfigMap name for the cross-replica AE-5
// guard of (atespace, template). Both must be valid DNS-1123 labels.
func RecreateObjectName(atespace, template string) string {
	return recreateObjectPrefix + atespace + "." + template
}

// ReadRecreateState reads the cross-replica AE-5 guard ConfigMap from the
// Kubernetes API server using a single-name list (envstore.Verbs).
func (s *Store) ReadRecreateState(ctx context.Context, atespace, template string) (RecreateState, bool, error) {
	if err := validateTemplateKey(atespace, template); err != nil {
		return RecreateState{}, false, err
	}
	name := RecreateObjectName(atespace, template)
	cm, err := listOne(ctx, s.maps, name)
	if err != nil {
		return RecreateState{}, false, fmt.Errorf("envstore: reading recreate guard %s/%s: %w", s.namespace, name, err)
	}
	if cm == nil {
		return RecreateState{}, false, nil
	}
	st, err := decodeRecreateState(cm)
	if err != nil {
		return RecreateState{}, false, err
	}
	return st, true, nil
}

// AcquireRecreateReader registers token as an active reader on derived template
// (atespace, template) for ttl, unless another replica holds an active
// recreate write lock for this template (regardless of UID). It never discards
// active readers from another UID, and prunes expired readers and FailedRepos
// on write.
func (s *Store) AcquireRecreateReader(ctx context.Context, atespace, template, uid, token string, ttl, keepWindow time.Duration, now time.Time) (RecreateReaderResult, error) {
	if err := validateTemplateKey(atespace, template); err != nil {
		return RecreateReaderResult{}, err
	}
	if uid == "" || token == "" || ttl <= 0 || keepWindow <= 0 || now.IsZero() {
		return RecreateReaderResult{}, errors.New("envstore: AcquireRecreateReader requires non-empty uid/token, positive ttl/keepWindow, and non-zero now")
	}
	now = now.UTC()
	name := RecreateObjectName(atespace, template)
	for attempt := range recreateCASTries {
		if attempt > 0 {
			if err := recreateCASBackoff(ctx, attempt); err != nil {
				return RecreateReaderResult{}, err
			}
		}
		cm, err := listOne(ctx, s.maps, name)
		if err != nil {
			return RecreateReaderResult{}, fmt.Errorf("envstore: reading recreate guard %s/%s: %w", s.namespace, name, err)
		}
		var st RecreateState
		if cm != nil {
			st, err = decodeRecreateState(cm)
			if err != nil {
				return RecreateReaderResult{}, err
			}
		}
		st = st.pruned(keepWindow, now)
		// Never overwrite an active recreate write lock even if the caller
		// holds a stale UID: CreateActor binds by template name.
		if st.RecreatingOwner != "" && now.Before(st.RecreatingUntil) {
			return RecreateReaderResult{Recreating: true}, nil
		}
		if _, exists := st.Readers[token]; !exists && len(st.Readers) >= maxRecreateReaders {
			return RecreateReaderResult{}, ErrRecreateReadersFull
		}
		if st.Readers == nil {
			st.Readers = make(map[string]time.Time)
		}
		st.Readers[token] = now.Add(ttl)
		if st.UID == "" {
			st.UID = uid
		}

		nextCM, err := s.recreateConfigMap(cm, name, st)
		if err != nil {
			return RecreateReaderResult{}, err
		}
		if cm == nil {
			_, err = s.maps.Create(ctx, nextCM, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				continue
			}
		} else {
			if cm.UID == "" || cm.ResourceVersion == "" {
				return RecreateReaderResult{}, fmt.Errorf("%w: recreate guard %s/%s lacks uid or resourceVersion", ErrInvalidRecord, s.namespace, name)
			}
			nextCM.UID = cm.UID
			nextCM.ResourceVersion = cm.ResourceVersion
			_, err = s.maps.Update(ctx, nextCM, metav1.UpdateOptions{})
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				continue
			}
		}
		if err != nil {
			return RecreateReaderResult{}, fmt.Errorf("envstore: acquiring recreate reader %s/%s: %w", s.namespace, name, err)
		}
		return RecreateReaderResult{Acquired: true}, nil
	}
	return RecreateReaderResult{}, fmt.Errorf("%w: %s", ErrObjectChanged, name)
}

// ReleaseRecreateReader removes token from Readers for (atespace, template)
// and deletes the ConfigMap when no active lock, readers, or failed repos
// remain.
func (s *Store) ReleaseRecreateReader(ctx context.Context, atespace, template, token string, keepWindow time.Duration, now time.Time) error {
	if err := validateTemplateKey(atespace, template); err != nil {
		return err
	}
	if token == "" || keepWindow <= 0 || now.IsZero() {
		return nil
	}
	now = now.UTC()
	name := RecreateObjectName(atespace, template)
	for attempt := range recreateCASTries {
		if attempt > 0 {
			if err := recreateCASBackoff(ctx, attempt); err != nil {
				return err
			}
		}
		cm, err := listOne(ctx, s.maps, name)
		if err != nil {
			return fmt.Errorf("envstore: reading recreate guard %s/%s: %w", s.namespace, name, err)
		}
		if cm == nil {
			return nil
		}
		st, err := decodeRecreateState(cm)
		if err != nil {
			return err
		}
		if _, ok := st.Readers[token]; !ok {
			return nil
		}
		delete(st.Readers, token)
		st = st.pruned(keepWindow, now)
		if st.empty(now) {
			retry, derr := s.deleteGuardPreconditioned(ctx, cm, name)
			if retry {
				continue
			}
			return derr
		}
		if cm.UID == "" || cm.ResourceVersion == "" {
			return fmt.Errorf("%w: recreate guard %s/%s lacks uid or resourceVersion", ErrInvalidRecord, s.namespace, name)
		}
		nextCM, err := s.recreateConfigMap(cm, name, st)
		if err != nil {
			return err
		}
		nextCM.UID = cm.UID
		nextCM.ResourceVersion = cm.ResourceVersion
		_, err = s.maps.Update(ctx, nextCM, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("envstore: releasing recreate reader %s/%s: %w", s.namespace, name, err)
		}
		return nil
	}
	return fmt.Errorf("%w: %s", ErrObjectChanged, name)
}

// AcquireRecreateWriter claims the cross-replica recreate write lock for
// (atespace, template) when no other replica holds an active write lock and no
// active reader is creating an actor on this template (regardless of UID).
func (s *Store) AcquireRecreateWriter(ctx context.Context, atespace, template, uid, owner string, ttl, keepWindow time.Duration, now time.Time) (RecreateWriterResult, error) {
	if err := validateTemplateKey(atespace, template); err != nil {
		return RecreateWriterResult{}, err
	}
	if uid == "" || owner == "" || ttl <= 0 || keepWindow <= 0 || now.IsZero() {
		return RecreateWriterResult{}, errors.New("envstore: AcquireRecreateWriter requires non-empty uid/owner, positive ttl/keepWindow, and non-zero now")
	}
	now = now.UTC()
	name := RecreateObjectName(atespace, template)
	for attempt := range recreateCASTries {
		if attempt > 0 {
			if err := recreateCASBackoff(ctx, attempt); err != nil {
				return RecreateWriterResult{}, err
			}
		}
		cm, err := listOne(ctx, s.maps, name)
		if err != nil {
			return RecreateWriterResult{}, fmt.Errorf("envstore: reading recreate guard %s/%s: %w", s.namespace, name, err)
		}
		var st RecreateState
		if cm != nil {
			st, err = decodeRecreateState(cm)
			if err != nil {
				return RecreateWriterResult{}, err
			}
		}
		st = st.pruned(keepWindow, now)
		if st.RecreatingOwner != "" && st.RecreatingOwner != owner && now.Before(st.RecreatingUntil) {
			return RecreateWriterResult{Busy: true, State: st}, nil
		}
		if len(st.Readers) > 0 {
			return RecreateWriterResult{HasReaders: true, State: st}, nil
		}
		expiry := now.Add(ttl)
		st.UID = uid
		st.RecreatingOwner = owner
		st.RecreatingUntil = expiry
		st.Readers = nil

		nextCM, err := s.recreateConfigMap(cm, name, st)
		if err != nil {
			return RecreateWriterResult{}, err
		}
		if cm == nil {
			_, err = s.maps.Create(ctx, nextCM, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				continue
			}
		} else {
			if cm.UID == "" || cm.ResourceVersion == "" {
				return RecreateWriterResult{}, fmt.Errorf("%w: recreate guard %s/%s lacks uid or resourceVersion", ErrInvalidRecord, s.namespace, name)
			}
			nextCM.UID = cm.UID
			nextCM.ResourceVersion = cm.ResourceVersion
			_, err = s.maps.Update(ctx, nextCM, metav1.UpdateOptions{})
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				continue
			}
		}
		if err != nil {
			return RecreateWriterResult{}, fmt.Errorf("envstore: acquiring recreate writer %s/%s: %w", s.namespace, name, err)
		}
		return RecreateWriterResult{Acquired: true, State: st}, nil
	}
	return RecreateWriterResult{}, fmt.Errorf("%w: %s", ErrObjectChanged, name)
}

// ReleaseRecreateWriter clears owner's recreate write lock, optionally
// recording a failed repository timestamp so other replicas share the backoff.
// It deletes the ConfigMap when no state remains, or creates one if the guard
// vanished while recording a fresh failedRepo. If failedRepo exceeds
// maxRecreateFailedRepoLen, owner's lock is still cleared before returning the
// error so the write lock does not leak.
func (s *Store) ReleaseRecreateWriter(ctx context.Context, atespace, template, owner, failedRepo string, failedAt time.Time, keepWindow time.Duration, now time.Time) error {
	if err := validateTemplateKey(atespace, template); err != nil {
		return err
	}
	var repoErr error
	if len(failedRepo) > maxRecreateFailedRepoLen {
		repoErr = fmt.Errorf("envstore: failedRepo length %d exceeds limit %d", len(failedRepo), maxRecreateFailedRepoLen)
		failedRepo = ""
	}
	if owner == "" || keepWindow <= 0 || now.IsZero() {
		return repoErr
	}
	now = now.UTC()
	if failedRepo != "" {
		if failedAt.IsZero() {
			failedAt = now
		}
		failedAt = failedAt.UTC()
	}
	name := RecreateObjectName(atespace, template)
	for attempt := range recreateCASTries {
		if attempt > 0 {
			if err := recreateCASBackoff(ctx, attempt); err != nil {
				return err
			}
		}
		cm, err := listOne(ctx, s.maps, name)
		if err != nil {
			return fmt.Errorf("envstore: reading recreate guard %s/%s: %w", s.namespace, name, err)
		}
		if cm == nil {
			if failedRepo == "" || now.Sub(failedAt) >= keepWindow {
				return repoErr
			}
			st := RecreateState{
				FailedRepos: map[string]time.Time{failedRepo: failedAt},
			}
			nextCM, err := s.recreateConfigMap(cm, name, st)
			if err != nil {
				return err
			}
			_, err = s.maps.Create(ctx, nextCM, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				continue
			}
			if err != nil {
				return fmt.Errorf("envstore: recording failed repo on recreate guard %s/%s: %w", s.namespace, name, err)
			}
			return repoErr
		}
		st, err := decodeRecreateState(cm)
		if err != nil {
			return err
		}
		changed := false
		if st.RecreatingOwner == owner {
			st.RecreatingOwner = ""
			st.RecreatingUntil = time.Time{}
			changed = true
		}
		if failedRepo != "" && now.Sub(failedAt) < keepWindow {
			if st.FailedRepos == nil {
				st.FailedRepos = make(map[string]time.Time)
			}
			if prev, ok := st.FailedRepos[failedRepo]; !ok || failedAt.After(prev) {
				st.FailedRepos[failedRepo] = failedAt
				changed = true
			}
		}
		if !changed {
			return repoErr
		}
		st = st.pruned(keepWindow, now)
		if st.empty(now) {
			retry, derr := s.deleteGuardPreconditioned(ctx, cm, name)
			if retry {
				continue
			}
			if derr != nil {
				return derr
			}
			return repoErr
		}
		if cm.UID == "" || cm.ResourceVersion == "" {
			return fmt.Errorf("%w: recreate guard %s/%s lacks uid or resourceVersion", ErrInvalidRecord, s.namespace, name)
		}
		nextCM, err := s.recreateConfigMap(cm, name, st)
		if err != nil {
			return err
		}
		nextCM.UID = cm.UID
		nextCM.ResourceVersion = cm.ResourceVersion
		_, err = s.maps.Update(ctx, nextCM, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("envstore: releasing recreate writer %s/%s: %w", s.namespace, name, err)
		}
		return repoErr
	}
	return fmt.Errorf("%w: %s", ErrObjectChanged, name)
}

func (s *Store) deleteGuardPreconditioned(ctx context.Context, cm *corev1.ConfigMap, name string) (retry bool, err error) {
	if cm.UID == "" || cm.ResourceVersion == "" {
		return false, fmt.Errorf("%w: recreate guard %s/%s lacks uid or resourceVersion", ErrInvalidRecord, s.namespace, name)
	}
	uid := cm.UID
	rv := cm.ResourceVersion
	err = s.maps.Delete(ctx, name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv},
	})
	if err == nil || apierrors.IsNotFound(err) {
		return false, nil
	}
	if apierrors.IsConflict(err) {
		return true, nil
	}
	return false, fmt.Errorf("envstore: deleting recreate guard %s/%s: %w", s.namespace, name, err)
}

func recreateCASBackoffDelay(attempt int) time.Duration {
	shift := min(max(attempt-1, 0), 4)
	base := min(recreateCASBaseBackoff<<shift, recreateCASMaxBackoff)
	return min(base+time.Duration(rand.Int64N(int64(base))), recreateCASMaxBackoff)
}

func recreateCASBackoff(ctx context.Context, attempt int) error {
	timer := time.NewTimer(recreateCASBackoffDelay(attempt))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// SweepRecreateGuards lists ConfigMaps carrying LabelRecreateGuard (excluding
// LabelSnapshotAtespace) and deletes
// any whose recreate lock, readers, and FailedRepos entries have all expired
// at now (widening FailedRepos and malformed CreationTimestamp retention by
// recreateClockSkew), using UID+ResourceVersion preconditions (envstore.Verbs).
func (s *Store) SweepRecreateGuards(ctx context.Context, keepWindow time.Duration, now time.Time) (int, error) {
	if keepWindow <= 0 || now.IsZero() {
		return 0, nil
	}
	now = now.UTC()
	effectiveKeep := time.Duration(math.MaxInt64)
	if keepWindow <= time.Duration(math.MaxInt64)-recreateClockSkew {
		effectiveKeep = keepWindow + recreateClockSkew
	}
	deleted := 0
	var errs []error
	cont := ""
	for {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		list, err := s.maps.List(ctx, metav1.ListOptions{
			LabelSelector: recreateSweepSelector,
			Limit:         recreateSweepPageSize,
			Continue:      cont,
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("envstore: listing recreate guards in %s: %w", s.namespace, err))
			break
		}
		for i := range list.Items {
			if err := ctx.Err(); err != nil {
				errs = append(errs, err)
				return deleted, errors.Join(errs...)
			}
			cm := &list.Items[i]
			if !strings.HasPrefix(cm.Name, recreateObjectPrefix) || cm.Name == TemplateEpochName {
				continue
			}
			if cm.Labels[LabelRecreateGuard] != "true" {
				continue
			}
			if _, hasEnv := cm.Labels[LabelAtespace]; hasEnv {
				continue
			}
			if _, hasTmpl := cm.Labels[LabelTemplateAtespace]; hasTmpl {
				continue
			}
			if _, hasSnap := cm.Labels[LabelSnapshotAtespace]; hasSnap {
				continue
			}
			if cm.DeletionTimestamp != nil || len(cm.Finalizers) > 0 {
				continue
			}
			if cm.UID == "" || cm.ResourceVersion == "" {
				continue
			}
			st, decErr := decodeRecreateState(cm)
			if decErr != nil {
				// Delete malformed guard objects older than effectiveKeep so
				// they do not accumulate indefinitely, and report them in errs.
				if !cm.CreationTimestamp.IsZero() && now.Sub(cm.CreationTimestamp.Time) >= effectiveKeep {
					ok, derr := deleteSeenObject(ctx, s.maps, s.namespace, cm.Name, cm.UID, cm.ResourceVersion)
					if derr != nil {
						errs = append(errs, derr)
					} else if ok {
						deleted++
						errs = append(errs, fmt.Errorf("%w; deleted expired malformed guard %s/%s", decErr, cm.Namespace, cm.Name))
					}
				}
				continue
			}
			st = st.pruned(effectiveKeep, now)
			if !st.empty(now) {
				continue
			}
			ok, derr := deleteSeenObject(ctx, s.maps, s.namespace, cm.Name, cm.UID, cm.ResourceVersion)
			if derr != nil {
				errs = append(errs, derr)
			} else if ok {
				deleted++
			}
		}
		if list.Continue == "" {
			break
		}
		if list.Continue == cont {
			errs = append(errs, fmt.Errorf("envstore: listing recreate guards in %s: server repeated continue token %q", s.namespace, cont))
			break
		}
		cont = list.Continue
	}
	return deleted, errors.Join(errs...)
}

func (st RecreateState) pruned(keepWindow time.Duration, now time.Time) RecreateState {
	out := RecreateState{
		UID:             st.UID,
		RecreatingOwner: st.RecreatingOwner,
		RecreatingUntil: st.RecreatingUntil,
	}
	if out.RecreatingOwner == "" || !now.Before(out.RecreatingUntil) {
		out.RecreatingOwner = ""
		out.RecreatingUntil = time.Time{}
	}
	if len(st.Readers) > 0 {
		readers := make(map[string]time.Time, len(st.Readers))
		for k, exp := range st.Readers {
			if k != "" && now.Before(exp) {
				readers[k] = exp.UTC()
			}
		}
		if len(readers) > 0 {
			out.Readers = readers
		}
	}
	if len(st.FailedRepos) > 0 {
		repos := make(map[string]time.Time, len(st.FailedRepos))
		for repo, at := range st.FailedRepos {
			if repo == "" {
				continue
			}
			if now.Sub(at) < keepWindow {
				repos[repo] = at.UTC()
			}
		}
		for len(repos) > maxRecreateFailedRepos {
			var oldestKey string
			var oldestAt time.Time
			hasOldest := false
			for k, at := range repos {
				if !hasOldest || at.Before(oldestAt) {
					oldestKey = k
					oldestAt = at
					hasOldest = true
				}
			}
			delete(repos, oldestKey)
		}
		if len(repos) > 0 {
			out.FailedRepos = repos
		}
	}
	return out
}

func (st RecreateState) empty(now time.Time) bool {
	if st.RecreatingOwner != "" && now.Before(st.RecreatingUntil) {
		return false
	}
	if len(st.Readers) > 0 {
		return false
	}
	return len(st.FailedRepos) == 0
}

func (s *Store) recreateConfigMap(base *corev1.ConfigMap, name string, st RecreateState) (*corev1.ConfigMap, error) {
	enc := st
	if len(st.Readers) > 0 {
		enc.Readers = maps.Clone(st.Readers)
	}
	if len(st.FailedRepos) > 0 {
		enc.FailedRepos = maps.Clone(st.FailedRepos)
	}
	raw, err := json.Marshal(enc)
	if err != nil {
		return nil, fmt.Errorf("envstore: encoding recreate guard %s/%s: %w", s.namespace, name, err)
	}
	if base != nil {
		next := base.DeepCopy()
		if next.Labels == nil {
			next.Labels = map[string]string{}
		}
		next.Labels[LabelRecreateGuard] = "true"
		if next.Data == nil {
			next.Data = map[string]string{}
		}
		next.Data[dataRecreateState] = string(raw)
		return next, nil
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: s.namespace,
			Labels: map[string]string{
				LabelRecreateGuard: "true",
			},
		},
		Data: map[string]string{
			dataRecreateState: string(raw),
		},
	}, nil
}

func decodeRecreateState(cm *corev1.ConfigMap) (RecreateState, error) {
	if cm == nil {
		return RecreateState{}, fmt.Errorf("%w: nil recreate guard ConfigMap", ErrInvalidRecord)
	}
	if !strings.HasPrefix(cm.Name, recreateObjectPrefix) || cm.Name == TemplateEpochName {
		return RecreateState{}, fmt.Errorf("%w: object %s/%s is not a recreate guard", ErrInvalidRecord, cm.Namespace, cm.Name)
	}
	if cm.Labels[LabelRecreateGuard] != "true" {
		return RecreateState{}, fmt.Errorf("%w: recreate guard %s/%s missing %s=true", ErrInvalidRecord, cm.Namespace, cm.Name, LabelRecreateGuard)
	}
	if _, hasEnv := cm.Labels[LabelAtespace]; hasEnv {
		return RecreateState{}, fmt.Errorf("%w: recreate guard %s/%s carries %s", ErrInvalidRecord, cm.Namespace, cm.Name, LabelAtespace)
	}
	if _, hasTmpl := cm.Labels[LabelTemplateAtespace]; hasTmpl {
		return RecreateState{}, fmt.Errorf("%w: recreate guard %s/%s carries %s", ErrInvalidRecord, cm.Namespace, cm.Name, LabelTemplateAtespace)
	}
	if _, hasSnap := cm.Labels[LabelSnapshotAtespace]; hasSnap {
		return RecreateState{}, fmt.Errorf("%w: recreate guard %s/%s carries %s", ErrInvalidRecord, cm.Namespace, cm.Name, LabelSnapshotAtespace)
	}
	if cm.DeletionTimestamp != nil || len(cm.Finalizers) > 0 {
		return RecreateState{}, fmt.Errorf("%w: recreate guard %s/%s is terminating or carries finalizers", ErrInvalidRecord, cm.Namespace, cm.Name)
	}
	raw := strings.TrimSpace(cm.Data[dataRecreateState])
	if raw == "" || raw[0] != '{' {
		return RecreateState{}, fmt.Errorf("%w: recreate guard %s/%s has empty or non-object %s", ErrInvalidRecord, cm.Namespace, cm.Name, dataRecreateState)
	}
	var st RecreateState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return RecreateState{}, fmt.Errorf("%w: recreate guard %s/%s invalid %s: %v", ErrInvalidRecord, cm.Namespace, cm.Name, dataRecreateState, err)
	}
	if st.RecreatingOwner != "" && st.RecreatingUntil.IsZero() {
		return RecreateState{}, fmt.Errorf("%w: recreate guard %s/%s has recreating_owner without recreating_until", ErrInvalidRecord, cm.Namespace, cm.Name)
	}
	return st, nil
}
