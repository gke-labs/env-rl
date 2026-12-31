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
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
)

// casConfigMaps is an in-memory ConfigMapInterface that enforces Kubernetes
// ResourceVersion CAS on Update, UID+ResourceVersion preconditions on Delete,
// LabelSelector and FieldSelector on List, Limit/Continue pagination, and
// records every API verb called so tests verify envstore.Verbs.
type casConfigMaps struct {
	corev1client.ConfigMapInterface

	mu                  sync.Mutex
	objs                map[string]*corev1.ConfigMap
	nextRV              int64
	nextUID             int64
	verbs               map[string]int
	onBeforeOp          func(verb, name string, objs map[string]*corev1.ConfigMap) error
	forceEmptyUID       bool
	ignoreLabelSelector bool
	lastLabelSelector   string
}

func newCASConfigMaps() *casConfigMaps {
	return &casConfigMaps{
		objs:  make(map[string]*corev1.ConfigMap),
		verbs: make(map[string]int),
	}
}

func (m *casConfigMaps) seed(cm *corev1.ConfigMap) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := cm.DeepCopy()
	if cp.UID == "" && !m.forceEmptyUID {
		m.nextUID++
		cp.UID = types.UID(fmt.Sprintf("uid-%d", m.nextUID))
	}
	if cp.ResourceVersion == "" {
		m.nextRV++
		cp.ResourceVersion = strconv.FormatInt(m.nextRV, 10)
	}
	m.objs[cp.Name] = cp
}

func (m *casConfigMaps) get(name string) *corev1.ConfigMap {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cm, ok := m.objs[name]; ok {
		return cm.DeepCopy()
	}
	return nil
}

func (m *casConfigMaps) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.ConfigMap, error) {
	m.mu.Lock()
	m.verbs["get"]++
	m.mu.Unlock()
	return nil, errors.New("envstore must not call Get (not in envstore.Verbs)")
}

func (m *casConfigMaps) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	m.mu.Lock()
	m.verbs["watch"]++
	m.mu.Unlock()
	w := watch.NewFake()
	go func() {
		<-ctx.Done()
		w.Stop()
	}()
	return w, nil
}

func (m *casConfigMaps) Create(ctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.verbs["create"]++
	if m.onBeforeOp != nil {
		if err := m.onBeforeOp("create", cm.Name, m.objs); err != nil {
			return nil, err
		}
	}
	if _, exists := m.objs[cm.Name]; exists {
		return nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, cm.Name)
	}
	cp := cm.DeepCopy()
	if !m.forceEmptyUID {
		m.nextUID++
		cp.UID = types.UID(fmt.Sprintf("uid-%d", m.nextUID))
	}
	m.nextRV++
	cp.ResourceVersion = strconv.FormatInt(m.nextRV, 10)
	m.objs[cp.Name] = cp
	return cp.DeepCopy(), nil
}

func (m *casConfigMaps) Update(ctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.verbs["update"]++
	if m.onBeforeOp != nil {
		if err := m.onBeforeOp("update", cm.Name, m.objs); err != nil {
			return nil, err
		}
	}
	cur, exists := m.objs[cm.Name]
	if !exists {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, cm.Name)
	}
	if cm.ResourceVersion == "" || cm.ResourceVersion != cur.ResourceVersion {
		return nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, cm.Name, errors.New("resourceVersion mismatch"))
	}
	if cm.UID == "" || cm.UID != cur.UID {
		return nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, cm.Name, errors.New("uid mismatch"))
	}
	cp := cm.DeepCopy()
	cp.UID = cur.UID
	m.nextRV++
	cp.ResourceVersion = strconv.FormatInt(m.nextRV, 10)
	m.objs[cp.Name] = cp
	return cp.DeepCopy(), nil
}

func (m *casConfigMaps) Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.verbs["delete"]++
	if m.onBeforeOp != nil {
		if err := m.onBeforeOp("delete", name, m.objs); err != nil {
			return err
		}
	}
	cur, exists := m.objs[name]
	if !exists {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, name)
	}
	if opts.Preconditions == nil || opts.Preconditions.UID == nil || *opts.Preconditions.UID == "" || opts.Preconditions.ResourceVersion == nil || *opts.Preconditions.ResourceVersion == "" {
		return apierrors.NewBadRequest("delete requires non-empty UID and ResourceVersion preconditions")
	}
	if *opts.Preconditions.UID != cur.UID {
		return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, name, errors.New("delete uid precondition failed"))
	}
	if *opts.Preconditions.ResourceVersion != cur.ResourceVersion {
		return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, name, errors.New("delete resourceVersion precondition failed"))
	}
	delete(m.objs, name)
	return nil
}

func (m *casConfigMaps) List(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.verbs["list"]++
	m.lastLabelSelector = opts.LabelSelector
	if m.onBeforeOp != nil {
		if err := m.onBeforeOp("list", "", m.objs); err != nil {
			return nil, err
		}
	}
	var sel labels.Selector
	if opts.LabelSelector != "" {
		var err error
		sel, err = labels.Parse(opts.LabelSelector)
		if err != nil {
			return nil, err
		}
	}
	var wantName string
	if strings.HasPrefix(opts.FieldSelector, "metadata.name=") {
		wantName = strings.TrimPrefix(opts.FieldSelector, "metadata.name=")
	}
	names := make([]string, 0, len(m.objs))
	for n := range m.objs {
		names = append(names, n)
	}
	slices.Sort(names)

	var matched []corev1.ConfigMap
	for _, n := range names {
		if wantName != "" && n != wantName {
			continue
		}
		if opts.Continue != "" && n <= opts.Continue {
			continue
		}
		cm := m.objs[n]
		if sel != nil && !m.ignoreLabelSelector && !sel.Matches(labels.Set(cm.Labels)) {
			continue
		}
		matched = append(matched, *cm.DeepCopy())
	}

	nextCont := ""
	if opts.Limit > 0 && len(matched) > int(opts.Limit) {
		matched = matched[:opts.Limit]
		nextCont = matched[len(matched)-1].Name
	}
	return &corev1.ConfigMapList{
		ListMeta: metav1.ListMeta{Continue: nextCont},
		Items:    matched,
	}, nil
}

func assertOnlyAllowedVerbs(t *testing.T, m *casConfigMaps) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	for verb := range m.verbs {
		if !slices.Contains(Verbs, verb) {
			t.Fatalf("verb %q called on ConfigMap client, allowed envstore.Verbs = %v", verb, Verbs)
		}
	}
}

func TestAE5RecreateGuardReaderWriterMutualExclusion(t *testing.T) {
	maps := newCASConfigMaps()
	store := New(maps, "ate-env")
	ctx := context.Background()
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute

	// Reader acquires on u1.
	rres, err := store.AcquireRecreateReader(ctx, "default", "base-0123456789ab", "u1", "reader-1", 90*time.Second, keep, now)
	if err != nil {
		t.Fatalf("AcquireRecreateReader: %v", err)
	}
	if !rres.Acquired || rres.Recreating {
		t.Fatalf("reader result = %+v, want Acquired=true Recreating=false", rres)
	}

	// Verify omitzero: recreating_until is absent from JSON when no writer holds the lock.
	rawCM := maps.get(RecreateObjectName("default", "base-0123456789ab"))
	if strings.Contains(rawCM.Data[dataRecreateState], "recreating_until") {
		t.Fatalf("recreating_until should be omitted when zero, got %s", rawCM.Data[dataRecreateState])
	}

	// Writer sees active reader and cannot acquire.
	wres, err := store.AcquireRecreateWriter(ctx, "default", "base-0123456789ab", "u1", "writer-1", 90*time.Second, keep, now.Add(time.Second))
	if err != nil {
		t.Fatalf("AcquireRecreateWriter while reader active: %v", err)
	}
	if wres.Acquired || !wres.HasReaders || wres.Busy {
		t.Fatalf("writer result while reader active = %+v, want HasReaders=true", wres)
	}

	// Reader expires -> writer prunes expired reader and acquires.
	wres, err = store.AcquireRecreateWriter(ctx, "default", "base-0123456789ab", "u1", "writer-1", 90*time.Second, keep, now.Add(91*time.Second))
	if err != nil {
		t.Fatalf("AcquireRecreateWriter after reader expiry: %v", err)
	}
	if !wres.Acquired || wres.HasReaders || wres.Busy {
		t.Fatalf("writer result after reader expiry = %+v, want Acquired=true", wres)
	}

	// Second writer sees Busy; reader sees Recreating.
	wres2, err := store.AcquireRecreateWriter(ctx, "default", "base-0123456789ab", "u1", "writer-2", 90*time.Second, keep, now.Add(92*time.Second))
	if err != nil || !wres2.Busy || wres2.Acquired {
		t.Fatalf("second writer = %+v, err=%v, want Busy=true", wres2, err)
	}
	rres2, err := store.AcquireRecreateReader(ctx, "default", "base-0123456789ab", "u2", "reader-2", 90*time.Second, keep, now.Add(92*time.Second))
	if err != nil || !rres2.Recreating || rres2.Acquired {
		t.Fatalf("reader during writer = %+v, err=%v, want Recreating=true", rres2, err)
	}

	// Wrong owner cannot clear writer-1's lock.
	if err := store.ReleaseRecreateWriter(ctx, "default", "base-0123456789ab", "other-owner", "", time.Time{}, keep, now.Add(93*time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateWriter wrong owner: %v", err)
	}
	st, ok, err := store.ReadRecreateState(ctx, "default", "base-0123456789ab")
	if err != nil || !ok || st.RecreatingOwner != "writer-1" {
		t.Fatalf("wrong owner cleared lock: st=%+v ok=%v err=%v", st, ok, err)
	}

	// Right owner releases and records failedRepo.
	if err := store.ReleaseRecreateWriter(ctx, "default", "base-0123456789ab", "writer-1", "gcr.io/proj/bad", now.Add(94*time.Second), keep, now.Add(94*time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateWriter: %v", err)
	}
	st, ok, err = store.ReadRecreateState(ctx, "default", "base-0123456789ab")
	if err != nil || !ok {
		t.Fatalf("ReadRecreateState after writer release: ok=%v err=%v", ok, err)
	}
	if st.RecreatingOwner != "" || st.FailedRepos["gcr.io/proj/bad"].IsZero() {
		t.Fatalf("state after writer release = %+v, want cleared owner and failedRepo", st)
	}

	assertOnlyAllowedVerbs(t, maps)
}

func TestAE5RecreateGuardDeleteConflictRetriesAndFailedRepoOnMissingCM(t *testing.T) {
	maps := newCASConfigMaps()
	store := New(maps, "ate-env")
	ctx := context.Background()
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute
	name := RecreateObjectName("default", "base-0123456789ab")

	// Acquire reader-1, then inject a concurrent reader-2 right before Delete
	// so ReleaseRecreateReader hits 409 Conflict on Delete, retries, and
	// removes reader-1 while preserving reader-2.
	if _, err := store.AcquireRecreateReader(ctx, "default", "base-0123456789ab", "u1", "reader-1", 90*time.Second, keep, now); err != nil {
		t.Fatalf("AcquireRecreateReader: %v", err)
	}
	injected := false
	maps.onBeforeOp = func(verb, opName string, objs map[string]*corev1.ConfigMap) error {
		if verb == "delete" && opName == name && !injected {
			injected = true
			cm := objs[name]
			var st RecreateState
			_ = json.Unmarshal([]byte(cm.Data[dataRecreateState]), &st)
			st.Readers["reader-2"] = now.Add(90 * time.Second)
			raw, _ := json.Marshal(st)
			cm.Data[dataRecreateState] = string(raw)
			maps.nextRV++
			cm.ResourceVersion = strconv.FormatInt(maps.nextRV, 10)
		}
		return nil
	}
	if err := store.ReleaseRecreateReader(ctx, "default", "base-0123456789ab", "reader-1", keep, now.Add(time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateReader with delete conflict: %v", err)
	}
	maps.onBeforeOp = nil
	if !injected {
		t.Fatal("expected delete conflict to be injected")
	}
	st, ok, err := store.ReadRecreateState(ctx, "default", "base-0123456789ab")
	if err != nil || !ok {
		t.Fatalf("ReadRecreateState: ok=%v err=%v", ok, err)
	}
	if _, leaked := st.Readers["reader-1"]; leaked {
		t.Fatalf("reader-1 leaked after delete conflict: %+v", st.Readers)
	}
	if _, kept := st.Readers["reader-2"]; !kept {
		t.Fatalf("reader-2 lost during delete conflict retry: %+v", st.Readers)
	}

	// Release reader-2 cleanly deletes the empty guard.
	if err := store.ReleaseRecreateReader(ctx, "default", "base-0123456789ab", "reader-2", keep, now.Add(2*time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateReader reader-2: %v", err)
	}
	if maps.get(name) != nil {
		t.Fatalf("expected empty guard ConfigMap to be deleted")
	}

	// ReleaseRecreateWriter when ConfigMap is missing still persists fresh failedRepo.
	if err := store.ReleaseRecreateWriter(ctx, "default", "base-0123456789ab", "writer-1", "gcr.io/proj/vanished", now.Add(3*time.Second), keep, now.Add(3*time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateWriter on missing CM: %v", err)
	}
	st, ok, err = store.ReadRecreateState(ctx, "default", "base-0123456789ab")
	if err != nil || !ok || st.FailedRepos["gcr.io/proj/vanished"].IsZero() {
		t.Fatalf("failedRepo not created when CM vanished: st=%+v ok=%v err=%v", st, ok, err)
	}

	// Overlong failedRepo (> 512 B) is rejected.
	if err := store.ReleaseRecreateWriter(ctx, "default", "base-0123456789ab", "writer-1", strings.Repeat("a", maxRecreateFailedRepoLen+1), now.Add(4*time.Second), keep, now.Add(4*time.Second)); err == nil {
		t.Fatal("expected error for failedRepo exceeding 512 B")
	}

	// Writer delete 409 Conflict retries: inject a concurrent reader right
	// before ReleaseRecreateWriter deletes the empty guard so it must retry
	// and clear RecreatingOwner via Update instead of leaking the write lock.
	wName := RecreateObjectName("default", "writer-conflict")
	if wres, err := store.AcquireRecreateWriter(ctx, "default", "writer-conflict", "u1", "writer-c", 90*time.Second, keep, now); err != nil || !wres.Acquired {
		t.Fatalf("AcquireRecreateWriter: res=%+v err=%v", wres, err)
	}
	wInjected := false
	maps.onBeforeOp = func(verb, opName string, objs map[string]*corev1.ConfigMap) error {
		if verb == "delete" && opName == wName && !wInjected {
			wInjected = true
			cm := objs[wName]
			var st RecreateState
			_ = json.Unmarshal([]byte(cm.Data[dataRecreateState]), &st)
			st.FailedRepos = map[string]time.Time{"gcr.io/proj/stale": now}
			raw, _ := json.Marshal(st)
			cm.Data[dataRecreateState] = string(raw)
			maps.nextRV++
			cm.ResourceVersion = strconv.FormatInt(maps.nextRV, 10)
		}
		return nil
	}
	if err := store.ReleaseRecreateWriter(ctx, "default", "writer-conflict", "writer-c", "", time.Time{}, keep, now.Add(time.Second)); err != nil {
		t.Fatalf("ReleaseRecreateWriter with delete conflict: %v", err)
	}
	maps.onBeforeOp = nil
	if !wInjected {
		t.Fatal("expected writer delete conflict to be injected")
	}
	st, ok, err = store.ReadRecreateState(ctx, "default", "writer-conflict")
	if err != nil || !ok || st.RecreatingOwner != "" || st.FailedRepos["gcr.io/proj/stale"].IsZero() {
		t.Fatalf("writer release after delete conflict = (%+v, ok=%v, err=%v), want cleared owner and preserved failedRepo", st, ok, err)
	}

	// Missing UID / ResourceVersion returns ErrInvalidRecord on Acquire and Release
	// (including empty-after-release deleteGuardPreconditioned).
	for _, tc := range []struct {
		name          string
		st            RecreateState
		wantAcqReader bool
		wantAcqWriter bool
		wantRelReader bool
		wantRelWriter bool
	}{
		{
			name:          "no-meta-empty",
			st:            RecreateState{},
			wantAcqReader: true,
			wantAcqWriter: true,
		},
		{
			name:          "no-meta-both",
			st:            RecreateState{RecreatingOwner: "w-nometa", RecreatingUntil: now.Add(90 * time.Second), Readers: map[string]time.Time{"r-nometa": now.Add(90 * time.Second)}},
			wantRelReader: true,
			wantRelWriter: true,
		},
		{
			name:          "no-meta-reader-only",
			st:            RecreateState{Readers: map[string]time.Time{"r-nometa": now.Add(90 * time.Second)}},
			wantAcqReader: true,
			wantRelReader: true,
		},
		{
			name:          "no-meta-writer-only",
			st:            RecreateState{RecreatingOwner: "w-nometa", RecreatingUntil: now.Add(90 * time.Second)},
			wantRelWriter: true,
		},
	} {
		cmName := RecreateObjectName("default", tc.name)
		rawNoMeta, _ := json.Marshal(tc.st)
		maps.mu.Lock()
		maps.objs[cmName] = &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: "ate-env",
				Labels:    map[string]string{LabelRecreateGuard: "true"},
			},
			Data: map[string]string{dataRecreateState: string(rawNoMeta)},
		}
		maps.mu.Unlock()
		if tc.wantAcqReader {
			if _, err := store.AcquireRecreateReader(ctx, "default", tc.name, "u1", "r-new", 90*time.Second, keep, now); !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("%s AcquireRecreateReader without UID/RV err = %v, want ErrInvalidRecord", tc.name, err)
			}
		}
		if tc.wantAcqWriter {
			if _, err := store.AcquireRecreateWriter(ctx, "default", tc.name, "u1", "w-new", 90*time.Second, keep, now); !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("%s AcquireRecreateWriter without UID/RV err = %v, want ErrInvalidRecord", tc.name, err)
			}
		}
		if tc.wantRelReader {
			if err := store.ReleaseRecreateReader(ctx, "default", tc.name, "r-nometa", keep, now); !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("%s ReleaseRecreateReader without UID/RV err = %v, want ErrInvalidRecord", tc.name, err)
			}
		}
		if tc.wantRelWriter {
			if err := store.ReleaseRecreateWriter(ctx, "default", tc.name, "w-nometa", "", time.Time{}, keep, now); !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("%s ReleaseRecreateWriter without UID/RV err = %v, want ErrInvalidRecord", tc.name, err)
			}
		}
	}

	// Crashed writer TTL expiry: a second writer takes over at exact 90s boundary.
	if wres, err := store.AcquireRecreateWriter(ctx, "default", "crashed-w", "u1", "dead-owner", 90*time.Second, keep, now); err != nil || !wres.Acquired {
		t.Fatalf("AcquireRecreateWriter dead-owner: res=%+v err=%v", wres, err)
	}
	if wres, err := store.AcquireRecreateWriter(ctx, "default", "crashed-w", "u1", "new-owner", 90*time.Second, keep, now.Add(90*time.Second)); err != nil || !wres.Acquired || wres.Busy {
		t.Fatalf("AcquireRecreateWriter at exact 90s expiry = (%+v, err=%v), want Acquired=true", wres, err)
	}

	// AlreadyExists retry when ReleaseRecreateWriter creates a fresh failedRepo on a missing CM.
	aeInjected := false
	maps.onBeforeOp = func(verb, name string, objs map[string]*corev1.ConfigMap) error {
		if verb == "create" && name == RecreateObjectName("default", "ae-fresh") && !aeInjected {
			aeInjected = true
			rawOther, _ := json.Marshal(RecreateState{
				RecreatingOwner: "w-other",
				RecreatingUntil: now.Add(90 * time.Second),
			})
			objs[name] = &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:            name,
					Namespace:       "ate-env",
					UID:             "uid-ae",
					ResourceVersion: "1",
					Labels:          map[string]string{LabelRecreateGuard: "true"},
				},
				Data: map[string]string{dataRecreateState: string(rawOther)},
			}
			return apierrors.NewAlreadyExists(corev1.Resource("configmaps"), name)
		}
		return nil
	}
	if err := store.ReleaseRecreateWriter(ctx, "default", "ae-fresh", "w-missing", "gcr.io/proj/retry", now, keep, now); err != nil {
		t.Fatalf("ReleaseRecreateWriter AlreadyExists retry: %v", err)
	}
	maps.onBeforeOp = nil
	if !aeInjected {
		t.Fatal("expected AlreadyExists to be injected")
	}
	st, ok, err = store.ReadRecreateState(ctx, "default", "ae-fresh")
	if err != nil || !ok || st.RecreatingOwner != "w-other" || st.FailedRepos["gcr.io/proj/retry"].IsZero() {
		t.Fatalf("state after AlreadyExists retry = (%+v, ok=%v, err=%v), want owner=w-other and failedRepo kept", st, ok, err)
	}

	// Older failedAt must not overwrite a newer failedAt for the same repo.
	newerAt := now.Add(5 * time.Second)
	if err := store.ReleaseRecreateWriter(ctx, "default", "ae-fresh", "w-other", "gcr.io/proj/retry", newerAt, keep, newerAt); err != nil {
		t.Fatalf("ReleaseRecreateWriter newer failedAt: %v", err)
	}
	if err := store.ReleaseRecreateWriter(ctx, "default", "ae-fresh", "w-none", "gcr.io/proj/retry", now, keep, newerAt); err != nil {
		t.Fatalf("ReleaseRecreateWriter older failedAt: %v", err)
	}
	st, ok, err = store.ReadRecreateState(ctx, "default", "ae-fresh")
	if err != nil || !ok || !st.FailedRepos["gcr.io/proj/retry"].Equal(newerAt) {
		t.Fatalf("failedAt after older write = %v, want %v (ok=%v err=%v)", st.FailedRepos["gcr.io/proj/retry"], newerAt, ok, err)
	}

	// Oversized failedRepo (>512 B) while holding the writer lock MUST clear RecreatingOwner
	// before returning an error so the lock is not leaked for 90s.
	if wres, err := store.AcquireRecreateWriter(ctx, "default", "big-repo", "u1", "w-big", 90*time.Second, keep, now); err != nil || !wres.Acquired {
		t.Fatalf("AcquireRecreateWriter big-repo: res=%+v err=%v", wres, err)
	}
	oversized := strings.Repeat("a", maxRecreateFailedRepoLen+1)
	if err := store.ReleaseRecreateWriter(ctx, "default", "big-repo", "w-big", oversized, now, keep, now); err == nil {
		t.Fatal("ReleaseRecreateWriter oversized failedRepo err = nil, want error")
	}
	st, ok, err = store.ReadRecreateState(ctx, "default", "big-repo")
	if err != nil || (ok && st.RecreatingOwner != "") {
		t.Fatalf("state after oversized failedRepo = (%+v, ok=%v, err=%v), want RecreatingOwner cleared", st, ok, err)
	}

	// 256-reader cap via AcquireRecreateReader (real Create/Update path) returns
	// ErrRecreateReadersFull on the 257th distinct reader.
	for i := range maxRecreateReaders {
		if rres, err := store.AcquireRecreateReader(ctx, "default", "reader-cap", "u1", fmt.Sprintf("r-%03d", i), 90*time.Second, keep, now); err != nil || rres.Recreating {
			t.Fatalf("reader %d acquire: res=%+v err=%v", i, rres, err)
		}
	}
	if _, err := store.AcquireRecreateReader(ctx, "default", "reader-cap", "u1", "r-overflow", 90*time.Second, keep, now); !errors.Is(err, ErrRecreateReadersFull) {
		t.Fatalf("257th reader err = %v, want ErrRecreateReadersFull", err)
	}
	// Refreshing an existing reader at the 256-reader cap must succeed.
	if rres, err := store.AcquireRecreateReader(ctx, "default", "reader-cap", "u1", "r-000", 90*time.Second, keep, now.Add(time.Second)); err != nil || rres.Recreating {
		t.Fatalf("refresh existing reader at cap = (%+v, err=%v), want success", rres, err)
	}
	// Update preserves extra Data, BinaryData, and custom labels on existing guard ConfigMaps.
	extraName := RecreateObjectName("default", "extra-fields")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      extraName,
			Namespace: "ate-env",
			Labels:    map[string]string{LabelRecreateGuard: "true", "custom": "keep"},
		},
		Data:       map[string]string{dataRecreateState: "{}", "other": "val"},
		BinaryData: map[string][]byte{"bin": {1, 2, 3}},
	})
	if rres, err := store.AcquireRecreateReader(ctx, "default", "extra-fields", "u1", "r-extra", 90*time.Second, keep, now); err != nil || rres.Recreating {
		t.Fatalf("AcquireRecreateReader extra-fields = (%+v, err=%v)", rres, err)
	}
	if cm := maps.get(extraName); cm == nil || cm.Data["other"] != "val" || len(cm.BinaryData["bin"]) != 3 || cm.Labels["custom"] != "keep" {
		t.Fatalf("Update dropped extra fields/labels on guard ConfigMap: %+v", cm)
	}
	// Verify CAS backoff never exceeds recreateCASMaxBackoff (50ms).
	for attempt := 1; attempt <= recreateCASTries; attempt++ {
		for range 50 {
			if d := recreateCASBackoffDelay(attempt); d > recreateCASMaxBackoff {
				t.Fatalf("recreateCASBackoffDelay(%d) = %v, want <= %v", attempt, d, recreateCASMaxBackoff)
			}
		}
	}
}

func TestAE5RecreateGuardFailedRepoCapAndEmptyKeyPruning(t *testing.T) {
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute
	st := RecreateState{
		RecreatingUntil: now.Add(time.Minute), // orphan RecreatingUntil with empty owner
		FailedRepos: map[string]time.Time{
			"": now.Add(-time.Second),
		},
	}
	for i := range maxRecreateFailedRepos + 5 {
		st.FailedRepos[fmt.Sprintf("gcr.io/p/repo-%03d", i)] = now.Add(-time.Duration(maxRecreateFailedRepos+5-i) * time.Second)
	}
	pruned := st.pruned(keep, now)
	if !pruned.RecreatingUntil.IsZero() {
		t.Fatalf("orphan RecreatingUntil survived pruning: %v", pruned.RecreatingUntil)
	}
	// Exact writer expiry boundary (now == RecreatingUntil) clears owner and until.
	exactOwner := (RecreateState{RecreatingOwner: "w-exact", RecreatingUntil: now}).pruned(keep, now)
	if exactOwner.RecreatingOwner != "" || !exactOwner.RecreatingUntil.IsZero() {
		t.Fatalf("pruned at exact RecreatingUntil = %+v, want cleared owner and until", exactOwner)
	}
	if _, hasEmpty := pruned.FailedRepos[""]; hasEmpty {
		t.Fatal("empty key survived pruning")
	}
	if len(pruned.FailedRepos) != 64 {
		t.Fatalf("len(FailedRepos) = %d, want 64", len(pruned.FailedRepos))
	}
	// Oldest 5 (repo-000..repo-004) should have been evicted.
	for i := range 5 {
		if _, exists := pruned.FailedRepos[fmt.Sprintf("gcr.io/p/repo-%03d", i)]; exists {
			t.Fatalf("oldest repo-%03d survived eviction", i)
		}
	}
}

// TestAE5RecreateGuardDecodeAndSweepSafety checks AE-5 and SN-8: recreate-guard
// decoding and SweepRecreateGuards reject or skip foreign, dual-labeled
// (including snapshot-labeled), unlabeled, and terminating ConfigMaps, enforce
// recreateSweepSelector, and keep the clock-skew retention margin.
func TestAE5RecreateGuardDecodeAndSweepSafety(t *testing.T) {
	maps := newCASConfigMaps()
	store := New(maps, "ate-env")
	ctx := context.Background()
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute

	// 1. Mislabeled non-guard objects (e.g., ate-env-template-gc, ate-snap.*, kube-root-ca.crt)
	// must NEVER be deleted by SweepRecreateGuards.
	snapForeignName := snapshotObjectPrefix + "default.snap-1"
	for _, foreignName := range []string{TemplateEpochName, snapForeignName, "kube-root-ca.crt", "some-other-cm"} {
		maps.seed(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:              foreignName,
				Namespace:         "ate-env",
				Labels:            map[string]string{LabelRecreateGuard: "true"},
				CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
			},
			Data: map[string]string{dataRecreateState: "{}"},
		})
	}

	// 2. Dual-labeled guard carrying LabelAtespace, LabelTemplateAtespace, or
	// LabelSnapshotAtespace (SN-8), and unlabeled guards are rejected by
	// decodeRecreateState and skipped by SweepRecreateGuards.
	dualEnvName := RecreateObjectName("default", "dual-env")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dualEnvName,
			Namespace: "ate-env",
			Labels: map[string]string{
				LabelRecreateGuard: "true",
				LabelAtespace:      "default",
			},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "{}"},
	})
	if _, _, err := store.ReadRecreateState(ctx, "default", "dual-env"); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("ReadRecreateState on dual-labeled CM err = %v, want ErrInvalidRecord", err)
	}
	dualTmplName := RecreateObjectName("default", "dual-tmpl")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dualTmplName,
			Namespace: "ate-env",
			Labels: map[string]string{
				LabelRecreateGuard:    "true",
				LabelTemplateAtespace: "default",
			},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "{}"},
	})
	if _, _, err := store.ReadRecreateState(ctx, "default", "dual-tmpl"); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("ReadRecreateState on dual template-labeled CM err = %v, want ErrInvalidRecord", err)
	}
	dualSnapName := RecreateObjectName("default", "dual-snap")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dualSnapName,
			Namespace: "ate-env",
			Labels: map[string]string{
				LabelRecreateGuard:    "true",
				LabelSnapshotAtespace: "default",
			},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "{}"},
	})
	dualEmptySnapName := RecreateObjectName("default", "dual-empty-snap")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dualEmptySnapName,
			Namespace: "ate-env",
			Labels: map[string]string{
				LabelRecreateGuard:    "true",
				LabelSnapshotAtespace: "",
			},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "{}"},
	})
	for _, tmpl := range []string{"dual-snap", "dual-empty-snap"} {
		if _, _, err := store.ReadRecreateState(ctx, "default", tmpl); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("ReadRecreateState on %s err = %v, want ErrInvalidRecord", tmpl, err)
		}
		if _, err := store.AcquireRecreateReader(ctx, "default", tmpl, "u1", "r1", time.Minute, keep, now); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("AcquireRecreateReader on %s err = %v, want ErrInvalidRecord", tmpl, err)
		}
	}
	unlabeledName := RecreateObjectName("default", "unlabeled-guard")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              unlabeledName,
			Namespace:         "ate-env",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "{}"},
	})
	if _, _, err := store.ReadRecreateState(ctx, "default", "unlabeled-guard"); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("ReadRecreateState on unlabeled guard err = %v, want ErrInvalidRecord", err)
	}

	// 3. Terminating or finalizer-bearing guard ConfigMap (both together and standalone)
	// is rejected by Acquire and skipped by SweepRecreateGuards.
	termName := RecreateObjectName("default", "term-tmpl")
	delTS := metav1.NewTime(now.Add(-time.Minute))
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              termName,
			Namespace:         "ate-env",
			Labels:            map[string]string{LabelRecreateGuard: "true"},
			DeletionTimestamp: &delTS,
			Finalizers:        []string{"example.com/hold"},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "{}"},
	})
	delOnlyName := RecreateObjectName("default", "del-only")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              delOnlyName,
			Namespace:         "ate-env",
			Labels:            map[string]string{LabelRecreateGuard: "true"},
			DeletionTimestamp: &delTS,
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "{}"},
	})
	finOnlyName := RecreateObjectName("default", "fin-only")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              finOnlyName,
			Namespace:         "ate-env",
			Labels:            map[string]string{LabelRecreateGuard: "true"},
			Finalizers:        []string{"example.com/hold"},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "{}"},
	})
	for _, tmpl := range []string{"term-tmpl", "del-only", "fin-only"} {
		if _, err := store.AcquireRecreateReader(ctx, "default", tmpl, "u1", "r1", time.Minute, keep, now); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("AcquireRecreateReader on %s err = %v, want ErrInvalidRecord", tmpl, err)
		}
	}

	// 4. Null JSON and owner-without-until are rejected by decodeRecreateState.
	nullName := RecreateObjectName("default", "null-state")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              nullName,
			Namespace:         "ate-env",
			Labels:            map[string]string{LabelRecreateGuard: "true"},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Data: map[string]string{dataRecreateState: "null"},
	})
	if _, _, err := store.ReadRecreateState(ctx, "default", "null-state"); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("ReadRecreateState on null JSON err = %v, want ErrInvalidRecord", err)
	}
	zeroUntilName := RecreateObjectName("default", "zero-until")
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              zeroUntilName,
			Namespace:         "ate-env",
			Labels:            map[string]string{LabelRecreateGuard: "true"},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)),
		},
		Data: map[string]string{dataRecreateState: `{"recreating_owner":"w1"}`},
	})
	if _, _, err := store.ReadRecreateState(ctx, "default", "zero-until"); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("ReadRecreateState on owner-without-until err = %v, want ErrInvalidRecord", err)
	}

	// 5. Skew margin: failedRepo at 10m10s old is kept (< keep + 30s skew);
	// failedRepo at 10m31s old is swept.
	skewKeepName := RecreateObjectName("default", "skew-keep")
	rawKeep, _ := json.Marshal(RecreateState{FailedRepos: map[string]time.Time{"gcr.io/a/b": now.Add(-10*time.Minute - 10*time.Second)}})
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: skewKeepName, Namespace: "ate-env", Labels: map[string]string{LabelRecreateGuard: "true"}},
		Data:       map[string]string{dataRecreateState: string(rawKeep)},
	})
	skewSweepName := RecreateObjectName("default", "skew-sweep")
	rawSweep, _ := json.Marshal(RecreateState{FailedRepos: map[string]time.Time{"gcr.io/a/b": now.Add(-10*time.Minute - 31*time.Second)}})
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: skewSweepName, Namespace: "ate-env", Labels: map[string]string{LabelRecreateGuard: "true"}},
		Data:       map[string]string{dataRecreateState: string(rawSweep)},
	})

	deleted, sweepErr := store.SweepRecreateGuards(ctx, keep, now)
	// null-state (expired malformed) + skew-sweep should be deleted (2), and
	// sweepErr must report the deleted expired malformed guard.
	if deleted != 2 {
		t.Fatalf("SweepRecreateGuards deleted = %d, want 2 (err=%v)", deleted, sweepErr)
	}
	if !errors.Is(sweepErr, ErrInvalidRecord) {
		t.Fatalf("SweepRecreateGuards err = %v, want ErrInvalidRecord for deleted malformed guard", sweepErr)
	}
	for _, mustKeep := range []string{TemplateEpochName, snapForeignName, "kube-root-ca.crt", "some-other-cm", dualEnvName, dualTmplName, dualSnapName, dualEmptySnapName, unlabeledName, termName, delOnlyName, finOnlyName, zeroUntilName, skewKeepName} {
		if maps.get(mustKeep) == nil {
			t.Fatalf("SweepRecreateGuards wrongly deleted %s", mustKeep)
		}
	}
	if maps.get(nullName) != nil || maps.get(skewSweepName) != nil {
		t.Fatalf("expected %s and %s to be deleted", nullName, skewSweepName)
	}

	// Verify recreateSweepSelector is canonical and excludes snapshot-labeled
	// objects, and verify the second-line guard when List ignores LabelSelector.
	maps.mu.Lock()
	gotSel := maps.lastLabelSelector
	maps.ignoreLabelSelector = true
	maps.mu.Unlock()
	if gotSel != recreateSweepSelector {
		t.Fatalf("SweepRecreateGuards selector = %q, want %q", gotSel, recreateSweepSelector)
	}
	sweepSel, err := labels.Parse(recreateSweepSelector)
	if err != nil || sweepSel.String() != recreateSweepSelector {
		t.Fatalf("parse recreateSweepSelector %q = (%v, %v)", recreateSweepSelector, sweepSel, err)
	}
	if !sweepSel.Matches(labels.Set{LabelRecreateGuard: "true"}) ||
		sweepSel.Matches(labels.Set(maps.get(dualSnapName).Labels)) ||
		sweepSel.Matches(labels.Set(maps.get(dualEmptySnapName).Labels)) {
		t.Fatalf("recreateSweepSelector %q mismatched snapshot-labeled guards", recreateSweepSelector)
	}
	delUnfiltered, err := store.SweepRecreateGuards(ctx, keep, now)
	maps.mu.Lock()
	maps.ignoreLabelSelector = false
	maps.mu.Unlock()
	if delUnfiltered != 0 || err != nil {
		t.Fatalf("unfiltered SweepRecreateGuards = (%d, %v), want (0, nil)", delUnfiltered, err)
	}
	for _, mustKeep := range []string{snapForeignName, dualSnapName, dualEmptySnapName} {
		if maps.get(mustKeep) == nil {
			t.Fatalf("unfiltered SweepRecreateGuards wrongly deleted %s", mustKeep)
		}
	}

	// Sweep with math.MaxInt64 keepWindow must not overflow negative and delete skewKeepName.
	if delMax, err := store.SweepRecreateGuards(ctx, math.MaxInt64, now); err != nil || delMax != 0 || maps.get(skewKeepName) == nil {
		t.Fatalf("SweepRecreateGuards(MaxInt64) = (%d, %v), skewKeep present=%v, want (0, nil, true)", delMax, err, maps.get(skewKeepName) != nil)
	}

	// 6. Dual-labeled guard is excluded by envSelector / envAtespace and
	// Store.SweepOrphans never deletes it.
	dualCM := maps.get(dualEnvName)
	if got := envAtespace(dualCM); got != "" {
		t.Fatalf("envAtespace on dual-labeled guard = %q, want empty", got)
	}
	sel, err := labels.Parse(envSelector)
	if err != nil {
		t.Fatalf("parse envSelector: %v", err)
	}
	if sel.Matches(labels.Set(dualCM.Labels)) {
		t.Fatalf("envSelector %q matched dual-labeled guard", envSelector)
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	t.Cleanup(cancelRun)
	if err := store.Run(runCtx, 5*time.Second); err != nil {
		t.Fatalf("store.Run: %v", err)
	}
	orphansDeleted, err := store.SweepOrphans(ctx, func(context.Context, string) (map[string]string, error) {
		return map[string]string{}, nil
	}, time.Minute, now)
	if err != nil || orphansDeleted != 0 {
		t.Fatalf("SweepOrphans = (%d, %v), want (0, nil)", orphansDeleted, err)
	}
	if maps.get(dualEnvName) == nil {
		t.Fatalf("SweepOrphans wrongly deleted dual-labeled guard %s", dualEnvName)
	}
}

func TestAE5RecreateGuardSweepPaginationAndCancel(t *testing.T) {
	maps := newCASConfigMaps()
	store := New(maps, "ate-env")
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute

	// Seed 505 expired guards so pagination (page size 500) requires 2 List calls.
	for i := range recreateSweepPageSize + 5 {
		name := RecreateObjectName("default", fmt.Sprintf("t-%04d", i))
		maps.seed(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "ate-env",
				Labels:    map[string]string{LabelRecreateGuard: "true"},
			},
			Data: map[string]string{dataRecreateState: "{}"},
		})
	}

	// Cancel mid-sweep after 2 deletes.
	ctx, cancel := context.WithCancel(context.Background())
	delCount := 0
	maps.onBeforeOp = func(verb, name string, objs map[string]*corev1.ConfigMap) error {
		if verb == "delete" {
			delCount++
			if delCount == 2 {
				cancel()
			}
		}
		return nil
	}
	deleted, err := store.SweepRecreateGuards(ctx, keep, now)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-loop cancel err = %v, want context.Canceled", err)
	}
	if deleted != 2 {
		t.Fatalf("mid-loop cancel deleted = %d, want 2", deleted)
	}

	// Now sweep the rest across both pages.
	maps.onBeforeOp = nil
	listBefore := maps.verbs["list"]
	deleted, err = store.SweepRecreateGuards(context.Background(), keep, now)
	if err != nil {
		t.Fatalf("full paginated sweep err = %v", err)
	}
	if deleted != recreateSweepPageSize+3 {
		t.Fatalf("paginated sweep deleted = %d, want %d", deleted, recreateSweepPageSize+3)
	}
	if maps.verbs["list"]-listBefore < 2 {
		t.Fatalf("expected >= 2 paginated List calls, got %d", maps.verbs["list"]-listBefore)
	}
	assertOnlyAllowedVerbs(t, maps)

	// Repeated Continue token stops with an error instead of looping until ctx expires.
	repeatMaps := &repeatContinueConfigMaps{casConfigMaps: newCASConfigMaps()}
	repeatStore := New(repeatMaps, "ate-env")
	if _, err := repeatStore.SweepRecreateGuards(context.Background(), keep, now); err == nil || !strings.Contains(err.Error(), "repeated continue token") {
		t.Fatalf("repeated continue token err = %v, want repeated continue token error", err)
	}
	if repeatMaps.listCalls > 3 {
		t.Fatalf("repeated continue token made %d list calls, want <= 3", repeatMaps.listCalls)
	}
}

type repeatContinueConfigMaps struct {
	*casConfigMaps
	listCalls int
}

func (m *repeatContinueConfigMaps) List(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
	m.listCalls++
	return &corev1.ConfigMapList{
		ListMeta: metav1.ListMeta{Continue: "stuck-token"},
	}, nil
}
