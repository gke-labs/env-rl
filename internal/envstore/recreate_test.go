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

	mu            sync.Mutex
	objs          map[string]*corev1.ConfigMap
	nextRV        int64
	nextUID       int64
	verbs         map[string]int
	onBeforeOp    func(verb, name string, objs map[string]*corev1.ConfigMap) error
	forceEmptyUID bool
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
		if sel != nil && !sel.Matches(labels.Set(cm.Labels)) {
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

	// Missing UID / ResourceVersion returns ErrInvalidRecord on Acquire and Release.
	noMetaName := RecreateObjectName("default", "no-meta")
	rawNoMeta, _ := json.Marshal(RecreateState{
		RecreatingOwner: "w-nometa",
		RecreatingUntil: now.Add(90 * time.Second),
		Readers:         map[string]time.Time{"r-nometa": now.Add(90 * time.Second)},
	})
	maps.mu.Lock()
	maps.objs[noMetaName] = &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      noMetaName,
			Namespace: "ate-env",
			Labels:    map[string]string{LabelRecreateGuard: "true"},
		},
		Data: map[string]string{dataRecreateState: string(rawNoMeta)},
	}
	maps.mu.Unlock()
	if err := store.ReleaseRecreateReader(ctx, "default", "no-meta", "r-nometa", keep, now); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("ReleaseRecreateReader without UID/RV err = %v, want ErrInvalidRecord", err)
	}
	if err := store.ReleaseRecreateWriter(ctx, "default", "no-meta", "w-nometa", "", time.Time{}, keep, now); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("ReleaseRecreateWriter without UID/RV err = %v, want ErrInvalidRecord", err)
	}

	// Crashed writer TTL expiry: a second writer takes over after RecreatingUntil.
	if wres, err := store.AcquireRecreateWriter(ctx, "default", "crashed-w", "u1", "dead-owner", 90*time.Second, keep, now); err != nil || !wres.Acquired {
		t.Fatalf("AcquireRecreateWriter dead-owner: res=%+v err=%v", wres, err)
	}
	if wres, err := store.AcquireRecreateWriter(ctx, "default", "crashed-w", "u1", "new-owner", 90*time.Second, keep, now.Add(91*time.Second)); err != nil || !wres.Acquired || wres.Busy {
		t.Fatalf("AcquireRecreateWriter after crashed writer expiry = (%+v, err=%v), want Acquired=true", wres, err)
	}

	// 256-reader cap returns ErrRecreateReadersFull on the 257th distinct reader.
	capName := RecreateObjectName("default", "reader-cap")
	fullReaders := make(map[string]time.Time, maxRecreateReaders)
	for i := range maxRecreateReaders {
		fullReaders[fmt.Sprintf("r-%03d", i)] = now.Add(90 * time.Second)
	}
	rawFull, _ := json.Marshal(RecreateState{UID: "u1", Readers: fullReaders})
	maps.seed(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      capName,
			Namespace: "ate-env",
			Labels:    map[string]string{LabelRecreateGuard: "true"},
		},
		Data: map[string]string{dataRecreateState: string(rawFull)},
	})
	if _, err := store.AcquireRecreateReader(ctx, "default", "reader-cap", "u1", "r-overflow", 90*time.Second, keep, now); !errors.Is(err, ErrRecreateReadersFull) {
		t.Fatalf("257th reader err = %v, want ErrRecreateReadersFull", err)
	}
}

func TestAE5RecreateGuardFailedRepoCapAndEmptyKeyPruning(t *testing.T) {
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute
	st := RecreateState{
		FailedRepos: map[string]time.Time{
			"": now.Add(-time.Second),
		},
	}
	for i := range maxRecreateFailedRepos + 5 {
		st.FailedRepos[fmt.Sprintf("gcr.io/p/repo-%03d", i)] = now.Add(-time.Duration(maxRecreateFailedRepos+5-i) * time.Second)
	}
	pruned := st.pruned(keep, now)
	if _, hasEmpty := pruned.FailedRepos[""]; hasEmpty {
		t.Fatal("empty key survived pruning")
	}
	if len(pruned.FailedRepos) != maxRecreateFailedRepos {
		t.Fatalf("len(FailedRepos) = %d, want %d", len(pruned.FailedRepos), maxRecreateFailedRepos)
	}
	// Oldest 5 (repo-000..repo-004) should have been evicted.
	for i := range 5 {
		if _, exists := pruned.FailedRepos[fmt.Sprintf("gcr.io/p/repo-%03d", i)]; exists {
			t.Fatalf("oldest repo-%03d survived eviction", i)
		}
	}
}

func TestAE5RecreateGuardDecodeAndSweepSafety(t *testing.T) {
	maps := newCASConfigMaps()
	store := New(maps, "ate-env")
	ctx := context.Background()
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	keep := 10 * time.Minute

	// 1. Mislabeled non-guard objects (e.g., ate-env-template-gc, kube-root-ca.crt)
	// must NEVER be deleted by SweepRecreateGuards.
	for _, foreignName := range []string{TemplateEpochName, "kube-root-ca.crt", "some-other-cm"} {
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

	// 2. Dual-labeled guard carrying LabelAtespace or LabelTemplateAtespace is
	// rejected by decodeRecreateState and skipped by SweepRecreateGuards.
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

	// 3. Terminating / finalizer-bearing guard ConfigMap is rejected by Acquire
	// and skipped by SweepRecreateGuards.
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
	if _, err := store.AcquireRecreateReader(ctx, "default", "term-tmpl", "u1", "r1", time.Minute, keep, now); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("AcquireRecreateReader on terminating CM err = %v, want ErrInvalidRecord", err)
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
	for _, mustKeep := range []string{TemplateEpochName, "kube-root-ca.crt", "some-other-cm", dualEnvName, termName, zeroUntilName, skewKeepName} {
		if maps.get(mustKeep) == nil {
			t.Fatalf("SweepRecreateGuards wrongly deleted %s", mustKeep)
		}
	}
	if maps.get(nullName) != nil || maps.get(skewSweepName) != nil {
		t.Fatalf("expected %s and %s to be deleted", nullName, skewSweepName)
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
}
