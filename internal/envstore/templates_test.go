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
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
)

type listHookMaps struct {
	corev1client.ConfigMapInterface
	onList func(context.Context, metav1.ListOptions) (*corev1.ConfigMapList, error)
}

func (m *listHookMaps) List(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
	return m.onList(ctx, opts)
}

type createHookMaps struct {
	corev1client.ConfigMapInterface
	onCreate func(context.Context, *corev1.ConfigMap, metav1.CreateOptions) (*corev1.ConfigMap, error)
}

func (m *createHookMaps) Create(ctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
	return m.onCreate(ctx, cm, opts)
}

type recordedDelete struct {
	name string
	opts metav1.DeleteOptions
}

type strictRecorder struct {
	mu      sync.Mutex
	seq     int64
	updates []*corev1.ConfigMap
	deletes []recordedDelete
}

// installStrictConfigMaps stamps UID, ResourceVersion, and CreationTimestamp
// on creates and enforces optimistic concurrency (UID and ResourceVersion) on
// updates and DeleteOptions.Preconditions on deletes, recording each request
// before mutating it.
func installStrictConfigMaps(client *fake.Clientset) *strictRecorder {
	rec := &strictRecorder{seq: 100}
	gr := schema.GroupResource{Resource: "configmaps"}
	client.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		rec.mu.Lock()
		defer rec.mu.Unlock()
		rec.seq++
		cm.UID = types.UID(fmt.Sprintf("cm-uid-%d", rec.seq))
		cm.ResourceVersion = strconv.FormatInt(rec.seq, 10)
		if cm.CreationTimestamp.IsZero() {
			cm.CreationTimestamp = metav1.Now()
		}
		return false, nil, nil
	})
	client.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cm := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		rec.mu.Lock()
		defer rec.mu.Unlock()
		rec.updates = append(rec.updates, cm.DeepCopy())
		curObj, err := client.Tracker().Get(action.GetResource(), action.GetNamespace(), cm.Name)
		if err != nil {
			return true, nil, err
		}
		cur := curObj.(*corev1.ConfigMap)
		if cm.ResourceVersion != cur.ResourceVersion || cm.UID != cur.UID {
			return true, nil, apierrors.NewConflict(gr, cm.Name, fmt.Errorf("got uid=%q rv=%q, want uid=%q rv=%q", cm.UID, cm.ResourceVersion, cur.UID, cur.ResourceVersion))
		}
		rec.seq++
		cm.ResourceVersion = strconv.FormatInt(rec.seq, 10)
		cm.CreationTimestamp = cur.CreationTimestamp
		return false, nil, nil
	})
	client.PrependReactor("delete", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		da := action.(k8stesting.DeleteActionImpl)
		rec.mu.Lock()
		defer rec.mu.Unlock()
		rec.deletes = append(rec.deletes, recordedDelete{name: da.GetName(), opts: *da.DeleteOptions.DeepCopy()})
		curObj, err := client.Tracker().Get(action.GetResource(), action.GetNamespace(), da.GetName())
		if err != nil {
			return true, nil, err
		}
		cur := curObj.(*corev1.ConfigMap)
		if pre := da.DeleteOptions.Preconditions; pre != nil {
			if (pre.UID != nil && *pre.UID != cur.UID) || (pre.ResourceVersion != nil && *pre.ResourceVersion != cur.ResourceVersion) {
				return true, nil, apierrors.NewConflict(gr, da.GetName(), errors.New("precondition failed"))
			}
		}
		return false, nil, nil
	})
	return rec
}

func newTemplateStore(t *testing.T, objects ...runtime.Object) (*TemplateStore, *fake.Clientset, *strictRecorder) {
	t.Helper()
	client := fake.NewSimpleClientset(objects...)
	rec := installStrictConfigMaps(client)
	s := NewTemplateStore(client.CoreV1().ConfigMaps(testNamespace), testNamespace)
	if err := s.Run(t.Context(), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	return s, client, rec
}

func waitForTemplate(t *testing.T, s *TemplateStore, atespace, name string, done func(TemplateRecord, bool) bool) TemplateRecord {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, ok, err := s.Get(atespace, name)
		if err != nil {
			t.Fatalf("Get(%s, %s): %v", atespace, name, err)
		}
		if done(got, ok) {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("template informer did not reach wanted state for %s/%s; last: %+v, %v", atespace, name, got, ok)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTemplateStoreCreateGetReadUpdateAndEncoding(t *testing.T) {
	s, client, rec := newTemplateStore(t)
	ctx := t.Context()
	// Non-UTC input with sub-second nanoseconds must round-trip in UTC with
	// exact nanosecond precision.
	loc := time.FixedZone("UTC+3", 3*3600)
	lastUsed := time.Date(2026, 12, 25, 9, 10, 11, 123456789, loc)
	gcTime := lastUsed.Add(42 * time.Nanosecond)

	created, err := s.Create(ctx, TemplateRecord{
		Atespace:       "team",
		Template:       "base-0123456789ab",
		UID:            "uid-1",
		LastUsed:       lastUsed,
		GC:             TemplateGCDeleting,
		GCTime:         gcTime,
		DeleteFailures: 2,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !created.LastUsed.Equal(lastUsed) || created.LastUsed.Location() != time.UTC ||
		!created.GCTime.Equal(gcTime) || created.GC != TemplateGCDeleting || created.DeleteFailures != 2 {
		t.Fatalf("created = %+v, want exact UTC timestamps and fields", created)
	}

	got := waitForTemplate(t, s, "team", "base-0123456789ab", func(_ TemplateRecord, ok bool) bool { return ok })
	if !got.SameVersion(created) || !got.LastUsed.Equal(lastUsed) || !got.GCTime.Equal(gcTime) {
		t.Fatalf("Get = %+v, want %+v", got, created)
	}

	cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, "ate-env-tmpl.team.base-0123456789ab", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("ConfigMap missing: %v", err)
	}
	if cm.Labels[LabelTemplateAtespace] != "team" || len(cm.Labels) != 1 {
		t.Errorf("labels = %v, want only %s=team", cm.Labels, LabelTemplateAtespace)
	}
	if !strings.HasSuffix(cm.Data[dataLastUsed], "Z") || !strings.HasSuffix(cm.Data[dataGCTime], "Z") {
		t.Errorf("data = %v, want UTC RFC3339Nano timestamps", cm.Data)
	}

	// Duplicate Create returns ErrObjectChanged; Adopt leaves it untouched.
	if _, err := s.Create(ctx, TemplateRecord{
		Atespace: "team", Template: "base-0123456789ab", UID: "uid-2", LastUsed: lastUsed.Add(time.Hour),
	}); !errors.Is(err, ErrObjectChanged) {
		t.Fatalf("duplicate Create = %v, want ErrObjectChanged", err)
	}
	if adopted, err := s.Adopt(ctx, "team", "base-0123456789ab", "uid-2", lastUsed.Add(time.Hour)); err != nil || adopted {
		t.Fatalf("Adopt existing = (%v, %v), want (false, nil)", adopted, err)
	}
	if adopted, err := s.Adopt(ctx, "team", "other-0123456789ab", "uid-9", lastUsed); err != nil || !adopted {
		t.Fatalf("Adopt new = (%v, %v), want (true, nil)", adopted, err)
	}

	// Update clears the mark for the same uid and preserves delete_failures.
	cleared, err := s.Update(ctx, TemplateRecord{
		Atespace:       "team",
		Template:       "base-0123456789ab",
		UID:            "uid-1",
		LastUsed:       lastUsed.Add(time.Minute),
		DeleteFailures: 2,
	}, got)
	if err != nil {
		t.Fatalf("Update same uid: %v", err)
	}
	if cleared.SameVersion(got) || cleared.GC != "" || !cleared.GCTime.IsZero() || cleared.DeleteFailures != 2 {
		t.Fatalf("cleared = %+v, want new version, unmarked, delete_failures=2", cleared)
	}
	cm, _ = client.CoreV1().ConfigMaps(testNamespace).Get(ctx, "ate-env-tmpl.team.base-0123456789ab", metav1.GetOptions{})
	if _, hasGC := cm.Data[dataGC]; hasGC {
		t.Errorf("unmarked data still has gc: %v", cm.Data)
	}
	if _, hasGCTime := cm.Data[dataGCTime]; hasGCTime {
		t.Errorf("unmarked data still has gc_time: %v", cm.Data)
	}

	// Stale Update fails with ErrObjectChanged.
	if _, err := s.Update(ctx, TemplateRecord{
		Atespace: "team", Template: "base-0123456789ab", UID: "uid-1", LastUsed: lastUsed.Add(2 * time.Minute),
	}, got); !errors.Is(err, ErrObjectChanged) {
		t.Fatalf("stale Update = %v, want ErrObjectChanged", err)
	}

	// Update replaces a record in place for another uid and resets delete_failures.
	replaced, err := s.Update(ctx, TemplateRecord{
		Atespace: "team",
		Template: "base-0123456789ab",
		UID:      "uid-2",
		LastUsed: lastUsed.Add(3 * time.Minute),
	}, cleared)
	if err != nil {
		t.Fatalf("Update other uid: %v", err)
	}
	if replaced.UID != "uid-2" || replaced.DeleteFailures != 0 || replaced.objectUID != cleared.objectUID {
		t.Fatalf("replaced = %+v, want uid-2 in place with 0 failures", replaced)
	}
	rec.mu.Lock()
	if len(rec.updates) != 3 || rec.updates[0].UID != got.objectUID || rec.updates[0].ResourceVersion != got.resourceVersion {
		t.Errorf("recorded updates = %d (first uid/rv mismatch)", len(rec.updates))
	}
	rec.mu.Unlock()

	// Update rejects missing identity and mismatched key before calling K8s.
	client.ClearActions()
	if _, err := s.Update(ctx, replaced, TemplateRecord{Atespace: "team", Template: "base-0123456789ab"}); err == nil {
		t.Error("Update without identity succeeded")
	}
	if _, err := s.Update(ctx, TemplateRecord{
		Atespace: "other", Template: "base-0123456789ab", UID: "uid-2", LastUsed: lastUsed,
	}, replaced); err == nil {
		t.Error("Update changing atespace succeeded")
	}
	if len(client.Actions()) != 0 {
		t.Errorf("invalid Update made K8s calls: %v", client.Actions())
	}

	// Update of a deleted object returns ErrObjectChanged.
	if err := client.CoreV1().ConfigMaps(testNamespace).Delete(ctx, cm.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Update(ctx, replaced, replaced); !errors.Is(err, ErrObjectChanged) {
		t.Fatalf("Update after delete = %v, want ErrObjectChanged", err)
	}

	// Max-length DNS-1123 labels (63 + 63) succeed and stay within 253 bytes.
	maxLabel := strings.Repeat("a", 63)
	if n := len(TemplateObjectName(maxLabel, maxLabel)); n != 140 {
		t.Fatalf("len(TemplateObjectName(63, 63)) = %d, want 140", n)
	}
	if _, err := s.Create(ctx, TemplateRecord{Atespace: maxLabel, Template: maxLabel, UID: "u", LastUsed: lastUsed}); err != nil {
		t.Fatalf("Create max-length DNS labels: %v", err)
	}

	// Invalid keys and fields are rejected with zero K8s calls.
	client.ClearActions()
	badKeys := [][2]string{
		{"", "tmpl"},
		{"team", ""},
		{"Team", "tmpl"},
		{"a.b", "tmpl"},
		{"team", "a.b"},
		{"team", "a,metadata.namespace=x"},
		{strings.Repeat("a", 64), "tmpl"},
		{"team", strings.Repeat("a", 64)},
	}
	for _, k := range badKeys {
		if _, ok, err := s.Get(k[0], k[1]); ok || err != nil {
			t.Errorf("Get(%q, %q) = (%v, %v), want (false, nil)", k[0], k[1], ok, err)
		}
		if _, _, err := s.Read(ctx, k[0], k[1]); err == nil {
			t.Errorf("Read(%q, %q) succeeded, want error", k[0], k[1])
		}
		if _, err := s.Create(ctx, TemplateRecord{Atespace: k[0], Template: k[1], UID: "u", LastUsed: lastUsed}); err == nil {
			t.Errorf("Create(%q, %q) succeeded, want error", k[0], k[1])
		}
	}
	badRecords := []TemplateRecord{
		{Atespace: "team", Template: "t", LastUsed: lastUsed},
		{Atespace: "team", Template: "t", UID: "u"},
		{Atespace: "team", Template: "t", UID: "u", LastUsed: lastUsed, DeleteFailures: -1},
		{Atespace: "team", Template: "t", UID: "u", LastUsed: lastUsed, GCTime: gcTime},
		{Atespace: "team", Template: "t", UID: "u", LastUsed: lastUsed, GC: TemplateGCDeleting},
		{Atespace: "team", Template: "t", UID: "u", LastUsed: lastUsed, GC: TemplateGCFailed},
		{Atespace: "team", Template: "t", UID: "u", LastUsed: lastUsed, GC: "bogus", GCTime: gcTime},
	}
	for i, br := range badRecords {
		if _, err := s.Create(ctx, br); err == nil {
			t.Errorf("badRecords[%d] Create succeeded, want error", i)
		}
	}
	if len(client.Actions()) != 0 {
		t.Errorf("invalid calls hit K8s: %v", client.Actions())
	}

	// Plain RFC3339 without fractional seconds decodes cleanly.
	plain := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      TemplateObjectName("team", "plain"),
			Namespace: testNamespace,
			Labels:    map[string]string{LabelTemplateAtespace: "team"},
		},
		Data: map[string]string{dataUID: "u1", dataLastUsed: "2026-12-25T06:00:00Z"},
	}
	if _, err := client.CoreV1().ConfigMaps(testNamespace).Create(ctx, plain, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	pr, found, err := s.Read(ctx, "team", "plain")
	if err != nil || !found || !pr.LastUsed.Equal(time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)) {
		t.Fatalf("Read plain RFC3339 = (%+v, %v, %v)", pr, found, err)
	}

	// Malformed ConfigMaps return ErrInvalidRecord from Read.
	ts := "2026-12-25T06:00:00Z"
	zeroTS := time.Time{}.UTC().Format(time.RFC3339Nano)
	malformed := []struct {
		name   string
		labels map[string]string
		data   map[string]string
	}{
		{"no-uid", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataLastUsed: ts}},
		{"no-last-used", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u"}},
		{"zero-last-used", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: zeroTS}},
		{"bad-last-used", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: "nope"}},
		{"bad-gc", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataGC: "other", dataGCTime: ts}},
		{"deleting-no-time", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataGC: TemplateGCDeleting}},
		{"deleting-zero-time", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataGC: TemplateGCDeleting, dataGCTime: zeroTS}},
		{"deleting-bad-time", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataGC: TemplateGCDeleting, dataGCTime: "nope"}},
		{"failed-no-time", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataGC: TemplateGCFailed}},
		{"neg-failures", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataDeleteFailures: "-1"}},
		{"bad-failures", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataDeleteFailures: "abc"}},
		{"wrong-label", map[string]string{LabelTemplateAtespace: "other"}, map[string]string{dataUID: "u", dataLastUsed: ts}},
		{"bad-delete-failure-time", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataDeleteFailures: "1", dataDeleteFailTime: "nope"}},
		{"zero-delete-failure-time", map[string]string{LabelTemplateAtespace: "team"}, map[string]string{dataUID: "u", dataLastUsed: ts, dataDeleteFailures: "1", dataDeleteFailTime: time.Time{}.UTC().Format(time.RFC3339Nano)}},
		{"no-label", nil, map[string]string{dataUID: "u", dataLastUsed: ts}},
	}
	for _, tc := range malformed {
		obj := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      TemplateObjectName("team", tc.name),
				Namespace: testNamespace,
				Labels:    tc.labels,
			},
			Data: tc.data,
		}
		if _, err := client.CoreV1().ConfigMaps(testNamespace).Create(ctx, obj, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, found, err := s.Read(ctx, "team", tc.name); found || !errors.Is(err, ErrInvalidRecord) {
			t.Errorf("Read(%s) = (found=%v, err=%v), want (false, ErrInvalidRecord)", tc.name, found, err)
		}
	}
}

func TestTemplateStoreMakesOnlyTheCallsOfVerbs(t *testing.T) {
	s, client, _ := newTemplateStore(t)
	ctx := t.Context()
	now := time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)

	// Verify Run's list selectors before issuing writes. Watch is checked
	// after waitForTemplate below because HasSynced turns true on the initial
	// list before the reflector starts watching.
	var sawLabelList, sawEpochList bool
	for _, a := range client.Actions() {
		if la, ok := a.(k8stesting.ListActionImpl); ok {
			r := la.GetListRestrictions()
			if r.Labels.String() == LabelTemplateAtespace {
				sawLabelList = true
			}
			if r.Fields.String() == "metadata.name="+TemplateEpochName {
				sawEpochList = true
			}
		}
	}
	if !sawLabelList || !sawEpochList {
		t.Fatalf("Run selectors: labelList=%v epochList=%v, want both true", sawLabelList, sawEpochList)
	}

	r, err := s.Create(ctx, TemplateRecord{Atespace: "team", Template: "t1", UID: "u1", LastUsed: now})
	if err != nil {
		t.Fatal(err)
	}
	r.LastUsed = now.Add(time.Second)
	updated, err := s.Update(ctx, r, r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Adopt(ctx, "team", "t2", "u2", now); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Read(ctx, "team", "t1"); err != nil {
		t.Fatal(err)
	}
	waitForTemplate(t, s, "team", "t2", func(_ TemplateRecord, ok bool) bool { return ok })
	sawLabelWatch := false
	for _, a := range client.Actions() {
		if wa, ok := a.(k8stesting.WatchActionImpl); ok && wa.GetWatchRestrictions().Labels.String() == LabelTemplateAtespace {
			sawLabelWatch = true
		}
	}
	if !sawLabelWatch {
		t.Fatal("Run did not start a watch with LabelTemplateAtespace selector")
	}
	if _, err := s.TouchEpoch(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TouchEpoch(ctx, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.ReadEpoch(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := s.SweepOrphans(ctx, map[string]map[string]string{"team": {"t1": "u1"}}, now.Add(2*time.Minute)); n != 1 || err != nil {
		t.Fatalf("SweepOrphans = (%d, %v), want (1, nil)", n, err)
	}
	if err := s.Delete(ctx, updated); err != nil {
		t.Fatalf("Delete = %v", err)
	}

	used := map[string]bool{}
	for _, a := range client.Actions() {
		if a.GetResource().Resource != "configmaps" {
			t.Errorf("called %s on %s, want only configmaps", a.GetVerb(), a.GetResource().Resource)
		}
		used[a.GetVerb()] = true
	}
	want := map[string]bool{}
	for _, v := range Verbs {
		want[v] = true
	}
	if !maps.Equal(used, want) {
		t.Errorf("verbs = %v, want %v", slices.Sorted(maps.Keys(used)), Verbs)
	}
}

func TestTemplateStoreRunAndWaitForSync(t *testing.T) {
	t.Run("forbidden_first_list", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "", errors.New("no Role"))
		})
		err := NewTemplateStore(client.CoreV1().ConfigMaps(testNamespace), testNamespace).Run(t.Context(), 200*time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "--environment-metadata") {
			t.Fatalf("Run = %v, want error naming --environment-metadata", err)
		}
	})

	t.Run("epoch_read_failure", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		client.PrependReactor("list", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.ListActionImpl).GetListRestrictions().Fields.String() == "metadata.name="+TemplateEpochName {
				return true, nil, errors.New("epoch list failed")
			}
			return false, nil, nil
		})
		err := NewTemplateStore(client.CoreV1().ConfigMaps(testNamespace), testNamespace).Run(t.Context(), 2*time.Second)
		if err == nil || !strings.Contains(err.Error(), "epoch list failed") {
			t.Fatalf("Run = %v, want epoch list failure", err)
		}
	})

	t.Run("seeds_cached_epoch_without_writing", func(t *testing.T) {
		enabled := time.Date(2026, 12, 25, 5, 0, 0, 0, time.UTC)
		beat := enabled.Add(time.Minute)
		s, client, _ := newTemplateStore(t, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: TemplateEpochName, Namespace: testNamespace, UID: "ep-1", ResourceVersion: "1"},
			Data: map[string]string{
				dataEnabledSince: enabled.Format(time.RFC3339Nano),
				dataHeartbeat:    beat.Format(time.RFC3339Nano),
			},
		})
		ep, ok := s.CachedEpoch()
		if !ok || !ep.EnabledSince.Equal(enabled) || !ep.Heartbeat.Equal(beat) {
			t.Fatalf("CachedEpoch = (%+v, %v), want (%s, %s)", ep, ok, enabled, beat)
		}
		for _, a := range client.Actions() {
			if v := a.GetVerb(); v != "list" && v != "watch" {
				t.Errorf("Run issued unexpected verb %q", v)
			}
		}
	})

	t.Run("wait_for_sync_respects_cancel_and_sync", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		s := NewTemplateStore(client.CoreV1().ConfigMaps(testNamespace), testNamespace)
		if s.HasSynced() {
			t.Fatal("HasSynced before Run = true")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if err := s.WaitForSync(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitForSync before Run = %v, want DeadlineExceeded", err)
		}
		if err := s.Run(t.Context(), 2*time.Second); err != nil {
			t.Fatal(err)
		}
		if !s.HasSynced() {
			t.Fatal("HasSynced after Run = false")
		}
		if err := s.WaitForSync(t.Context()); err != nil {
			t.Fatalf("WaitForSync after Run = %v", err)
		}
	})

	t.Run("read_bypasses_lagging_informer", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		installStrictConfigMaps(client)
		events := watch.NewFakeWithChanSize(10, false)
		client.PrependWatchReactor("configmaps", func(k8stesting.Action) (bool, watch.Interface, error) {
			return true, events, nil
		})
		s := NewTemplateStore(client.CoreV1().ConfigMaps(testNamespace), testNamespace)
		if err := s.Run(t.Context(), 2*time.Second); err != nil {
			t.Fatal(err)
		}
		t0 := time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)
		created, err := s.Create(t.Context(), TemplateRecord{Atespace: "team", Template: "t1", UID: "u1", LastUsed: t0})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := s.Get("team", "t1"); ok || err != nil {
			t.Fatalf("lagging Get = (%v, %v), want (false, nil)", ok, err)
		}
		got, ok, err := s.Read(t.Context(), "team", "t1")
		if err != nil || !ok || !got.SameVersion(created) {
			t.Fatalf("Read = (%+v, %v, %v), want %+v", got, ok, err, created)
		}
	})
}

// TestTG13OrphanSweepIgnoresTemplateRecords checks TG-13: the environment
// informer and EM-7 orphan sweep ignore template records and the epoch object,
// and the template informer and TG-17 orphan sweep ignore environment records
// and the epoch object.
func TestTG13OrphanSweepIgnoresTemplateRecords(t *testing.T) {
	ctx := t.Context()
	old := time.Now().UTC()
	now := old.Add(2 * time.Hour)
	oldMeta := metav1.NewTime(old)

	client := fake.NewSimpleClientset(
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: ObjectName("team", "env-live"), Namespace: testNamespace,
				UID: "e-1", ResourceVersion: "1", CreationTimestamp: oldMeta,
				Labels: map[string]string{LabelAtespace: "team"},
			},
			Data: map[string]string{dataUID: "actor-live", dataLabels: "{}"},
		},
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: ObjectName("team", "env-orphan"), Namespace: testNamespace,
				UID: "e-2", ResourceVersion: "2", CreationTimestamp: oldMeta,
				Labels: map[string]string{LabelAtespace: "team"},
			},
			Data: map[string]string{dataUID: "actor-gone", dataLabels: "{}"},
		},
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: "foreign", Namespace: testNamespace,
				UID: "f-1", ResourceVersion: "6", CreationTimestamp: oldMeta,
			},
		},
	)
	installStrictConfigMaps(client)
	mapsClient := client.CoreV1().ConfigMaps(testNamespace)

	// Write the template records and epoch through TemplateStore itself so
	// this test exercises the labels that Create and TouchEpoch emit.
	tmplStore := NewTemplateStore(mapsClient, testNamespace)
	for _, r := range []TemplateRecord{
		{Atespace: "team", Template: "tmpl-live", UID: "tmpl-uid-live", LastUsed: old},
		{Atespace: "team", Template: "tmpl-orphan", UID: "tmpl-uid-gone", LastUsed: old},
	} {
		if _, err := tmplStore.Create(ctx, r); err != nil {
			t.Fatalf("Create(%s): %v", r.Template, err)
		}
	}
	if _, err := tmplStore.TouchEpoch(ctx, old); err != nil {
		t.Fatalf("TouchEpoch: %v", err)
	}

	envStore := New(mapsClient, testNamespace)
	if err := envStore.Run(ctx, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := tmplStore.Run(ctx, 5*time.Second); err != nil {
		t.Fatal(err)
	}

	// Environment informer holds only environment objects.
	var envNames []string
	for _, obj := range envStore.informer.GetStore().List() {
		envNames = append(envNames, obj.(*corev1.ConfigMap).Name)
	}
	slices.Sort(envNames)
	if want := []string{ObjectName("team", "env-live"), ObjectName("team", "env-orphan")}; !slices.Equal(envNames, want) {
		t.Fatalf("env informer objects = %v, want %v", envNames, want)
	}
	if _, ok, err := envStore.Get("team", "tmpl-live"); ok || err != nil {
		t.Errorf("envStore.Get(tmpl-live) = (%v, %v), want (false, nil)", ok, err)
	}
	if matched := envStore.Match("team", nil); len(matched) != 2 {
		t.Errorf("envStore.Match = %+v, want only the 2 env records", matched)
	}
	if expired := envStore.Expired(now); len(expired) != 0 {
		t.Errorf("envStore.Expired = %+v, want empty", expired)
	}

	// Template informer holds only template records (neither env nor epoch).
	var tmplNames []string
	for _, obj := range tmplStore.informer.GetStore().List() {
		tmplNames = append(tmplNames, obj.(*corev1.ConfigMap).Name)
	}
	slices.Sort(tmplNames)
	if want := []string{TemplateObjectName("team", "tmpl-live"), TemplateObjectName("team", "tmpl-orphan")}; !slices.Equal(tmplNames, want) {
		t.Fatalf("template informer objects = %v, want %v", tmplNames, want)
	}
	if _, ok, err := tmplStore.Get("team", "env-live"); ok || err != nil {
		t.Errorf("tmplStore.Get(env-live) = (%v, %v), want (false, nil)", ok, err)
	}

	// EM-7 sweep deletes only env-orphan.
	n, err := envStore.SweepOrphans(ctx, actorsOf(map[string]map[string]string{"team": {"env-live": "actor-live"}}), OrphanGrace, now)
	if n != 1 || err != nil {
		t.Fatalf("envStore.SweepOrphans = (%d, %v), want (1, nil)", n, err)
	}
	for _, keep := range []string{
		ObjectName("team", "env-live"),
		TemplateObjectName("team", "tmpl-live"),
		TemplateObjectName("team", "tmpl-orphan"),
		TemplateEpochName,
		"foreign",
	} {
		if _, err := mapsClient.Get(ctx, keep, metav1.GetOptions{}); err != nil {
			t.Errorf("after EM-7 sweep, %s missing: %v", keep, err)
		}
	}

	// TG-17 sweep deletes only tmpl-orphan, leaving env-live, epoch, and foreign.
	n, err = tmplStore.SweepOrphans(ctx, map[string]map[string]string{"team": {"tmpl-live": "tmpl-uid-live"}}, now)
	if n != 1 || err != nil {
		t.Fatalf("tmplStore.SweepOrphans = (%d, %v), want (1, nil)", n, err)
	}
	left, err := mapsClient.List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var leftNames []string
	for _, cm := range left.Items {
		leftNames = append(leftNames, cm.Name)
	}
	slices.Sort(leftNames)
	wantLeft := []string{
		TemplateEpochName,
		TemplateObjectName("team", "tmpl-live"),
		ObjectName("team", "env-live"),
		"foreign",
	}
	slices.Sort(wantLeft)
	if !slices.Equal(leftNames, wantLeft) {
		t.Fatalf("remaining ConfigMaps = %v, want %v", leftNames, wantLeft)
	}

	// A dual-labeled ConfigMap carrying LabelAtespace is also skipped by
	// TemplateStore.SweepOrphans as a second guard.
	dual := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: TemplateObjectName("team", "dual"), Namespace: testNamespace,
			Labels: map[string]string{LabelAtespace: "team", LabelTemplateAtespace: "team"},
		},
		Data: map[string]string{dataUID: "gone", dataLastUsed: old.Format(time.RFC3339Nano)},
	}
	if _, err := mapsClient.Create(ctx, dual, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForTemplate(t, tmplStore, "team", "dual", func(_ TemplateRecord, ok bool) bool { return ok })
	if n, err := tmplStore.SweepOrphans(ctx, map[string]map[string]string{"team": {"tmpl-live": "tmpl-uid-live"}}, now); n != 0 || err != nil {
		t.Fatalf("SweepOrphans with dual-labeled object = (%d, %v), want (0, nil)", n, err)
	}

	// The environment store neither reads nor deletes the dual-labeled
	// record, even when its informer holds a copy (a watch that ignores the
	// selector): the sweep and reads guard on LabelTemplateAtespace before
	// decoding.
	createdDual, err := mapsClient.Get(ctx, dual.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := envStore.informer.GetStore().Add(createdDual); err != nil {
		t.Fatal(err)
	}
	if n, err := envStore.SweepOrphans(ctx, actorsOf(map[string]map[string]string{"team": {"env-live": "actor-live"}}), OrphanGrace, now); n != 0 || err != nil {
		t.Fatalf("envStore.SweepOrphans with dual-labeled object = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := mapsClient.Get(ctx, dual.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("envStore.SweepOrphans deleted the dual-labeled template record: %v", err)
	}
	if matched := envStore.Match("team", nil); len(matched) != 1 {
		t.Errorf("envStore.Match with dual-labeled object = %+v, want only env-live", matched)
	}
}

func TestTemplateStoreEpoch(t *testing.T) {
	ctx := t.Context()
	t0 := time.Date(2026, 12, 25, 6, 0, 0, 123, time.UTC)

	t.Run("lifecycle_and_boundaries", func(t *testing.T) {
		s, client, _ := newTemplateStore(t)
		if _, ok := s.CachedEpoch(); ok {
			t.Fatal("CachedEpoch before TouchEpoch = true")
		}
		if _, err := s.TouchEpoch(ctx, time.Time{}); err == nil {
			t.Fatal("TouchEpoch(zero) succeeded")
		}

		ep, err := s.TouchEpoch(ctx, t0)
		if err != nil {
			t.Fatalf("TouchEpoch create: %v", err)
		}
		if !ep.EnabledSince.Equal(t0) || !ep.Heartbeat.Equal(t0) {
			t.Fatalf("ep = %+v, want %s", ep, t0)
		}
		cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, TemplateEpochName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(cm.Labels) != 0 {
			t.Errorf("epoch labels = %v, want none", cm.Labels)
		}

		// Exactly 3 sweep intervals (15m) is not stale: keeps enabled_since.
		t1 := t0.Add(TemplateEpochStaleAfter)
		ep, err = s.TouchEpoch(ctx, t1)
		if err != nil {
			t.Fatalf("TouchEpoch at 15m: %v", err)
		}
		if !ep.EnabledSince.Equal(t0) || !ep.Heartbeat.Equal(t1) {
			t.Fatalf("ep at 15m = %+v, want enabled_since=%s heartbeat=%s", ep, t0, t1)
		}

		// A heartbeat at or ahead of now does not move backward or write.
		client.ClearActions()
		ep, err = s.TouchEpoch(ctx, t1.Add(-10*time.Second))
		if err != nil {
			t.Fatalf("TouchEpoch slower clock: %v", err)
		}
		if !ep.EnabledSince.Equal(t0) || !ep.Heartbeat.Equal(t1) {
			t.Fatalf("ep slower clock = %+v, want heartbeat=%s", ep, t1)
		}
		for _, a := range client.Actions() {
			if a.GetVerb() == "update" || a.GetVerb() == "create" {
				t.Errorf("slower clock wrote epoch: %s", a.GetVerb())
			}
		}

		// 15m + 1ns is strictly older: resets enabled_since.
		t2 := t1.Add(TemplateEpochStaleAfter + time.Nanosecond)
		ep, err = s.TouchEpoch(ctx, t2)
		if err != nil {
			t.Fatalf("TouchEpoch at 15m+1ns: %v", err)
		}
		if !ep.EnabledSince.Equal(t2) || !ep.Heartbeat.Equal(t2) {
			t.Fatalf("ep at 15m+1ns = %+v, want reset to %s", ep, t2)
		}

		// EffectiveLastUse picks the later timestamp.
		if got := EffectiveLastUse(t0, t2); !got.Equal(t2) {
			t.Errorf("EffectiveLastUse(old, epoch) = %s, want %s", got, t2)
		}
		if got := EffectiveLastUse(t2.Add(time.Minute), t2); !got.Equal(t2.Add(time.Minute)) {
			t.Errorf("EffectiveLastUse(new, epoch) = %s, want %s", got, t2.Add(time.Minute))
		}
		if got := EffectiveLastUse(t0, time.Time{}); !got.Equal(t0) {
			t.Errorf("EffectiveLastUse(old, zero) = %s, want %s", got, t0)
		}
	})

	t.Run("already_exists_and_conflict_and_not_found_retry", func(t *testing.T) {
		s, client, _ := newTemplateStore(t)
		gr := schema.GroupResource{Resource: "configmaps"}
		gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
		winner := t0.Add(-time.Second)

		racedCreate := false
		client.PrependReactor("create", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if !racedCreate {
				racedCreate = true
				_ = client.Tracker().Add(&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: TemplateEpochName, Namespace: testNamespace, UID: "w-1", ResourceVersion: "50"},
					Data: map[string]string{
						dataEnabledSince: winner.Format(time.RFC3339Nano),
						dataHeartbeat:    winner.Format(time.RFC3339Nano),
					},
				})
				return true, nil, apierrors.NewAlreadyExists(gr, TemplateEpochName)
			}
			return false, nil, nil
		})
		ep, err := s.TouchEpoch(ctx, t0)
		if err != nil {
			t.Fatalf("TouchEpoch after AlreadyExists: %v", err)
		}
		if !ep.EnabledSince.Equal(winner) || !ep.Heartbeat.Equal(t0) {
			t.Fatalf("ep = %+v, want enabled_since=%s heartbeat=%s", ep, winner, t0)
		}

		// Conflict on stale epoch keeps the concurrent winner's enabled_since.
		tStale := t0.Add(20 * time.Minute)
		winner2 := tStale.Add(-2 * time.Second)
		racedUpdate := false
		client.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if !racedUpdate {
				racedUpdate = true
				_ = client.Tracker().Update(gvr, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: TemplateEpochName, Namespace: testNamespace, UID: "w-1", ResourceVersion: "55"},
					Data: map[string]string{
						dataEnabledSince: winner2.Format(time.RFC3339Nano),
						dataHeartbeat:    winner2.Format(time.RFC3339Nano),
					},
				}, testNamespace)
				return true, nil, apierrors.NewConflict(gr, TemplateEpochName, errors.New("modified"))
			}
			return false, nil, nil
		})
		ep, err = s.TouchEpoch(ctx, tStale)
		if err != nil {
			t.Fatalf("TouchEpoch after Conflict: %v", err)
		}
		if !ep.EnabledSince.Equal(winner2) || !ep.Heartbeat.Equal(tStale) {
			t.Fatalf("ep = %+v, want enabled_since=%s heartbeat=%s", ep, winner2, tStale)
		}

		// NotFound on update retries and creates a new epoch.
		tNext := tStale.Add(time.Minute)
		racedDelete := false
		client.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if !racedDelete {
				racedDelete = true
				_ = client.Tracker().Delete(gvr, testNamespace, TemplateEpochName)
				return true, nil, apierrors.NewNotFound(gr, TemplateEpochName)
			}
			return false, nil, nil
		})
		ep, err = s.TouchEpoch(ctx, tNext)
		if err != nil {
			t.Fatalf("TouchEpoch after NotFound: %v", err)
		}
		if !ep.EnabledSince.Equal(tNext) || !ep.Heartbeat.Equal(tNext) {
			t.Fatalf("ep = %+v, want %s", ep, tNext)
		}

		// Exhausting all 3 tries returns ErrObjectChanged.
		client.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewConflict(gr, TemplateEpochName, errors.New("always busy"))
		})
		if _, err := s.TouchEpoch(ctx, tNext.Add(time.Minute)); !errors.Is(err, ErrObjectChanged) {
			t.Fatalf("TouchEpoch exhausted = %v, want ErrObjectChanged", err)
		}
	})

	t.Run("out_of_order_read_does_not_overwrite_newer_cache", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		installStrictConfigMaps(client)
		base := client.CoreV1().ConfigMaps(testNamespace)
		var (
			holdFirst atomic.Bool
			entered   = make(chan struct{})
			release   = make(chan struct{})
		)
		hook := &listHookMaps{
			ConfigMapInterface: base,
			onList: func(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
				if opts.FieldSelector == "metadata.name="+TemplateEpochName && holdFirst.CompareAndSwap(true, false) {
					oldList, err := base.List(ctx, opts)
					close(entered)
					<-release
					return oldList, err
				}
				return base.List(ctx, opts)
			},
		}
		s := NewTemplateStore(hook, testNamespace)
		if _, err := s.TouchEpoch(ctx, t0); err != nil {
			t.Fatal(err)
		}
		holdFirst.Store(true)
		done := make(chan error, 1)
		go func() {
			_, _, err := s.ReadEpoch(ctx)
			done <- err
		}()
		<-entered
		t1 := t0.Add(time.Hour)
		if _, err := s.TouchEpoch(ctx, t1); err != nil {
			t.Fatal(err)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if cached, ok := s.CachedEpoch(); !ok || !cached.EnabledSince.Equal(t1) {
			t.Fatalf("CachedEpoch = (%+v, %v), want newer %s", cached, ok, t1)
		}
	})

	// A ReadEpoch that starts after TouchEpoch sent its create and observes
	// absence before the create commits must not leave the cache empty, or
	// TG-14 could refuse a young effective use during an outage.
	t.Run("read_overlapping_create_does_not_clear_cache", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		installStrictConfigMaps(client)
		base := client.CoreV1().ConfigMaps(testNamespace)
		entered := make(chan struct{})
		release := make(chan struct{})
		hook := &createHookMaps{
			ConfigMapInterface: base,
			onCreate: func(ctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
				close(entered)
				<-release
				return base.Create(ctx, cm, opts)
			},
		}
		s := NewTemplateStore(hook, testNamespace)
		done := make(chan error, 1)
		go func() {
			_, err := s.TouchEpoch(ctx, t0)
			done <- err
		}()
		<-entered
		if _, ok, err := s.ReadEpoch(ctx); ok || err != nil {
			t.Fatalf("ReadEpoch before create commits = (%v, %v), want (false, nil)", ok, err)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if cached, ok := s.CachedEpoch(); !ok || !cached.EnabledSince.Equal(t0) {
			t.Fatalf("CachedEpoch after overlapping read = (%+v, %v), want %s", cached, ok, t0)
		}
	})

	// A late result with an older heartbeat for the cached object never
	// replaces a newer one.
	t.Run("older_heartbeat_does_not_replace_newer", func(t *testing.T) {
		s, _, _ := newTemplateStore(t)
		ep0, err := s.TouchEpoch(ctx, t0)
		if err != nil {
			t.Fatal(err)
		}
		t1 := t0.Add(time.Minute)
		if _, err := s.TouchEpoch(ctx, t1); err != nil {
			t.Fatal(err)
		}
		s.setCachedEpoch(s.nextEpochSeq(), ep0, true)
		if cached, ok := s.CachedEpoch(); !ok || !cached.Heartbeat.Equal(t1) {
			t.Fatalf("CachedEpoch = (%+v, %v), want heartbeat %s", cached, ok, t1)
		}
	})

	t.Run("cache_on_error_missing_and_malformed", func(t *testing.T) {
		s, client, _ := newTemplateStore(t)
		if _, err := s.TouchEpoch(ctx, t0); err != nil {
			t.Fatal(err)
		}
		var failList atomic.Bool
		failList.Store(true)
		client.PrependReactor("list", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if failList.Load() && a.(k8stesting.ListActionImpl).GetListRestrictions().Fields.String() == "metadata.name="+TemplateEpochName {
				return true, nil, errors.New("api down")
			}
			return false, nil, nil
		})
		if _, _, err := s.ReadEpoch(ctx); err == nil {
			t.Fatal("ReadEpoch while down succeeded")
		}
		if cached, ok := s.CachedEpoch(); !ok || !cached.EnabledSince.Equal(t0) {
			t.Fatalf("CachedEpoch after transport error = (%+v, %v), want %s", cached, ok, t0)
		}

		failList.Store(false)
		gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
		if err := client.Tracker().Update(gvr, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: TemplateEpochName, Namespace: testNamespace, UID: "ep-bad", ResourceVersion: "9"},
			Data:       map[string]string{dataEnabledSince: "bad", dataHeartbeat: t0.Format(time.RFC3339Nano)},
		}, testNamespace); err != nil {
			t.Fatal(err)
		}
		if _, err := s.TouchEpoch(ctx, t0.Add(time.Minute)); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("TouchEpoch malformed = %v, want ErrInvalidRecord", err)
		}
		if _, ok := s.CachedEpoch(); ok {
			t.Fatal("CachedEpoch remained set after malformed epoch")
		}

		// TouchEpoch also clears the cache when the epoch lacks UID or RV.
		if err := client.Tracker().Update(gvr, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: TemplateEpochName, Namespace: testNamespace},
			Data:       map[string]string{dataEnabledSince: t0.Format(time.RFC3339Nano), dataHeartbeat: t0.Format(time.RFC3339Nano)},
		}, testNamespace); err != nil {
			t.Fatal(err)
		}
		if _, err := s.TouchEpoch(ctx, t0.Add(time.Minute)); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("TouchEpoch without metadata = %v, want ErrInvalidRecord", err)
		}
		if _, ok := s.CachedEpoch(); ok {
			t.Fatal("CachedEpoch remained set after epoch without UID/RV")
		}

		// Missing UID/RV fails TouchEpoch loudly.
		if err := client.Tracker().Update(gvr, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: TemplateEpochName, Namespace: testNamespace},
			Data: map[string]string{
				dataEnabledSince: t0.Format(time.RFC3339Nano),
				dataHeartbeat:    t0.Format(time.RFC3339Nano),
			},
		}, testNamespace); err != nil {
			t.Fatal(err)
		}
		if _, err := s.TouchEpoch(ctx, t0.Add(time.Minute)); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("TouchEpoch missing uid/rv = %v, want ErrInvalidRecord", err)
		}

		// Deleting the epoch clears the cache on ReadEpoch.
		if err := client.Tracker().Delete(gvr, testNamespace, TemplateEpochName); err != nil {
			t.Fatal(err)
		}
		if _, found, err := s.ReadEpoch(ctx); err != nil || found {
			t.Fatalf("ReadEpoch missing = (%v, %v), want (false, nil)", found, err)
		}
		if _, ok := s.CachedEpoch(); ok {
			t.Fatal("CachedEpoch remained set after missing epoch")
		}
	})
}

func TestTemplateStoreSweepOrphans(t *testing.T) {
	ctx := t.Context()
	listStart := time.Date(2026, 12, 25, 6, 0, 0, 500, time.UTC)
	fmtT := func(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
	mk := func(name string, uid types.UID, rv string, data map[string]string) *corev1.ConfigMap {
		return &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:            TemplateObjectName("team", name),
				Namespace:       testNamespace,
				UID:             uid,
				ResourceVersion: rv,
				Labels:          map[string]string{LabelTemplateAtespace: "team"},
			},
			Data: data,
		}
	}

	s, client, rec := newTemplateStore(t,
		mk("live", "u-live", "1", map[string]string{dataUID: "t-live", dataLastUsed: fmtT(listStart.Add(-time.Hour))}),
		mk("gone-old", "u-gone", "11", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-OrphanGrace - time.Nanosecond))}),
		mk("other-uid-old", "u-other", "12", map[string]string{dataUID: "t-old", dataLastUsed: fmtT(listStart.Add(-OrphanGrace - time.Nanosecond))}),
		mk("gone-exact", "u-exact", "13", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-OrphanGrace))}),
		mk("gone-after", "u-after", "14", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(time.Second))}),
		mk("gc-exact", "u-gce", "15", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-5 * time.Minute)), dataGC: TemplateGCDeleting, dataGCTime: fmtT(listStart.Add(-OrphanGrace))}),
		mk("gc-after", "u-gca", "16", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-5 * time.Minute)), dataGC: TemplateGCDeleting, dataGCTime: fmtT(listStart.Add(time.Second))}),
		mk("gc-old", "u-gco", "17", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-5 * time.Minute)), dataGC: TemplateGCDeleting, dataGCTime: fmtT(listStart.Add(-OrphanGrace - time.Nanosecond))}),
		mk("unmarked-gc-time", "u-ugt", "18", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-5 * time.Minute)), dataGCTime: fmtT(listStart.Add(-30 * time.Second))}),
		mk("no-meta", "", "", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-time.Hour))}),
		mk("malformed", "u-bad", "19", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-time.Hour)), dataGC: TemplateGCDeleting}),
		mk("raced-conflict", "u-race", "20", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-time.Hour))}),
		mk("raced-gone", "u-rg", "21", map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-time.Hour))}),
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: "wrong-prefix", Namespace: testNamespace, UID: "u-wp", ResourceVersion: "22",
				Labels: map[string]string{LabelTemplateAtespace: "team"},
			},
			Data: map[string]string{dataUID: "t-gone", dataLastUsed: fmtT(listStart.Add(-time.Hour))},
		},
	)

	// Guard checks delete nothing.
	if n, err := s.SweepOrphans(ctx, nil, listStart); n != 0 || err == nil {
		t.Fatalf("SweepOrphans(nil) = (%d, %v), want error", n, err)
	}
	if n, err := s.SweepOrphans(ctx, map[string]map[string]string{}, time.Time{}); n != 0 || err == nil {
		t.Fatalf("SweepOrphans(zero time) = (%d, %v), want error", n, err)
	}
	unsynced := NewTemplateStore(client.CoreV1().ConfigMaps(testNamespace), testNamespace)
	if n, err := unsynced.SweepOrphans(ctx, map[string]map[string]string{}, listStart); n != 0 || err == nil {
		t.Fatalf("SweepOrphans(unsynced) = (%d, %v), want error", n, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if n, err := s.SweepOrphans(canceled, map[string]map[string]string{}, listStart); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("SweepOrphans(canceled) = (%d, %v), want Canceled", n, err)
	}
	emptyStore, _, _ := newTemplateStore(t)
	if n, err := emptyStore.SweepOrphans(canceled, map[string]map[string]string{}, listStart); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("SweepOrphans(canceled, empty) = (%d, %v), want Canceled", n, err)
	}

	// Simulate a concurrent write (Conflict) and concurrent delete (NotFound)
	// before the informer sees them, while still recording preconditions.
	gr := schema.GroupResource{Resource: "configmaps"}
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	client.PrependReactor("delete", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		da := a.(k8stesting.DeleteActionImpl)
		switch da.GetName() {
		case TemplateObjectName("team", "raced-conflict"):
			_ = client.Tracker().Update(gvr, mk("raced-conflict", "u-race", "99", map[string]string{
				dataUID: "t-new", dataLastUsed: fmtT(listStart),
			}), testNamespace)
			return false, nil, nil // installStrictConfigMaps rejects with Conflict
		case TemplateObjectName("team", "raced-gone"):
			return true, nil, apierrors.NewNotFound(gr, da.GetName())
		}
		return false, nil, nil
	})

	live := map[string]map[string]string{
		"team": {"live": "t-live", "other-uid-old": "t-new"},
	}
	deleted, err := s.SweepOrphans(ctx, live, listStart)
	if deleted != 3 {
		t.Fatalf("deleted = %d, want 3 (gone-old, other-uid-old, gc-old); err=%v", deleted, err)
	}
	if err == nil || strings.Count(err.Error(), "the sweep left it") != 3 {
		t.Fatalf("err = %v, want 3 skipped-object reports (no-meta, malformed, wrong-prefix)", err)
	}

	// Verify exact UID and ResourceVersion preconditions on every delete.
	wantPre := map[string][2]string{
		TemplateObjectName("team", "gone-old"):       {"u-gone", "11"},
		TemplateObjectName("team", "other-uid-old"):  {"u-other", "12"},
		TemplateObjectName("team", "gc-old"):         {"u-gco", "17"},
		TemplateObjectName("team", "raced-conflict"): {"u-race", "20"},
	}
	rec.mu.Lock()
	deletes := slices.Clone(rec.deletes)
	rec.mu.Unlock()
	gotPre := map[string][2]string{}
	for _, d := range deletes {
		if d.opts.Preconditions == nil || d.opts.Preconditions.UID == nil || d.opts.Preconditions.ResourceVersion == nil {
			t.Fatalf("delete %s lacked preconditions: %+v", d.name, d.opts)
		}
		gotPre[d.name] = [2]string{string(*d.opts.Preconditions.UID), *d.opts.Preconditions.ResourceVersion}
	}
	if !maps.Equal(gotPre, wantPre) {
		t.Fatalf("delete preconditions = %v, want %v", gotPre, wantPre)
	}

	// Verify kept objects (including raced-conflict's newer version and malformed).
	for _, name := range []string{"live", "gone-exact", "gone-after", "gc-exact", "gc-after", "unmarked-gc-time", "no-meta", "malformed", "raced-conflict"} {
		if _, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, TemplateObjectName("team", name), metav1.GetOptions{}); err != nil {
			t.Errorf("expected %s to stay: %v", name, err)
		}
	}
	if _, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, "wrong-prefix", metav1.GetOptions{}); err != nil {
		t.Errorf("expected wrong-prefix to stay: %v", err)
	}
	raced, _ := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, TemplateObjectName("team", "raced-conflict"), metav1.GetOptions{})
	if raced.ResourceVersion != "99" || raced.Data[dataUID] != "t-new" {
		t.Errorf("raced-conflict = rv=%s uid=%s, want 99/t-new", raced.ResourceVersion, raced.Data[dataUID])
	}
}

func TestTemplateStoreLastDeleteFailureAndDelete(t *testing.T) {
	s, client, rec := newTemplateStore(t)
	ctx := t.Context()
	now := time.Date(2026, 12, 26, 1, 2, 3, 456789000, time.FixedZone("UTC+2", 2*3600))
	failAt := now.Add(5 * time.Second)

	// Omitted when DeleteFailures is zero.
	created, err := s.Create(ctx, TemplateRecord{
		Atespace:          "team",
		Template:          "t1",
		UID:               "u1",
		LastUsed:          now,
		DeleteFailures:    0,
		LastDeleteFailure: failAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !created.LastDeleteFailure.IsZero() {
		t.Fatalf("LastDeleteFailure with 0 failures = %v, want zero", created.LastDeleteFailure)
	}
	cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, TemplateObjectName("team", "t1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cm.Data[dataDeleteFailTime]; ok {
		t.Fatalf("expected %s omitted when DeleteFailures=0, got %v", dataDeleteFailTime, cm.Data)
	}

	// Stored in UTC with nanoseconds when DeleteFailures is positive.
	next := created
	next.DeleteFailures = 2
	next.LastDeleteFailure = failAt
	updated, err := s.Update(ctx, next, created)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := s.Read(ctx, "team", "t1")
	if err != nil || !found {
		t.Fatalf("Read = (%v, %v), want (true, nil)", found, err)
	}
	if got.DeleteFailures != 2 || !got.LastDeleteFailure.Equal(failAt) || got.LastDeleteFailure.Location() != time.UTC {
		t.Fatalf("got failures=%d last=%v, want 2/%v UTC", got.DeleteFailures, got.LastDeleteFailure, failAt.UTC())
	}

	// Delete rejects invalid keys and records lacking UID or ResourceVersion.
	for _, bad := range []TemplateRecord{
		{Atespace: "Bad", Template: "t1", objectUID: "u", resourceVersion: "1"},
		{Atespace: "team", Template: "t1", resourceVersion: "1"},
		{Atespace: "team", Template: "t1", objectUID: "u"},
	} {
		if err := s.Delete(ctx, bad); err == nil {
			t.Errorf("Delete(%+v) = nil, want error", bad)
		}
	}

	// Delete with a stale ResourceVersion ignores Conflict and keeps the newer object.
	if err := s.Delete(ctx, created); err != nil {
		t.Fatalf("stale Delete = %v, want nil", err)
	}
	if _, found, err := s.Read(ctx, "team", "t1"); err != nil || !found {
		t.Fatalf("after stale Delete, Read = (%v, %v), want (true, nil)", found, err)
	}

	// Delete with the current UID and ResourceVersion removes the object; a
	// second Delete ignores NotFound.
	if err := s.Delete(ctx, updated); err != nil {
		t.Fatalf("Delete = %v", err)
	}
	if _, found, err := s.Read(ctx, "team", "t1"); err != nil || found {
		t.Fatalf("after Delete, Read = (%v, %v), want (false, nil)", found, err)
	}
	if err := s.Delete(ctx, updated); err != nil {
		t.Fatalf("repeat Delete = %v, want nil", err)
	}

	rec.mu.Lock()
	deletes := slices.Clone(rec.deletes)
	rec.mu.Unlock()
	if len(deletes) != 3 {
		t.Fatalf("recorded deletes = %d, want 3", len(deletes))
	}
	pre := deletes[1].opts.Preconditions
	if pre == nil || pre.UID == nil || pre.ResourceVersion == nil ||
		*pre.UID != updated.objectUID || *pre.ResourceVersion != updated.resourceVersion {
		t.Fatalf("delete preconditions = %+v, want uid=%s rv=%s", pre, updated.objectUID, updated.resourceVersion)
	}
}

func TestRunTemplateSweep(t *testing.T) {
	t.Run("jitter_bounds", func(t *testing.T) {
		minD := TemplateSweepInterval - TemplateSweepJitter
		maxD := TemplateSweepInterval + TemplateSweepJitter
		if minD != 4*time.Minute+30*time.Second || maxD != 5*time.Minute+30*time.Second {
			t.Fatalf("bounds = [%s, %s], want [4m30s, 5m30s]", minD, maxD)
		}
		for range 1000 {
			d := nextTemplateSweepDelay()
			if d < minD || d > maxD {
				t.Fatalf("nextTemplateSweepDelay() = %s, outside [%s, %s]", d, minD, maxD)
			}
		}
	})

	t.Run("already_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := 0
		RunTemplateSweep(ctx, func(context.Context) { calls++ })
		if calls != 0 {
			t.Fatalf("calls = %d, want 0", calls)
		}
	})

	t.Run("immediate_start_to_start_and_overrun_skip", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctx, cancel := context.WithCancel(bt.Context())
			defer cancel()
			t0 := time.Now()
			delays := []time.Duration{
				5 * time.Minute,
				4*time.Minute + 30*time.Second,
				5*time.Minute + 30*time.Second,
				5 * time.Minute,
			}
			di := 0
			var starts []time.Duration
			done := make(chan struct{})
			go func() {
				defer close(done)
				runTemplateSweep(ctx, func(context.Context) {
					starts = append(starts, time.Since(t0))
					switch len(starts) {
					case 1:
						// Shorter than 5m: next runs at t0 + 5m (start-to-start).
						time.Sleep(time.Minute)
					case 2:
						// Overruns 4m30s (ends at t0 + 11m): skips to t0 + 5m + 4m30s + 5m30s = t0 + 15m.
						time.Sleep(6 * time.Minute)
					}
				}, func() time.Duration {
					d := delays[di]
					di++
					return d
				})
			}()

			time.Sleep(16 * time.Minute)
			synctest.Wait()
			cancel()
			<-done

			want := []time.Duration{0, 5 * time.Minute, 15 * time.Minute}
			if !slices.Equal(starts, want) {
				bt.Fatalf("starts = %v, want %v", starts, want)
			}
		})
	})

	t.Run("cancel_during_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			ctx, cancel := context.WithCancel(bt.Context())
			var mu sync.Mutex
			var starts []time.Time
			snap := func() []time.Time {
				mu.Lock()
				defer mu.Unlock()
				return slices.Clone(starts)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				RunTemplateSweep(ctx, func(context.Context) {
					mu.Lock()
					starts = append(starts, time.Now())
					mu.Unlock()
				})
			}()
			synctest.Wait()
			if got := snap(); len(got) != 1 {
				bt.Fatalf("initial runs = %d, want 1", len(got))
			}
			time.Sleep(5*time.Minute + 30*time.Second)
			synctest.Wait()
			got := snap()
			if len(got) != 2 {
				bt.Fatalf("runs after 5m30s = %d, want 2", len(got))
			}
			if gap := got[1].Sub(got[0]); gap < 4*time.Minute+30*time.Second || gap > 5*time.Minute+30*time.Second {
				bt.Fatalf("gap = %s, want within [4m30s, 5m30s]", gap)
			}
			cancel()
			<-done
		})
	})
}
