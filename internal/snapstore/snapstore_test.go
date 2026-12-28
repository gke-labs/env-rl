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

package snapstore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/envstore"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
)

const testNamespace = "ate-env"

var configMapsGR = schema.GroupResource{Resource: "configmaps"}

func stampClient(client *fake.Clientset) {
	var n atomic.Int64
	current := func(action k8stesting.Action, name string) *corev1.ConfigMap {
		obj, err := client.Tracker().Get(action.GetResource(), action.GetNamespace(), name)
		if err != nil {
			return nil
		}
		return obj.(*corev1.ConfigMap)
	}
	client.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		i := n.Add(1)
		cm.UID = types.UID(fmt.Sprintf("object-uid-%d", i))
		cm.ResourceVersion = strconv.FormatInt(i, 10)
		if cm.CreationTimestamp.IsZero() {
			cm.CreationTimestamp = metav1.NewTime(time.Now())
		}
		return false, nil, nil
	})
	client.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cm := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		cur := current(action, cm.Name)
		if cur == nil {
			return true, nil, apierrors.NewNotFound(configMapsGR, cm.Name)
		}
		if cm.UID != cur.UID || cm.ResourceVersion != cur.ResourceVersion {
			return true, nil, apierrors.NewConflict(configMapsGR, cm.Name, errors.New("the object has been modified"))
		}
		cm.ResourceVersion = strconv.FormatInt(n.Add(1), 10)
		cm.CreationTimestamp = cur.CreationTimestamp
		return false, nil, nil
	})
	client.PrependReactor("delete", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		del := action.(k8stesting.DeleteActionImpl)
		cur, pre := current(action, del.Name), del.DeleteOptions.Preconditions
		if cur == nil || pre == nil {
			return false, nil, nil
		}
		if (pre.UID != nil && *pre.UID != cur.UID) || (pre.ResourceVersion != nil && *pre.ResourceVersion != cur.ResourceVersion) {
			return true, nil, apierrors.NewConflict(configMapsGR, del.Name, errors.New("precondition failed"))
		}
		return false, nil, nil
	})
}

func newTestStore(t *testing.T, objects ...runtime.Object) (*Store, *fake.Clientset) {
	t.Helper()
	client := fake.NewSimpleClientset(objects...)
	stampClient(client)
	s := New(client.CoreV1().ConfigMaps(testNamespace), testNamespace)
	if err := s.Run(t.Context(), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	return s, client
}

func waitFor(t *testing.T, s *Store, atespace, id string, done func(Record, bool) bool) Record {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, ok, err := s.Get(atespace, id)
		if err != nil {
			t.Fatalf("Get(%s, %s): %v", atespace, id, err)
		}
		if done(got, ok) {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("informer did not reach wanted state for %s/%s; last: %+v, %v", atespace, id, got, ok)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func putAndWait(t *testing.T, s *Store, r Record) Record {
	t.Helper()
	if err := s.Put(t.Context(), r); err != nil {
		t.Fatalf("Put(%s/%s): %v", r.Atespace, r.ID, err)
	}
	return waitFor(t, s, r.Atespace, r.ID, func(got Record, ok bool) bool { return ok && got.UID == r.UID })
}

func tagsOf(uids map[string]map[string]string) TagUIDs {
	return func(_ context.Context, atespace string) (map[string]string, error) {
		return uids[atespace], nil
	}
}

func listNames(t *testing.T, client *fake.Clientset) []string {
	t.Helper()
	list, err := client.CoreV1().ConfigMaps(testNamespace).List(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(list.Items))
	for _, cm := range list.Items {
		names = append(names, cm.Name)
	}
	slices.Sort(names)
	return names
}

// TestSN8SnapstorePutGetAndValidation checks SN-8 schema encoding, DNS-1123
// validation, informer-only reads, unknown-key tolerance, atespace indexing,
// and Run timeout reporting.
func TestSN8SnapstorePutGetAndValidation(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		// Include a ConfigMap carrying future PR 5 keys and label to confirm
		// decode ignores unknown fields like envstore.
		future := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: ObjectName("team", "future"), Namespace: testNamespace,
				UID: "obj-future", ResourceVersion: "1",
				CreationTimestamp: metav1.NewTime(time.Now()),
				Labels: map[string]string{
					LabelAtespace:                   "team",
					LabelState:                      StateActive,
					"ate-env.dev/snapshot-deadline": "true",
				},
			},
			Data: map[string]string{
				dataUID:       "uid-future",
				dataOrigin:    OriginUser,
				"labels":      `{"run":"r1"}`,
				"expire_time": "2027-01-01T00:00:00Z",
			},
		}
		s, client := newTestStore(bt, future)
		if !s.HasSynced() {
			bt.Fatal("HasSynced = false after Run")
		}

		delAt := time.Date(2026, 12, 28, 10, 20, 30, 123456789, time.UTC)
		failAt := delAt.Add(time.Minute)
		want := Record{
			Atespace:           "team",
			ID:                 "fork-1234",
			UID:                "tag-uid-1",
			TemplateName:       "default-template",
			TemplateUID:        "tmpl-uid-1",
			SourceEnvID:        "src-1",
			Origin:             OriginFork,
			GCWhenUnreferenced: true,
			DeletingSince:      delAt,
			DeleteFailures:     2,
			LastDeleteFailure:  failAt,
		}
		got := putAndWait(bt, s, want)
		if got.UID != want.UID || got.TemplateName != want.TemplateName || got.TemplateUID != want.TemplateUID ||
			got.SourceEnvID != want.SourceEnvID || got.Origin != OriginFork || !got.GCWhenUnreferenced ||
			!got.DeletingSince.Equal(delAt) || got.DeleteFailures != 2 || !got.LastDeleteFailure.Equal(failAt) ||
			got.DeleteFailed || got.Written.IsZero() {
			bt.Fatalf("Get = %+v, want %+v", got, want)
		}

		putAndWait(bt, s, Record{Atespace: "team", ID: "active-1", UID: "uid-a", Origin: OriginUser})
		putAndWait(bt, s, Record{Atespace: "other", ID: "active-1", UID: "uid-o", Origin: OriginUser})

		// Reads from the informer make zero Kubernetes API calls.
		client.ClearActions()
		if r, ok, err := s.Get("team", "future"); err != nil || !ok || r.UID != "uid-future" || !r.DeletingSince.IsZero() {
			bt.Errorf("Get(future) = (%+v, %v, %v), want decoded active record", r, ok, err)
		}
		if _, ok, err := s.Get("Bad_Space", "snap"); ok || err != nil {
			bt.Errorf("Get(invalid key) = (%v, %v), want (false, nil)", ok, err)
		}
		if _, ok, err := s.Get("team", "missing"); ok || err != nil {
			bt.Errorf("Get(missing) = (%v, %v), want (false, nil)", ok, err)
		}
		_ = s.DeletingDue(time.Minute, delAt.Add(time.Hour))
		if actions := client.Actions(); len(actions) != 0 {
			bt.Errorf("informer reads made %d Kubernetes calls: %v", len(actions), actions)
		}

		// Atespace index tracks only that atespace's records.
		indexed, err := s.informer.GetIndexer().ByIndex(indexAtespace, "team")
		if err != nil || len(indexed) != 3 {
			bt.Errorf("ByIndex(team) = %d, %v, want 3", len(indexed), err)
		}

		// Verify ConfigMap name and labels (no envstore labels).
		cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(bt.Context(), "ate-snap.team.fork-1234", metav1.GetOptions{})
		if err != nil {
			bt.Fatalf("missing ate-snap.team.fork-1234: %v", err)
		}
		if cm.Labels[LabelAtespace] != "team" || cm.Labels[LabelState] != StateDeleting {
			bt.Errorf("labels = %v, want snapshot-atespace=team and snapshot-state=deleting", cm.Labels)
		}
		if _, has := cm.Labels[envstore.LabelAtespace]; has {
			bt.Errorf("unexpected %s label: %v", envstore.LabelAtespace, cm.Labels)
		}
		if _, has := cm.Labels[envstore.LabelTemplateAtespace]; has {
			bt.Errorf("unexpected %s label: %v", envstore.LabelTemplateAtespace, cm.Labels)
		}
		if cm.Data[dataGCWhenUnreferenced] != "true" {
			bt.Errorf("gc_when_unreferenced = %q, want true", cm.Data[dataGCWhenUnreferenced])
		}
		activeCM, err := client.CoreV1().ConfigMaps(testNamespace).Get(bt.Context(), "ate-snap.team.active-1", metav1.GetOptions{})
		if err != nil || activeCM.Labels[LabelState] != StateActive {
			bt.Errorf("active labels = %v, err=%v", activeCM.Labels, err)
		}

		// Invalid records fail before any Kubernetes call.
		client.ClearActions()
		invalid := []Record{
			{Atespace: "", ID: "s", UID: "u", Origin: OriginUser},
			{Atespace: "Bad_Space", ID: "s", UID: "u", Origin: OriginUser},
			{Atespace: "team", ID: "bad.id", UID: "u", Origin: OriginUser},
			{Atespace: "team", ID: strings.Repeat("a", 64), UID: "u", Origin: OriginUser},
			{Atespace: "team", ID: "s", UID: "", Origin: OriginUser},
			{Atespace: "team", ID: "s", UID: "u", Origin: ""},
			{Atespace: "team", ID: "s", UID: "u", Origin: "bogus"},
			{Atespace: "team", ID: "s", UID: "u", Origin: OriginUser, DeleteFailures: -1},
			{Atespace: "team", ID: "s", UID: "u", Origin: OriginUser, DeleteFailed: true},
		}
		for _, bad := range invalid {
			if err := s.Put(bt.Context(), bad); err == nil {
				bt.Errorf("Put(%+v) = nil, want error", bad)
			}
		}
		if _, _, err := s.Read(bt.Context(), "team", "bad.id"); err == nil {
			bt.Error("Read(invalid key) = nil, want error")
		}
		if actions := client.Actions(); len(actions) != 0 {
			bt.Errorf("invalid calls hit Kubernetes: %v", actions)
		}
	})

	// Run outside synctest (matching envstore.TestRunFailsWhenTheFirstListDoesNot):
	// client-go's global rudimentaryErrorBackoff compares synctest's 2000-01-01
	// clock against its init-time wall clock and sleeps for decades on a list error.
	denied := fake.NewSimpleClientset()
	denied.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(configMapsGR, "", errors.New("no Role"))
	})
	err := New(denied.CoreV1().ConfigMaps(testNamespace), testNamespace).Run(t.Context(), 300*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "--environment-metadata") {
		t.Errorf("Run on forbidden list = %v, want error naming --environment-metadata", err)
	}
}

// TestSN8SnapstorePutReplaceUpdateDeletePreconditions checks SN-8, EM-F,
// EM-14, and EM-15 write/delete preconditions, late-informer Read, and
// DeletingDue boundaries.
func TestSN8SnapstorePutReplaceUpdateDeletePreconditions(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		client := fake.NewSimpleClientset()
		stampClient(client)
		events := watch.NewFakeWithChanSize(20, false)
		client.PrependWatchReactor("configmaps", func(k8stesting.Action) (bool, watch.Interface, error) {
			return true, events, nil
		})
		s := New(client.CoreV1().ConfigMaps(testNamespace), testNamespace)
		if err := s.Run(bt.Context(), 5*time.Second); err != nil {
			bt.Fatal(err)
		}

		now := time.Now().UTC()
		if err := s.Put(bt.Context(), Record{Atespace: "team", ID: "s1", UID: "uid-1", Origin: OriginUser, DeletingSince: now}); err != nil {
			bt.Fatal(err)
		}
		// Put never deletes and returns ExistsError from the API server.
		client.ClearActions()
		err := s.Put(bt.Context(), Record{Atespace: "team", ID: "s1", UID: "uid-late", Origin: OriginUser})
		var exists *ExistsError
		if !errors.As(err, &exists) || exists.Existing.UID != "uid-1" {
			bt.Fatalf("Put conflict = %v, want ExistsError for uid-1", err)
		}
		var verbs []string
		for _, a := range client.Actions() {
			verbs = append(verbs, a.GetVerb())
		}
		if got := strings.Join(verbs, " "); got != "create list" {
			bt.Errorf("Put conflict verbs = %q, want \"create list\"", got)
		}

		// Unlabeled foreign ConfigMap with the same name returns ExistsError with empty UID.
		foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ObjectName("team", "foreign"), Namespace: testNamespace}}
		if _, err := client.CoreV1().ConfigMaps(testNamespace).Create(bt.Context(), foreign, metav1.CreateOptions{}); err != nil {
			bt.Fatal(err)
		}
		err = s.Put(bt.Context(), Record{Atespace: "team", ID: "foreign", UID: "uid-f", Origin: OriginUser})
		if !errors.As(err, &exists) || exists.Existing.UID != "" || exists.Existing.objectUID == "" {
			bt.Fatalf("Put over foreign = %v, want ExistsError with empty UID and objectUID set", err)
		}

		// Feed s1 into the late informer, then update it in place without feeding.
		cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(bt.Context(), ObjectName("team", "s1"), metav1.GetOptions{})
		if err != nil {
			bt.Fatal(err)
		}
		events.Add(cm.DeepCopy())
		seen := waitFor(bt, s, "team", "s1", func(_ Record, ok bool) bool { return ok })

		// Reject unread and cross-UID/cross-key mutations.
		if err := s.Update(bt.Context(), seen, Record{Atespace: "team", ID: "s1", UID: "uid-1"}); err == nil {
			bt.Error("Update with unread existing succeeded")
		}
		otherUID := seen
		otherUID.UID = "uid-2"
		if err := s.Update(bt.Context(), otherUID, seen); err == nil {
			bt.Error("Update changing UID succeeded")
		}
		if err := s.Replace(bt.Context(), otherUID, Record{Atespace: "team", ID: "s1"}); err == nil {
			bt.Error("Replace with unread existing succeeded")
		}
		if err := s.Replace(bt.Context(), Record{Atespace: "team", ID: "s2", UID: "uid-2", Origin: OriginUser}, seen); err == nil {
			bt.Error("Replace across keys succeeded")
		}
		if err := s.Delete(bt.Context(), Record{Atespace: "team", ID: "s1"}); err == nil {
			bt.Error("Delete with unread record succeeded")
		}

		// Update to failed advances resourceVersion; stale Update and Replace return ErrObjectChanged.
		marked := seen
		marked.DeleteFailures = 5
		marked.LastDeleteFailure = now.Add(time.Minute)
		marked.DeleteFailed = true
		if err := s.Update(bt.Context(), marked, seen); err != nil {
			bt.Fatalf("Update: %v", err)
		}
		if err := s.Update(bt.Context(), marked, seen); !errors.Is(err, ErrObjectChanged) {
			bt.Errorf("stale Update = %v, want ErrObjectChanged", err)
		}
		if err := s.Replace(bt.Context(), otherUID, seen); !errors.Is(err, ErrObjectChanged) {
			bt.Errorf("stale Replace = %v, want ErrObjectChanged", err)
		}
		// Stale Delete returns nil and leaves the newer version in place.
		if err := s.Delete(bt.Context(), seen); err != nil {
			bt.Errorf("stale Delete = %v, want nil", err)
		}

		// Read sees the API server's failed copy via metadata.name field selector
		// while the informer still holds the old deleting copy.
		client.ClearActions()
		fresh, found, err := s.Read(bt.Context(), "team", "s1")
		if err != nil || !found || !fresh.DeleteFailed || fresh.DeleteFailures != 5 {
			bt.Fatalf("Read = (%+v, %v, %v), want failed with 5 failures", fresh, found, err)
		}
		if la, ok := client.Actions()[0].(k8stesting.ListActionImpl); !ok ||
			la.GetListRestrictions().Fields.String() != "metadata.name="+ObjectName("team", "s1") {
			bt.Errorf("Read action = %#v, want list with metadata.name selector", client.Actions())
		}
		if stale, _, _ := s.Get("team", "s1"); stale.DeleteFailed {
			bt.Error("informer unexpectedly saw update without watch event")
		}

		// Replace with fresh succeeds and creates a new object with a fresh timestamp.
		time.Sleep(10 * time.Second)
		if err := s.Replace(bt.Context(), Record{Atespace: "team", ID: "s1", UID: "uid-2", Origin: OriginUser, DeletingSince: time.Now().UTC()}, fresh); err != nil {
			bt.Fatalf("Replace: %v", err)
		}
		replaced, found, err := s.Read(bt.Context(), "team", "s1")
		if err != nil || !found || replaced.UID != "uid-2" || replaced.objectUID == fresh.objectUID || !replaced.Written.After(fresh.Written) {
			bt.Fatalf("after Replace = (%+v, %v, %v), want new object for uid-2", replaced, found, err)
		}
		if err := s.Delete(bt.Context(), replaced); err != nil {
			bt.Fatalf("Delete: %v", err)
		}
		// Deleting again is NotFound -> nil; updating deleted is ErrObjectChanged.
		if err := s.Delete(bt.Context(), replaced); err != nil {
			bt.Errorf("repeat Delete = %v, want nil", err)
		}
		if err := s.Update(bt.Context(), replaced, replaced); !errors.Is(err, ErrObjectChanged) {
			bt.Errorf("Update of deleted = %v, want ErrObjectChanged", err)
		}

		// DeletingDue boundary and sorting on a live informer.
		broken := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: ObjectName("a", "broken"), Namespace: testNamespace,
				UID: "obj-b", ResourceVersion: "1",
				Labels: map[string]string{LabelAtespace: "a", LabelState: StateDeleting},
			},
			Data: map[string]string{dataUID: "u", dataOrigin: OriginUser, dataDeletingSince: "not-a-time"},
		}
		live, _ := newTestStore(bt, broken)
		base := time.Now().UTC()
		grace := 60 * time.Second
		putAndWait(bt, live, Record{Atespace: "b", ID: "past", UID: "u1", Origin: OriginUser, DeletingSince: base.Add(-time.Second)})
		putAndWait(bt, live, Record{Atespace: "a", ID: "exact", UID: "u2", Origin: OriginFork, GCWhenUnreferenced: true, DeletingSince: base})
		putAndWait(bt, live, Record{Atespace: "a", ID: "young", UID: "u3", Origin: OriginUser, DeletingSince: base.Add(time.Nanosecond)})
		putAndWait(bt, live, Record{Atespace: "a", ID: "active", UID: "u4", Origin: OriginUser})
		putAndWait(bt, live, Record{Atespace: "a", ID: "failed", UID: "u5", Origin: OriginUser, DeletingSince: base.Add(-time.Hour), DeleteFailures: 5, DeleteFailed: true})

		var due []string
		for _, r := range live.DeletingDue(grace, base.Add(grace)) {
			due = append(due, r.Atespace+"/"+r.ID)
		}
		if want := []string{"a/exact", "b/past"}; !slices.Equal(due, want) {
			bt.Errorf("DeletingDue = %v, want %v", due, want)
		}
	})
}

// TestSN8SnapstoreUpdatePreservesUnknownFields checks SN-8 rolling-upgrade
// safety: Update keeps unknown labels, unknown data keys, and annotations from
// existing without mutating existing while omitting cleared known keys, and
// Replace drops old-UID unknown metadata.
func TestSN8SnapstoreUpdatePreservesUnknownFields(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		now := time.Now().UTC()
		seed := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: ObjectName("team", "pr5"), Namespace: testNamespace,
				UID: "obj-pr5", ResourceVersion: "1",
				CreationTimestamp: metav1.NewTime(now),
				Labels: map[string]string{
					LabelAtespace:                   "team",
					LabelState:                      StateFailed,
					"ate-env.dev/snapshot-deadline": "true",
				},
				Annotations: map[string]string{
					"example.com/note": "keep-me",
				},
			},
			Data: map[string]string{
				dataUID:            "uid-1",
				dataOrigin:         OriginUser,
				dataDeletingSince:  now.Format(time.RFC3339Nano),
				dataDeleteFailures: "5",
				dataDeleteFailTime: now.Add(time.Minute).Format(time.RFC3339Nano),
				"labels":           `{"run":"r1"}`,
				"expire_time":      "2027-01-01T00:00:00Z",
			},
		}
		client := fake.NewSimpleClientset(seed)
		stampClient(client)
		// Wrap Update before fake.Clientset, because fake.Clientset calls
		// action.DeepCopy() before running reactors. Mutating cm here tests
		// whether Update cloned existing's maps.
		wrapped := &mutatingUpdateMaps{ConfigMapInterface: client.CoreV1().ConfigMaps(testNamespace)}
		s := New(wrapped, testNamespace)
		if err := s.Run(bt.Context(), 5*time.Second); err != nil {
			bt.Fatal(err)
		}
		existing, ok, err := s.Get("team", "pr5")
		if err != nil || !ok {
			bt.Fatalf("Get = (%+v, %v, %v)", existing, ok, err)
		}

		// Pass a freshly constructed Record (without copying existing's
		// unexported maps) and clear delete_failures and delete_failure_time.
		reset := Record{
			Atespace:      "team",
			ID:            "pr5",
			UID:           "uid-1",
			Origin:        OriginUser,
			DeletingSince: now.Add(2 * time.Minute),
		}
		if err := s.Update(bt.Context(), reset, existing); err != nil {
			bt.Fatalf("Update: %v", err)
		}
		if !wrapped.once.Load() {
			bt.Fatal("Update wrapper did not run")
		}
		if !maps.Equal(existing.annotations, map[string]string{"example.com/note": "keep-me"}) {
			bt.Errorf("existing.annotations mutated: %v", existing.annotations)
		}
		if !maps.Equal(existing.extraLabels, map[string]string{"ate-env.dev/snapshot-deadline": "true"}) {
			bt.Errorf("existing.extraLabels mutated: %v", existing.extraLabels)
		}
		if !maps.Equal(existing.extraData, map[string]string{
			"labels":      `{"run":"r1"}`,
			"expire_time": "2027-01-01T00:00:00Z",
		}) {
			bt.Errorf("existing.extraData mutated: %v", existing.extraData)
		}

		cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(bt.Context(), ObjectName("team", "pr5"), metav1.GetOptions{})
		if err != nil {
			bt.Fatal(err)
		}
		if cm.Labels[LabelState] != StateDeleting || cm.Labels["ate-env.dev/snapshot-deadline"] != "true" {
			bt.Errorf("updated labels = %v", cm.Labels)
		}
		if cm.Annotations["example.com/note"] != "keep-me" {
			bt.Errorf("updated annotations = %v", cm.Annotations)
		}
		if cm.Data["labels"] != `{"run":"r1"}` || cm.Data["expire_time"] != "2027-01-01T00:00:00Z" {
			bt.Errorf("updated data lost unknown keys: %v", cm.Data)
		}
		if _, has := cm.Data[dataDeleteFailures]; has {
			bt.Errorf("delete_failures remained after reset: %v", cm.Data)
		}
		if _, has := cm.Data[dataDeleteFailTime]; has {
			bt.Errorf("delete_failure_time remained after reset: %v", cm.Data)
		}

		// Replace for a new UID must not carry over old unknown metadata.
		fresh, found, err := s.Read(bt.Context(), "team", "pr5")
		if err != nil || !found {
			bt.Fatalf("Read = (%+v, %v, %v)", fresh, found, err)
		}
		nextUID := fresh
		nextUID.UID = "uid-2"
		if err := s.Replace(bt.Context(), nextUID, fresh); err != nil {
			bt.Fatalf("Replace: %v", err)
		}
		replaced, err := client.CoreV1().ConfigMaps(testNamespace).Get(bt.Context(), ObjectName("team", "pr5"), metav1.GetOptions{})
		if err != nil {
			bt.Fatal(err)
		}
		if _, has := replaced.Labels["ate-env.dev/snapshot-deadline"]; has {
			bt.Errorf("Replace copied old unknown label: %v", replaced.Labels)
		}
		if _, has := replaced.Labels["example.com/added"]; has {
			bt.Errorf("Replace copied old added label: %v", replaced.Labels)
		}
		if len(replaced.Annotations) != 0 {
			bt.Errorf("Replace copied old annotations: %v", replaced.Annotations)
		}
		if _, hasL := replaced.Data["labels"]; hasL {
			bt.Errorf("Replace copied old labels data: %v", replaced.Data)
		}
		if _, hasE := replaced.Data["expire_time"]; hasE {
			bt.Errorf("Replace copied old expire_time data: %v", replaced.Data)
		}
		if _, hasA := replaced.Data["added"]; hasA {
			bt.Errorf("Replace copied old added data: %v", replaced.Data)
		}
	})
}

type mutatingUpdateMaps struct {
	corev1client.ConfigMapInterface
	once atomic.Bool
}

func (m *mutatingUpdateMaps) Update(ctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
	if m.once.CompareAndSwap(false, true) {
		cm.Annotations["example.com/added"] = "server-side"
		cm.Labels["example.com/added"] = "server-side"
		cm.Data["added"] = "server-side"
	}
	return m.ConfigMapInterface.Update(ctx, cm, opts)
}

// TestSN8SnapstoreUsesOnlyEnvstoreVerbs checks SN-8: every operation of
// snapstore uses only envstore.Verbs on configmaps, with zero get or patch.
func TestSN8SnapstoreUsesOnlyEnvstoreVerbs(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		s, client := newTestStore(bt)
		now := time.Now().UTC()
		putAndWait(bt, s, Record{Atespace: "team", ID: "s1", UID: "uid-1", Origin: OriginUser})
		var exists *ExistsError
		if err := s.Put(bt.Context(), Record{Atespace: "team", ID: "s1", UID: "uid-2", Origin: OriginUser}); !errors.As(err, &exists) {
			bt.Fatalf("Put = %v, want ExistsError", err)
		}
		if err := s.Replace(bt.Context(), Record{Atespace: "team", ID: "s1", UID: "uid-2", Origin: OriginUser}, exists.Existing); err != nil {
			bt.Fatal(err)
		}
		cur := waitFor(bt, s, "team", "s1", func(r Record, ok bool) bool { return ok && r.UID == "uid-2" })
		next := cur
		next.DeletingSince = now
		if err := s.Update(bt.Context(), next, cur); err != nil {
			bt.Fatal(err)
		}
		if _, _, err := s.Read(bt.Context(), "team", "s1"); err != nil {
			bt.Fatal(err)
		}
		_ = s.DeletingDue(time.Minute, now.Add(time.Hour))
		s2 := putAndWait(bt, s, Record{Atespace: "team", ID: "s2", UID: "uid-3", Origin: OriginFork, GCWhenUnreferenced: true, DeletingSince: now})
		if err := s.Delete(bt.Context(), s2); err != nil {
			bt.Fatal(err)
		}
		putAndWait(bt, s, Record{Atespace: "team", ID: "orphan", UID: "uid-gone", Origin: OriginUser, DeletingSince: now})
		if n, err := s.SweepOrphans(bt.Context(), tagsOf(map[string]map[string]string{"team": {"s1": "uid-2"}}), 0, now.Add(time.Hour)); n != 1 || err != nil {
			bt.Fatalf("SweepOrphans = (%d, %v), want (1, nil)", n, err)
		}

		used := map[string]bool{}
		for _, a := range client.Actions() {
			if a.GetResource().Resource != "configmaps" {
				bt.Errorf("called %s on %s, want only configmaps", a.GetVerb(), a.GetResource().Resource)
			}
			v := a.GetVerb()
			if v == "get" || v == "patch" {
				bt.Errorf("forbidden verb %q in action %v", v, a)
			}
			used[v] = true
		}
		want := map[string]bool{}
		for _, v := range envstore.Verbs {
			want[v] = true
		}
		if !maps.Equal(used, want) {
			bt.Errorf("used verbs = %v, want %v", slices.Sorted(maps.Keys(used)), envstore.Verbs)
		}
	})
}

// TestSN8SnapstoreIsolationFromEnvstore checks SN-8: envstore.Store and
// envstore.TemplateStore never list, read, or delete ate-snap.* ConfigMaps,
// and snapstore.Store never lists, reads, or deletes ate-env.*, ate-env-tmpl.*,
// or the template GC epoch ConfigMap.
func TestSN8SnapstoreIsolationFromEnvstore(t *testing.T) {
	t.Run("separate_stores_never_cross", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			old := time.Now().UTC().Add(-2 * time.Hour)
			oldTS := metav1.NewTime(old)
			oldStr := old.Format(time.RFC3339Nano)
			seed := []runtime.Object{
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: envstore.ObjectName("team", "same"), Namespace: testNamespace,
						UID: "env-1", ResourceVersion: "1", CreationTimestamp: oldTS,
						Labels: map[string]string{envstore.LabelAtespace: "team", envstore.LabelDeadline: envstore.DeadlineSet},
					},
					Data: map[string]string{"uid": "actor-1", "labels": `{"k":"v"}`, "expire_time": oldStr},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: envstore.TemplateObjectName("team", "same"), Namespace: testNamespace,
						UID: "tmpl-1", ResourceVersion: "1", CreationTimestamp: oldTS,
						Labels: map[string]string{envstore.LabelTemplateAtespace: "team"},
					},
					Data: map[string]string{"uid": "tmpl-uid-1", "last_used": oldStr},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: envstore.TemplateEpochName, Namespace: testNamespace,
						UID: "epoch-1", ResourceVersion: "1", CreationTimestamp: oldTS,
					},
					Data: map[string]string{"enabled_since": oldStr, "heartbeat": oldStr},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: "foreign", Namespace: testNamespace,
						UID: "foreign-1", ResourceVersion: "1", CreationTimestamp: oldTS,
					},
				},
			}
			client := fake.NewSimpleClientset(seed...)
			stampClient(client)
			cmClient := client.CoreV1().ConfigMaps(testNamespace)

			// Start snapstore and check its informer list/watch selectors and cache.
			snaps := New(cmClient, testNamespace)
			if err := snaps.Run(bt.Context(), 5*time.Second); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			var snapListOK, snapWatchOK bool
			for _, a := range client.Actions() {
				switch a := a.(type) {
				case k8stesting.ListActionImpl:
					snapListOK = a.GetListRestrictions().Labels.String() == snapshotSelector
				case k8stesting.WatchActionImpl:
					snapWatchOK = a.GetWatchRestrictions().Labels.String() == snapshotSelector
				}
			}
			if !snapListOK || !snapWatchOK {
				bt.Fatalf("snapstore selectors: list=%v watch=%v, want %q", snapListOK, snapWatchOK, snapshotSelector)
			}
			if got := snaps.informer.GetStore().List(); len(got) != 0 {
				bt.Fatalf("snapstore informer saw non-snapshot objects: %v", got)
			}
			if _, ok, err := snaps.Get("team", "same"); ok || err != nil {
				bt.Errorf("snapstore.Get(same) = (%v, %v), want (false, nil)", ok, err)
			}
			if _, ok, err := snaps.Read(bt.Context(), "team", "same"); ok || err != nil {
				bt.Errorf("snapstore.Read(same) = (%v, %v), want (false, nil)", ok, err)
			}

			// Write snapshot records via snapstore (including one with ID "snap-only").
			putAndWait(bt, snaps, Record{Atespace: "team", ID: "snap-only", UID: "tag-1", Origin: OriginUser, DeletingSince: old})
			putAndWait(bt, snaps, Record{Atespace: "team", ID: "snap-active", UID: "tag-2", Origin: OriginUser})
			putAndWait(bt, snaps, Record{Atespace: "team", ID: "snap-failed", UID: "tag-3", Origin: OriginFork, GCWhenUnreferenced: true, DeletingSince: old, DeleteFailures: 5, DeleteFailed: true})

			snapLabels := labels.Set{LabelAtespace: "team", LabelState: StateDeleting}
			envLabels := labels.Set{envstore.LabelAtespace: "team"}
			tmplLabels := labels.Set{envstore.LabelTemplateAtespace: "team"}
			dualEnvLabels := labels.Set{LabelAtespace: "team", envstore.LabelAtespace: "team"}
			dualTmplLabels := labels.Set{LabelAtespace: "team", envstore.LabelTemplateAtespace: "team"}
			dualEmptyEnvLabels := labels.Set{LabelAtespace: "", envstore.LabelAtespace: "team"}
			dualEmptyTmplLabels := labels.Set{LabelAtespace: "", envstore.LabelTemplateAtespace: "team"}

			// Start envstore and verify its selectors never match ate-snap.*.
			client.ClearActions()
			envs := envstore.New(cmClient, testNamespace)
			if err := envs.Run(bt.Context(), 5*time.Second); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			for _, a := range client.Actions() {
				switch a := a.(type) {
				case k8stesting.ListActionImpl:
					sel := a.GetListRestrictions().Labels
					if sel.Matches(snapLabels) || sel.Matches(dualEnvLabels) || sel.Matches(dualEmptyEnvLabels) {
						bt.Errorf("envstore list selector %q matched snapshot or dual labels", sel)
					}
				case k8stesting.WatchActionImpl:
					sel := a.GetWatchRestrictions().Labels
					if sel.Matches(snapLabels) || sel.Matches(dualEnvLabels) || sel.Matches(dualEmptyEnvLabels) {
						bt.Errorf("envstore watch selector %q matched snapshot or dual labels", sel)
					}
				}
			}
			if _, ok, err := envs.Get("team", "snap-only"); ok || err != nil {
				bt.Errorf("envstore.Get(snap-only) = (%v, %v), want (false, nil)", ok, err)
			}
			if _, ok, err := envs.Read(bt.Context(), "team", "snap-only"); ok || err != nil {
				bt.Errorf("envstore.Read(snap-only) = (%v, %v), want (false, nil)", ok, err)
			}
			if got := envs.Match("team", nil); len(got) != 1 || got[0].ID != "same" {
				bt.Errorf("envstore.Match = %+v, want only same", got)
			}
			if got := envs.Expired(time.Now().Add(time.Hour)); len(got) != 1 || got[0].ID != "same" {
				bt.Errorf("envstore.Expired = %+v, want only same", got)
			}

			// Start TemplateStore and verify its selectors never match ate-snap.*.
			client.ClearActions()
			tmpls := envstore.NewTemplateStore(cmClient, testNamespace)
			if err := tmpls.Run(bt.Context(), 5*time.Second); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()
			for _, a := range client.Actions() {
				switch a := a.(type) {
				case k8stesting.ListActionImpl:
					r := a.GetListRestrictions()
					if r.Fields.String() == "metadata.name="+envstore.TemplateEpochName {
						continue
					}
					if r.Labels.Matches(snapLabels) || r.Labels.Matches(dualTmplLabels) || r.Labels.Matches(dualEmptyTmplLabels) {
						bt.Errorf("TemplateStore list selector %q matched snapshot or dual labels", r.Labels)
					}
				case k8stesting.WatchActionImpl:
					sel := a.GetWatchRestrictions().Labels
					if sel.Matches(snapLabels) || sel.Matches(dualTmplLabels) || sel.Matches(dualEmptyTmplLabels) {
						bt.Errorf("TemplateStore watch selector %q matched snapshot or dual labels", sel)
					}
				}
			}
			if _, ok, err := tmpls.Get("team", "snap-only"); ok || err != nil {
				bt.Errorf("TemplateStore.Get(snap-only) = (%v, %v), want (false, nil)", ok, err)
			}
			if _, ok, err := tmpls.Read(bt.Context(), "team", "snap-only"); ok || err != nil {
				bt.Errorf("TemplateStore.Read(snap-only) = (%v, %v), want (false, nil)", ok, err)
			}

			// Verify snapstore's selector rejects env, template, and dual labels.
			snapSel, err := labels.Parse(snapshotSelector)
			if err != nil || !snapSel.Matches(snapLabels) || snapSel.Matches(envLabels) || snapSel.Matches(tmplLabels) ||
				snapSel.Matches(dualEnvLabels) || snapSel.Matches(dualTmplLabels) ||
				snapSel.Matches(dualEmptyEnvLabels) || snapSel.Matches(dualEmptyTmplLabels) {
				bt.Fatalf("snapstore selector %q mismatched labels (err=%v)", snapshotSelector, err)
			}

			// Sweep snapstore first with empty tags: deletes only the 3 ate-snap.* objects.
			later := time.Now().Add(time.Hour)
			if n, err := snaps.SweepOrphans(bt.Context(), tagsOf(nil), envstore.OrphanGrace, later); n != 3 || err != nil {
				bt.Fatalf("snapstore.SweepOrphans = (%d, %v), want (3, nil)", n, err)
			}
			if got, want := listNames(bt, client), []string{
				envstore.TemplateEpochName,
				envstore.TemplateObjectName("team", "same"),
				envstore.ObjectName("team", "same"),
				"foreign",
			}; !slices.Equal(got, want) {
				bt.Fatalf("after snapstore sweep = %v, want %v", got, want)
			}

			// Re-add a snapshot record and sweep envstore and TemplateStore with empty live sets.
			putAndWait(bt, snaps, Record{Atespace: "team", ID: "snap-keep", UID: "tag-keep", Origin: OriginUser, DeletingSince: old})
			synctest.Wait()
			if n, err := envs.SweepOrphans(bt.Context(), func(context.Context, string) (map[string]string, error) {
				return nil, nil
			}, envstore.OrphanGrace, later); n != 1 || err != nil {
				bt.Fatalf("envstore.SweepOrphans = (%d, %v), want (1, nil)", n, err)
			}
			if n, err := tmpls.SweepOrphans(bt.Context(), map[string]map[string]string{}, later); n != 1 || err != nil {
				bt.Fatalf("TemplateStore.SweepOrphans = (%d, %v), want (1, nil)", n, err)
			}
			if got, want := listNames(bt, client), []string{
				envstore.TemplateEpochName,
				ObjectName("team", "snap-keep"),
				"foreign",
			}; !slices.Equal(got, want) {
				bt.Fatalf("after envstore and TemplateStore sweeps = %v, want %v", got, want)
			}
		})
	})

	t.Run("dual_labeled_and_misnamed_objects_skipped_by_all_stores", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			old := time.Now().UTC().Add(-time.Hour)
			oldTS := metav1.NewTime(old)
			oldStr := old.Format(time.RFC3339Nano)
			dualEnv := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: ObjectName("team", "dual-env"), Namespace: testNamespace,
					UID: "d1", ResourceVersion: "1", CreationTimestamp: oldTS,
					Labels: map[string]string{LabelAtespace: "team", LabelState: StateDeleting, envstore.LabelAtespace: "team"},
				},
				Data: map[string]string{dataUID: "u1", dataOrigin: OriginUser, dataDeletingSince: oldStr},
			}
			dualTmpl := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: ObjectName("team", "dual-tmpl"), Namespace: testNamespace,
					UID: "d2", ResourceVersion: "1", CreationTimestamp: oldTS,
					Labels: map[string]string{LabelAtespace: "team", LabelState: StateDeleting, envstore.LabelTemplateAtespace: "team"},
				},
				Data: map[string]string{dataUID: "u2", dataOrigin: OriginUser, dataDeletingSince: oldStr},
			}
			dualEnvObj := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: envstore.ObjectName("team", "dual-env-obj"), Namespace: testNamespace,
					UID: "d3", ResourceVersion: "1", CreationTimestamp: oldTS,
					Labels: map[string]string{LabelAtespace: "team", envstore.LabelAtespace: "team"},
				},
				Data: map[string]string{"uid": "actor-d3"},
			}
			dualTmplObj := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: envstore.TemplateObjectName("team", "dual-tmpl-obj"), Namespace: testNamespace,
					UID: "d4", ResourceVersion: "1", CreationTimestamp: oldTS,
					Labels: map[string]string{LabelAtespace: "team", envstore.LabelTemplateAtespace: "team"},
				},
				Data: map[string]string{"uid": "tmpl-d4", "last_used": oldStr},
			}
			snaps, client := newTestStore(bt, dualEnv, dualTmpl, dualEnvObj, dualTmplObj)
			cmClient := client.CoreV1().ConfigMaps(testNamespace)
			envs := envstore.New(cmClient, testNamespace)
			if err := envs.Run(bt.Context(), 5*time.Second); err != nil {
				bt.Fatal(err)
			}
			tmpls := envstore.NewTemplateStore(cmClient, testNamespace)
			if err := tmpls.Run(bt.Context(), 5*time.Second); err != nil {
				bt.Fatal(err)
			}
			synctest.Wait()

			// Selectors exclude dual-labeled objects from the initial list.
			if got := snaps.informer.GetStore().List(); len(got) != 0 {
				bt.Fatalf("snapstore cached dual-labeled objects on list: %d", len(got))
			}
			if _, ok, err := snaps.Get("team", "dual-env"); ok || err != nil {
				bt.Errorf("Get(dual-env) = (%v, %v), want (false, nil)", ok, err)
			}
			if _, ok, err := envs.Get("team", "dual-env-obj"); ok || err != nil {
				bt.Errorf("envstore.Get(dual-env-obj) = (%v, %v), want (false, nil)", ok, err)
			}
			if _, ok, err := tmpls.Get("team", "dual-tmpl-obj"); ok || err != nil {
				bt.Errorf("TemplateStore.Get(dual-tmpl-obj) = (%v, %v), want (false, nil)", ok, err)
			}

			// Create dual-labeled and single-labeled misnamed objects after
			// Run. fake.Clientset's watch ignores LabelSelector, so every
			// informer receives them and exercises the second-line guards.
			extra := []*corev1.ConfigMap{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("team", "watch-dual-env"), Namespace: testNamespace,
						CreationTimestamp: oldTS,
						Labels:            map[string]string{LabelAtespace: "team", LabelState: StateDeleting, envstore.LabelAtespace: "team"},
					},
					Data: map[string]string{dataUID: "u5", dataOrigin: OriginUser, dataDeletingSince: oldStr},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("team", "watch-dual-empty"), Namespace: testNamespace,
						CreationTimestamp: oldTS,
						Labels:            map[string]string{LabelAtespace: "", envstore.LabelAtespace: "team"},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("team", "watch-dual-tmpl"), Namespace: testNamespace,
						CreationTimestamp: oldTS,
						Labels:            map[string]string{LabelAtespace: "team", LabelState: StateDeleting, envstore.LabelTemplateAtespace: "team"},
					},
					Data: map[string]string{dataUID: "u6", dataOrigin: OriginUser, dataDeletingSince: oldStr},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: envstore.ObjectName("team", "only-snap-label"), Namespace: testNamespace,
						CreationTimestamp: oldTS,
						Labels:            map[string]string{LabelAtespace: "team"},
					},
					Data: map[string]string{"uid": "actor-only"},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: envstore.TemplateObjectName("team", "only-snap-label"), Namespace: testNamespace,
						CreationTimestamp: oldTS,
						Labels:            map[string]string{LabelAtespace: "team"},
					},
					Data: map[string]string{"uid": "tmpl-only", "last_used": oldStr},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("team", "only-env-label"), Namespace: testNamespace,
						CreationTimestamp: oldTS,
						Labels:            map[string]string{envstore.LabelAtespace: "team"},
					},
					Data: map[string]string{"uid": "snap-only-env"},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("team", "only-tmpl-label"), Namespace: testNamespace,
						CreationTimestamp: oldTS,
						Labels:            map[string]string{envstore.LabelTemplateAtespace: "team"},
					},
					Data: map[string]string{"uid": "snap-only-tmpl"},
				},
			}
			for _, cm := range extra {
				if _, err := cmClient.Create(bt.Context(), cm, metav1.CreateOptions{}); err != nil {
					bt.Fatal(err)
				}
			}
			synctest.Wait()

			if _, ok, err := snaps.Get("team", "watch-dual-env"); ok || !errors.Is(err, ErrInvalidRecord) {
				bt.Errorf("Get(watch-dual-env) = (%v, %v), want ErrInvalidRecord", ok, err)
			}
			if due := snaps.DeletingDue(0, time.Now()); len(due) != 0 {
				bt.Errorf("DeletingDue = %+v, want empty", due)
			}
			if n, err := snaps.SweepOrphans(bt.Context(), tagsOf(nil), 0, time.Now()); n != 0 || err != nil {
				bt.Errorf("snapstore.SweepOrphans = (%d, %v), want (0, nil)", n, err)
			}
			if n, err := envs.SweepOrphans(bt.Context(), func(context.Context, string) (map[string]string, error) {
				return nil, nil
			}, 0, time.Now()); n != 0 || err != nil {
				bt.Errorf("envstore.SweepOrphans = (%d, %v), want (0, nil)", n, err)
			}
			if n, err := tmpls.SweepOrphans(bt.Context(), map[string]map[string]string{}, time.Now()); n != 0 || err != nil {
				bt.Errorf("TemplateStore.SweepOrphans = (%d, %v), want (0, nil)", n, err)
			}
			if got, want := len(listNames(bt, client)), 4+len(extra); got != want {
				bt.Errorf("remaining = %d (%v), want %d", got, listNames(bt, client), want)
			}
		})
	})
}

// TestSN8SnapstoreOrphanSweep checks SN-8 orphan cleanup: unsynced refusal,
// grace boundary, gone and replaced UIDs, missing creation timestamp,
// unreadable atespace, UID/ResourceVersion preconditions, and unreadable
// objects.
func TestSN8SnapstoreOrphanSweep(t *testing.T) {
	t.Run("unsynced_fails", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		s := New(client.CoreV1().ConfigMaps(testNamespace), testNamespace)
		if n, err := s.SweepOrphans(t.Context(), tagsOf(nil), 0, time.Now()); n != 0 || err == nil {
			t.Fatalf("unsynced SweepOrphans = (%d, %v), want error", n, err)
		}
	})

	t.Run("grace_live_gone_reused_and_no_create_time", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			noTime := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: ObjectName("team", "no-time"), Namespace: testNamespace,
					UID: "nt-1", ResourceVersion: "1",
					Labels: map[string]string{LabelAtespace: "team", LabelState: StateActive},
				},
				Data: map[string]string{dataUID: "uid-gone", dataOrigin: OriginUser},
			}
			noTimeBroken := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: ObjectName("team", "no-time-broken"), Namespace: testNamespace,
					UID: "nt-2", ResourceVersion: "1",
					Labels: map[string]string{LabelAtespace: "team"},
				},
			}
			s, client := newTestStore(bt, noTime, noTimeBroken)
			start := time.Now().UTC()
			putAndWait(bt, s, Record{Atespace: "team", ID: "live", UID: "uid-live", Origin: OriginUser, DeletingSince: start, DeleteFailures: 5, DeleteFailed: true})
			putAndWait(bt, s, Record{Atespace: "team", ID: "gone", UID: "uid-gone", Origin: OriginUser, DeletingSince: start})
			putAndWait(bt, s, Record{Atespace: "team", ID: "reused", UID: "uid-old", Origin: OriginUser, DeletingSince: start})
			putAndWait(bt, s, Record{Atespace: "other", ID: "live", UID: "uid-other", Origin: OriginFork, GCWhenUnreferenced: true, DeletingSince: start})

			reads := 0
			tags := func(ctx context.Context, atespace string) (map[string]string, error) {
				reads++
				return tagsOf(map[string]map[string]string{
					"team":  {"live": "uid-live", "reused": "uid-new"},
					"other": {"live": "uid-other"},
				})(ctx, atespace)
			}

			if n, err := s.SweepOrphans(bt.Context(), tags, time.Minute, start.Add(59*time.Second)); n != 0 || err != nil || reads != 0 {
				bt.Fatalf("inside grace = (%d, %v, reads=%d), want (0, nil, 0)", n, err, reads)
			}
			last := waitFor(bt, s, "other", "live", func(_ Record, ok bool) bool { return ok }).Written
			n, err := s.SweepOrphans(bt.Context(), tags, time.Minute, last.Add(time.Minute))
			if n != 2 || err != nil || reads != 2 {
				bt.Fatalf("at grace = (%d, %v, reads=%d), want (2, nil, 2)", n, err, reads)
			}
			if got, want := listNames(bt, client), []string{
				ObjectName("other", "live"),
				ObjectName("team", "live"),
				ObjectName("team", "no-time"),
				ObjectName("team", "no-time-broken"),
			}; !slices.Equal(got, want) {
				bt.Errorf("remaining = %v, want %v", got, want)
			}
		})
	})

	t.Run("leaves_unreadable_atespace_and_checks_preconditions", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			old := metav1.NewTime(time.Now().UTC().Add(-time.Hour))
			s, client := newTestStore(bt,
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("down", "s1"), Namespace: testNamespace,
						UID: "u-down", ResourceVersion: "1", CreationTimestamp: old,
						Labels: map[string]string{LabelAtespace: "down", LabelState: StateActive},
					},
					Data: map[string]string{dataUID: "tag-1", dataOrigin: OriginUser},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("up", "raced"), Namespace: testNamespace,
						UID: "u-raced", ResourceVersion: "41", CreationTimestamp: old,
						Labels: map[string]string{LabelAtespace: "up", LabelState: StateActive},
					},
					Data: map[string]string{dataUID: "tag-2", dataOrigin: OriginUser},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("up", "gone"), Namespace: testNamespace,
						UID: "u-gone", ResourceVersion: "7", CreationTimestamp: old,
						Labels: map[string]string{LabelAtespace: "up", LabelState: StateActive},
					},
					Data: map[string]string{dataUID: "tag-3", dataOrigin: OriginUser},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("up", "no-rv"), Namespace: testNamespace,
						UID: "u-norv", CreationTimestamp: old,
						Labels: map[string]string{LabelAtespace: "up", LabelState: StateActive},
					},
					Data: map[string]string{dataUID: "tag-4", dataOrigin: OriginUser},
				},
			)
			var racedOpts metav1.DeleteOptions
			client.PrependReactor("delete", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
				del := a.(k8stesting.DeleteActionImpl)
				if del.Name == ObjectName("up", "raced") {
					racedOpts = del.DeleteOptions
					return true, nil, apierrors.NewConflict(configMapsGR, del.Name, errors.New("precondition failed"))
				}
				return false, nil, nil
			})
			n, err := s.SweepOrphans(bt.Context(), func(_ context.Context, atespace string) (map[string]string, error) {
				if atespace == "down" {
					return nil, errors.New("control plane down")
				}
				return nil, nil
			}, time.Minute, time.Now())
			if n != 1 || err == nil || !strings.Contains(err.Error(), `"down"`) || !strings.Contains(err.Error(), "lacks uid or resourceVersion") {
				bt.Fatalf("SweepOrphans = (%d, %v), want 1 deleted and errors for down and no-rv", n, err)
			}
			if pre := racedOpts.Preconditions; pre == nil || pre.UID == nil || *pre.UID != "u-raced" || pre.ResourceVersion == nil || *pre.ResourceVersion != "41" {
				bt.Errorf("raced preconditions = %+v, want u-raced/41", pre)
			}
			if got, want := listNames(bt, client), []string{
				ObjectName("down", "s1"),
				ObjectName("up", "no-rv"),
				ObjectName("up", "raced"),
			}; !slices.Equal(got, want) {
				bt.Errorf("remaining = %v, want %v", got, want)
			}
		})
	})

	t.Run("deletes_and_reports_unreadable_objects", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			now := time.Now().UTC()
			ts := metav1.NewTime(now)
			mk := func(name, state string, uid types.UID, rv string, data map[string]string) *corev1.ConfigMap {
				lbls := map[string]string{LabelAtespace: "team"}
				if state != "" {
					lbls[LabelState] = state
				}
				return &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: name, Namespace: testNamespace,
						UID: uid, ResourceVersion: rv, CreationTimestamp: ts,
						Labels: lbls,
					},
					Data: data,
				}
			}
			s, client := newTestStore(bt,
				mk(ObjectName("team", "no-uid"), StateActive, "b1", "1", map[string]string{dataOrigin: OriginUser}),
				mk(ObjectName("team", "bad-origin"), StateActive, "b2", "1", map[string]string{dataUID: "u", dataOrigin: "x"}),
				mk(ObjectName("team", "bad-state"), "weird", "b3", "1", map[string]string{dataUID: "u", dataOrigin: OriginUser}),
				mk(ObjectName("team", "active-del"), StateActive, "b4", "1", map[string]string{dataUID: "u", dataOrigin: OriginUser, dataDeletingSince: now.Format(time.RFC3339Nano)}),
				mk(ObjectName("team", "del-no-ts"), StateDeleting, "b5", "1", map[string]string{dataUID: "u", dataOrigin: OriginUser}),
				mk(ObjectName("team", "bad-gc"), StateActive, "b6", "1", map[string]string{dataUID: "u", dataOrigin: OriginFork, dataGCWhenUnreferenced: "yes"}),
				mk(ObjectName("team", "bad-count"), StateDeleting, "b7", "1", map[string]string{dataUID: "u", dataOrigin: OriginUser, dataDeletingSince: now.Format(time.RFC3339Nano), dataDeleteFailures: "-1"}),
				mk("not-a-snapshot-name", StateActive, "b8", "1", map[string]string{dataUID: "u", dataOrigin: OriginUser}),
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("team", "empty-label"), Namespace: testNamespace,
						UID: "b-empty", ResourceVersion: "1", CreationTimestamp: ts,
						Labels: map[string]string{LabelAtespace: ""},
					},
				},
				mk(ObjectName("team", "conflict"), StateActive, "b9", "1", nil),
				mk(ObjectName("team", "no-meta"), StateActive, "", "", nil),
			)
			client.PrependReactor("delete", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
				del := a.(k8stesting.DeleteActionImpl)
				if del.Name == ObjectName("team", "conflict") {
					return true, nil, apierrors.NewConflict(configMapsGR, del.Name, errors.New("changed"))
				}
				return false, nil, nil
			})

			if n, err := s.SweepOrphans(bt.Context(), tagsOf(nil), time.Minute, now.Add(30*time.Second)); n != 0 || err != nil {
				bt.Fatalf("inside grace = (%d, %v), want (0, nil)", n, err)
			}
			n, err := s.SweepOrphans(bt.Context(), tagsOf(nil), time.Minute, now.Add(time.Minute))
			if n != 9 || err == nil {
				bt.Fatalf("after grace = (%d, %v), want 9 deleted and report", n, err)
			}
			msg := err.Error()
			if strings.Count(msg, "the sweep deleted it") != 9 ||
				!strings.Contains(msg, "empty-label") ||
				!strings.Contains(msg, "written again") ||
				!strings.Contains(msg, "lacks uid or resourceVersion") {
				bt.Errorf("unexpected report:\n%s", msg)
			}
			if got, want := listNames(bt, client), []string{
				ObjectName("team", "conflict"),
				ObjectName("team", "no-meta"),
			}; !slices.Equal(got, want) {
				bt.Errorf("remaining = %v, want %v", got, want)
			}
		})
	})

	t.Run("keeps_live_tag_with_empty_uid", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			old := time.Now().UTC().Add(-time.Hour)
			oldTS := metav1.NewTime(old)
			s, client := newTestStore(bt,
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("team", "empty-uid"), Namespace: testNamespace,
						UID: "u-empty", ResourceVersion: "1", CreationTimestamp: oldTS,
						Labels: map[string]string{LabelAtespace: "team", LabelState: StateDeleting},
					},
					Data: map[string]string{dataUID: "tag-e", dataOrigin: OriginUser, dataDeletingSince: old.Format(time.RFC3339Nano)},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("team", "gone"), Namespace: testNamespace,
						UID: "u-gone", ResourceVersion: "1", CreationTimestamp: oldTS,
						Labels: map[string]string{LabelAtespace: "team", LabelState: StateActive},
					},
					Data: map[string]string{dataUID: "tag-gone", dataOrigin: OriginUser},
				},
			)
			n, err := s.SweepOrphans(bt.Context(), tagsOf(map[string]map[string]string{
				"team": {"empty-uid": ""},
			}), time.Minute, time.Now())
			if n != 1 || err == nil || !strings.Contains(err.Error(), "team/empty-uid has no uid") {
				bt.Fatalf("SweepOrphans = (%d, %v), want 1 deleted and empty-uid error", n, err)
			}
			if got, want := listNames(bt, client), []string{ObjectName("team", "empty-uid")}; !slices.Equal(got, want) {
				bt.Errorf("remaining = %v, want %v", got, want)
			}
		})
	})

	t.Run("stops_on_cancel_mid_loop", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			old := metav1.NewTime(time.Now().UTC().Add(-time.Hour))
			seed := make([]runtime.Object, 0, 51)
			for i := range 50 {
				id := fmt.Sprintf("s-%02d", i)
				seed = append(seed, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: ObjectName("alpha", id), Namespace: testNamespace,
						UID: types.UID("u-" + id), ResourceVersion: "1", CreationTimestamp: old,
						Labels: map[string]string{LabelAtespace: "alpha", LabelState: StateActive},
					},
					Data: map[string]string{dataUID: "tag-" + id, dataOrigin: OriginUser},
				})
			}
			seed = append(seed, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: ObjectName("beta", "s-00"), Namespace: testNamespace,
					UID: "u-beta", ResourceVersion: "1", CreationTimestamp: old,
					Labels: map[string]string{LabelAtespace: "beta", LabelState: StateActive},
				},
				Data: map[string]string{dataUID: "tag-beta", dataOrigin: OriginUser},
			})
			s, client := newTestStore(bt, seed...)
			sweepCtx, cancelSweep := context.WithCancel(bt.Context())
			defer cancelSweep()
			var deleteCalls atomic.Int32
			client.PrependReactor("delete", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
				if deleteCalls.Add(1) == 1 {
					cancelSweep()
				}
				return false, nil, nil
			})
			var tagSpaces []string
			n, err := s.SweepOrphans(sweepCtx, func(_ context.Context, atespace string) (map[string]string, error) {
				tagSpaces = append(tagSpaces, atespace)
				return nil, nil
			}, time.Minute, time.Now())
			if n != 1 || deleteCalls.Load() != 1 {
				bt.Fatalf("deleted=%d deleteCalls=%d, want 1 and 1", n, deleteCalls.Load())
			}
			if !errors.Is(err, context.Canceled) || strings.Count(err.Error(), context.Canceled.Error()) != 1 {
				bt.Fatalf("err = %v, want single context.Canceled", err)
			}
			if !slices.Equal(tagSpaces, []string{"alpha"}) {
				bt.Errorf("tagSpaces = %v, want [alpha]", tagSpaces)
			}
		})
	})
}
