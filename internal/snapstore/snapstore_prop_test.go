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
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/env-rl/internal/envstore"
	"github.com/gke-labs/env-rl/internal/internaltest/synctestrapid"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8stesting "k8s.io/client-go/testing"
	"pgregory.net/rapid"
)

var (
	sn22MinTime = time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC)
	sn22MaxTime = time.Date(9999, time.December, 31, 23, 59, 59, 999999999, time.UTC)
)

// sn22Time draws a non-zero UTC time in years 0001 through 9999 with
// nanoseconds, including both ends of the range. The zero time means unset in
// Record, so the draw moves it forward by a nanosecond.
func sn22Time(t *rapid.T, label string) time.Time {
	sec := rapid.OneOf(
		rapid.SampledFrom([]int64{sn22MinTime.Unix(), sn22MaxTime.Unix()}),
		rapid.Int64Range(sn22MinTime.Unix(), sn22MaxTime.Unix()),
	).Draw(t, label+"_sec")
	nsec := rapid.OneOf(
		rapid.SampledFrom([]int64{0, 1, 999999999}),
		rapid.Int64Range(0, 999999999),
	).Draw(t, label+"_nsec")
	t0 := time.Unix(sec, nsec).UTC()
	if t0.IsZero() {
		t0 = t0.Add(time.Nanosecond)
	}
	return t0
}

func sn22OptionalTime(t *rapid.T, label string) time.Time {
	if rapid.Bool().Draw(t, label+"_set") {
		return sn22Time(t, label)
	}
	return time.Time{}
}

var sn22DNSLabel = rapid.StringMatching(`[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?`)

// sn22Record draws a Record that object accepts: DNS-1123 keys, a non-empty
// tag uid, a known origin, any UTF-8 labels and strings, and the time and
// counter fields that object stores. object stores DeleteFailures only while
// deleting and LastDeleteFailure only with a positive count, so the draw
// leaves them zero otherwise.
func sn22Record(t *rapid.T, atespace, id string) Record {
	r := Record{
		Atespace:           atespace,
		ID:                 id,
		UID:                rapid.StringN(1, 40, -1).Draw(t, "uid"),
		TemplateName:       rapid.String().Draw(t, "template_name"),
		TemplateUID:        rapid.String().Draw(t, "template_uid"),
		SourceEnvID:        rapid.String().Draw(t, "source_env_id"),
		Origin:             rapid.SampledFrom([]string{OriginUser, OriginFork}).Draw(t, "origin"),
		Labels:             rapid.MapOfN(rapid.String(), rapid.String(), 0, 6).Draw(t, "labels"),
		ExpireTime:         sn22OptionalTime(t, "expire_time"),
		GCWhenUnreferenced: rapid.Bool().Draw(t, "gc_when_unreferenced"),
	}
	if len(r.Labels) == 0 {
		// object omits empty labels, and decode leaves them nil.
		r.Labels = nil
	}
	if rapid.Bool().Draw(t, "deleting") {
		r.DeletingSince = sn22Time(t, "deleting_since")
		r.DeleteFailed = rapid.Bool().Draw(t, "delete_failed")
		r.DeleteFailures = rapid.OneOf(rapid.IntRange(0, 5), rapid.IntRange(0, math.MaxInt)).Draw(t, "delete_failures")
		if r.DeleteFailures > 0 {
			r.LastDeleteFailure = sn22OptionalTime(t, "last_delete_failure")
		}
	}
	return r
}

// TestSN22PropRecordRoundTrip checks SN-22: for every valid Record, decoding
// the ConfigMap that object builds returns the same Record, with the object
// identity and creation time taken from the ConfigMap.
func TestSN22PropRecordRoundTrip(t *testing.T) {
	s := &Store{namespace: testNamespace}
	rapid.Check(t, func(t *rapid.T) {
		r := sn22Record(t, sn22DNSLabel.Draw(t, "atespace"), sn22DNSLabel.Draw(t, "id"))
		cm, err := s.object(r)
		if err != nil {
			t.Fatalf("object(%+v): %v", r, err)
		}
		cm.UID = types.UID(rapid.StringN(1, 20, -1).Draw(t, "object_uid"))
		cm.ResourceVersion = rapid.StringMatching(`[1-9][0-9]{0,8}`).Draw(t, "resource_version")
		cm.CreationTimestamp = metav1.NewTime(time.Unix(rapid.Int64Range(0, 1<<40).Draw(t, "created"), 0).UTC())

		want := r
		want.Written = cm.CreationTimestamp.Time
		want.objectUID = cm.UID
		want.resourceVersion = cm.ResourceVersion
		for _, id := range []string{"", r.ID} {
			got, err := decode(cm, r.Atespace, id)
			if err != nil {
				t.Fatalf("decode(object(%+v), id=%q): %v\nobject: %+v", r, id, err, cm)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("decode(object(r), id=%q) differs\n got: %+v\nwant: %+v\nobject: %+v", id, got, want, cm)
			}
		}
	})
}

type sn22Kind int

const (
	// sn22Newer is a valid record whose state label or origin holds a value
	// this release does not know, sometimes with another field this release
	// cannot parse and with unknown labels, data keys, and annotations. No
	// sweep may delete or rewrite it.
	sn22Newer sn22Kind = iota
	// sn22Live is a valid record whose tag is live with the same UID.
	sn22Live
	// sn22Orphan is a valid record whose tag is gone or has another UID.
	sn22Orphan
	// sn22Malformed has no uid, no origin, an empty or missing state label, or
	// a bad name. A missing uid or a bad name may come with an unknown state or
	// origin. SweepOrphans deletes it after grace as in SN-8.
	sn22Malformed
)

func (k sn22Kind) String() string {
	return [...]string{"newer", "live", "orphan", "malformed"}[k]
}

// sn22Unknown draws a value that a newer release could write for the state
// label or the origin key: a non-empty label value this release does not know.
func sn22Unknown(t *rapid.T, label string, known ...string) string {
	return rapid.StringMatching(`[a-z0-9]([-a-z0-9._]{0,14}[a-z0-9])?`).
		Filter(func(v string) bool { return !slices.Contains(known, v) }).
		Draw(t, label)
}

// TestSN22PropOlderReplicaKeepsNewerRecords checks SN-22: a snapshot ConfigMap
// that differs from a valid record only by an unknown snapshot-state or origin
// value is never deleted or rewritten by SweepOrphans, whatever its tag state,
// and Expired and DeletingDue (the inputs of SweepSnapshots) never return it.
// In the same namespace, orphans and malformed objects are still deleted and
// live records stay, as in SN-8, and nothing is deleted inside grace. The
// sweep's error report names no newer object. Each case runs in a synctest
// bubble so the informer sync takes no wall time.
func TestSN22PropOlderReplicaKeepsNewerRecords(t *testing.T) {
	synctestrapid.Check(t, func(bt *testing.T, t *rapid.T) {
		old := time.Unix(rapid.Int64Range(1, 1<<33).Draw(t, "created"), 0).UTC()
		age := rapid.SampledFrom([]time.Duration{0, envstore.OrphanGrace - time.Second, envstore.OrphanGrace, time.Hour, 1000 * time.Hour}).Draw(t, "age")
		now := old.Add(age)
		tags := map[string]map[string]string{}
		kinds := map[string]sn22Kind{}
		seeded := map[string]*corev1.ConfigMap{}
		var objects []runtime.Object
		n := rapid.IntRange(1, 8).Draw(t, "n")
		for i := range n {
			atespace := rapid.SampledFrom([]string{"team", "other"}).Draw(t, "atespace")
			id := fmt.Sprintf("s%d%s", i, rapid.StringMatching(`[a-z0-9]{0,6}`).Draw(t, "id"))
			kind := rapid.SampledFrom([]sn22Kind{sn22Newer, sn22Live, sn22Orphan, sn22Malformed}).Draw(t, "kind")
			r := sn22Record(t, atespace, id)
			cm, err := (&Store{namespace: testNamespace}).object(r)
			if err != nil {
				t.Fatalf("object(%+v): %v", r, err)
			}
			cm.UID = types.UID(fmt.Sprintf("cm-%d", i))
			cm.ResourceVersion = "1"
			cm.CreationTimestamp = metav1.NewTime(old)

			if tags[atespace] == nil {
				tags[atespace] = map[string]string{}
			}
			tag := "live"
			switch kind {
			case sn22Newer:
				tag = rapid.SampledFrom([]string{"live", "gone", "other_uid"}).Draw(t, "newer_tag")
				field := rapid.SampledFrom([]string{"state", "origin", "both"}).Draw(t, "unknown_field")
				if field != "origin" {
					cm.Labels[LabelState] = sn22Unknown(t, "state", StateActive, StateDeleting, StateFailed)
				}
				if field != "state" {
					cm.Data[dataOrigin] = sn22Unknown(t, "origin", OriginUser, OriginFork)
				}
				// With an unknown origin, an empty or missing state is one of
				// the fields a newer release defines.
				if field == "origin" {
					switch rapid.SampledFrom([]string{"keep", "empty", "missing"}).Draw(t, "newer_state_with_unknown_origin") {
					case "empty":
						cm.Labels[LabelState] = ""
					case "missing":
						delete(cm.Labels, LabelState)
					}
				}
				// A newer release defines the other fields too, so a value
				// this release cannot parse must not make the object deletable.
				if rapid.Bool().Draw(t, "newer_other_field_unparsable") {
					k := rapid.SampledFrom([]string{dataGCWhenUnreferenced, dataLabels, dataExpireTime, dataDeletingSince, dataDeleteFailures, dataDeleteFailTime}).Draw(t, "newer_bad_key")
					cm.Data[k] = "{not-valid"
				}
				if rapid.Bool().Draw(t, "newer_extra_fields") {
					cm.Labels["future.ate-env.dev/"+sn22Unknown(t, "extra_label")] = sn22Unknown(t, "extra_label_value")
					cm.Data["future_"+sn22Unknown(t, "extra_key")] = rapid.String().Draw(t, "extra_value")
					cm.Annotations = map[string]string{"future.ate-env.dev/note": rapid.String().Draw(t, "annotation")}
				}
			case sn22Orphan:
				tag = rapid.SampledFrom([]string{"gone", "other_uid"}).Draw(t, "orphan_tag")
			case sn22Malformed:
				field := rapid.SampledFrom([]string{"uid", "origin", "state", "empty_state", "bad_id", "atespace_mismatch", "foreign_name"}).Draw(t, "malformed_field")
				switch field {
				case "uid":
					delete(cm.Data, dataUID)
				case "origin":
					delete(cm.Data, dataOrigin)
				case "state":
					delete(cm.Labels, LabelState)
				case "empty_state":
					cm.Labels[LabelState] = ""
				case "bad_id":
					cm.Name = ObjectName(atespace, fmt.Sprintf("Bad_ID%d", i))
				case "atespace_mismatch":
					other := map[string]string{"team": "other", "other": "team"}[atespace]
					cm.Name = ObjectName(other, id)
				default:
					cm.Name = fmt.Sprintf("not-a-snapshot-%d", i)
				}
				// A missing uid or a bad name stays deletable even when a
				// newer release could have written the state or origin.
				if field != "origin" && field != "state" && field != "empty_state" {
					switch rapid.SampledFrom([]string{"none", "state", "origin"}).Draw(t, "malformed_unknown") {
					case "state":
						cm.Labels[LabelState] = sn22Unknown(t, "malformed_state", StateActive, StateDeleting, StateFailed)
					case "origin":
						cm.Data[dataOrigin] = sn22Unknown(t, "malformed_origin", OriginUser, OriginFork)
					}
				}
			}
			switch tag {
			case "live":
				tags[atespace][id] = r.UID
			case "other_uid":
				tags[atespace][id] = r.UID + "-replaced"
			}
			kinds[cm.Name] = kind
			seeded[cm.Name] = cm.DeepCopy()
			objects = append(objects, cm)
		}

		s, client := newTestStore(bt, objects...)
		ctx := bt.Context()
		client.ClearActions()

		for _, r := range s.Expired(sn22MaxTime) {
			if kinds[ObjectName(r.Atespace, r.ID)] == sn22Newer {
				t.Fatalf("Expired returned the newer record %s/%s", r.Atespace, r.ID)
			}
		}
		for _, r := range s.DeletingDue(0, sn22MaxTime) {
			if kinds[ObjectName(r.Atespace, r.ID)] == sn22Newer {
				t.Fatalf("DeletingDue returned the newer record %s/%s", r.Atespace, r.ID)
			}
		}

		deleted, sweepErr := s.SweepOrphans(ctx, tagsOf(tags), envstore.OrphanGrace, now)

		var gotDeleted, wantDeleted []string
		for _, a := range client.Actions() {
			switch a.GetVerb() {
			case "delete":
				gotDeleted = append(gotDeleted, a.(k8stesting.DeleteAction).GetName())
			case "list", "watch":
			default:
				t.Fatalf("SweepOrphans sent %s %s, want only deletes", a.GetVerb(), a.GetResource().Resource)
			}
		}
		for name, kind := range kinds {
			if age >= envstore.OrphanGrace && (kind == sn22Orphan || kind == sn22Malformed) {
				wantDeleted = append(wantDeleted, name)
			}
			if kind == sn22Newer && sweepErr != nil && strings.Contains(sweepErr.Error(), name) {
				t.Fatalf("SweepOrphans reported the newer record %s: %v", name, sweepErr)
			}
		}
		slices.Sort(gotDeleted)
		slices.Sort(wantDeleted)
		if !slices.Equal(gotDeleted, wantDeleted) {
			t.Fatalf("SweepOrphans deleted %v, want %v (kinds %v)", gotDeleted, wantDeleted, kinds)
		}
		if deleted != len(wantDeleted) {
			t.Fatalf("SweepOrphans reported %d deleted, want %d", deleted, len(wantDeleted))
		}
		list, err := client.CoreV1().ConfigMaps(testNamespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		kept := 0
		for _, cm := range list.Items {
			if kinds[cm.Name] != sn22Newer {
				continue
			}
			kept++
			want := seeded[cm.Name]
			if !reflect.DeepEqual(cm.Labels, want.Labels) || !reflect.DeepEqual(cm.Data, want.Data) ||
				!reflect.DeepEqual(cm.Annotations, want.Annotations) || cm.ResourceVersion != want.ResourceVersion {
				t.Fatalf("newer record %s changed\n got: %+v\nwant: %+v", cm.Name, cm, want)
			}
		}
		newer := 0
		for _, kind := range kinds {
			if kind == sn22Newer {
				newer++
			}
		}
		if kept != newer {
			t.Fatalf("%d of %d newer records remain", kept, newer)
		}
	})
}
