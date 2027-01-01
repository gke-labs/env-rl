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

// Package snapstore keeps snapshot metadata that Substrate has no field for:
// labels, deadlines, deletion tombstones, ephemeral fork-tag cleanup marks, and
// shared delete refusal counts. It stores one ConfigMap per tracked snapshot in
// the namespace of ate-env-api, named ate-snap.<atespace>.<id> and labeled with
// LabelAtespace. docs/plans/ate-env-api/snapshots.md is the design.
//
// The Substrate Tag is the source of truth. Each object holds the UID of its
// tag, which distinguishes a tag from a later tag with the same ID. An object
// whose tag is gone or carries another UID is an orphan, and SweepOrphans
// deletes it after the grace period. An object whose state or origin value
// this release does not know came from a newer release, and SweepOrphans
// leaves it to the replicas that can read it (SN-22).
//
// LabelAtespace is distinct from envstore.LabelAtespace,
// envstore.LabelTemplateAtespace, and envstore.LabelRecreateGuard, so envstore
// informers and sweeps never observe snapshot ConfigMaps (SN-8). Store uses
// only the verbs in envstore.Verbs (list, watch, create, update, delete):
// reads come from a SharedIndexInformer and never call the Kubernetes API, and
// single-object API-server reads (Read, and the lookup after a refused Put)
// list by metadata.name.
package snapstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/env-rl/internal/envstore"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/cache"
)

const (
	// LabelAtespace is on each snapshot ConfigMap, holding the atespace of its
	// snapshot. The informer selects objects with this label and excludes
	// envstore.LabelAtespace, envstore.LabelRecreateGuard, and
	// envstore.LabelTemplateAtespace (SN-8).
	LabelAtespace = envstore.LabelSnapshotAtespace
	// LabelState is on each snapshot ConfigMap: StateActive, StateDeleting, or
	// StateFailed once the sweep stops retrying deletion. `kubectl get
	// configmaps -l ate-env.dev/snapshot-state=failed` lists stuck snapshots.
	LabelState = "ate-env.dev/snapshot-state"

	// StateActive marks a snapshot record that is not pending deletion.
	StateActive = "active"
	// StateDeleting marks a snapshot record awaiting deferred deletion.
	StateDeleting = "deleting"
	// StateFailed marks a snapshot record whose deferred deletion stopped
	// after repeated refusals.
	StateFailed = "failed"

	// LabelDeadline is on each snapshot ConfigMap that holds a non-zero
	// ExpireTime: DeadlineSet while active or deleting, or DeadlineFailed once
	// the sweep stops retrying deletion. Omitted when ExpireTime is zero.
	LabelDeadline = "ate-env.dev/snapshot-deadline"
	// DeadlineSet marks a snapshot record with a deadline that has not failed.
	DeadlineSet = "true"
	// DeadlineFailed marks a snapshot record with a deadline whose deferred
	// deletion stopped after repeated refusals.
	DeadlineFailed = "failed"

	// OriginUser identifies a snapshot created by CreateSnapshot or
	// ForkEnvironment with snapshot_id.
	OriginUser = "user"
	// OriginFork identifies an internal fork-* tag created by ForkEnvironment
	// without snapshot_id.
	OriginFork = "fork"

	objectPrefix         = "ate-snap."
	envObjectPrefix      = "ate-env."
	templateObjectPrefix = "ate-env-tmpl."
	recreateObjectPrefix = "ate-env-recreate."
	indexAtespace        = "atespace"
	indexState           = "state"

	// snapshotSelector is the canonical label selector of the snapshot
	// informer. It excludes environment records, recreate guards, and template
	// records, even when they also carry LabelAtespace (SN-8, AE-5).
	snapshotSelector = "!" + envstore.LabelAtespace + ",!" + envstore.LabelRecreateGuard + "," + LabelAtespace + ",!" + envstore.LabelTemplateAtespace

	dataUID                = "uid"
	dataTemplateName       = "template_name"
	dataTemplateUID        = "template_uid"
	dataSourceEnvID        = "source_env_id"
	dataOrigin             = "origin"
	dataLabels             = "labels"
	dataExpireTime         = "expire_time"
	dataGCWhenUnreferenced = "gc_when_unreferenced"
	dataDeletingSince      = "deleting_since"
	dataDeleteFailures     = "delete_failures"
	dataDeleteFailTime     = "delete_failure_time"
)

// Record is what the store holds for one snapshot.
type Record struct {
	Atespace string
	ID       string
	// UID is the UID of the snapshot's Tag in Substrate.
	UID string
	// TemplateName is the name of the snapshot's ActorTemplate in Atespace,
	// when known.
	TemplateName string
	// TemplateUID is the UID of the snapshot's ActorTemplate in Substrate.
	TemplateUID string
	// SourceEnvID is the name of the source environment the tag was taken from.
	SourceEnvID string
	// Origin is OriginUser or OriginFork.
	Origin string
	// Labels holds caller-supplied snapshot labels, stored as a JSON map in
	// data key "labels" and omitted when empty.
	Labels map[string]string
	// ExpireTime is when the snapshot expires and enters deferred deletion.
	// Zero means no deadline. Stored as RFC 3339 with nanoseconds in UTC,
	// within years 0001 through 9999.
	ExpireTime time.Time
	// GCWhenUnreferenced is true for ephemeral fork-* tags recorded for
	// automatic cleanup once no actor borrows them.
	GCWhenUnreferenced bool
	// DeletingSince is when the snapshot was marked for deferred deletion.
	// Zero means the record is active. Stored as RFC 3339 with nanoseconds in
	// UTC.
	DeletingSince time.Time
	// DeleteFailures counts the refused deferred deletes shared across
	// replicas.
	DeleteFailures int
	// LastDeleteFailure is when the latest counted refusal was recorded.
	LastDeleteFailure time.Time
	// DeleteFailed marks a deleting record whose sweep stopped retrying.
	// DeletingDue omits it. It requires a non-zero DeletingSince.
	DeleteFailed bool

	// Written is when Kubernetes created the object. Set on a read.
	Written time.Time
	// The identity of the ConfigMap as the read saw it, used as preconditions
	// on Update, Replace, and Delete.
	objectUID       types.UID
	resourceVersion string
	// Unknown metadata captured by decode so Update preserves fields written by
	// newer releases and annotations during rolling upgrades. Put and Replace
	// ignore these maps.
	extraLabels map[string]string
	extraData   map[string]string
	annotations map[string]string
}

// ExistsError is returned by Put when a ConfigMap with the snapshot's name
// already exists. Existing is the copy read from the API server. Its UID is
// empty when the object holds no readable snapshot record.
type ExistsError struct {
	Existing Record
}

func (e *ExistsError) Error() string {
	return fmt.Sprintf("snapstore: an object of %s/%s exists, written for the tag %q", e.Existing.Atespace, e.Existing.ID, e.Existing.UID)
}

var (
	// ErrObjectChanged is returned by Replace when the object was modified
	// since it was read (a removed object is recreated instead), and by Update
	// when the object was modified or removed since it was read.
	ErrObjectChanged = errors.New("snapstore: the object was written again since it was read")
	// ErrInvalidRecord is wrapped when a snapshot ConfigMap cannot be decoded.
	ErrInvalidRecord = errors.New("snapstore: invalid snapshot store object")
	// errNewerRecord is wrapped with ErrInvalidRecord when a snapshot
	// ConfigMap has a valid name, atespace, and tag uid but a state or origin
	// value this release does not know, as a newer release may write during a
	// rolling upgrade. SweepOrphans leaves such objects in place (SN-22).
	errNewerRecord = errors.New("written by a newer release")
)

// Store reads and writes snapshot ConfigMaps in one namespace.
type Store struct {
	maps      corev1client.ConfigMapInterface
	namespace string
	informer  cache.SharedIndexInformer
}

// New returns a store on maps, the ConfigMaps of namespace. Pass the same
// ConfigMapInterface as envstore.New so both share one rate limiter. Call Run
// before reading.
func New(maps corev1client.ConfigMapInterface, namespace string) *Store {
	selected := func(o metav1.ListOptions) metav1.ListOptions {
		o.LabelSelector = snapshotSelector
		return o
	}
	lw := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) {
			return maps.List(ctx, selected(o))
		},
		WatchFuncWithContext: func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
			return maps.Watch(ctx, selected(o))
		},
	}
	return &Store{
		maps:      maps,
		namespace: namespace,
		informer: cache.NewSharedIndexInformer(plainListWatch{lw}, &corev1.ConfigMap{}, 0, cache.Indexers{
			indexAtespace: func(obj any) ([]string, error) {
				cm, ok := obj.(*corev1.ConfigMap)
				if !ok {
					return nil, nil
				}
				if space := snapshotAtespace(cm); space != "" {
					return []string{space}, nil
				}
				return nil, nil
			},
			indexState: func(obj any) ([]string, error) {
				cm, ok := obj.(*corev1.ConfigMap)
				if !ok || snapshotAtespace(cm) == "" {
					return nil, nil
				}
				if state := cm.Labels[LabelState]; state != "" {
					return []string{state}, nil
				}
				return nil, nil
			},
		}),
	}
}

// snapshotLabel returns LabelAtespace and true when cm carries LabelAtespace
// (including an empty value) and does not belong to envstore by label or
// reserved name. The informer selector already excludes envstore labels; this
// is a second guard before any read or delete (SN-8).
func snapshotLabel(cm *corev1.ConfigMap) (string, bool) {
	if cm.Name == envstore.TemplateEpochName ||
		strings.HasPrefix(cm.Name, envObjectPrefix) ||
		strings.HasPrefix(cm.Name, templateObjectPrefix) ||
		strings.HasPrefix(cm.Name, recreateObjectPrefix) {
		return "", false
	}
	if _, env := cm.Labels[envstore.LabelAtespace]; env {
		return "", false
	}
	if _, tmpl := cm.Labels[envstore.LabelTemplateAtespace]; tmpl {
		return "", false
	}
	if _, guard := cm.Labels[envstore.LabelRecreateGuard]; guard {
		return "", false
	}
	space, ok := cm.Labels[LabelAtespace]
	return space, ok
}

// snapshotAtespace returns LabelAtespace for a snapshot ConfigMap, and "" for
// an object without a non-empty value or one that belongs to envstore.
func snapshotAtespace(cm *corev1.ConfigMap) string {
	space, ok := snapshotLabel(cm)
	if !ok {
		return ""
	}
	return space
}

// plainListWatch makes the informer start with a list and then watch, matching
// envstore so fake clientsets work and startup stays simple.
type plainListWatch struct{ *cache.ListWatch }

// IsWatchListSemanticsUnSupported tells client-go's reflector to list then watch.
func (plainListWatch) IsWatchListSemanticsUnSupported() bool { return true }

// Run starts the informer and returns once its first list succeeds, or returns
// an error if sync does not complete within syncTimeout. The informer stops
// when ctx ends.
func (s *Store) Run(ctx context.Context, syncTimeout time.Duration) error {
	go s.informer.Run(ctx.Done())
	wait, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	if !cache.WaitForCacheSync(wait.Done(), s.informer.HasSynced) {
		return fmt.Errorf("snapstore: the first list of the snapshot ConfigMaps of namespace %q did not succeed within %s: is the Role of ate-env manifest --environment-metadata in place?", s.namespace, syncTimeout)
	}
	return nil
}

// HasSynced reports whether the informer has completed its first list. It makes
// no Kubernetes API call.
func (s *Store) HasSynced() bool {
	return s.informer.HasSynced()
}

// ObjectName returns the ConfigMap name for a snapshot record. Both atespace
// and id are DNS-1123 labels, so the name is at most 136 bytes and never
// collides with ate-env.*, ate-env-tmpl.*, or ate-env-recreate.* objects.
func ObjectName(atespace, id string) string {
	return objectPrefix + atespace + "." + id
}

func validateKey(atespace, id string) error {
	if errs := validation.IsDNS1123Label(atespace); len(errs) > 0 {
		return fmt.Errorf("snapstore: snapshot atespace %q is not a DNS-1123 label: %s", atespace, strings.Join(errs, "; "))
	}
	if errs := validation.IsDNS1123Label(id); len(errs) > 0 {
		return fmt.Errorf("snapstore: snapshot id %q is not a DNS-1123 label: %s", id, strings.Join(errs, "; "))
	}
	name := ObjectName(atespace, id)
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return fmt.Errorf("snapstore: snapshot object name %q is not a DNS-1123 subdomain: %s", name, strings.Join(errs, "; "))
	}
	return nil
}

func (s *Store) storeKey(name string) string {
	if s.namespace == "" {
		return name
	}
	return s.namespace + "/" + name
}

// Put writes a record for a snapshot that has no ConfigMap yet. Put never
// deletes. When a ConfigMap of that name already exists, Put writes nothing and
// returns an *ExistsError holding the API server's copy (EM-14).
func (s *Store) Put(ctx context.Context, r Record) error {
	cm, err := s.object(r)
	if err != nil {
		return err
	}
	// Retry once when an existing object vanishes between the refused create
	// and the read that inspects it.
	for range 2 {
		_, err := s.maps.Create(ctx, cm, metav1.CreateOptions{})
		if !apierrors.IsAlreadyExists(err) {
			return wrap(err, "writing", r.Atespace, r.ID)
		}
		existing, found, err := s.read(ctx, cm.Name, r.Atespace, r.ID)
		if err != nil {
			return wrap(err, "reading the existing object while writing", r.Atespace, r.ID)
		}
		if found {
			return &ExistsError{Existing: existing}
		}
	}
	return fmt.Errorf("snapstore: writing the object of %s/%s: an object of that name comes and goes", r.Atespace, r.ID)
}

// Replace deletes existing (with its UID and resource version as preconditions)
// and creates r, so the new ConfigMap receives a fresh creation timestamp for
// SweepOrphans. It does not copy unknown labels, data keys, or annotations
// from existing. When existing changed since it was read, Replace writes
// nothing and returns ErrObjectChanged. When another write lands between the
// delete and the create, Replace returns an *ExistsError.
func (s *Store) Replace(ctx context.Context, r, existing Record) error {
	cm, err := s.object(r)
	if err != nil {
		return err
	}
	if existing.objectUID == "" || existing.resourceVersion == "" {
		return errors.New("snapstore: Replace needs a record that the store read")
	}
	if r.Atespace != existing.Atespace || r.ID != existing.ID {
		return errors.New("snapstore: Replace must keep the same atespace and snapshot id")
	}
	err = s.maps.Delete(ctx, cm.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &existing.objectUID, ResourceVersion: &existing.resourceVersion},
	})
	switch {
	case err == nil, apierrors.IsNotFound(err):
	case apierrors.IsConflict(err):
		return fmt.Errorf("%w: %s/%s", ErrObjectChanged, r.Atespace, r.ID)
	default:
		return wrap(err, "replacing", r.Atespace, r.ID)
	}
	return s.Put(ctx, r)
}

// Update changes an existing ConfigMap for the same tag UID in place, carrying
// existing's UID and resource version as preconditions. The object keeps its
// creation timestamp and is never briefly absent. Unknown labels, unknown data
// keys, and annotations captured on existing are copied onto the new ConfigMap
// without mutating existing, while cleared known keys stay omitted. When the
// object is gone or changed since it was read, Update returns ErrObjectChanged.
func (s *Store) Update(ctx context.Context, r, existing Record) error {
	cm, err := s.object(r)
	if err != nil {
		return err
	}
	if existing.objectUID == "" || existing.resourceVersion == "" {
		return errors.New("snapstore: Update needs a record that the store read")
	}
	if r.UID != existing.UID || r.Atespace != existing.Atespace || r.ID != existing.ID {
		return errors.New("snapstore: Update changes the object of the same tag only; Replace writes over the object of another")
	}
	for k, v := range existing.extraLabels {
		if !isKnownLabel(k) {
			cm.Labels[k] = v
		}
	}
	for k, v := range existing.extraData {
		if !isKnownDataKey(k) {
			cm.Data[k] = v
		}
	}
	if len(existing.annotations) > 0 {
		cm.Annotations = maps.Clone(existing.annotations)
	}
	cm.UID = existing.objectUID
	cm.ResourceVersion = existing.resourceVersion
	_, err = s.maps.Update(ctx, cm, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return fmt.Errorf("%w: %s/%s", ErrObjectChanged, r.Atespace, r.ID)
	}
	return wrap(err, "updating", r.Atespace, r.ID)
}

func isKnownLabel(key string) bool {
	return key == LabelAtespace || key == LabelState || key == LabelDeadline
}

func isKnownDataKey(key string) bool {
	switch key {
	case dataUID, dataTemplateName, dataTemplateUID, dataSourceEnvID, dataOrigin,
		dataLabels, dataExpireTime,
		dataGCWhenUnreferenced, dataDeletingSince, dataDeleteFailures, dataDeleteFailTime:
		return true
	default:
		return false
	}
}

func (s *Store) object(r Record) (*corev1.ConfigMap, error) {
	if err := validateKey(r.Atespace, r.ID); err != nil {
		return nil, err
	}
	if r.UID == "" {
		return nil, errors.New("snapstore: a record needs the uid of the tag")
	}
	if r.Origin != OriginUser && r.Origin != OriginFork {
		return nil, fmt.Errorf("snapstore: unknown origin %q (want %q or %q)", r.Origin, OriginUser, OriginFork)
	}
	if r.DeleteFailures < 0 {
		return nil, fmt.Errorf("snapstore: delete_failures %d is negative", r.DeleteFailures)
	}
	if r.DeletingSince.IsZero() && r.DeleteFailed {
		return nil, errors.New("snapstore: a failed record needs a non-zero deleting_since")
	}
	if !r.ExpireTime.IsZero() && !validTimestampRange(r.ExpireTime) {
		return nil, fmt.Errorf("snapstore: expire_time %s is outside years 0001..9999", r.ExpireTime.UTC().Format(time.RFC3339Nano))
	}

	state := StateActive
	data := map[string]string{
		dataUID:    r.UID,
		dataOrigin: r.Origin,
	}
	if r.TemplateName != "" {
		data[dataTemplateName] = r.TemplateName
	}
	if r.TemplateUID != "" {
		data[dataTemplateUID] = r.TemplateUID
	}
	if r.SourceEnvID != "" {
		data[dataSourceEnvID] = r.SourceEnvID
	}
	if len(r.Labels) > 0 {
		raw, err := json.Marshal(r.Labels)
		if err != nil {
			return nil, fmt.Errorf("snapstore: encoding labels of %s/%s: %w", r.Atespace, r.ID, err)
		}
		data[dataLabels] = string(raw)
	}
	if r.GCWhenUnreferenced {
		data[dataGCWhenUnreferenced] = "true"
	}
	if !r.DeletingSince.IsZero() {
		state = StateDeleting
		if r.DeleteFailed {
			state = StateFailed
		}
		data[dataDeletingSince] = r.DeletingSince.UTC().Format(time.RFC3339Nano)
		if r.DeleteFailures > 0 {
			data[dataDeleteFailures] = strconv.Itoa(r.DeleteFailures)
			if !r.LastDeleteFailure.IsZero() {
				data[dataDeleteFailTime] = r.LastDeleteFailure.UTC().Format(time.RFC3339Nano)
			}
		}
	}
	cmLabels := map[string]string{
		LabelAtespace: r.Atespace,
		LabelState:    state,
	}
	if !r.ExpireTime.IsZero() {
		data[dataExpireTime] = r.ExpireTime.UTC().Format(time.RFC3339Nano)
		cmLabels[LabelDeadline] = DeadlineSet
		if r.DeleteFailed {
			cmLabels[LabelDeadline] = DeadlineFailed
		}
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ObjectName(r.Atespace, r.ID),
			Namespace: s.namespace,
			Labels:    cmLabels,
		},
		Data: data,
	}, nil
}

// Read returns a snapshot record from the Kubernetes API server using a
// single-name list (EM-F), and false when no ConfigMap exists. An existing
// ConfigMap that holds no readable snapshot record returns with its object
// identity and an empty UID, matching envstore.Store.Read.
func (s *Store) Read(ctx context.Context, atespace, id string) (Record, bool, error) {
	if err := validateKey(atespace, id); err != nil {
		return Record{}, false, err
	}
	r, found, err := s.read(ctx, ObjectName(atespace, id), atespace, id)
	return r, found, wrap(err, "reading", atespace, id)
}

// listOne lists a single ConfigMap by metadata.name because envstore.Verbs has
// no get verb. It omits LabelSelector, matching envstore, so Put can still
// report an unlabeled foreign ConfigMap of the same name via ExistsError.
func listOne(ctx context.Context, maps corev1client.ConfigMapInterface, name string) (*corev1.ConfigMap, error) {
	list, err := maps.List(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + name})
	if err != nil {
		return nil, err
	}
	for i := range list.Items {
		if list.Items[i].Name == name {
			return &list.Items[i], nil
		}
	}
	return nil, nil
}

func (s *Store) read(ctx context.Context, name, atespace, id string) (Record, bool, error) {
	cm, err := listOne(ctx, s.maps, name)
	if err != nil || cm == nil {
		return Record{}, false, err
	}
	r, err := decode(cm, atespace, id)
	if err != nil {
		r = Record{
			Atespace:        atespace,
			ID:              id,
			Written:         cm.CreationTimestamp.Time,
			objectUID:       cm.UID,
			resourceVersion: cm.ResourceVersion,
		}
	}
	return r, true, nil
}

// Get returns a snapshot record from the informer without calling the
// Kubernetes API (EM-D). It returns (zero, false, nil) when no record exists
// or when atespace or id is not a DNS-1123 label. When a cached object cannot
// be decoded, it returns (zero, false, err) wrapping ErrInvalidRecord.
func (s *Store) Get(atespace, id string) (Record, bool, error) {
	if validateKey(atespace, id) != nil {
		return Record{}, false, nil
	}
	obj, ok, err := s.informer.GetStore().GetByKey(s.storeKey(ObjectName(atespace, id)))
	if err != nil || !ok {
		return Record{}, false, err
	}
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return Record{}, false, fmt.Errorf("%w: cached object for %s/%s has type %T", ErrInvalidRecord, atespace, id, obj)
	}
	r, err := decode(cm, atespace, id)
	if err != nil {
		return Record{}, false, err
	}
	return r, true, nil
}

// Match returns, from the informer, all readable snapshot records in atespace
// whose Labels match every key and value in selector by exact equality, sorted
// by ascending ID (EM-G, SN-9). An empty selector matches every readable
// snapshot record in atespace. An entry with value "" matches only a record
// that carries that key with value "". Unreadable records and objects that
// fail the snapshotLabel guard are omitted. Each returned record owns a fresh
// Labels map. Match makes no Kubernetes API call.
func (s *Store) Match(atespace string, selector map[string]string) []Record {
	if atespace == "" {
		return nil
	}
	objs, err := s.informer.GetIndexer().ByIndex(indexAtespace, atespace)
	if err != nil {
		return nil
	}
	var out []Record
	for _, obj := range objs {
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok || snapshotAtespace(cm) != atespace {
			continue
		}
		r, err := decode(cm, atespace, "")
		if err != nil {
			continue
		}
		matched := true
		for k, want := range selector {
			if got, ok := r.Labels[k]; !ok || got != want {
				matched = false
				break
			}
		}
		if matched {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b Record) int {
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

// Expired returns, from the informer, all active snapshot records labeled
// LabelDeadline=DeadlineSet whose ExpireTime is at or before now, sorted by
// atespace and ID (SN-10). Deleting, failed, and unreadable records are
// omitted. Expired makes no Kubernetes API call.
func (s *Store) Expired(now time.Time) []Record {
	objs, err := s.informer.GetIndexer().ByIndex(indexState, StateActive)
	if err != nil {
		return nil
	}
	var out []Record
	for _, obj := range objs {
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok {
			continue
		}
		atespace := snapshotAtespace(cm)
		if atespace == "" || cm.Labels[LabelState] != StateActive || cm.Labels[LabelDeadline] != DeadlineSet {
			continue
		}
		r, err := decode(cm, atespace, "")
		if err != nil || !r.DeletingSince.IsZero() || r.DeleteFailed || r.ExpireTime.IsZero() || r.ExpireTime.After(now) {
			continue
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Record) int {
		if c := strings.Compare(a.Atespace, b.Atespace); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

// DeletingDue returns, from the informer, all StateDeleting records whose
// DeletingSince plus grace is at or before now, sorted by atespace and ID.
// Active, failed, and unreadable records are omitted; SweepOrphans deletes and
// reports unreadable records, except those of a newer release (SN-22).
func (s *Store) DeletingDue(grace time.Duration, now time.Time) []Record {
	objs, err := s.informer.GetIndexer().ByIndex(indexState, StateDeleting)
	if err != nil {
		return nil
	}
	var out []Record
	for _, obj := range objs {
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok {
			continue
		}
		atespace := snapshotAtespace(cm)
		if atespace == "" || cm.Labels[LabelState] != StateDeleting {
			continue
		}
		r, err := decode(cm, atespace, "")
		if err != nil || r.DeletingSince.IsZero() || r.DeleteFailed || r.DeletingSince.Add(grace).After(now) {
			continue
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Record) int {
		if c := strings.Compare(a.Atespace, b.Atespace); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

// Delete removes r using its ConfigMap UID and resource version as
// preconditions. NotFound and Conflict return nil so a newer write stays.
func (s *Store) Delete(ctx context.Context, r Record) error {
	if err := validateKey(r.Atespace, r.ID); err != nil {
		return err
	}
	if r.objectUID == "" || r.resourceVersion == "" {
		return errors.New("snapstore: Delete needs a record that the store read")
	}
	_, err := s.deleteSeen(ctx, ObjectName(r.Atespace, r.ID), r.objectUID, r.resourceVersion)
	return err
}

func (s *Store) deleteSeen(ctx context.Context, name string, uid types.UID, resourceVersion string) (bool, error) {
	err := s.maps.Delete(ctx, name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &resourceVersion},
	})
	switch {
	case err == nil:
		return true, nil
	case apierrors.IsNotFound(err), apierrors.IsConflict(err):
		return false, nil
	default:
		return false, fmt.Errorf("snapstore: deleting the object %s/%s: %w", s.namespace, name, err)
	}
}

// TagUIDs returns the UID of each Substrate Tag in an atespace, keyed by ID.
type TagUIDs func(ctx context.Context, atespace string) (map[string]string, error)

// SweepOrphans deletes each snapshot ConfigMap whose Substrate tag is gone or
// carries another UID once the object is at least grace old. It reads objects
// from the informer and calls tags once per atespace that has an old readable
// object. An atespace whose tags cannot be read is left for the next sweep.
//
// An object carrying LabelAtespace (including an empty value) that cannot be
// decoded is also deleted and reported after grace, matching
// envstore.Store.SweepOrphans. An object with a valid name, atespace, and tag
// uid whose state or origin value this release does not know was written by a
// newer release and is left untouched, whatever its tag (SN-22). Objects
// carrying envstore labels or named ate-env.*, ate-env-tmpl.*,
// ate-env-recreate.*, or ate-env-template-gc are skipped. Objects with no
// creation timestamp are left untouched. Objects whose live tag entry has an
// empty UID, or that lack a ConfigMap UID or resource version, are left
// untouched and reported.
func (s *Store) SweepOrphans(ctx context.Context, tags TagUIDs, grace time.Duration, now time.Time) (int, error) {
	if !s.informer.HasSynced() {
		return 0, fmt.Errorf("snapstore: informer in namespace %q has not synced", s.namespace)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	old := map[string][]Record{}
	var errs []error
	deleted := 0
	for _, obj := range s.informer.GetStore().List() {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			return deleted, errors.Join(errs...)
		}
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok {
			continue
		}
		atespace, ok := snapshotLabel(cm)
		if !ok || cm.CreationTimestamp.IsZero() || cm.CreationTimestamp.Time.Add(grace).After(now) {
			continue
		}
		r, err := decode(cm, atespace, "")
		if errors.Is(err, errNewerRecord) {
			continue
		}
		if err != nil {
			if cm.UID == "" || cm.ResourceVersion == "" {
				errs = append(errs, fmt.Errorf("%w; it lacks uid or resourceVersion, and the sweep left it", err))
				continue
			}
			done, delErr := s.deleteSeen(ctx, cm.Name, cm.UID, cm.ResourceVersion)
			switch {
			case delErr != nil:
				errs = append(errs, fmt.Errorf("%w; the sweep did not delete it: %w", err, delErr))
			case done:
				errs = append(errs, fmt.Errorf("%w; the sweep deleted it", err))
				deleted++
			default:
				errs = append(errs, fmt.Errorf("%w; it is gone or was written again since, and the sweep left it", err))
			}
			continue
		}
		old[atespace] = append(old[atespace], r)
	}
	for _, atespace := range slices.Sorted(maps.Keys(old)) {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		uids, err := tags(ctx, atespace)
		if err != nil {
			errs = append(errs, fmt.Errorf("snapstore: reading the tags of %q: %w", atespace, err))
			continue
		}
		for _, r := range old[atespace] {
			if err := ctx.Err(); err != nil {
				errs = append(errs, err)
				return deleted, errors.Join(errs...)
			}
			liveUID, exists := uids[r.ID]
			if exists && liveUID == "" {
				errs = append(errs, fmt.Errorf("snapstore: tag %s/%s has no uid; the sweep left object %s/%s", r.Atespace, r.ID, s.namespace, ObjectName(r.Atespace, r.ID)))
				continue
			}
			if liveUID == r.UID {
				continue
			}
			if r.objectUID == "" || r.resourceVersion == "" {
				errs = append(errs, fmt.Errorf("%w: object %s/%s lacks uid or resourceVersion; the sweep left it", ErrInvalidRecord, s.namespace, ObjectName(r.Atespace, r.ID)))
				continue
			}
			done, err := s.deleteSeen(ctx, ObjectName(r.Atespace, r.ID), r.objectUID, r.resourceVersion)
			if err != nil {
				errs = append(errs, err)
			} else if done {
				deleted++
			}
		}
	}
	return deleted, errors.Join(errs...)
}

// decode reads a Record from cm and retains unknown labels, unknown data keys,
// and annotations so later schema additions stay readable and survive Update
// during rolling upgrades. A non-empty state or origin value it does not know
// returns an error wrapping both ErrInvalidRecord and errNewerRecord before any
// other field is checked, since a newer release defines those fields for it.
func decode(cm *corev1.ConfigMap, atespace, id string) (Record, error) {
	if cm == nil {
		return Record{}, fmt.Errorf("%w: nil ConfigMap for %s/%s", ErrInvalidRecord, atespace, id)
	}
	if got := snapshotAtespace(cm); got != atespace || atespace == "" {
		return Record{}, fmt.Errorf("%w: object %s/%s is not a snapshot object of atespace %q (label %s=%q)", ErrInvalidRecord, cm.Namespace, cm.Name, atespace, LabelAtespace, cm.Labels[LabelAtespace])
	}
	if id == "" {
		prefix := ObjectName(atespace, "")
		if !strings.HasPrefix(cm.Name, prefix) || len(cm.Name) <= len(prefix) {
			return Record{}, fmt.Errorf("%w: object %s/%s is not named for a snapshot of atespace %q", ErrInvalidRecord, cm.Namespace, cm.Name, atespace)
		}
		id = cm.Name[len(prefix):]
	} else if want := ObjectName(atespace, id); cm.Name != want {
		return Record{}, fmt.Errorf("%w: object %s/%s does not match expected name %q", ErrInvalidRecord, cm.Namespace, cm.Name, want)
	}
	if err := validateKey(atespace, id); err != nil {
		return Record{}, fmt.Errorf("%w: object %s/%s: %v", ErrInvalidRecord, cm.Namespace, cm.Name, err)
	}

	r := Record{
		Atespace:        atespace,
		ID:              id,
		UID:             cm.Data[dataUID],
		TemplateName:    cm.Data[dataTemplateName],
		TemplateUID:     cm.Data[dataTemplateUID],
		SourceEnvID:     cm.Data[dataSourceEnvID],
		Origin:          cm.Data[dataOrigin],
		Written:         cm.CreationTimestamp.Time,
		objectUID:       cm.UID,
		resourceVersion: cm.ResourceVersion,
	}
	if r.UID == "" {
		return Record{}, fmt.Errorf("%w: object %s/%s has no tag uid", ErrInvalidRecord, cm.Namespace, cm.Name)
	}
	switch state := cm.Labels[LabelState]; state {
	case "", StateActive, StateDeleting, StateFailed:
	default:
		return Record{}, fmt.Errorf("%w: object %s/%s has unknown state %q, %w", ErrInvalidRecord, cm.Namespace, cm.Name, state, errNewerRecord)
	}
	switch r.Origin {
	case OriginUser, OriginFork:
	case "":
		return Record{}, fmt.Errorf("%w: object %s/%s has no origin", ErrInvalidRecord, cm.Namespace, cm.Name)
	default:
		return Record{}, fmt.Errorf("%w: object %s/%s has unknown origin %q, %w", ErrInvalidRecord, cm.Namespace, cm.Name, r.Origin, errNewerRecord)
	}
	if raw := cm.Data[dataLabels]; raw != "" {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			return Record{}, fmt.Errorf("%w: %s of object %s/%s: %v", ErrInvalidRecord, dataLabels, cm.Namespace, cm.Name, err)
		}
		if len(parsed) > 0 {
			r.Labels = parsed
		}
	}
	if cm.Data[dataExpireTime] != "" {
		t, err := parseNonZeroTime(cm, dataExpireTime)
		if err != nil {
			return Record{}, err
		}
		if !validTimestampRange(t) {
			return Record{}, fmt.Errorf("%w: %s of object %s/%s is outside years 0001..9999", ErrInvalidRecord, dataExpireTime, cm.Namespace, cm.Name)
		}
		r.ExpireTime = t
	}
	switch raw := cm.Data[dataGCWhenUnreferenced]; raw {
	case "", "false":
	case "true":
		r.GCWhenUnreferenced = true
	default:
		return Record{}, fmt.Errorf("%w: %s of object %s/%s: %q is not a boolean", ErrInvalidRecord, dataGCWhenUnreferenced, cm.Namespace, cm.Name, raw)
	}

	switch state := cm.Labels[LabelState]; state {
	case StateActive:
		if cm.Data[dataDeletingSince] != "" {
			return Record{}, fmt.Errorf("%w: object %s/%s has state %q with %s set", ErrInvalidRecord, cm.Namespace, cm.Name, state, dataDeletingSince)
		}
	case StateDeleting, StateFailed:
		t, err := parseNonZeroTime(cm, dataDeletingSince)
		if err != nil {
			return Record{}, err
		}
		r.DeletingSince = t
		r.DeleteFailed = state == StateFailed
		if raw := cm.Data[dataDeleteFailures]; raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 0 {
				return Record{}, fmt.Errorf("%w: %s of object %s/%s: %q is not a count", ErrInvalidRecord, dataDeleteFailures, cm.Namespace, cm.Name, raw)
			}
			r.DeleteFailures = n
		}
		if cm.Data[dataDeleteFailTime] != "" {
			failTime, err := parseNonZeroTime(cm, dataDeleteFailTime)
			if err != nil {
				return Record{}, err
			}
			r.LastDeleteFailure = failTime
		}
	default:
		return Record{}, fmt.Errorf("%w: object %s/%s has no state", ErrInvalidRecord, cm.Namespace, cm.Name)
	}
	for k, v := range cm.Labels {
		if !isKnownLabel(k) {
			if r.extraLabels == nil {
				r.extraLabels = make(map[string]string)
			}
			r.extraLabels[k] = v
		}
	}
	for k, v := range cm.Data {
		if !isKnownDataKey(k) {
			if r.extraData == nil {
				r.extraData = make(map[string]string)
			}
			r.extraData[k] = v
		}
	}
	if len(cm.Annotations) > 0 {
		r.annotations = maps.Clone(cm.Annotations)
	}
	return r, nil
}

// validTimestampRange reports whether t fits the protobuf Timestamp and
// four-digit RFC 3339 range (0001-01-01T00:00:00Z through
// 9999-12-31T23:59:59.999999999Z).
func validTimestampRange(t time.Time) bool {
	y := t.UTC().Year()
	return y >= 1 && y <= 9999
}

func parseNonZeroTime(cm *corev1.ConfigMap, key string) (time.Time, error) {
	raw := cm.Data[key]
	if raw == "" {
		return time.Time{}, fmt.Errorf("%w: object %s/%s has no %s", ErrInvalidRecord, cm.Namespace, cm.Name, key)
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: %s of object %s/%s: %v", ErrInvalidRecord, key, cm.Namespace, cm.Name, err)
	}
	if t.IsZero() {
		return time.Time{}, fmt.Errorf("%w: %s of object %s/%s is zero", ErrInvalidRecord, key, cm.Namespace, cm.Name)
	}
	return t.UTC(), nil
}

func wrap(err error, doing, atespace, id string) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("snapstore: %s the object of %s/%s: %w", doing, atespace, id, err)
}
