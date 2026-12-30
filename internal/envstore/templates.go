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
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"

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
	// LabelTemplateAtespace is on each template record ConfigMap, holding the
	// atespace of its derived template. TemplateStore's informer selects
	// objects with this label. Store selects LabelAtespace without this label,
	// and Store.SweepOrphans, Expired, and Match skip an object carrying it,
	// so the environment store never reads or deletes a template record
	// (TG-13).
	LabelTemplateAtespace = "ate-env.dev/template-atespace"

	// templateSelector is the label selector of the template informer. It
	// excludes snapshot records, even one that also carries
	// LabelTemplateAtespace (SN-8).
	templateSelector = "!" + LabelSnapshotAtespace + "," + LabelTemplateAtespace

	// TemplateEpochName is the ConfigMap that holds the template GC epoch
	// (enabled_since and heartbeat). It carries neither LabelAtespace nor
	// LabelTemplateAtespace, so neither informer nor orphan sweep treats it as
	// an environment or template record (TG-13, TG-16, TG-17).
	TemplateEpochName = "ate-env-template-gc"

	// TemplateGCDeleting and TemplateGCFailed are the non-empty values of
	// TemplateRecord.GC. An empty string means unmarked.
	TemplateGCDeleting = "deleting"
	TemplateGCFailed   = "failed"

	// TemplateSweepInterval is the nominal interval between template GC sweeps.
	TemplateSweepInterval = 5 * time.Minute
	// TemplateSweepJitter is the ±10% jitter applied to TemplateSweepInterval,
	// giving a sweep interval of 4m30s to 5m30s (TG-D, TG-23).
	TemplateSweepJitter = TemplateSweepInterval / 10
	// TemplateEpochStaleAfter is the maximum age of the epoch heartbeat before
	// the next sweep resets enabled_since to its time (3 sweep intervals,
	// TG-16).
	TemplateEpochStaleAfter = 3 * TemplateSweepInterval

	templateObjectPrefix = "ate-env-tmpl."

	dataLastUsed     = "last_used"
	dataGC           = "gc"
	dataGCTime       = "gc_time"
	dataEnabledSince = "enabled_since"
	dataHeartbeat    = "heartbeat"

	epochWriteTries = 3
)

// ErrInvalidRecord is wrapped by TemplateStore when an existing template
// record or epoch ConfigMap cannot be decoded. Callers use it to distinguish a
// malformed object from a Kubernetes API transport error.
var ErrInvalidRecord = errors.New("envstore: invalid template store object")

// TemplateRecord is what TemplateStore holds for one derived template.
type TemplateRecord struct {
	Atespace string
	Template string
	// UID is the uid of the ActorTemplate in Substrate.
	UID string
	// LastUsed is when a use last refreshed the record, or when a sweep
	// adopted the template. Stored as RFC 3339 with nanoseconds in UTC.
	LastUsed time.Time
	// GC is the sweep's mark: empty, TemplateGCDeleting, or TemplateGCFailed.
	GC string
	// GCTime is when GC was set or last renewed. Create and Update require it
	// to be non-zero when GC is non-empty and zero when GC is empty. Get and
	// Read preserve a valid non-zero gc_time on an unmarked object so
	// SweepOrphans honors it (TG-17); callers must clear it before Update.
	GCTime time.Time
	// DeleteFailures counts the template deletes that Substrate refused or
	// that timed out (TG-H).
	DeleteFailures int
	// LastDeleteFailure is when the latest counted delete failure was recorded,
	// used to count failures less than 15 s apart once (TG-H, TG-35). Stored as
	// RFC 3339 with nanoseconds in UTC when DeleteFailures is positive.
	LastDeleteFailure time.Time

	// The identity of the ConfigMap as the read saw it, for updates and
	// deletes that must not overwrite a later write.
	objectUID       types.UID
	resourceVersion string
}

// SameVersion reports whether r and other carry the same ConfigMap UID and
// resource version. Callers comparing objects that may lack server-assigned
// metadata should also compare the record fields they care about.
func (r TemplateRecord) SameVersion(other TemplateRecord) bool {
	return r.objectUID == other.objectUID && r.resourceVersion == other.resourceVersion
}

// TemplateEpoch is the cluster-wide template GC epoch stored in
// TemplateEpochName.
type TemplateEpoch struct {
	// EnabledSince is when the current template GC epoch began.
	EnabledSince time.Time
	// Heartbeat is the latest sweep heartbeat recorded for this epoch.
	Heartbeat time.Time

	objectUID       types.UID
	resourceVersion string
}

// EffectiveLastUse returns the later of lastUsed and enabledSince (TG-C,
// TG-16). A zero enabledSince leaves lastUsed unchanged.
func EffectiveLastUse(lastUsed, enabledSince time.Time) time.Time {
	if enabledSince.After(lastUsed) {
		return enabledSince
	}
	return lastUsed
}

// TemplateObjectName returns the ConfigMap name for a derived template record.
// Both atespace and template are DNS-1123 labels, so the name is at most 140
// bytes (within the 253-byte DNS-1123 subdomain limit) and two templates never
// share one.
func TemplateObjectName(atespace, template string) string {
	return templateObjectPrefix + atespace + "." + template
}

func validateTemplateKey(atespace, template string) error {
	if errs := validation.IsDNS1123Label(atespace); len(errs) > 0 {
		return fmt.Errorf("envstore: template atespace %q is not a DNS-1123 label: %s", atespace, strings.Join(errs, "; "))
	}
	if errs := validation.IsDNS1123Label(template); len(errs) > 0 {
		return fmt.Errorf("envstore: template name %q is not a DNS-1123 label: %s", template, strings.Join(errs, "; "))
	}
	name := TemplateObjectName(atespace, template)
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return fmt.Errorf("envstore: template object name %q is not a DNS-1123 subdomain: %s", name, strings.Join(errs, "; "))
	}
	return nil
}

// TemplateStore reads and writes derived-template records and the template GC
// epoch in one namespace. It uses only the verbs of Verbs: its informer lists
// and watches objects carrying LabelTemplateAtespace, and single-object reads
// list by metadata.name.
type TemplateStore struct {
	maps      corev1client.ConfigMapInterface
	namespace string
	informer  cache.SharedIndexInformer

	epochMu         sync.RWMutex
	epoch           TemplateEpoch
	hasEpoch        bool
	epochSeq        uint64
	epochAppliedSeq uint64
}

// NewTemplateStore returns a template store on maps, the ConfigMaps of
// namespace. Pass the same ConfigMapInterface as Store so both share the
// environment store's rate limiter. Call Run before reading.
func NewTemplateStore(maps corev1client.ConfigMapInterface, namespace string) *TemplateStore {
	selected := func(o metav1.ListOptions) metav1.ListOptions {
		o.LabelSelector = templateSelector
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
	return &TemplateStore{
		maps:      maps,
		namespace: namespace,
		informer:  cache.NewSharedIndexInformer(plainListWatch{lw}, &corev1.ConfigMap{}, 0, cache.Indexers{}),
	}
}

// Run starts the template informer, waits for its first list to sync, and
// seeds the cached epoch with one ReadEpoch call within the remaining
// syncTimeout (a transient ReadEpoch error is returned without retry). It
// writes no object. The informer stops when ctx ends.
func (s *TemplateStore) Run(ctx context.Context, syncTimeout time.Duration) error {
	go s.informer.Run(ctx.Done())
	wait, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	if !cache.WaitForCacheSync(wait.Done(), s.informer.HasSynced) {
		return fmt.Errorf("envstore: the first list of the template ConfigMaps of namespace %q did not succeed within %s: is the Role of ate-env manifest --environment-metadata in place?", s.namespace, syncTimeout)
	}
	if _, _, err := s.ReadEpoch(wait); err != nil {
		return err
	}
	return nil
}

// HasSynced reports whether the template informer has completed its first
// list. It makes no Kubernetes API call.
func (s *TemplateStore) HasSynced() bool {
	return s.informer.HasSynced()
}

// WaitForSync waits until the template informer has synced or ctx ends.
func (s *TemplateStore) WaitForSync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.informer.HasSynced() {
		return nil
	}
	if !cache.WaitForCacheSync(ctx.Done(), s.informer.HasSynced) {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("envstore: waiting for template informer sync in namespace %q: %w", s.namespace, err)
		}
		return fmt.Errorf("envstore: template informer in namespace %q did not sync", s.namespace)
	}
	return nil
}

func (s *TemplateStore) storeKey(name string) string {
	if s.namespace == "" {
		return name
	}
	return s.namespace + "/" + name
}

// Get returns a template record from the informer without calling the
// Kubernetes API. It returns (zero, false, nil) when no record exists or when
// atespace or template is not a DNS-1123 label. When an object exists and
// cannot be decoded, it returns (zero, false, err) wrapping ErrInvalidRecord.
func (s *TemplateStore) Get(atespace, template string) (TemplateRecord, bool, error) {
	if validateTemplateKey(atespace, template) != nil {
		return TemplateRecord{}, false, nil
	}
	obj, ok, err := s.informer.GetStore().GetByKey(s.storeKey(TemplateObjectName(atespace, template)))
	if err != nil || !ok {
		return TemplateRecord{}, false, err
	}
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return TemplateRecord{}, false, fmt.Errorf("%w: cached object for %s/%s has type %T", ErrInvalidRecord, atespace, template, obj)
	}
	r, err := decodeTemplate(cm, atespace, template)
	if err != nil {
		return TemplateRecord{}, false, err
	}
	return r, true, nil
}

// Read returns a template record from the Kubernetes API server using a
// single-name list, and (zero, false, nil) when no object exists. When an
// object exists and cannot be decoded, it returns (zero, false, err) wrapping
// ErrInvalidRecord.
func (s *TemplateStore) Read(ctx context.Context, atespace, template string) (TemplateRecord, bool, error) {
	if err := validateTemplateKey(atespace, template); err != nil {
		return TemplateRecord{}, false, err
	}
	cm, err := listOne(ctx, s.maps, TemplateObjectName(atespace, template))
	if err != nil {
		return TemplateRecord{}, false, wrapTemplate(err, "reading", atespace, template)
	}
	if cm == nil {
		return TemplateRecord{}, false, nil
	}
	r, err := decodeTemplate(cm, atespace, template)
	if err != nil {
		return TemplateRecord{}, false, err
	}
	return r, true, nil
}

// Create writes a new template record and returns the stored copy. When an
// object with that name already exists, it writes nothing and returns an error
// wrapping ErrObjectChanged.
func (s *TemplateStore) Create(ctx context.Context, r TemplateRecord) (TemplateRecord, error) {
	cm, err := s.templateObject(r)
	if err != nil {
		return TemplateRecord{}, err
	}
	created, err := s.maps.Create(ctx, cm, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return TemplateRecord{}, fmt.Errorf("%w: %s/%s", ErrObjectChanged, r.Atespace, r.Template)
	}
	if err != nil {
		return TemplateRecord{}, wrapTemplate(err, "writing", r.Atespace, r.Template)
	}
	return decodeTemplate(created, r.Atespace, r.Template)
}

// Adopt creates an unmarked template record with LastUsed set to now and
// reports whether it created one (TG-15). When a record already exists, Adopt
// leaves it untouched and returns (false, nil).
func (s *TemplateStore) Adopt(ctx context.Context, atespace, template, uid string, now time.Time) (bool, error) {
	_, err := s.Create(ctx, TemplateRecord{
		Atespace: atespace,
		Template: template,
		UID:      uid,
		LastUsed: now,
	})
	if errors.Is(err, ErrObjectChanged) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// Update replaces existing in place using its ConfigMap UID and resource
// version, and returns the stored copy. Unlike Store.Update, r.UID may differ
// from existing.UID because SweepOrphans measures age from last_used and
// gc_time rather than creation timestamp; updating in place leaves no gap
// where the record is missing. When the object is gone or changed since
// existing was read, Update returns an error wrapping ErrObjectChanged.
func (s *TemplateStore) Update(ctx context.Context, r, existing TemplateRecord) (TemplateRecord, error) {
	cm, err := s.templateObject(r)
	if err != nil {
		return TemplateRecord{}, err
	}
	if existing.objectUID == "" || existing.resourceVersion == "" {
		return TemplateRecord{}, errors.New("envstore: template Update needs a record that the store read")
	}
	if r.Atespace != existing.Atespace || r.Template != existing.Template {
		return TemplateRecord{}, errors.New("envstore: template Update must keep the same atespace and template name")
	}
	cm.UID = existing.objectUID
	cm.ResourceVersion = existing.resourceVersion
	updated, err := s.maps.Update(ctx, cm, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return TemplateRecord{}, fmt.Errorf("%w: %s/%s", ErrObjectChanged, r.Atespace, r.Template)
	}
	if err != nil {
		return TemplateRecord{}, wrapTemplate(err, "updating", r.Atespace, r.Template)
	}
	return decodeTemplate(updated, r.Atespace, r.Template)
}

// Delete removes r using its ConfigMap UID and resource version as
// preconditions. NotFound and Conflict return nil so a newer write stays.
func (s *TemplateStore) Delete(ctx context.Context, r TemplateRecord) error {
	if err := validateTemplateKey(r.Atespace, r.Template); err != nil {
		return err
	}
	if r.objectUID == "" || r.resourceVersion == "" {
		return errors.New("envstore: template Delete needs a record that the store read")
	}
	_, err := deleteSeenObject(ctx, s.maps, s.namespace, TemplateObjectName(r.Atespace, r.Template), r.objectUID, r.resourceVersion)
	return err
}

// RunTemplateSweep calls sweep at once, then every TemplateSweepInterval with
// ±TemplateSweepJitter (4m30s to 5m30s), until ctx ends (TG-D, TG-23). Each
// next run is scheduled from the start of the previous run, skipping missed
// ticks when a sweep runs longer than its delay.
func RunTemplateSweep(ctx context.Context, sweep func(ctx context.Context)) {
	runTemplateSweep(ctx, sweep, nextTemplateSweepDelay)
}

func nextTemplateSweepDelay() time.Duration {
	minDelay := TemplateSweepInterval - TemplateSweepJitter
	span := 2*TemplateSweepJitter + 1
	return minDelay + time.Duration(rand.Int64N(int64(span)))
}

func runTemplateSweep(ctx context.Context, sweep func(ctx context.Context), nextDelay func() time.Duration) {
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		sweep(ctx)
		if ctx.Err() != nil {
			return
		}
		next := start.Add(nextDelay())
		now := time.Now()
		for !next.After(now) {
			d := nextDelay()
			if d <= 0 {
				next = now
				break
			}
			next = next.Add(d)
		}
		timer := time.NewTimer(next.Sub(now))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// SweepOrphans deletes each template record in the informer whose template is
// absent from live or has a different uid, only when last_used (and gc_time
// when set) are strictly more than OrphanGrace older than listStartedAt
// (TG-17). live maps atespace to template name to uid and must be non-nil
// (pass an empty map when no templates exist). Each delete carries the
// ConfigMap's UID and resource version as preconditions; NotFound and Conflict
// are ignored so a newer write stays. Malformed records and records lacking a
// UID or resource version are left untouched and reported in the returned
// error.
func (s *TemplateStore) SweepOrphans(ctx context.Context, live map[string]map[string]string, listStartedAt time.Time) (int, error) {
	if live == nil {
		return 0, errors.New("envstore: template SweepOrphans requires a non-nil live template map")
	}
	if listStartedAt.IsZero() {
		return 0, errors.New("envstore: template SweepOrphans requires a non-zero list start time")
	}
	if !s.informer.HasSynced() {
		return 0, fmt.Errorf("envstore: template informer in namespace %q has not synced", s.namespace)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	cutoff := listStartedAt.Add(-OrphanGrace)
	var errs []error
	deleted := 0
	for _, obj := range s.informer.GetStore().List() {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok {
			continue
		}
		if _, snap := cm.Labels[LabelSnapshotAtespace]; snap {
			continue
		}
		atespace := cm.Labels[LabelTemplateAtespace]
		if atespace == "" || cm.Name == TemplateEpochName || cm.Labels[LabelAtespace] != "" || strings.HasPrefix(cm.Name, snapshotObjectPrefix) {
			continue
		}
		r, err := decodeTemplate(cm, atespace, "")
		if err != nil {
			errs = append(errs, fmt.Errorf("%w; the sweep left it", err))
			continue
		}
		if live[r.Atespace][r.Template] == r.UID {
			continue
		}
		if !r.LastUsed.Before(cutoff) {
			continue
		}
		if !r.GCTime.IsZero() && !r.GCTime.Before(cutoff) {
			continue
		}
		if r.objectUID == "" || r.resourceVersion == "" {
			errs = append(errs, fmt.Errorf("%w: object %s/%s lacks uid or resourceVersion; the sweep left it", ErrInvalidRecord, cm.Namespace, cm.Name))
			continue
		}
		done, err := deleteSeenObject(ctx, s.maps, s.namespace, cm.Name, r.objectUID, r.resourceVersion)
		if err != nil {
			errs = append(errs, err)
		} else if done {
			deleted++
		}
	}
	return deleted, errors.Join(errs...)
}

// CachedEpoch returns the last epoch observed by Run, ReadEpoch, or TouchEpoch
// without calling the Kubernetes API.
func (s *TemplateStore) CachedEpoch() (TemplateEpoch, bool) {
	s.epochMu.RLock()
	defer s.epochMu.RUnlock()
	return s.epoch, s.hasEpoch
}

func (s *TemplateStore) nextEpochSeq() uint64 {
	s.epochMu.Lock()
	s.epochSeq++
	seq := s.epochSeq
	s.epochMu.Unlock()
	return seq
}

// setCachedEpoch records the outcome of the epoch operation ordered at seq,
// ignoring older operations that finish after a newer one already updated the
// cache. A read takes its seq before its RPC, and a write after its RPC
// commits, so a read that overlaps a write (and may have observed the state
// before it) never replaces the write's result. Heartbeat never moves backward
// on one object, so a result for the cached object with an earlier heartbeat
// is also ignored. The guard does not order results across a delete and
// re-create of the epoch object, which only an operator does.
func (s *TemplateStore) setCachedEpoch(seq uint64, ep TemplateEpoch, ok bool) {
	s.epochMu.Lock()
	older := ok && s.hasEpoch && ep.objectUID != "" && ep.objectUID == s.epoch.objectUID && ep.Heartbeat.Before(s.epoch.Heartbeat)
	if seq >= s.epochAppliedSeq && !older {
		s.epochAppliedSeq = seq
		s.epoch = ep
		s.hasEpoch = ok
	}
	s.epochMu.Unlock()
}

// ReadEpoch reads TemplateEpochName from the Kubernetes API server using a
// single-name list. A valid read updates the cache. A missing or malformed
// object clears the cache (and a malformed object returns an error wrapping
// ErrInvalidRecord). A transport error leaves the cached epoch intact so TG-14
// can still use it while the API server is temporarily unreachable.
func (s *TemplateStore) ReadEpoch(ctx context.Context) (TemplateEpoch, bool, error) {
	ep, ok, _, err := s.readEpoch(ctx)
	return ep, ok, err
}

func (s *TemplateStore) readEpoch(ctx context.Context) (TemplateEpoch, bool, uint64, error) {
	seq := s.nextEpochSeq()
	cm, err := listOne(ctx, s.maps, TemplateEpochName)
	if err != nil {
		return TemplateEpoch{}, false, seq, fmt.Errorf("envstore: reading template epoch %s/%s: %w", s.namespace, TemplateEpochName, err)
	}
	if cm == nil {
		s.setCachedEpoch(seq, TemplateEpoch{}, false)
		return TemplateEpoch{}, false, seq, nil
	}
	ep, err := decodeEpoch(cm)
	if err != nil {
		s.setCachedEpoch(seq, TemplateEpoch{}, false)
		return TemplateEpoch{}, false, seq, err
	}
	s.setCachedEpoch(seq, ep, true)
	return ep, true, seq, nil
}

// TouchEpoch creates or updates TemplateEpochName for a sweep at now and
// caches the result (TG-16). When no epoch object exists, or when its
// heartbeat is strictly older than TemplateEpochStaleAfter (15 minutes),
// TouchEpoch sets both enabled_since and heartbeat to now. Otherwise it keeps
// enabled_since and advances heartbeat to now (skipping the write when
// heartbeat is already at or after now so a slightly slower clock never moves
// heartbeat backward). It tries up to 3 times on AlreadyExists, Conflict, or
// NotFound, and returns an error wrapping ErrObjectChanged if all tries race.
func (s *TemplateStore) TouchEpoch(ctx context.Context, now time.Time) (TemplateEpoch, error) {
	if now.IsZero() {
		return TemplateEpoch{}, errors.New("envstore: TouchEpoch requires a non-zero time")
	}
	now = now.UTC()
	staleBefore := now.Add(-TemplateEpochStaleAfter)
	for range epochWriteTries {
		existing, found, rseq, err := s.readEpoch(ctx)
		if err != nil {
			return TemplateEpoch{}, err
		}
		if !found {
			cm := s.epochObject(now, now)
			created, err := s.maps.Create(ctx, cm, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				continue
			}
			if err != nil {
				return TemplateEpoch{}, fmt.Errorf("envstore: writing template epoch %s/%s: %w", s.namespace, TemplateEpochName, err)
			}
			ep, err := decodeEpoch(created)
			if err != nil {
				return TemplateEpoch{}, err
			}
			s.setCachedEpoch(s.nextEpochSeq(), ep, true)
			return ep, nil
		}
		if existing.objectUID == "" || existing.resourceVersion == "" {
			s.setCachedEpoch(rseq, TemplateEpoch{}, false)
			return TemplateEpoch{}, fmt.Errorf("%w: object %s/%s lacks uid or resourceVersion", ErrInvalidRecord, s.namespace, TemplateEpochName)
		}
		enabledSince := existing.EnabledSince
		if existing.Heartbeat.Before(staleBefore) {
			enabledSince = now
		} else if !now.After(existing.Heartbeat) {
			return existing, nil
		}
		cm := s.epochObject(enabledSince, now)
		cm.UID = existing.objectUID
		cm.ResourceVersion = existing.resourceVersion
		updated, err := s.maps.Update(ctx, cm, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return TemplateEpoch{}, fmt.Errorf("envstore: updating template epoch %s/%s: %w", s.namespace, TemplateEpochName, err)
		}
		ep, err := decodeEpoch(updated)
		if err != nil {
			return TemplateEpoch{}, err
		}
		s.setCachedEpoch(s.nextEpochSeq(), ep, true)
		return ep, nil
	}
	return TemplateEpoch{}, fmt.Errorf("%w: %s", ErrObjectChanged, TemplateEpochName)
}

func (s *TemplateStore) templateObject(r TemplateRecord) (*corev1.ConfigMap, error) {
	if err := validateTemplateKey(r.Atespace, r.Template); err != nil {
		return nil, err
	}
	if r.UID == "" {
		return nil, errors.New("envstore: a template record needs the uid of the template")
	}
	if r.LastUsed.IsZero() {
		return nil, errors.New("envstore: a template record needs a non-zero last_used")
	}
	if r.DeleteFailures < 0 {
		return nil, fmt.Errorf("envstore: template record delete_failures %d is negative", r.DeleteFailures)
	}
	data := map[string]string{
		dataUID:      r.UID,
		dataLastUsed: r.LastUsed.UTC().Format(time.RFC3339Nano),
	}
	switch r.GC {
	case "":
		if !r.GCTime.IsZero() {
			return nil, errors.New("envstore: an unmarked template record must have a zero gc_time")
		}
	case TemplateGCDeleting, TemplateGCFailed:
		if r.GCTime.IsZero() {
			return nil, fmt.Errorf("envstore: template record with gc=%q needs a non-zero gc_time", r.GC)
		}
		data[dataGC] = r.GC
		data[dataGCTime] = r.GCTime.UTC().Format(time.RFC3339Nano)
	default:
		return nil, fmt.Errorf("envstore: unknown template record gc state %q", r.GC)
	}
	if r.DeleteFailures > 0 {
		data[dataDeleteFailures] = strconv.Itoa(r.DeleteFailures)
		if !r.LastDeleteFailure.IsZero() {
			data[dataDeleteFailTime] = r.LastDeleteFailure.UTC().Format(time.RFC3339Nano)
		}
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      TemplateObjectName(r.Atespace, r.Template),
			Namespace: s.namespace,
			Labels:    map[string]string{LabelTemplateAtespace: r.Atespace},
		},
		Data: data,
	}, nil
}

func (s *TemplateStore) epochObject(enabledSince, heartbeat time.Time) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      TemplateEpochName,
			Namespace: s.namespace,
		},
		Data: map[string]string{
			dataEnabledSince: enabledSince.UTC().Format(time.RFC3339Nano),
			dataHeartbeat:    heartbeat.UTC().Format(time.RFC3339Nano),
		},
	}
}

func decodeTemplate(cm *corev1.ConfigMap, atespace, template string) (TemplateRecord, error) {
	if cm == nil {
		return TemplateRecord{}, fmt.Errorf("%w: nil ConfigMap for %s/%s", ErrInvalidRecord, atespace, template)
	}
	if got := cm.Labels[LabelTemplateAtespace]; got != atespace || atespace == "" {
		return TemplateRecord{}, fmt.Errorf("%w: object %s/%s has label %s=%q, want %q", ErrInvalidRecord, cm.Namespace, cm.Name, LabelTemplateAtespace, got, atespace)
	}
	if template == "" {
		prefix := TemplateObjectName(atespace, "")
		if !strings.HasPrefix(cm.Name, prefix) || len(cm.Name) <= len(prefix) {
			return TemplateRecord{}, fmt.Errorf("%w: object %s/%s is not named for a template of atespace %q", ErrInvalidRecord, cm.Namespace, cm.Name, atespace)
		}
		template = cm.Name[len(prefix):]
	} else if want := TemplateObjectName(atespace, template); cm.Name != want {
		return TemplateRecord{}, fmt.Errorf("%w: object %s/%s does not match expected name %q", ErrInvalidRecord, cm.Namespace, cm.Name, want)
	}
	if err := validateTemplateKey(atespace, template); err != nil {
		return TemplateRecord{}, fmt.Errorf("%w: object %s/%s: %v", ErrInvalidRecord, cm.Namespace, cm.Name, err)
	}
	r := TemplateRecord{
		Atespace:        atespace,
		Template:        template,
		UID:             cm.Data[dataUID],
		GC:              cm.Data[dataGC],
		objectUID:       cm.UID,
		resourceVersion: cm.ResourceVersion,
	}
	if r.UID == "" {
		return TemplateRecord{}, fmt.Errorf("%w: object %s/%s has no template uid", ErrInvalidRecord, cm.Namespace, cm.Name)
	}
	lastUsed, err := parseNonZeroTime(cm, dataLastUsed)
	if err != nil {
		return TemplateRecord{}, err
	}
	r.LastUsed = lastUsed
	switch r.GC {
	case "", TemplateGCDeleting, TemplateGCFailed:
	default:
		return TemplateRecord{}, fmt.Errorf("%w: object %s/%s has unknown gc state %q", ErrInvalidRecord, cm.Namespace, cm.Name, r.GC)
	}
	if cm.Data[dataGCTime] != "" {
		gcTime, err := parseNonZeroTime(cm, dataGCTime)
		if err != nil {
			return TemplateRecord{}, err
		}
		r.GCTime = gcTime
	}
	if r.GC != "" && r.GCTime.IsZero() {
		return TemplateRecord{}, fmt.Errorf("%w: object %s/%s has gc=%q without gc_time", ErrInvalidRecord, cm.Namespace, cm.Name, r.GC)
	}
	if raw := cm.Data[dataDeleteFailures]; raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			return TemplateRecord{}, fmt.Errorf("%w: delete_failures of object %s/%s: %q is not a count", ErrInvalidRecord, cm.Namespace, cm.Name, raw)
		}
		r.DeleteFailures = n
	}
	if cm.Data[dataDeleteFailTime] != "" {
		failTime, err := parseNonZeroTime(cm, dataDeleteFailTime)
		if err != nil {
			return TemplateRecord{}, err
		}
		r.LastDeleteFailure = failTime
	}
	return r, nil
}

func decodeEpoch(cm *corev1.ConfigMap) (TemplateEpoch, error) {
	if cm == nil {
		return TemplateEpoch{}, fmt.Errorf("%w: nil ConfigMap for %s", ErrInvalidRecord, TemplateEpochName)
	}
	enabledSince, err := parseNonZeroTime(cm, dataEnabledSince)
	if err != nil {
		return TemplateEpoch{}, err
	}
	heartbeat, err := parseNonZeroTime(cm, dataHeartbeat)
	if err != nil {
		return TemplateEpoch{}, err
	}
	return TemplateEpoch{
		EnabledSince:    enabledSince,
		Heartbeat:       heartbeat,
		objectUID:       cm.UID,
		resourceVersion: cm.ResourceVersion,
	}, nil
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

func wrapTemplate(err error, doing, atespace, template string) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("envstore: %s the template object of %s/%s: %w", doing, atespace, template, err)
}
