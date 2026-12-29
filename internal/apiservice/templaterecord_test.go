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

package apiservice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/telemetry"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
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

const (
	tg4WantFailedMsg = `derived template "default-template-0123456789ab" could not be deleted after 5 tries; delete the template or its record (ate-env-tmpl.ate-env.default-template-0123456789ab)`
	tg4RecordName    = "ate-env-tmpl.ate-env.default-template-0123456789ab"
)

var (
	tg4CMGR  = schema.GroupResource{Resource: "configmaps"}
	tg4CMGVR = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
)

type tg4KubeCall struct {
	verb          string
	name          string
	labelSelector string
	fieldSelector string
	at            time.Time
	deadline      time.Time
	preconditions *metav1.Preconditions
}

// tg4Maps wraps a fake ConfigMapInterface so tests can inspect request
// contexts and deadlines, inject failures or delays, and enforce UID and
// ResourceVersion preconditions on updates and deletes.
type tg4Maps struct {
	corev1client.ConfigMapInterface
	client *fake.Clientset
	ns     string

	mu       sync.Mutex
	seq      int64
	calls    []tg4KubeCall
	onCreate func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool)
	onUpdate func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool)
	onList   func(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool)
}

func newTG4Maps(objects ...runtime.Object) *tg4Maps {
	client := fake.NewSimpleClientset(objects...)
	m := &tg4Maps{
		ConfigMapInterface: client.CoreV1().ConfigMaps(tg8Atespace),
		client:             client,
		ns:                 tg8Atespace,
		seq:                100,
	}
	client.PrependReactor("create", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		cm := a.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		m.mu.Lock()
		defer m.mu.Unlock()
		m.seq++
		cm.UID = types.UID(fmt.Sprintf("cm-uid-%d", m.seq))
		cm.ResourceVersion = strconv.FormatInt(m.seq, 10)
		if cm.CreationTimestamp.IsZero() {
			cm.CreationTimestamp = metav1.NewTime(time.Now())
		}
		return false, nil, nil
	})
	client.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		cm := a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		m.mu.Lock()
		defer m.mu.Unlock()
		curObj, err := client.Tracker().Get(a.GetResource(), a.GetNamespace(), cm.Name)
		if err != nil {
			return true, nil, err
		}
		cur := curObj.(*corev1.ConfigMap)
		if cm.UID != cur.UID || cm.ResourceVersion != cur.ResourceVersion {
			return true, nil, apierrors.NewConflict(tg4CMGR, cm.Name,
				fmt.Errorf("got uid=%q rv=%q, want uid=%q rv=%q", cm.UID, cm.ResourceVersion, cur.UID, cur.ResourceVersion))
		}
		m.seq++
		cm.ResourceVersion = strconv.FormatInt(m.seq, 10)
		cm.CreationTimestamp = cur.CreationTimestamp
		return false, nil, nil
	})
	client.PrependReactor("delete", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		da := a.(k8stesting.DeleteActionImpl)
		curObj, err := client.Tracker().Get(a.GetResource(), a.GetNamespace(), da.GetName())
		if err != nil {
			return true, nil, err
		}
		cur := curObj.(*corev1.ConfigMap)
		if pre := da.DeleteOptions.Preconditions; pre != nil {
			if (pre.UID != nil && *pre.UID != cur.UID) || (pre.ResourceVersion != nil && *pre.ResourceVersion != cur.ResourceVersion) {
				return true, nil, apierrors.NewConflict(tg4CMGR, da.GetName(), errors.New("precondition failed"))
			}
		}
		return false, nil, nil
	})
	for _, verb := range []string{"get", "patch", "delete-collection"} {
		client.PrependReactor(verb, "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			m.mu.Lock()
			m.calls = append(m.calls, tg4KubeCall{verb: a.GetVerb(), at: time.Now()})
			m.mu.Unlock()
			return false, nil, nil
		})
	}
	return m
}

func (m *tg4Maps) Create(ctx context.Context, cm *corev1.ConfigMap, opts metav1.CreateOptions) (*corev1.ConfigMap, error) {
	dl, _ := ctx.Deadline()
	m.mu.Lock()
	m.calls = append(m.calls, tg4KubeCall{verb: "create", name: cm.Name, at: time.Now(), deadline: dl})
	fn := m.onCreate
	m.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, cm); handled {
			return out, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return m.ConfigMapInterface.Create(ctx, cm, opts)
}

func (m *tg4Maps) Update(ctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
	dl, _ := ctx.Deadline()
	m.mu.Lock()
	m.calls = append(m.calls, tg4KubeCall{verb: "update", name: cm.Name, at: time.Now(), deadline: dl})
	fn := m.onUpdate
	m.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, cm); handled {
			return out, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return m.ConfigMapInterface.Update(ctx, cm, opts)
}

func (m *tg4Maps) List(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error) {
	dl, _ := ctx.Deadline()
	m.mu.Lock()
	m.calls = append(m.calls, tg4KubeCall{
		verb: "list", labelSelector: opts.LabelSelector, fieldSelector: opts.FieldSelector,
		at: time.Now(), deadline: dl,
	})
	fn := m.onList
	m.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, opts); handled {
			return out, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return m.ConfigMapInterface.List(ctx, opts)
}

func (m *tg4Maps) Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error {
	dl, _ := ctx.Deadline()
	var pre *metav1.Preconditions
	if opts.Preconditions != nil {
		pre = opts.Preconditions.DeepCopy()
	}
	m.mu.Lock()
	m.calls = append(m.calls, tg4KubeCall{verb: "delete", name: name, at: time.Now(), deadline: dl, preconditions: pre})
	m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.ConfigMapInterface.Delete(ctx, name, opts)
}

func (m *tg4Maps) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	m.mu.Lock()
	m.calls = append(m.calls, tg4KubeCall{verb: "watch", labelSelector: opts.LabelSelector, at: time.Now()})
	m.mu.Unlock()
	return m.ConfigMapInterface.Watch(ctx, opts)
}

func (m *tg4Maps) reset() {
	m.mu.Lock()
	m.calls = nil
	m.mu.Unlock()
	m.client.ClearActions()
}

func (m *tg4Maps) snapshot() []tg4KubeCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]tg4KubeCall(nil), m.calls...)
}

func (m *tg4Maps) writes() []tg4KubeCall {
	var out []tg4KubeCall
	for _, c := range m.snapshot() {
		if c.verb == "create" || c.verb == "update" || c.verb == "delete" {
			out = append(out, c)
		}
	}
	return out
}

func (m *tg4Maps) fieldLists() []tg4KubeCall {
	var out []tg4KubeCall
	for _, c := range m.snapshot() {
		if c.verb == "list" && c.fieldSelector != "" {
			out = append(out, c)
		}
	}
	return out
}

// getRaw reads directly from the tracker without recording a call.
func (m *tg4Maps) getRaw(name string) *corev1.ConfigMap {
	obj, err := m.client.Tracker().Get(tg4CMGVR, m.ns, name)
	if err != nil {
		return nil
	}
	return obj.(*corev1.ConfigMap).DeepCopy()
}

// putRaw writes directly to the tracker (emitting a watch event to normal
// watches, and none to a manual watch) with a fresh resource version.
func (m *tg4Maps) putRaw(cm *corev1.ConfigMap) *corev1.ConfigMap {
	cp := cm.DeepCopy()
	m.mu.Lock()
	m.seq++
	if cp.UID == "" {
		cp.UID = types.UID(fmt.Sprintf("cm-uid-%d", m.seq))
	}
	cp.ResourceVersion = strconv.FormatInt(m.seq, 10)
	if cp.Namespace == "" {
		cp.Namespace = m.ns
	}
	m.mu.Unlock()
	if _, err := m.client.Tracker().Get(tg4CMGVR, m.ns, cp.Name); err == nil {
		if err := m.client.Tracker().Update(tg4CMGVR, cp, m.ns); err != nil {
			panic(err)
		}
	} else if err := m.client.Tracker().Add(cp); err != nil {
		panic(err)
	}
	return cp
}

func (m *tg4Maps) deleteRaw(name string) {
	_ = m.client.Tracker().Delete(tg4CMGVR, m.ns, name)
}

func makeTG4RecordCM(atespace, name, uid string, lastUsed time.Time, gc string, gcTime time.Time, failures int) *corev1.ConfigMap {
	data := map[string]string{
		"uid":       uid,
		"last_used": lastUsed.UTC().Format(time.RFC3339Nano),
	}
	if gc != "" {
		data["gc"] = gc
	}
	if !gcTime.IsZero() {
		data["gc_time"] = gcTime.UTC().Format(time.RFC3339Nano)
	}
	if failures > 0 {
		data["delete_failures"] = strconv.Itoa(failures)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:              envstore.TemplateObjectName(atespace, name),
			Namespace:         tg8Atespace,
			UID:               types.UID("seed-" + atespace + "-" + name),
			ResourceVersion:   "1",
			CreationTimestamp: metav1.NewTime(lastUsed),
			Labels:            map[string]string{envstore.LabelTemplateAtespace: atespace},
		},
		Data: data,
	}
}

func makeTG4EpochCM(enabledSince, heartbeat time.Time) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            envstore.TemplateEpochName,
			Namespace:       tg8Atespace,
			UID:             "seed-epoch",
			ResourceVersion: "1",
		},
		Data: map[string]string{
			"enabled_since": enabledSince.UTC().Format(time.RFC3339Nano),
			"heartbeat":     heartbeat.UTC().Format(time.RFC3339Nano),
		},
	}
}

type tg4ActorCreate struct {
	id          string
	atespace    string
	template    string
	templateUID string
	deleting    bool
	missing     bool
	at          time.Time
	deadline    time.Time
	recordAt    *corev1.ConfigMap
}

type tg4Control struct {
	ateapipb.ControlClient
	ctrl *fakecontrol.Server
	maps *tg4Maps

	mu              sync.Mutex
	getTemplates    int
	getCalls        []tg4GetCall
	createTemplates int
	deleteTemplates int
	listTemplates   int
	deleteActors    []string
	actorCreates    []tg4ActorCreate

	onGetTemplate   func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onListTemplates func(ctx context.Context, call int, req *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool)
	onGetAtespace   func(ctx context.Context, req *ateapipb.GetAtespaceRequest) (*ateapipb.Atespace, error, bool)
	onCreateActor   func(ctx context.Context, call int, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool)
	onResumeActor   func(ctx context.Context, call int, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool)
	onListWorkers   func(ctx context.Context, req *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool)
	onListActors    func(ctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool)
	onDeleteTmpl    func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onCreateTmpl    func(ctx context.Context, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	resumeCalls     int
}

type tg4GetCall struct {
	at       time.Time
	deadline time.Time
}

func (c *tg4Control) GetActorTemplate(ctx context.Context, req *ateapipb.GetActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	dl, _ := ctx.Deadline()
	c.mu.Lock()
	c.getTemplates++
	c.getCalls = append(c.getCalls, tg4GetCall{at: time.Now(), deadline: dl})
	call := c.getTemplates
	fn := c.onGetTemplate
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, call, req); handled {
			return out, err
		}
	}
	return c.ControlClient.GetActorTemplate(ctx, req, opts...)
}

func (c *tg4Control) CreateActorTemplate(ctx context.Context, req *ateapipb.CreateActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	c.createTemplates++
	fn := c.onCreateTmpl
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.CreateActorTemplate(ctx, req, opts...)
}

func (c *tg4Control) DeleteActorTemplate(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	c.deleteTemplates++
	fn := c.onDeleteTmpl
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.DeleteActorTemplate(ctx, req, opts...)
}

func (c *tg4Control) ListActorTemplates(ctx context.Context, req *ateapipb.ListActorTemplatesRequest, opts ...grpc.CallOption) (*ateapipb.ListActorTemplatesResponse, error) {
	c.mu.Lock()
	c.listTemplates++
	call := c.listTemplates
	fn := c.onListTemplates
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, call, req); handled {
			return out, err
		}
	}
	return c.ControlClient.ListActorTemplates(ctx, req, opts...)
}

func (c *tg4Control) ListActors(ctx context.Context, req *ateapipb.ListActorsRequest, opts ...grpc.CallOption) (*ateapipb.ListActorsResponse, error) {
	c.mu.Lock()
	fn := c.onListActors
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.ListActors(ctx, req, opts...)
}

func (c *tg4Control) GetAtespace(ctx context.Context, req *ateapipb.GetAtespaceRequest, opts ...grpc.CallOption) (*ateapipb.Atespace, error) {
	c.mu.Lock()
	fn := c.onGetAtespace
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.GetAtespace(ctx, req, opts...)
}

func (c *tg4Control) CreateActor(ctx context.Context, req *ateapipb.CreateActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	ref := req.GetActor().GetActorTemplate()
	space := ref.GetAtespace()
	if space == "" {
		space = req.GetActor().GetMetadata().GetAtespace()
	}
	tmpl := c.ctrl.Template(space, ref.GetName())
	dl, _ := ctx.Deadline()
	var rec *corev1.ConfigMap
	if c.maps != nil {
		rec = c.maps.getRaw(envstore.TemplateObjectName(space, ref.GetName()))
	}
	snap := tg4ActorCreate{
		id:          req.GetActor().GetMetadata().GetName(),
		atespace:    space,
		template:    ref.GetName(),
		templateUID: tmpl.GetMetadata().GetUid(),
		deleting:    tmpl.GetMetadata().GetDeleteTime() != nil,
		missing:     tmpl == nil,
		at:          time.Now(),
		deadline:    dl,
		recordAt:    rec,
	}
	c.mu.Lock()
	c.actorCreates = append(c.actorCreates, snap)
	call := len(c.actorCreates)
	fn := c.onCreateActor
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, call, req); handled {
			return out, err
		}
	}
	return c.ControlClient.CreateActor(ctx, req, opts...)
}

func (c *tg4Control) ResumeActor(ctx context.Context, req *ateapipb.ResumeActorRequest, opts ...grpc.CallOption) (*ateapipb.ResumeActorResponse, error) {
	c.mu.Lock()
	c.resumeCalls++
	call := c.resumeCalls
	fn := c.onResumeActor
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, call, req); handled {
			return out, err
		}
	}
	return c.ControlClient.ResumeActor(ctx, req, opts...)
}

func (c *tg4Control) DeleteActor(ctx context.Context, req *ateapipb.DeleteActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	c.mu.Lock()
	c.deleteActors = append(c.deleteActors, req.GetActor().GetName())
	c.mu.Unlock()
	return c.ControlClient.DeleteActor(ctx, req, opts...)
}

func (c *tg4Control) ListWorkers(ctx context.Context, req *ateapipb.ListWorkersRequest, opts ...grpc.CallOption) (*ateapipb.ListWorkersResponse, error) {
	c.mu.Lock()
	fn := c.onListWorkers
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.ListWorkers(ctx, req, opts...)
}

func (c *tg4Control) actors() []tg4ActorCreate {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]tg4ActorCreate(nil), c.actorCreates...)
}

type tg4Harness struct {
	srv     *Server
	ctrl    *fakecontrol.Server
	wrap    *tg4Control
	maps    *tg4Maps
	store   *envstore.TemplateStore
	metrics *telemetry.Metrics
	events  *watch.FakeWatcher // non-nil when manualWatch is true
}

func addTG4Base(ctrl *fakecontrol.Server, atespace string) {
	ctrl.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:       &ateapipb.ResourceMetadata{Atespace: atespace, Name: tg8Base, Uid: "base-uid-" + atespace},
		WorkerSelector: &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env"}},
		Containers: []*ateapipb.Container{{
			Name:        "guest",
			Image:       tg8GuestImage,
			Command:     []string{"/ko-app/ate-env-guest"},
			Env:         []*ateapipb.EnvVar{{Name: "PORT", Value: "80"}},
			WakeupProbe: &ateapipb.WakeupProbe{HttpGet: &ateapipb.HttpGetAction{Path: "/readyz", Port: 80}},
		}},
		SnapshotConfig: &ateapipb.SnapshotConfig{StorageLocation: "gs://bucket/ate-env/"},
	})
}

func newTG4Harness(t *testing.T, manualWatch bool, objects ...runtime.Object) *tg4Harness {
	t.Helper()
	ctrl := fakecontrol.New()
	ctrl.RequireTemplate = true
	addTG4Base(ctrl, tg8Atespace)
	ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-1", map[string]string{"workload": "default-env"}, 4))

	maps := newTG4Maps(objects...)
	var events *watch.FakeWatcher
	if manualWatch {
		events = watch.NewFakeWithChanSize(64, false)
		maps.client.PrependWatchReactor("configmaps", func(k8stesting.Action) (bool, watch.Interface, error) {
			return true, events, nil
		})
	}
	store := envstore.NewTemplateStore(maps, tg8Atespace)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	if err := store.Run(ctx, 5*time.Second); err != nil {
		t.Fatalf("TemplateStore.Run: %v", err)
	}
	synctest.Wait()
	maps.reset()

	wrap := &tg4Control{ControlClient: ctrl.Client(), ctrl: ctrl, maps: maps}
	metrics := telemetry.NewMetrics()
	srv := New(ate.NewControlClient(wrap), "127.0.0.1:1", "")
	srv.Store = envstore.New(maps, tg8Atespace)
	srv.TemplateStore = store
	srv.TemplateGCIdle = time.Hour
	srv.Metrics = metrics
	return &tg4Harness{srv: srv, ctrl: ctrl, wrap: wrap, maps: maps, store: store, metrics: metrics, events: events}
}

func (h *tg4Harness) lastUseWriteFailed(t *testing.T) float64 {
	t.Helper()
	mfs, err := h.metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == telemetry.MetricTemplateLastUseWriteFailed {
			if len(mf.GetMetric()) != 1 || len(mf.GetMetric()[0].GetLabel()) != 0 {
				t.Fatalf("unexpected metric shape: %v", mf)
			}
			return mf.GetMetric()[0].GetCounter().GetValue()
		}
	}
	t.Fatalf("metric %s not found", telemetry.MetricTemplateLastUseWriteFailed)
	return -1
}

func (h *tg4Harness) waitInformer(t *testing.T, atespace, name string, pred func(envstore.TemplateRecord, bool, error) bool) {
	t.Helper()
	synctest.Wait()
	rec, ok, err := h.store.Get(atespace, name)
	if !pred(rec, ok, err) {
		t.Fatalf("informer state for %s/%s = (%+v, %v, %v), did not match", atespace, name, rec, ok, err)
	}
}

func parseTG4Time(t *testing.T, raw string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		t.Fatalf("parse time %q: %v", raw, err)
	}
	return ts
}

// TestTemplateGCConfigValidation verifies Server fails loudly on invalid
// template GC configuration, unsynced store, and invalid atespace.
func TestTemplateGCConfigValidation(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		unsynced := envstore.NewTemplateStore(h.maps, tg8Atespace)
		cases := []struct {
			name     string
			idle     time.Duration
			failed   time.Duration
			store    *envstore.TemplateStore
			wantCode codes.Code
		}{
			{"negative_idle", -time.Hour, 0, h.store, codes.Internal},
			{"idle_below_1h", time.Hour - time.Nanosecond, 0, h.store, codes.Internal},
			{"failed_negative", time.Hour, -time.Minute, h.store, codes.Internal},
			{"failed_below_20m", time.Hour, 20*time.Minute - time.Nanosecond, h.store, codes.Internal},
			{"nil_store", time.Hour, 0, nil, codes.Internal},
			{"unsynced_store", time.Hour, 0, unsynced, codes.Unavailable},
		}
		for _, tc := range cases {
			h.srv.TemplateGCIdle = tc.idle
			h.srv.TemplateGCFailedIdle = tc.failed
			h.srv.TemplateStore = tc.store
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "e1", RootfsImage: tg8RootfsImage,
			}); status.Code(err) != tc.wantCode {
				bt.Errorf("%s Create(rootfs) = %v, want %v", tc.name, err, tc.wantCode)
			}
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "e2",
			}); status.Code(err) != tc.wantCode {
				bt.Errorf("%s Create(direct) = %v, want %v", tc.name, err, tc.wantCode)
			}
			if _, err := h.srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: tg8RootfsImage,
			}); status.Code(err) != tc.wantCode {
				bt.Errorf("%s Ensure = %v, want %v", tc.name, err, tc.wantCode)
			}
			if err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 1, ProbesPerNode: 1, MaxRounds: 1,
			}, &tg8WarmStream{ctx: context.Background()}); status.Code(err) != tc.wantCode {
				bt.Errorf("%s Warm = %v, want %v", tc.name, err, tc.wantCode)
			}
			if tc.wantCode == codes.Internal {
				if _, _, err := h.srv.SweepTemplateRecords(context.Background()); status.Code(err) != codes.Internal {
					bt.Errorf("%s SweepTemplateRecords = %v, want Internal", tc.name, err)
				}
				if _, err := h.srv.SweepTemplates(context.Background()); status.Code(err) != codes.Internal {
					bt.Errorf("%s SweepTemplates = %v, want Internal", tc.name, err)
				}
			}
		}
		// Invalid atespace with GC on is rejected before any control-plane or K8s call.
		h.srv.TemplateGCIdle = time.Hour
		h.srv.TemplateGCFailedIdle = 0
		h.srv.TemplateStore = h.store
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "e3", Atespace: "Bad_Space", RootfsImage: tg8RootfsImage,
		}); status.Code(err) != codes.InvalidArgument {
			bt.Errorf("invalid atespace = %v, want InvalidArgument", err)
		}
		if len(h.maps.snapshot()) != 0 || h.wrap.getTemplates != 0 || len(h.wrap.actors()) != 0 {
			bt.Errorf("invalid config made calls: kube=%v gets=%d actors=%d", h.maps.snapshot(), h.wrap.getTemplates, len(h.wrap.actors()))
		}
	})
}

// TestTG9NoSweepWritesNothing checks TG-9: with TemplateGCIdle zero, the
// server starts no second informer, writes no template record and no epoch
// object, and makes no DeleteActorTemplate call outside the AE-5 recreate.
func TestTG9NoSweepWritesNothing(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		ctrl := fakecontrol.New()
		ctrl.RequireTemplate = true
		addTG4Base(ctrl, tg8Atespace)
		ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-1", map[string]string{"workload": "default-env"}, 4))
		maps := newTG4Maps()
		envStore := envstore.New(maps, tg8Atespace)
		ctx, cancel := context.WithCancel(bt.Context())
		defer cancel()
		if err := envStore.Run(ctx, 5*time.Second); err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()
		for _, c := range maps.snapshot() {
			selectsTmpl := strings.Contains(c.labelSelector, envstore.LabelTemplateAtespace) &&
				!strings.Contains(c.labelSelector, "!"+envstore.LabelTemplateAtespace)
			if selectsTmpl || strings.Contains(c.fieldSelector, envstore.TemplateEpochName) {
				bt.Fatalf("envstore.Store alone touched template selector/epoch: %+v", c)
			}
		}
		maps.reset()

		wrap := &tg4Control{ControlClient: ctrl.Client(), ctrl: ctrl, maps: maps}
		srv := New(ate.NewControlClient(wrap), "127.0.0.1:1", "")
		srv.Store = envStore
		// Even with an attached TemplateStore and TemplateGCFailedIdle set,
		// TemplateGCIdle == 0 keeps template GC off.
		tstore := envstore.NewTemplateStore(maps, tg8Atespace)
		if err := tstore.Run(ctx, 5*time.Second); err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()
		maps.reset()
		for _, ts := range []*envstore.TemplateStore{nil, tstore} {
			srv.TemplateStore = ts
			srv.TemplateGCFailedIdle = -time.Minute // ignored when TemplateGCIdle == 0
			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: fmt.Sprintf("env-img-%v", ts != nil), RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("Create(rootfs): %v", err)
			}
			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id:       fmt.Sprintf("env-dir-%v", ts != nil),
				Template: &ateenvv1alpha.Template{Name: tg8Derived},
			}); err != nil {
				bt.Fatalf("Create(direct): %v", err)
			}
			if _, err := srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("EnsureImageTemplate: %v", err)
			}
			if err := srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 1, ProbesPerNode: 1, MaxRounds: 1,
			}, &tg8WarmStream{ctx: context.Background()}); err != nil {
				bt.Fatalf("WarmImage: %v", err)
			}
			if a, d, err := srv.SweepTemplateRecords(context.Background()); a != 0 || d != 0 || err != nil {
				bt.Fatalf("SweepTemplateRecords = (%d, %d, %v), want (0, 0, nil)", a, d, err)
			}
			if d, err := srv.SweepTemplates(context.Background()); d != 0 || err != nil {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			srv.RunTemplateGCSweep(context.Background())
		}
		for _, c := range maps.snapshot() {
			// With srv.Store configured, AE-5 cross-replica recreate guards
			// (ate-env-recreate.<atespace>.<name>) run on pending/failed
			// derived templates independently of template GC (#26).
			if strings.HasPrefix(c.name, "ate-env-recreate.") || strings.Contains(c.fieldSelector, "metadata.name=ate-env-recreate.") {
				continue
			}
			bt.Fatalf("TemplateGCIdle=0 made template-GC K8s call: %+v", c)
		}
		if wrap.deleteTemplates != 0 {
			bt.Fatalf("DeleteActorTemplate calls = %d, want 0", wrap.deleteTemplates)
		}
		if maps.getRaw(tg4RecordName) != nil || maps.getRaw(envstore.TemplateEpochName) != nil {
			bt.Fatal("template record or epoch object was written")
		}
	})
}

// TestTG10UseWritesLastUseBeforeCreateActor checks TG-10: ensureImageTemplate
// writes last_used=now and the template uid before CreateActor when the record
// is missing, belongs to another uid, or is strictly older than
// G = min(T/10, 1h), including optimistic-concurrency retries.
func TestTG10UseWritesLastUseBeforeCreateActor(t *testing.T) {
	t.Run("missing_record_created_before_actor", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			actors := h.wrap.actors()
			if len(actors) != 1 || actors[0].recordAt == nil {
				bt.Fatalf("CreateActor did not observe written record: %+v", actors)
			}
			rec := actors[0].recordAt
			if rec.Data["uid"] != actors[0].templateUID {
				bt.Errorf("record uid = %q, want %q", rec.Data["uid"], actors[0].templateUID)
			}
			if got := parseTG4Time(bt, rec.Data["last_used"]); !got.Equal(now) {
				bt.Errorf("last_used = %s, want %s", got, now)
			}
			if rec.Labels[envstore.LabelTemplateAtespace] != tg8Atespace {
				bt.Errorf("labels = %v", rec.Labels)
			}
			if _, bad := rec.Labels[envstore.LabelAtespace]; bad {
				bt.Errorf("record carries %s", envstore.LabelAtespace)
			}
		})
	})

	t.Run("other_uid_replaced_and_resets_failures", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, false, makeTG4RecordCM(tg8Atespace, tg8Derived, "uid-old", t0, "", time.Time{}, 3))
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "uid-new", tg8RootfsImage, false, 0))
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			rec := h.wrap.actors()[0].recordAt
			if rec == nil || rec.Data["uid"] != "uid-new" || rec.Data["delete_failures"] != "" {
				bt.Fatalf("record at CreateActor = %+v, want uid-new and 0 failures", rec)
			}
		})
	})

	t.Run("older_than_G_preserves_failures_and_uses_min_T", func(t *testing.T) {
		cases := []struct {
			name   string
			idle   time.Duration
			failed time.Duration
			wantG  time.Duration
		}{
			{"default_failed_1h", 24 * time.Hour, 0, 6 * time.Minute},
			{"min_failed_20m", time.Hour, 20 * time.Minute, 2 * time.Minute},
			{"capped_at_1h", 24 * time.Hour, 24 * time.Hour, time.Hour},
			{"idle_smaller_than_failed", time.Hour, 4 * time.Hour, 6 * time.Minute},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(bt *testing.T) {
					h := newTG4Harness(bt, false)
					h.srv.TemplateGCIdle = tc.idle
					h.srv.TemplateGCFailedIdle = tc.failed
					h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
					now := time.Now()
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-tc.wantG-time.Nanosecond), "", time.Time{}, 2))
					h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
					h.maps.reset()
					if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", RootfsImage: tg8RootfsImage,
					}); err != nil {
						bt.Fatal(err)
					}
					if ws := h.maps.writes(); len(ws) != 1 || ws[0].verb != "update" {
						bt.Fatalf("writes = %+v, want 1 update", ws)
					}
					rec := h.wrap.actors()[0].recordAt
					if got := parseTG4Time(bt, rec.Data["last_used"]); !got.Equal(now) {
						bt.Errorf("last_used = %s, want %s", got, now)
					}
					if rec.Data["delete_failures"] != "2" {
						bt.Errorf("delete_failures = %q, want 2", rec.Data["delete_failures"])
					}
				})
			})
		}
	})

	t.Run("ensure_image_template_writes", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			if _, err := h.srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			rec := h.maps.getRaw(tg4RecordName)
			if rec == nil || !parseTG4Time(bt, rec.Data["last_used"]).Equal(now) {
				bt.Fatalf("record = %+v, want last_used=%s", rec, now)
			}
			if len(h.wrap.actors()) != 0 {
				bt.Fatalf("EnsureImageTemplate created actors: %+v", h.wrap.actors())
			}
		})
	})

	t.Run("already_exists_reread_fresh_skips_second_write", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			fresh := time.Now().Add(-time.Minute)
			// Exists on API server, absent from lagging informer.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", fresh, "", time.Time{}, 0))
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			if ws := h.maps.writes(); len(ws) != 1 || ws[0].verb != "create" {
				bt.Fatalf("writes = %+v, want only the 1 refused create", ws)
			}
			if got := parseTG4Time(bt, h.maps.getRaw(tg4RecordName).Data["last_used"]); !got.Equal(fresh) {
				bt.Errorf("last_used = %s, want untouched %s", got, fresh)
			}
		})
	})

	t.Run("conflict_reread_stale_retries_once", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, true, makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", t0.Add(-10*time.Minute), "", time.Time{}, 0))
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			// Bump RV on API server with a still-stale timestamp (8m > G=6m).
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", t0.Add(-8*time.Minute), "", time.Time{}, 1))
			now := time.Now()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			if ws := h.maps.writes(); len(ws) != 2 || ws[0].verb != "update" || ws[1].verb != "update" {
				bt.Fatalf("writes = %+v, want 2 updates", ws)
			}
			rec := h.maps.getRaw(tg4RecordName)
			if !parseTG4Time(bt, rec.Data["last_used"]).Equal(now) || rec.Data["delete_failures"] != "1" {
				bt.Fatalf("record = %+v, want last_used=%s delete_failures=1", rec.Data, now)
			}
		})
	})

	t.Run("not_found_on_update_recreates_record", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, true, makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", t0.Add(-10*time.Minute), "", time.Time{}, 0))
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.deleteRaw(tg4RecordName)
			now := time.Now()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			if ws := h.maps.writes(); len(ws) != 2 || ws[0].verb != "update" || ws[1].verb != "create" {
				bt.Fatalf("writes = %+v, want update then create", ws)
			}
			if rec := h.maps.getRaw(tg4RecordName); rec == nil || !parseTG4Time(bt, rec.Data["last_used"]).Equal(now) {
				bt.Fatalf("record = %+v, want recreated at %s", rec, now)
			}
		})
	})
}

// TestTG10FreshRecordIsNotWritten checks TG-10: a record at or fresher than G
// writes nothing, and GetImageStatus and ForkEnvironment never write a record.
func TestTG10FreshRecordIsNotWritten(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		// Seed the exact boundary after Run so WaitForCacheSync's elapsed time
		// does not shift it.
		h := newTG4Harness(bt, false)
		h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
		now := time.Now()
		// T = 1h -> G = 6m. Exactly G old is not older than G.
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-6*time.Minute), "", time.Time{}, 0))
		h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, err error) bool { return ok && err == nil })
		h.maps.reset()

		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-1", RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatal(err)
		}
		if calls := h.maps.snapshot(); len(calls) != 0 {
			bt.Fatalf("fresh record (exact G) made K8s calls: %+v", calls)
		}

		// Age the record well past G; GetImageStatus and ForkEnvironment still
		// write nothing.
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
		h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
			return ok && r.LastUsed.Equal(now.Add(-2*time.Hour))
		})
		h.maps.reset()

		if _, err := h.srv.GetImageStatus(context.Background(), &ateenvv1alpha.GetImageStatusRequest{
			RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatalf("GetImageStatus: %v", err)
		}
		if _, err := h.srv.ForkEnvironment(context.Background(), &ateenvv1alpha.ForkEnvironmentRequest{
			Id: "env-1", Count: 1, Ids: []string{"env-fork"},
		}); err != nil {
			bt.Fatalf("ForkEnvironment: %v", err)
		}
		if calls := h.maps.snapshot(); len(calls) != 0 {
			bt.Fatalf("GetImageStatus/ForkEnvironment made K8s calls: %+v", calls)
		}
	})
}

// TestTG11DirectNameWritesLastUse checks TG-11: a direct-name CreateEnvironment
// writes last_used by TG-10 when the informer holds a record for the resolved
// (atespace, template), and writes nothing when that record is fresh.
func TestTG11DirectNameWritesLastUse(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		addTG4Base(h.ctrl, "team")
		teamTmpl := makeTG8Derived(bt, h.ctrl, "u-team", tg8RootfsImage, false, 0)
		teamTmpl.Metadata.Atespace = "team"
		h.ctrl.AddTemplate(teamTmpl)

		now := time.Now()
		h.maps.putRaw(makeTG4RecordCM("team", tg8Derived, "u-team", now.Add(-10*time.Minute), "", time.Time{}, 0))
		h.waitInformer(bt, "team", tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
		h.maps.reset()

		// Empty req.Atespace falls back to req.Template.Atespace ("team").
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id:       "env-1",
			Template: &ateenvv1alpha.Template{Atespace: "team", Name: tg8Derived},
		}); err != nil {
			bt.Fatal(err)
		}
		if ws := h.maps.writes(); len(ws) != 1 || ws[0].verb != "update" {
			bt.Fatalf("writes = %+v, want 1 update", ws)
		}
		rec := h.wrap.actors()[0].recordAt
		if rec == nil || rec.Data["uid"] != "u-team" || !parseTG4Time(bt, rec.Data["last_used"]).Equal(now) {
			bt.Fatalf("record at CreateActor = %+v, want u-team at %s", rec, now)
		}

		// Now fresh: a second direct-name create writes nothing.
		h.waitInformer(bt, "team", tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
			return ok && r.LastUsed.Equal(now)
		})
		h.maps.reset()
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id:       "env-2",
			Template: &ateenvv1alpha.Template{Atespace: "team", Name: tg8Derived},
		}); err != nil {
			bt.Fatal(err)
		}
		if calls := h.maps.snapshot(); len(calls) != 0 {
			bt.Fatalf("fresh direct-name create made K8s calls: %+v", calls)
		}
	})
}

// TestTG11UntrackedNameMakesNoKubernetesCall checks TG-11: a direct-name
// CreateEnvironment with no record in the informer for the resolved atespace
// makes zero Kubernetes calls.
func TestTG11UntrackedNameMakesNoKubernetesCall(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
		// Record exists only in "other", while req.Atespace overrides
		// req.Template.Atespace to "ate-env".
		h.maps.putRaw(makeTG4RecordCM("other", tg8Derived, "u-other", time.Now().Add(-time.Hour), "", time.Time{}, 0))
		h.waitInformer(bt, "other", tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
		h.maps.reset()

		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id:       "env-1",
			Atespace: tg8Atespace,
			Template: &ateenvv1alpha.Template{Atespace: "other", Name: tg8Derived},
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-base",
		}); err != nil {
			bt.Fatal(err)
		}
		if calls := h.maps.snapshot(); len(calls) != 0 {
			bt.Fatalf("untracked direct name made K8s calls: %+v", calls)
		}
		if actions := h.maps.client.Actions(); len(actions) != 0 {
			bt.Fatalf("untracked direct name made K8s actions: %+v", actions)
		}
		if h.wrap.getTemplates != 0 {
			bt.Fatalf("GetActorTemplate calls = %d, want 0", h.wrap.getTemplates)
		}
	})
}

// TestTG12WarmImageWritesBeforeEachRound checks TG-12: WarmImage applies the
// record check and write-on-use before each round of probes, holds the read
// lock only through CreateActor, recreates a vanished template between rounds,
// and enforces gc=failed, gc=deleting, and TG-14 between rounds.
func TestTG12WarmImageWritesBeforeEachRound(t *testing.T) {
	t.Run("refreshes_when_stale_and_releases_lock_before_resume", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			// 2 nodes so round 1 (pinned to node-1) leaves node-2 for round 2.
			h.ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-2", map[string]string{"workload": "default-env"}, 4))
			h.srv.TemplateGCFailedIdle = 20 * time.Minute // G = 2m
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))

			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			var (
				mu                  sync.Mutex
				lockHeldAtCreate    []bool
				lockFreeAtResume    bool
				round1ResumeStarted int
			)
			h.wrap.onCreateActor = func(ctx context.Context, call int, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				got := lock.mu.TryLock()
				if got {
					lock.mu.Unlock()
				}
				mu.Lock()
				lockHeldAtCreate = append(lockHeldAtCreate, !got)
				mu.Unlock()
				return nil, nil, false
			}
			// Delay ListWorkers past G so round 1 itself must refresh after entry.
			h.wrap.onListWorkers = func(ctx context.Context, req *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool) {
				time.Sleep(2*time.Minute + time.Second)
				return nil, nil, false
			}
			h.wrap.onResumeActor = func(ctx context.Context, call int, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
				resp, err := h.wrap.ControlClient.ResumeActor(ctx, req)
				if err != nil {
					return nil, err, true
				}
				id := req.GetActor().GetName()
				if strings.HasPrefix(id, "r-1-") {
					mu.Lock()
					round1ResumeStarted++
					both := round1ResumeStarted == 2
					mu.Unlock()
					if both {
						if lock.mu.TryLock() {
							lock.mu.Unlock()
							mu.Lock()
							lockFreeAtResume = true
							mu.Unlock()
						}
					}
					// Push past G (2m) before round 2.
					time.Sleep(2*time.Minute + time.Second)
					resp.Actor.Status.AssignedNode = "node-1"
				} else if strings.HasPrefix(id, "r-2-") {
					// Keep round 2 fast (< G) so round 3 writes nothing.
					time.Sleep(30 * time.Second)
					resp.Actor.Status.AssignedNode = "node-1"
				} else {
					resp.Actor.Status.AssignedNode = "node-2"
				}
				return resp, nil, true
			}

			t0 := time.Now()
			stream := &tg8WarmStream{ctx: context.Background()}
			if err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage:   tg8RootfsImage,
				Nodes:         2,
				ProbesPerNode: 1,
				MaxRounds:     3,
				RunId:         "r",
			}, stream); err != nil {
				bt.Fatalf("WarmImage: %v", err)
			}
			if !stream.coverage.GetComplete() || stream.coverage.GetRounds() != 3 {
				bt.Fatalf("coverage = %v, want complete in 3 rounds", stream.coverage)
			}
			// 3 writes: entry (t0), round 1 (t0+2m1s), round 2 (t0+4m2s); none for round 3.
			ws := h.maps.writes()
			if len(ws) != 3 {
				bt.Fatalf("writes = %+v, want 3 (entry, round 1, round 2)", ws)
			}
			wantTimes := []time.Time{t0, t0.Add(2*time.Minute + time.Second), t0.Add(4*time.Minute + 2*time.Second)}
			for i, w := range ws {
				if !w.at.Equal(wantTimes[i]) {
					bt.Errorf("write[%d].at = %s, want %s", i, w.at, wantTimes[i])
				}
			}
			for _, a := range h.wrap.actors() {
				got := parseTG4Time(bt, a.recordAt.Data["last_used"])
				switch {
				case strings.HasPrefix(a.id, "r-1-") && !got.Equal(wantTimes[1]):
					bt.Errorf("%s saw last_used %s, want %s", a.id, got, wantTimes[1])
				case strings.HasPrefix(a.id, "r-2-") && !got.Equal(wantTimes[2]):
					bt.Errorf("%s saw last_used %s, want %s", a.id, got, wantTimes[2])
				case strings.HasPrefix(a.id, "r-3-") && !got.Equal(wantTimes[2]):
					bt.Errorf("%s saw last_used %s, want %s", a.id, got, wantTimes[2])
				}
			}
			for i, held := range lockHeldAtCreate {
				if !held {
					bt.Errorf("CreateActor[%d] ran without imageTemplateLock held", i)
				}
			}
			if !lockFreeAtResume {
				bt.Error("imageTemplateLock stayed held after all round 1 probes finished CreateActor")
			}
		})
	})

	t.Run("template_vanished_between_rounds_is_recreated", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-2", map[string]string{"workload": "default-env"}, 4))
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			var once sync.Once
			h.wrap.onResumeActor = func(ctx context.Context, call int, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
				resp, err := h.wrap.ControlClient.ResumeActor(ctx, req)
				if err != nil {
					return nil, err, true
				}
				if strings.HasPrefix(req.GetActor().GetName(), "r-1-") {
					resp.Actor.Status.AssignedNode = "node-1"
					time.Sleep(time.Second)
					once.Do(func() { h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived) })
				} else {
					resp.Actor.Status.AssignedNode = "node-2"
				}
				return resp, nil, true
			}
			stream := &tg8WarmStream{ctx: context.Background()}
			if err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 2, ProbesPerNode: 1, MaxRounds: 2, RunId: "r",
			}, stream); err != nil {
				bt.Fatalf("WarmImage: %v", err)
			}
			newUID := h.ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid()
			if newUID == "" || newUID == "u1" {
				bt.Fatalf("template uid = %q, want recreated uid", newUID)
			}
			for _, a := range h.wrap.actors() {
				if strings.HasPrefix(a.id, "r-2-") && (a.templateUID != newUID || a.recordAt.Data["uid"] != newUID) {
					bt.Errorf("round 2 probe %+v did not use recreated uid %q", a, newUID)
				}
			}
		})
	})

	t.Run("gc_failed_between_rounds_releases_slots", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-2", map[string]string{"workload": "default-env"}, 4))
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			var once sync.Once
			h.wrap.onResumeActor = func(ctx context.Context, call int, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
				resp, err := h.wrap.ControlClient.ResumeActor(ctx, req)
				if err != nil {
					return nil, err, true
				}
				resp.Actor.Status.AssignedNode = "node-1"
				once.Do(func() {
					now := time.Now()
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCFailed, now, 5))
				})
				time.Sleep(time.Second)
				return resp, nil, true
			}
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 2, ProbesPerNode: 1, MaxRounds: 2, RunId: "r",
			}, &tg8WarmStream{ctx: context.Background()})
			if st := status.Convert(err); st.Code() != codes.FailedPrecondition || st.Message() != tg4WantFailedMsg {
				bt.Fatalf("WarmImage = %v, want FailedPrecondition %q", err, tg4WantFailedMsg)
			}
			if len(h.wrap.actors()) != 2 {
				bt.Fatalf("actors = %d, want only round 1's 2 probes", len(h.wrap.actors()))
			}
			if got := h.srv.WarmProbesInFlight(); got != 0 {
				bt.Fatalf("WarmProbesInFlight = %d, want 0", got)
			}
		})
	})

	t.Run("old_record_write_failure_between_rounds_releases_slots", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-2", map[string]string{"workload": "default-env"}, 4))
			h.srv.TemplateGCFailedIdle = 20 * time.Minute // T/4 = 5m
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			var once sync.Once
			h.wrap.onResumeActor = func(ctx context.Context, call int, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
				resp, err := h.wrap.ControlClient.ResumeActor(ctx, req)
				if err != nil {
					return nil, err, true
				}
				resp.Actor.Status.AssignedNode = "node-1"
				time.Sleep(5*time.Minute + time.Second)
				once.Do(func() {
					h.maps.mu.Lock()
					h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
						return nil, errors.New("kube down"), true
					}
					h.maps.mu.Unlock()
				})
				return resp, nil, true
			}
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 2, ProbesPerNode: 1, MaxRounds: 2, RunId: "r",
				ProbeTimeout: durationpb.New(10 * time.Minute),
			}, &tg8WarmStream{ctx: context.Background()})
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("WarmImage = %v, want Unavailable", err)
			}
			if len(h.wrap.actors()) != 2 {
				bt.Fatalf("actors = %d, want 2", len(h.wrap.actors()))
			}
			if got := h.srv.WarmProbesInFlight(); got != 0 {
				bt.Fatalf("WarmProbesInFlight = %d, want 0", got)
			}
		})
	})

	t.Run("mark_between_rounds_waits_and_times_out_releasing_slots", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-2", map[string]string{"workload": "default-env"}, 4))
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			var once sync.Once
			h.wrap.onResumeActor = func(ctx context.Context, call int, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error, bool) {
				resp, err := h.wrap.ControlClient.ResumeActor(ctx, req)
				if err != nil {
					return nil, err, true
				}
				resp.Actor.Status.AssignedNode = "node-1"
				once.Do(func() {
					now := time.Now()
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCDeleting, now, 0))
				})
				time.Sleep(time.Second)
				return resp, nil, true
			}
			start := time.Now()
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 2, ProbesPerNode: 1, MaxRounds: 2, RunId: "r",
			}, &tg8WarmStream{ctx: context.Background()})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 31*time.Second {
				bt.Errorf("elapsed = %s, want 31s", elapsed)
			}
			if got := h.srv.WarmProbesInFlight(); got != 0 {
				bt.Fatalf("WarmProbesInFlight = %d, want 0", got)
			}
		})
	})
	t.Run("selector_conflict_on_replaced_template_releases_lock_and_slots", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.wrap.onListWorkers = func(context.Context, *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool) {
				u2 := makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0)
				u2.WorkerSelector = &ateapipb.Selector{MatchLabels: map[string]string{"workload": "other"}}
				h.ctrl.AddTemplate(u2)
				return nil, nil, false
			}
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage:    tg8RootfsImage,
				Nodes:          1,
				ProbesPerNode:  1,
				MaxRounds:      1,
				WorkerSelector: map[string]string{"workload": "default-env"},
			}, &tg8WarmStream{ctx: context.Background()})
			if status.Code(err) != codes.FailedPrecondition {
				bt.Fatalf("WarmImage = %v, want FailedPrecondition", err)
			}
			if got := h.srv.WarmProbesInFlight(); got != 0 {
				bt.Fatalf("WarmProbesInFlight = %d, want 0", got)
			}
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			if !lock.mu.TryLock() {
				bt.Fatal("imageTemplateLock leaked after warmSelector conflict")
			}
			lock.mu.Unlock()
		})
	})
	// A replacement with a compatible selector that matches fewer nodes would
	// put more probes on each node than the budget sized from the first
	// selector allows, so the round stops before starting probes.
	t.Run("compatible_selector_change_on_replaced_template_aborts", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-2", map[string]string{"workload": "default-env", "size": "small"}, 4))
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.wrap.onListWorkers = func(context.Context, *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool) {
				u2 := makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0)
				u2.WorkerSelector = &ateapipb.Selector{MatchLabels: map[string]string{"workload": "default-env", "size": "small"}}
				h.ctrl.AddTemplate(u2)
				return nil, nil, false
			}
			var creates atomic.Int32
			h.wrap.onCreateActor = func(context.Context, int, *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				creates.Add(1)
				return nil, nil, false
			}
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage:   tg8RootfsImage,
				ProbesPerNode: 2,
				MaxRounds:     1,
				RunId:         "r",
			}, &tg8WarmStream{ctx: context.Background()})
			if status.Code(err) != codes.Aborted {
				bt.Fatalf("WarmImage = %v, want Aborted", err)
			}
			if n := creates.Load(); n != 0 {
				bt.Errorf("CreateActor calls = %d, want 0", n)
			}
			if got := h.srv.WarmProbesInFlight(); got != 0 {
				bt.Fatalf("WarmProbesInFlight = %d, want 0", got)
			}
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			if !lock.mu.TryLock() {
				bt.Fatal("imageTemplateLock leaked after selector change")
			}
			lock.mu.Unlock()
		})
	})
}

// TestTG14FailedWriteOnOldRecordRefusesCreate checks TG-14: when the record
// write fails and the record is missing, has another uid, carries an uncleared
// mark, or has an effective last use strictly older than T/4, the call returns
// Unavailable, creates no actor, and does not increment the tolerated-failure
// counter. Caller cancellation and deadline are preserved.
func TestTG14FailedWriteOnOldRecordRefusesCreate(t *testing.T) {
	cases := []struct {
		name  string
		setup func(bt *testing.T, h *tg4Harness, now time.Time)
	}{
		{
			name: "missing_record_existing_template",
			setup: func(bt *testing.T, h *tg4Harness, _ time.Time) {
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			},
		},
		{
			name: "missing_record_brand_new_template_kept",
			setup: func(_ *testing.T, _ *tg4Harness, _ time.Time) {
				// No derived template yet: CreateActorTemplate runs to obtain
				// uid, and the shared template is left in place on write error.
			},
		},
		{
			name: "other_uid_young_record",
			setup: func(bt *testing.T, h *tg4Harness, now time.Time) {
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-time.Second), "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			},
		},
		{
			name: "uncleared_stale_deleting_mark_young_last_used",
			setup: func(bt *testing.T, h *tg4Harness, now time.Time) {
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-time.Minute), envstore.TemplateGCDeleting, now.Add(-3*time.Minute), 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			},
		},
		{
			name: "older_than_T_over_4_by_1ns",
			setup: func(bt *testing.T, h *tg4Harness, now time.Time) {
				h.srv.TemplateGCFailedIdle = 20 * time.Minute // T/4 = 5m
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-5*time.Minute-time.Nanosecond), "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			},
		},
		{
			name: "old_record_and_old_epoch",
			setup: func(bt *testing.T, h *tg4Harness, now time.Time) {
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
				h.maps.putRaw(makeTG4EpochCM(now.Add(-15*time.Minute-time.Nanosecond), now.Add(-time.Minute)))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			},
		},
		{
			name: "deleted_epoch_clears_cached_epoch",
			setup: func(bt *testing.T, h *tg4Harness, now time.Time) {
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				if _, err := h.store.TouchEpoch(context.Background(), now.Add(-time.Minute)); err != nil {
					bt.Fatal(err)
				}
				h.maps.deleteRaw(envstore.TemplateEpochName)
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				tc.setup(bt, h, now)
				h.maps.onCreate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
					return nil, errors.New("kube write failed"), true
				}
				h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
					return nil, errors.New("kube write failed"), true
				}
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if status.Code(err) != codes.Unavailable {
					bt.Fatalf("err = %v, want Unavailable", err)
				}
				if len(h.wrap.actors()) != 0 {
					bt.Fatalf("created actors: %+v", h.wrap.actors())
				}
				if h.wrap.deleteTemplates != 0 {
					bt.Fatalf("DeleteActorTemplate calls = %d, want 0", h.wrap.deleteTemplates)
				}
				if got := h.lastUseWriteFailed(bt); got != 0 {
					bt.Errorf("metric = %v, want 0", got)
				}
				if tc.name == "missing_record_brand_new_template_kept" && h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
					bt.Error("expected newly created shared template to stay")
				}
			})
		})
	}

	t.Run("preserves_caller_cancel_and_deadline", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.onCreate = func(ctx context.Context, _ *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				<-ctx.Done()
				return nil, ctx.Err(), true
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e1", RootfsImage: tg8RootfsImage})
				done <- err
			}()
			synctest.Wait()
			cancel()
			if err := <-done; status.Code(err) != codes.Canceled {
				bt.Fatalf("cancel err = %v, want Canceled", err)
			}
			dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer dcancel()
			if _, err := h.srv.CreateEnvironment(dctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e2", RootfsImage: tg8RootfsImage}); status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("deadline err = %v, want DeadlineExceeded", err)
			}
			if len(h.wrap.actors()) != 0 {
				bt.Fatalf("created actors: %+v", h.wrap.actors())
			}
		})
	})

	t.Run("conflict_reread_malformed_refuses_even_when_informer_young", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			seed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
			h.events.Add(seed)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			// Replace on API server with a malformed record (gc=deleting, no gc_time).
			bad := makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCDeleting, time.Time{}, 0)
			h.maps.putRaw(bad)
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Unavailable || len(h.wrap.actors()) != 0 || h.lastUseWriteFailed(bt) != 0 {
				bt.Fatalf("err=%v actors=%d metric=%v, want Unavailable/0/0", err, len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
		})
	})
	t.Run("conflict_reread_failure_refuses_even_with_young_epoch", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, true, makeTG4EpochCM(t0.Add(-time.Minute), t0))
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-48*time.Hour), "", time.Time{}, 0))
			h.events.Add(old)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			// Supersede on API server with gc=failed, then fail the conflict re-read.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-48*time.Hour), envstore.TemplateGCFailed, now, 5))
			h.maps.mu.Lock()
			h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if opts.FieldSelector == "metadata.name="+tg4RecordName {
					return nil, errors.New("transient 503"), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Unavailable || len(h.wrap.actors()) != 0 || h.lastUseWriteFailed(bt) != 0 {
				bt.Fatalf("err=%v actors=%d metric=%v, want Unavailable/0/0", err, len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
		})
	})

	t.Run("second_conflict_reread_obeys_gc_failed", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, true, makeTG4EpochCM(t0.Add(-time.Minute), t0))
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-48*time.Hour), "", time.Time{}, 0))
			h.events.Add(old)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.reset()
			var mu sync.Mutex
			updates := 0
			h.maps.mu.Lock()
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				mu.Lock()
				updates++
				n := updates
				mu.Unlock()
				if n == 1 {
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-48*time.Hour), "", time.Time{}, 1))
				} else {
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-48*time.Hour), envstore.TemplateGCFailed, now, 5))
				}
				return nil, apierrors.NewConflict(tg4CMGR, tg4RecordName, errors.New("conflict")), true
			}
			h.maps.mu.Unlock()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG4FailedErr(bt, err)
			if len(h.maps.writes()) != 2 || len(h.wrap.actors()) != 0 || h.lastUseWriteFailed(bt) != 0 {
				bt.Fatalf("writes=%d actors=%d metric=%v, want 2/0/0", len(h.maps.writes()), len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
		})
	})

	t.Run("template_without_uid_returns_internal", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			tmpl := makeTG8Derived(bt, h.ctrl, "", tg8RootfsImage, false, 0)
			h.wrap.onGetTemplate = func(context.Context, int, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return tmpl, nil, true
			}
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Internal || len(h.wrap.actors()) != 0 {
				bt.Fatalf("err=%v actors=%d, want Internal/0", err, len(h.wrap.actors()))
			}
		})
	})
}

type tg4SyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *tg4SyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *tg4SyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestTG14FailedWriteOnYoungRecordGoesOn checks TG-14: when the record write
// fails on an unmarked same-uid record whose effective last use is at most
// T/4 old (including via a live or cached epoch while the API server is down),
// the call proceeds, logs, and increments
// ate_env_api_template_last_use_write_failed_total.
func TestTG14FailedWriteOnYoungRecordGoesOn(t *testing.T) {
	t.Run("exact_T_over_4_logs_and_counts", func(t *testing.T) {
		var logBuf tg4SyncBuffer
		prev := slog.Default()
		prevOut := log.Writer()
		prevFlags := log.Flags()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
		t.Cleanup(func() {
			slog.SetDefault(prev)
			log.SetOutput(prevOut)
			log.SetFlags(prevFlags)
		})

		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCFailedIdle = 20 * time.Minute // G = 2m, T/4 = 5m
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-5*time.Minute), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.reset()
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				return nil, errors.New("kube busy"), true
			}
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if len(h.wrap.actors()) != 1 {
				bt.Fatalf("actors = %d, want 1", len(h.wrap.actors()))
			}
			if got := h.lastUseWriteFailed(bt); got != 1 {
				bt.Errorf("metric = %v, want 1", got)
			}
			if len(h.maps.fieldLists()) != 0 {
				bt.Errorf("unexpected epoch read when last_used <= T/4: %+v", h.maps.fieldLists())
			}
		})
		if !strings.Contains(logBuf.String(), "template last_used write failed") || !strings.Contains(logBuf.String(), tg8Derived) {
			t.Errorf("log = %q, want warning naming %s", logBuf.String(), tg8Derived)
		}
	})

	t.Run("cached_epoch_when_api_down", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, false, makeTG4EpochCM(t0.Add(-10*time.Minute), t0.Add(-time.Minute)))
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-48*time.Hour), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.mu.Lock()
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				return nil, errors.New("api down"), true
			}
			h.maps.onList = func(context.Context, metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				return nil, errors.New("api down"), true
			}
			h.maps.mu.Unlock()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment with cached epoch: %v", err)
			}
			if len(h.wrap.actors()) != 1 || h.lastUseWriteFailed(bt) != 1 {
				bt.Fatalf("actors=%d metric=%v, want 1/1", len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
		})
	})

	t.Run("live_epoch_from_other_replica_and_double_conflict", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			// Written after Run by another replica.
			h.maps.putRaw(makeTG4EpochCM(now.Add(-15*time.Minute), now.Add(-time.Minute)))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-48*time.Hour), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.reset()
			h.maps.mu.Lock()
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				return nil, apierrors.NewConflict(tg4CMGR, tg4RecordName, errors.New("busy")), true
			}
			h.maps.mu.Unlock()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if len(h.maps.writes()) != 2 || len(h.wrap.actors()) != 1 || h.lastUseWriteFailed(bt) != 1 {
				bt.Fatalf("writes=%d actors=%d metric=%v, want 2/1/1", len(h.maps.writes()), len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
		})
	})

	t.Run("second_conflict_reread_fresh_skips_metric", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
			h.events.Add(old)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.reset()
			var mu sync.Mutex
			updates := 0
			h.maps.mu.Lock()
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				mu.Lock()
				updates++
				n := updates
				mu.Unlock()
				if n == 2 {
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
				}
				return nil, apierrors.NewConflict(tg4CMGR, tg4RecordName, errors.New("conflict")), true
			}
			h.maps.mu.Unlock()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if len(h.maps.writes()) != 2 || len(h.wrap.actors()) != 1 || h.lastUseWriteFailed(bt) != 0 {
				bt.Fatalf("writes=%d actors=%d metric=%v, want 2/1/0", len(h.maps.writes()), len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
		})
	})

	t.Run("live_failed_template_young_record_refused_with_store_when_kube_down", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			// T = 1h (G = 6m, T/4 = 15m); failed 10m ago (recreateDue), last_used 10m ago.
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 10*time.Minute))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.mu.Lock()
			h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if opts.FieldSelector != "" {
					return nil, errors.New("kube down"), true
				}
				return nil, nil, false
			}
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				return nil, errors.New("kube down"), true
			}
			h.maps.mu.Unlock()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("CreateEnvironment err = %v, want Unavailable when AE-5 guard cannot reach Kubernetes", err)
			}
			// Guard refuses before recordTemplateUse, so last_use_write_failed_total stays 0.
			if h.wrap.deleteTemplates != 0 || len(h.wrap.actors()) != 0 || h.lastUseWriteFailed(bt) != 0 {
				bt.Fatalf("deletes=%d actors=%d metric=%v, want 0/0/0", h.wrap.deleteTemplates, len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
			if kept := h.srv.imageTemplates.get(tg8Atespace, tg8Derived).keptUID; kept != "" {
				bt.Errorf("keptUID = %q, want empty", kept)
			}
		})
	})

	t.Run("live_failed_template_young_record_skips_recreate_when_kube_down_without_store", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.Store = nil
			now := time.Now()
			// T = 1h (G = 6m, T/4 = 15m); failed 10m ago (recreateDue), last_used 10m ago.
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 10*time.Minute))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.mu.Lock()
			h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if opts.FieldSelector != "" {
					return nil, errors.New("kube down"), true
				}
				return nil, nil, false
			}
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				return nil, errors.New("kube down"), true
			}
			h.maps.mu.Unlock()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if h.wrap.deleteTemplates != 0 || len(h.wrap.actors()) != 1 || h.lastUseWriteFailed(bt) != 1 {
				bt.Fatalf("deletes=%d actors=%d metric=%v, want 0/1/1", h.wrap.deleteTemplates, len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
			if kept := h.srv.imageTemplates.get(tg8Atespace, tg8Derived).keptUID; kept != "" {
				bt.Errorf("keptUID = %q, want empty", kept)
			}
		})
	})
}

// TestTG15SweepAdoptsTemplateWithoutRecord checks TG-15: SweepTemplateRecords
// waits for informer sync, adopts derived templates without a record (across
// atespaces and pages, including one with delete_time) with last_used set to
// the sweep's time, skips bases and already-tracked templates, and deletes no
// template.
func TestTG15SweepAdoptsTemplateWithoutRecord(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		ctrl := fakecontrol.New()
		ctrl.RequireTemplate = true
		ctrl.MaxPageSize = 1
		addTG4Base(ctrl, tg8Atespace)
		addTG4Base(ctrl, "team")
		ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u1", tg8RootfsImage, false, 0))
		deleting := makeTG8Derived(bt, ctrl, "u-del", tg8RootfsImage, true, 0)
		deleting.Metadata.Atespace = "team"
		ctrl.AddTemplate(deleting)

		maps := newTG4Maps()
		store := envstore.NewTemplateStore(maps, tg8Atespace)
		wrap := &tg4Control{ControlClient: ctrl.Client(), ctrl: ctrl, maps: maps}
		srv := New(ate.NewControlClient(wrap), "127.0.0.1:1", "")
		srv.TemplateStore = store
		srv.TemplateGCIdle = time.Hour

		// Start SweepTemplateRecords before Run; it must wait for informer sync.
		type sweepOut struct {
			adopted, deleted int
			err              error
		}
		done := make(chan sweepOut, 1)
		go func() {
			a, d, err := srv.SweepTemplateRecords(context.Background())
			done <- sweepOut{a, d, err}
		}()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		select {
		case out := <-done:
			bt.Fatalf("SweepTemplateRecords finished before informer sync: %+v", out)
		default:
		}
		if wrap.listTemplates != 0 || len(maps.writes()) != 0 {
			bt.Fatalf("before sync: lists=%d writes=%v, want 0", wrap.listTemplates, maps.writes())
		}

		ctx, cancel := context.WithCancel(bt.Context())
		defer cancel()
		if err := store.Run(ctx, 5*time.Second); err != nil {
			bt.Fatal(err)
		}
		out := <-done
		sweepAt := time.Now()
		if out.err != nil || out.adopted != 2 || out.deleted != 0 {
			bt.Fatalf("sweep = %+v, want adopted=2 deleted=0 err=nil", out)
		}
		if wrap.listTemplates < 4 {
			bt.Errorf("ListActorTemplates calls = %d, want >= 4 (paginated)", wrap.listTemplates)
		}
		if wrap.deleteTemplates != 0 {
			bt.Errorf("DeleteActorTemplate calls = %d, want 0", wrap.deleteTemplates)
		}
		for _, tc := range []struct{ space, uid string }{{tg8Atespace, "u1"}, {"team", "u-del"}} {
			cm := maps.getRaw(envstore.TemplateObjectName(tc.space, tg8Derived))
			if cm == nil || cm.Data["uid"] != tc.uid || cm.Data["gc"] != "" {
				bt.Fatalf("adopted %s = %+v, want uid=%s unmarked", tc.space, cm, tc.uid)
			}
			if got := parseTG4Time(bt, cm.Data["last_used"]); !got.Equal(sweepAt) {
				bt.Errorf("adopted %s last_used = %s, want %s", tc.space, got, sweepAt)
			}
		}
		if maps.getRaw(envstore.TemplateObjectName(tg8Atespace, tg8Base)) != nil {
			bt.Error("base template was adopted")
		}

		// A second sweep after informer sync skips already-tracked templates.
		synctest.Wait()
		maps.reset()
		time.Sleep(time.Minute)
		a, d, err := srv.SweepTemplateRecords(context.Background())
		if err != nil || a != 0 || d != 0 {
			bt.Fatalf("second sweep = (%d, %d, %v), want (0, 0, nil)", a, d, err)
		}
		ws := maps.writes()
		if len(ws) != 1 || ws[0].name != envstore.TemplateEpochName {
			bt.Errorf("second sweep writes = %+v, want only epoch heartbeat", ws)
		}
	})
}

// TestTG15AdoptionNeverOverwritesAUse checks TG-15: when a use writes a record
// before the sweep's informer sees it, adoption hits AlreadyExists and leaves
// the use's record untouched.
func TestTG15AdoptionNeverOverwritesAUse(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, true)
		h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
		useTime := time.Now().Add(-30 * time.Second)
		written := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", useTime, "", time.Time{}, 2))

		adopted, deleted, err := h.srv.SweepTemplateRecords(context.Background())
		if err != nil || adopted != 0 || deleted != 0 {
			bt.Fatalf("SweepTemplateRecords = (%d, %d, %v), want (0, 0, nil)", adopted, deleted, err)
		}
		got := h.maps.getRaw(tg4RecordName)
		if got.ResourceVersion != written.ResourceVersion ||
			!parseTG4Time(bt, got.Data["last_used"]).Equal(useTime) ||
			got.Data["delete_failures"] != "2" {
			bt.Fatalf("record changed: got %+v, want %+v", got, written)
		}
		if h.wrap.deleteTemplates != 0 {
			bt.Fatalf("DeleteActorTemplate calls = %d, want 0", h.wrap.deleteTemplates)
		}
		sawCreate := false
		for _, w := range h.maps.writes() {
			if w.verb == "create" && w.name == tg4RecordName {
				sawCreate = true
			}
		}
		if !sawCreate {
			bt.Fatalf("expected adoption create attempt for %s, got writes %+v", tg4RecordName, h.maps.writes())
		}
	})
}

// TestTG16TurnOnAgainGivesAFullIdlePeriod checks TG-16: when no epoch exists
// or heartbeat is strictly older than 3 sweep intervals (15m), the next sweep
// sets enabled_since to its time, and no template is deleted until strictly
// past one idle period (D for idle, F for failed and stuck) after
// enabled_since, whatever the age of its record.
func TestTG16TurnOnAgainGivesAFullIdlePeriod(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		h.srv.TemplateGCIdle = time.Hour
		h.srv.TemplateGCFailedIdle = 20 * time.Minute
		t0 := time.Now()
		veryOld := t0.Add(-72 * time.Hour)

		idleTmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u-idle", tg8RootfsImage, veryOld)
		failedImg, failedName := tg5ImageAndName(bt, 1)
		failedTmpl := makeTG5Derived(bt, h.ctrl, tg8Atespace, failedName, "u-failed", failedImg, veryOld)
		failedTmpl.Status = &ateapipb.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "GoldenActorCrashed"},
		}
		stuckImg, stuckName := tg5ImageAndName(bt, 2)
		stuckTmpl := makeTG5Derived(bt, h.ctrl, tg8Atespace, stuckName, "u-stuck", stuckImg, veryOld)
		for _, tmpl := range []*ateapipb.ActorTemplate{idleTmpl, failedTmpl, stuckTmpl} {
			h.ctrl.AddTemplate(tmpl)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tmpl.Metadata.Name, tmpl.Metadata.Uid, veryOld, "", time.Time{}, 0))
		}
		synctest.Wait()

		// First sweep with no epoch sets enabled_since = t0 and deletes nothing.
		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
			bt.Fatalf("initial SweepTemplates = (%d, %v), want (0, nil)", d, err)
		}
		ep, found, err := h.store.ReadEpoch(context.Background())
		if err != nil || !found || !ep.EnabledSince.Equal(t0) || !ep.Heartbeat.Equal(t0) {
			bt.Fatalf("initial epoch = (%+v, %v, %v), want %s", ep, found, err, t0)
		}
		if eff := envstore.EffectiveLastUse(veryOld, ep.EnabledSince); !eff.Equal(t0) {
			bt.Errorf("EffectiveLastUse = %s, want %s", eff, t0)
		}

		// Sweep at exactly 15m keeps enabled_since = t0 and advances heartbeat.
		time.Sleep(envstore.TemplateEpochStaleAfter)
		t1 := time.Now()
		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
			bt.Fatalf("SweepTemplates at 15m = (%d, %v), want (0, nil)", d, err)
		}
		ep, _, err = h.store.ReadEpoch(context.Background())
		if err != nil || !ep.EnabledSince.Equal(t0) || !ep.Heartbeat.Equal(t1) {
			bt.Fatalf("epoch at 15m = %+v (%v), want enabled_since=%s heartbeat=%s", ep, err, t0, t1)
		}

		// Turn off for 15m + 1ns (now t0 + 30m + 1ns, past t0 + F), then sweep
		// again: enabled_since resets to t2 and nothing is deleted.
		time.Sleep(envstore.TemplateEpochStaleAfter + time.Nanosecond)
		t2 := time.Now()
		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
			bt.Fatalf("SweepTemplates after gap = (%d, %v), want (0, nil)", d, err)
		}
		ep, _, err = h.store.ReadEpoch(context.Background())
		if err != nil || !ep.EnabledSince.Equal(t2) || !ep.Heartbeat.Equal(t2) {
			bt.Fatalf("epoch after gap = %+v (%v), want reset to %s", ep, err, t2)
		}
		if cm := h.maps.getRaw(envstore.TemplateEpochName); len(cm.Labels) != 0 {
			bt.Errorf("epoch labels = %v, want none", cm.Labels)
		}

		// Keep heartbeat alive up to exactly t2 + F (20m): still nothing deleted.
		for range 2 {
			time.Sleep(10 * time.Minute)
			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates at t2+%s = (%d, %v), want (0, nil)", time.Since(t2), d, err)
			}
		}
		if h.wrap.deleteTemplates != 0 {
			bt.Fatalf("DeleteActorTemplate calls at t2+F = %d, want 0", h.wrap.deleteTemplates)
		}

		// At t2 + F + 1ns, failed and stuck are deleted; idle stays.
		time.Sleep(time.Nanosecond)
		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 2 {
			bt.Fatalf("SweepTemplates at t2+F+1ns = (%d, %v), want (2, nil)", d, err)
		}
		if h.ctrl.Template(tg8Atespace, failedName) != nil || h.ctrl.Template(tg8Atespace, stuckName) != nil {
			bt.Fatal("expected failed and stuck templates deleted after t2+F")
		}
		if h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
			bt.Fatal("idle template deleted before t2+D")
		}

		// Advance in 10m steps (keeping heartbeat fresh) to exactly t2 + D (1h):
		// idle still stays (even though t0 + D already passed).
		time.Sleep(10*time.Minute - time.Nanosecond)
		for i := range 4 {
			if i > 0 {
				time.Sleep(10 * time.Minute)
			}
			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates at t2+%s = (%d, %v), want (0, nil)", time.Since(t2), d, err)
			}
		}
		if !time.Now().Equal(t2.Add(time.Hour)) {
			bt.Fatalf("clock = %s, want %s", time.Now(), t2.Add(time.Hour))
		}
		if h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
			bt.Fatal("idle template deleted at exact t2+D")
		}

		// At t2 + D + 1ns, idle is deleted along with its record.
		time.Sleep(time.Nanosecond)
		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
			bt.Fatalf("SweepTemplates at t2+D+1ns = (%d, %v), want (1, nil)", d, err)
		}
		if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.maps.getRaw(tg4RecordName) != nil {
			bt.Fatal("expected idle template and record deleted after t2+D")
		}
	})
}

// TestTG17SweepDeletesOrphanRecords checks TG-17: SweepTemplateRecords deletes
// records whose template is gone or has another uid with UID and
// ResourceVersion preconditions once strictly older than 1 minute, and deletes
// nothing when ListActorTemplates fails or returns incomplete metadata.
func TestTG17SweepDeletesOrphanRecords(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u-live", tg8RootfsImage, false, 0))
		now := time.Now()
		old := now.Add(-envstore.OrphanGrace - time.Nanosecond)
		gone := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, "gone-0123456789ab", "u-gone", old, "", time.Time{}, 0))
		other := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u-old", old, envstore.TemplateGCFailed, old, 5))
		// Non-derived template with matching uid stays.
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Base, "base-uid-"+tg8Atespace, old, "", time.Time{}, 0))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, "exact-0123456789ab", "u-gone", now.Add(-envstore.OrphanGrace), "", time.Time{}, 0))
		synctest.Wait()

		// List failure (PermissionDenied and Unavailable) deletes nothing.
		for _, code := range []codes.Code{codes.PermissionDenied, codes.Unavailable} {
			h.wrap.onListTemplates = func(context.Context, int, *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool) {
				return nil, status.Error(code, "denied"), true
			}
			a, d, err := h.srv.SweepTemplateRecords(context.Background())
			if err == nil || a != 0 || d != 0 {
				bt.Fatalf("sweep on %v = (%d, %d, %v), want (0, 0, err)", code, a, d, err)
			}
		}

		// Incomplete metadata (empty uid) skips orphan deletion.
		h.wrap.onListTemplates = func(context.Context, int, *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool) {
			return &ateapipb.ListActorTemplatesResponse{
				ActorTemplates: []*ateapipb.ActorTemplate{{
					Metadata: &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: "gone-0123456789ab"},
				}},
			}, nil, true
		}
		if _, d, err := h.srv.SweepTemplateRecords(context.Background()); err == nil || d != 0 {
			bt.Fatalf("sweep on incomplete metadata = (%d, %v), want (0, err)", d, err)
		}

		// Successful list deletes gone and other-uid with preconditions.
		h.wrap.onListTemplates = nil
		h.maps.reset()
		a, d, err := h.srv.SweepTemplateRecords(context.Background())
		if err != nil || a != 0 || d != 2 {
			bt.Fatalf("sweep = (%d, %d, %v), want (0, 2, nil)", a, d, err)
		}
		want := map[string]*corev1.ConfigMap{gone.Name: gone, other.Name: other}
		seen := 0
		for _, c := range h.maps.writes() {
			if c.verb != "delete" {
				continue
			}
			seen++
			w := want[c.name]
			if w == nil || c.preconditions == nil || c.preconditions.UID == nil || c.preconditions.ResourceVersion == nil ||
				*c.preconditions.UID != w.UID || *c.preconditions.ResourceVersion != w.ResourceVersion {
				bt.Errorf("delete %+v did not match expected preconditions for %v", c, w)
			}
		}
		if seen != 2 {
			bt.Fatalf("delete calls = %d, want 2", seen)
		}
		if h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, tg8Base)) == nil ||
			h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, "exact-0123456789ab")) == nil {
			bt.Error("expected matching-uid and exact-1m records to stay")
		}
	})
}

// TestTG17SweepKeepsRecordWrittenAfterList checks TG-17: a record written (or
// whose gc_time was set) after ListActorTemplates started stays, even when the
// list finishes more than 1 minute later without that template.
func TestTG17SweepKeepsRecordWrittenAfterList(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		h.wrap.onListTemplates = func(ctx context.Context, call int, req *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool) {
			// Snapshot before the concurrent use creates the template.
			resp, err := h.wrap.ControlClient.ListActorTemplates(ctx, req)
			if err != nil {
				return nil, err, true
			}
			// Wait 5 minutes so a record written at listStart+1s is already
			// ~5m old when SweepOrphans executes, yet newer than listStart.
			time.Sleep(5 * time.Minute)
			return resp, nil, true
		}

		done := make(chan error, 1)
		var deleted int
		go func() {
			_, d, err := h.srv.SweepTemplateRecords(context.Background())
			deleted = d
			done <- err
		}()
		time.Sleep(time.Second)
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-after", RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatalf("CreateEnvironment: %v", err)
		}
		// Also write a record with old last_used and gc_time after listStart.
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, "marked-0123456789ab", "u-m",
			time.Now().Add(-time.Hour), envstore.TemplateGCDeleting, time.Now(), 0))
		synctest.Wait()

		if err := <-done; err != nil {
			bt.Fatalf("SweepTemplateRecords: %v", err)
		}
		if deleted != 0 {
			bt.Fatalf("deleted = %d, want 0", deleted)
		}
		if h.maps.getRaw(tg4RecordName) == nil ||
			h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, "marked-0123456789ab")) == nil {
			bt.Fatal("record written or marked after listStart was deleted")
		}
	})
}
