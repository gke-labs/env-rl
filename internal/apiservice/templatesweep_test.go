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
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"slices"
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
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	k8stesting "k8s.io/client-go/testing"
)

func captureTG5Logs(t *testing.T) *tg4SyncBuffer {
	t.Helper()
	buf := &tg4SyncBuffer{}
	prev := slog.Default()
	prevOut := log.Writer()
	prevFlags := log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() {
		slog.SetDefault(prev)
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	})
	return buf
}

type tg5DeleteCall struct {
	atespace string
	name     string
	uid      string
	at       time.Time
	deadline time.Time
	hasDL    bool
}

type tg5Control struct {
	ateapipb.ControlClient
	ctrl *fakecontrol.Server

	mu              sync.Mutex
	ops             []string
	listTagSpaces   []string
	listActorSpaces []string
	listTemplates   int
	listTags        int
	listActors      int
	deletes         []tg5DeleteCall
	deleteActors    []string

	onGetTemplate   func(ctx context.Context, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onListTemplates func(ctx context.Context, req *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool)
	onListTags      func(ctx context.Context, req *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool)
	onListActors    func(ctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool)
	onCreateActor   func(ctx context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool)
	onDeleteTmpl    func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
}

func (c *tg5Control) GetActorTemplate(ctx context.Context, req *ateapipb.GetActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.mu.Lock()
	fn := c.onGetTemplate
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.GetActorTemplate(ctx, req, opts...)
}

func (c *tg5Control) ListActorTemplates(ctx context.Context, req *ateapipb.ListActorTemplatesRequest, opts ...grpc.CallOption) (*ateapipb.ListActorTemplatesResponse, error) {
	c.mu.Lock()
	c.listTemplates++
	c.ops = append(c.ops, "list_templates:"+req.GetAtespace())
	fn := c.onListTemplates
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.ListActorTemplates(ctx, req, opts...)
}

func (c *tg5Control) ListTags(ctx context.Context, req *ateapipb.ListTagsRequest, opts ...grpc.CallOption) (*ateapipb.ListTagsResponse, error) {
	c.mu.Lock()
	c.listTags++
	c.listTagSpaces = append(c.listTagSpaces, req.GetAtespace())
	c.ops = append(c.ops, "list_tags:"+req.GetAtespace())
	fn := c.onListTags
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.ListTags(ctx, req, opts...)
}

func (c *tg5Control) ListActors(ctx context.Context, req *ateapipb.ListActorsRequest, opts ...grpc.CallOption) (*ateapipb.ListActorsResponse, error) {
	c.mu.Lock()
	c.listActors++
	c.listActorSpaces = append(c.listActorSpaces, req.GetAtespace())
	c.ops = append(c.ops, "list_actors:"+req.GetAtespace())
	fn := c.onListActors
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.ListActors(ctx, req, opts...)
}

func (c *tg5Control) DeleteActorTemplate(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	dl, hasDL := ctx.Deadline()
	ref := req.GetActorTemplate()
	c.mu.Lock()
	c.deletes = append(c.deletes, tg5DeleteCall{
		atespace: ref.GetAtespace(),
		name:     ref.GetName(),
		uid:      req.GetOptions().GetUid(),
		at:       time.Now(),
		deadline: dl,
		hasDL:    hasDL,
	})
	c.ops = append(c.ops, "delete_template:"+ref.GetAtespace()+"/"+ref.GetName())
	fn := c.onDeleteTmpl
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.DeleteActorTemplate(ctx, req, opts...)
}

func (c *tg5Control) CreateActor(ctx context.Context, req *ateapipb.CreateActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	c.mu.Lock()
	fn := c.onCreateActor
	c.mu.Unlock()
	if fn != nil {
		if out, err, handled := fn(ctx, req); handled {
			return out, err
		}
	}
	return c.ControlClient.CreateActor(ctx, req, opts...)
}

func (c *tg5Control) DeleteActor(ctx context.Context, req *ateapipb.DeleteActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	c.mu.Lock()
	c.deleteActors = append(c.deleteActors, req.GetActor().GetName())
	c.mu.Unlock()
	return c.ControlClient.DeleteActor(ctx, req, opts...)
}

func (c *tg5Control) deleteSnapshot() []tg5DeleteCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.deletes)
}

func (c *tg5Control) opSnapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.ops)
}

type tg5Harness struct {
	srv     *Server
	ctrl    *fakecontrol.Server
	wrap    *tg5Control
	maps    *tg4Maps
	store   *envstore.TemplateStore
	metrics *telemetry.Metrics
	events  *watch.FakeWatcher
}

// newTG5Harness starts a Server and synced TemplateStore with an epoch that has
// been active for 7 days and a heartbeat 1 minute ago.
func newTG5Harness(t *testing.T, manualWatch bool, extra ...runtime.Object) *tg5Harness {
	t.Helper()
	now := time.Now()
	objs := append([]runtime.Object{makeTG4EpochCM(now.Add(-7*24*time.Hour), now.Add(-time.Minute))}, extra...)
	ctrl := fakecontrol.New()
	ctrl.RequireTemplate = true
	addTG4Base(ctrl, tg8Atespace)
	ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-1", map[string]string{"workload": "default-env"}, 4))

	maps := newTG4Maps(objs...)
	var events *watch.FakeWatcher
	if manualWatch {
		events = watch.NewFakeWithChanSize(128, false)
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

	wrap := &tg5Control{ControlClient: ctrl.Client(), ctrl: ctrl}
	metrics := telemetry.NewMetrics()
	metrics.InitAtespace(tg8Atespace)
	srv := New(ate.NewControlClient(wrap), "127.0.0.1:1", "")
	srv.Store = envstore.New(maps, tg8Atespace)
	srv.TemplateStore = store
	srv.TemplateGCIdle = time.Hour
	srv.Metrics = metrics
	return &tg5Harness{srv: srv, ctrl: ctrl, wrap: wrap, maps: maps, store: store, metrics: metrics, events: events}
}

func (h *tg5Harness) counter(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := h.metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
	next:
		for _, metric := range mf.GetMetric() {
			if len(metric.GetLabel()) != len(labels) {
				continue
			}
			for _, lp := range metric.GetLabel() {
				if v, ok := labels[lp.GetName()]; !ok || v != lp.GetValue() {
					continue next
				}
			}
			return metric.GetCounter().GetValue()
		}
	}
	return 0
}

func (h *tg5Harness) deletedCount(t *testing.T, space, reason, dryRun string) float64 {
	return h.counter(t, telemetry.MetricTemplateGCDeleted, map[string]string{
		"atespace": space, "reason": reason, "dry_run": dryRun,
	})
}

func (h *tg5Harness) sweepFailedCount(t *testing.T, step string) float64 {
	return h.counter(t, telemetry.MetricTemplateGCSweepFailed, map[string]string{"step": step})
}

func (h *tg5Harness) deleteFailedCount(t *testing.T, space string) float64 {
	return h.counter(t, telemetry.MetricTemplateGCDeleteFailed, map[string]string{"atespace": space})
}

func (h *tg5Harness) seedReady(t *testing.T, space, name, uid, image string, lastUsed time.Time) *corev1.ConfigMap {
	t.Helper()
	if h.ctrl.Template(space, tg8Base) == nil {
		addTG4Base(h.ctrl, space)
	}
	h.ctrl.AddTemplate(makeTG5Ready(t, h.ctrl, space, name, uid, image, lastUsed))
	cm := h.maps.putRaw(makeTG4RecordCM(space, name, uid, lastUsed, "", time.Time{}, 0))
	if h.events != nil {
		h.events.Add(cm)
	}
	synctest.Wait()
	return cm
}

func (h *tg5Harness) addActor(t *testing.T, space, id, tmplSpace, tmplName string, state ateapipb.ActorState) {
	t.Helper()
	_, err := h.ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
		Actor: &ateapipb.Actor{
			Metadata:      &ateapipb.ResourceMetadata{Atespace: space, Name: id},
			ActorTemplate: &ateapipb.ObjectRef{Atespace: tmplSpace, Name: tmplName},
		},
	})
	if err != nil {
		t.Fatalf("CreateActor(%s/%s): %v", space, id, err)
	}
	h.ctrl.SetState(id, state)
}

type tg5TB interface {
	Helper()
	Fatal(...any)
}

func tg5ImageAndName(t tg5TB, idx int) (image, name string) {
	t.Helper()
	digest := fmt.Sprintf("%012x%s", idx, strings.Repeat("a", 52))
	image = "example.com/app@sha256:" + digest
	var err error
	name, err = ate.ImageTemplateName(tg8Base, image)
	if err != nil {
		t.Fatal(err)
	}
	return image, name
}

func makeTG5Derived(t tg5TB, ctrl *fakecontrol.Server, space, name, uid, image string, createdAt time.Time) *ateapipb.ActorTemplate {
	t.Helper()
	base := ctrl.Template(space, tg8Base)
	if base == nil {
		base = ctrl.Template(tg8Atespace, tg8Base)
	}
	derived, err := DeriveImageTemplate(base, name, image)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Atespace = space
	derived.Metadata.Uid = uid
	if !createdAt.IsZero() {
		derived.Metadata.CreateTime = timestamppb.New(createdAt)
		derived.Metadata.UpdateTime = timestamppb.New(createdAt)
	}
	return derived
}

func makeTG5Ready(t tg5TB, ctrl *fakecontrol.Server, space, name, uid, image string, createdAt time.Time) *ateapipb.ActorTemplate {
	t.Helper()
	tmpl := makeTG5Derived(t, ctrl, space, name, uid, image, createdAt)
	tmpl.Status = &ateapipb.ActorTemplateStatus{
		GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{
			GoldenTag:    &ateapipb.ObjectRef{Atespace: space, Name: uid},
			SnapshotTime: timestamppb.New(createdAt.Add(time.Minute)),
		},
	}
	return tmpl
}

func makeTG5Tag(space, name, tmplUID string) *ateapipb.Tag {
	return &ateapipb.Tag{
		Metadata: &ateapipb.ResourceMetadata{Atespace: space, Name: name},
		Status:   &ateapipb.TagStatus{ActorTemplateUid: tmplUID},
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		return nil
	}
}

// TestTG19LiveSweepRenewsMark checks TG-19: a live sweep renews gc_time every
// 30 s from step 3 until step 8, drops a template on renewal conflict, keeps
// going on a transient renewal error, avoids self-conflict with step 7 and step
// 8, and stops renewing immediately after Aborted on the same uid.
func TestTG19LiveSweepRenewsMark(t *testing.T) {
	t.Run("renews_during_slow_list_and_delete", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0.Add(-2*time.Hour))
			h.maps.reset()

			var mu sync.Mutex
			var markTimes []time.Duration
			var conflicts int
			h.maps.mu.Lock()
			h.maps.onUpdate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name != tg4RecordName || cm.Data["gc"] != envstore.TemplateGCDeleting {
					return nil, nil, false
				}
				out, err := h.maps.ConfigMapInterface.Update(ctx, cm, metav1.UpdateOptions{})
				mu.Lock()
				if apierrors.IsConflict(err) {
					conflicts++
				} else if err == nil {
					markTimes = append(markTimes, time.Since(t0))
				}
				mu.Unlock()
				return out, err, true
			}
			h.maps.mu.Unlock()

			var tagCalls atomic.Int32
			h.wrap.onListTags = func(ctx context.Context, _ *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
				if tagCalls.Add(1) == 1 {
					// Sleep past the 2m stale limit, offset from 30s so pre-delete is distinct.
					if err := sleepCtx(ctx, 2*time.Minute+35*time.Second); err != nil {
						return nil, err, true
					}
				}
				return nil, nil, false
			}
			var rvAtDeleteEnd string
			h.wrap.onDeleteTmpl = func(ctx context.Context, _ *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				// Crosses t0+3m (180s) while DeleteActorTemplate is running.
				if err := sleepCtx(ctx, 45*time.Second); err != nil {
					return nil, err, true
				}
				rvAtDeleteEnd = h.maps.getRaw(tg4RecordName).ResourceVersion
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			want := []time.Duration{
				0,
				30 * time.Second,
				60 * time.Second,
				90 * time.Second,
				120 * time.Second,
				150 * time.Second,
				155 * time.Second, // step 7 pre-delete update
				180 * time.Second, // renewal during DeleteActorTemplate
			}
			if !slices.Equal(markTimes, want) {
				bt.Fatalf("mark update offsets = %v, want %v", markTimes, want)
			}
			if conflicts != 0 {
				bt.Fatalf("self-conflicts = %d, want 0", conflicts)
			}
			if h.maps.getRaw(tg4RecordName) != nil {
				bt.Fatal("expected record deleted in step 8")
			}
			var delRV string
			for _, w := range h.maps.writes() {
				if w.verb == "delete" && w.name == tg4RecordName && w.preconditions != nil && w.preconditions.ResourceVersion != nil {
					delRV = *w.preconditions.ResourceVersion
				}
			}
			if delRV != rvAtDeleteEnd {
				bt.Fatalf("step 8 delete RV = %q, want %q", delRV, rvAtDeleteEnd)
			}
		})
	})

	t.Run("conflict_during_renewal_drops_template", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0.Add(-2*time.Hour))
			var bumped *corev1.ConfigMap
			var tagCalls atomic.Int32
			h.wrap.onListTags = func(ctx context.Context, _ *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
				if tagCalls.Add(1) == 1 {
					_ = sleepCtx(ctx, 10*time.Second)
					bumped = h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
					_ = sleepCtx(ctx, 35*time.Second)
				}
				return nil, nil, false
			}
			// Hold the write lock too: a dropped template must skip step 5 without waiting 30s.
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			defer lock.mu.RUnlock()

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if elapsed := time.Since(t0); elapsed != 45*time.Second {
				bt.Errorf("elapsed = %s, want 45s (dropped before step 5 lock wait)", elapsed)
			}
			if len(h.wrap.deleteSnapshot()) != 0 || h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
				bt.Fatal("expected template kept and no DeleteActorTemplate call")
			}
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != bumped.ResourceVersion {
				bt.Fatalf("record overwritten: got rv=%s, want %s", got.ResourceVersion, bumped.ResourceVersion)
			}
			if got := h.sweepFailedCount(bt, telemetry.TemplateGCStepStore); got != 0 {
				bt.Errorf("sweep_failed{store} = %v, want 0", got)
			}
		})
	})

	t.Run("stops_immediately_on_aborted_same_uid_while_sibling_renews", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			imgA, nameA := tg5ImageAndName(bt, 1)
			imgB, nameB := tg5ImageAndName(bt, 2)
			h.seedReady(bt, tg8Atespace, nameA, "u-a", imgA, t0.Add(-2*time.Hour))
			h.seedReady(bt, tg8Atespace, nameB, "u-b", imgB, t0.Add(-2*time.Hour))
			recA := envstore.TemplateObjectName(tg8Atespace, nameA)
			recB := envstore.TemplateObjectName(tg8Atespace, nameB)

			var abortedA atomic.Bool
			var aUpdatesAfterAbort atomic.Int32
			var bMu sync.Mutex
			var bTimes []time.Duration
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == recA && abortedA.Load() {
					aUpdatesAfterAbort.Add(1)
				}
				if cm.Name == recB && time.Since(t0) > 0 && cm.Data["gc"] == envstore.TemplateGCDeleting {
					bMu.Lock()
					bTimes = append(bTimes, time.Since(t0))
					bMu.Unlock()
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			h.wrap.onDeleteTmpl = func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if req.GetActorTemplate().GetName() == nameA {
					if err := sleepCtx(ctx, 29*time.Second); err != nil {
						return nil, err, true
					}
					abortedA.Store(true)
					return nil, status.Error(codes.Aborted, "lease held"), true
				}
				if err := sleepCtx(ctx, 50*time.Second); err != nil {
					return nil, err, true
				}
				return nil, nil, false
			}
			h.wrap.onGetTemplate = func(ctx context.Context, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if req.GetActorTemplate().GetName() == nameA {
					// Cross t0+30s while reading A after Aborted.
					if err := sleepCtx(ctx, 2*time.Second); err != nil {
						return nil, err, true
					}
				}
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			if aUpdatesAfterAbort.Load() != 0 {
				bt.Fatalf("template A renewed %d times after Aborted, want 0", aUpdatesAfterAbort.Load())
			}
			bMu.Lock()
			gotB := slices.Clone(bTimes)
			bMu.Unlock()
			// B renews at 30s (during A's GetActorTemplate), pre-delete at 31s, and renews at 60s.
			wantB := []time.Duration{30 * time.Second, 31 * time.Second, 60 * time.Second}
			if !slices.Equal(gotB, wantB) {
				bt.Fatalf("sibling B mark updates = %v, want %v", gotB, wantB)
			}
			cmA := h.maps.getRaw(recA)
			if cmA == nil || cmA.Data["gc"] != envstore.TemplateGCDeleting || !parseTG4Time(bt, cmA.Data["gc_time"]).Equal(t0) {
				bt.Fatalf("record A = %+v, want gc=deleting at %s", cmA, t0)
			}
		})
	})

	t.Run("transient_renewal_error_keeps_active", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0.Add(-2*time.Hour))
			var updates atomic.Int32
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == tg4RecordName && updates.Add(1) == 2 {
					return nil, errors.New("transient api blip"), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()
			var tagCalls atomic.Int32
			h.wrap.onListTags = func(ctx context.Context, _ *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
				if tagCalls.Add(1) == 1 {
					_ = sleepCtx(ctx, 65*time.Second)
				}
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			if got := h.sweepFailedCount(bt, telemetry.TemplateGCStepStore); got != 1 {
				bt.Errorf("sweep_failed{store} = %v, want 1", got)
			}
			if updates.Load() != 4 { // mark (0s), failed renew (30s), renew (60s), pre-delete (65s)
				bt.Errorf("record updates = %d, want 4", updates.Load())
			}
		})
	})

	t.Run("serializes_with_inflight_renewal_at_step7_and_step8", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0.Add(-2*time.Hour))
			var conflicts atomic.Int32
			h.maps.mu.Lock()
			h.maps.onUpdate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name != tg4RecordName {
					return nil, nil, false
				}
				// Slow down the 30s and 60s background renewals so step 7 (31s)
				// and step 8 (61s) overlap them.
				if off := time.Since(t0); off == 30*time.Second || off == 60*time.Second {
					if err := sleepCtx(ctx, 5*time.Second); err != nil {
						return nil, err, true
					}
				}
				out, err := h.maps.ConfigMapInterface.Update(ctx, cm, metav1.UpdateOptions{})
				if apierrors.IsConflict(err) {
					conflicts.Add(1)
				}
				return out, err, true
			}
			h.maps.mu.Unlock()
			var tagCalls atomic.Int32
			h.wrap.onListTags = func(ctx context.Context, _ *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
				if tagCalls.Add(1) == 1 {
					_ = sleepCtx(ctx, 31*time.Second)
				}
				return nil, nil, false
			}
			h.wrap.onDeleteTmpl = func(ctx context.Context, _ *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				// Starts at t0+35s; finishes at t0+61s while the 60s renewal is in flight.
				_ = sleepCtx(ctx, 26*time.Second)
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			if conflicts.Load() != 0 {
				bt.Fatalf("conflicts = %d, want 0", conflicts.Load())
			}
			if h.maps.getRaw(tg4RecordName) != nil {
				bt.Fatal("expected record deleted after waiting for in-flight 60s renewal")
			}
		})
	})
}

// TestTG21SweepLockTimeoutClearsMark checks TG-21: a sweep blocked on the
// per-template write lock for 30 s stops renewal, clears its mark with its
// ResourceVersion, and deletes nothing; when the lock releases within 30 s, the
// delete proceeds.
func TestTG21SweepLockTimeoutClearsMark(t *testing.T) {
	t.Run("timeout_clears_mark", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			lastUsed := t0.Add(-2 * time.Hour)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, lastUsed)
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			defer lock.mu.RUnlock()

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if elapsed := time.Since(t0); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			if len(h.wrap.deleteSnapshot()) != 0 || h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
				bt.Fatal("expected no delete when lock timed out")
			}
			cm := h.maps.getRaw(tg4RecordName)
			if cm == nil || cm.Data["gc"] != "" || cm.Data["gc_time"] != "" ||
				!parseTG4Time(bt, cm.Data["last_used"]).Equal(lastUsed) {
				bt.Fatalf("record = %+v, want cleared keeping last_used=%s", cm, lastUsed)
			}
		})
	})

	t.Run("released_before_timeout_deletes", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0.Add(-2*time.Hour))
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			go func() {
				time.Sleep(5 * time.Second)
				lock.mu.RUnlock()
			}()

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.maps.getRaw(tg4RecordName) != nil {
				bt.Fatal("expected template and record deleted")
			}
		})
	})
}

// TestTG23SweepDeletesIdleTemplate checks TG-23: idle derived templates are
// deleted with uid precondition and record preconditions, logged with required
// fields, counted under reason="idle", and swept within 5m30s by
// RunTemplateGCSweep.
func TestTG23SweepDeletesIdleTemplate(t *testing.T) {
	t.Run("deletes_logs_and_counts", func(t *testing.T) {
		logs := captureTG5Logs(t)
		var lastUsed time.Time
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			lastUsed = now.Add(-time.Hour - time.Nanosecond)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, lastUsed)
			h.maps.reset()

			var beforeDel *corev1.ConfigMap
			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				beforeDel = h.maps.getRaw(tg4RecordName)
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			dels := h.wrap.deleteSnapshot()
			if len(dels) != 1 || dels[0].atespace != tg8Atespace || dels[0].name != tg8Derived || dels[0].uid != "u1" {
				bt.Fatalf("deletes = %+v, want one with uid=u1", dels)
			}
			if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.maps.getRaw(tg4RecordName) != nil {
				bt.Fatal("expected template and record deleted")
			}
			var sawDel bool
			for _, w := range h.maps.writes() {
				if w.verb == "delete" && w.name == tg4RecordName {
					sawDel = true
					if w.preconditions == nil || w.preconditions.UID == nil || w.preconditions.ResourceVersion == nil ||
						*w.preconditions.UID != beforeDel.UID || *w.preconditions.ResourceVersion != beforeDel.ResourceVersion {
						bt.Fatalf("record delete preconditions = %+v, want uid=%s rv=%s",
							w.preconditions, beforeDel.UID, beforeDel.ResourceVersion)
					}
				}
			}
			if !sawDel {
				bt.Fatal("expected record delete call")
			}
			if got := h.deletedCount(bt, tg8Atespace, "idle", "false"); got != 1 {
				bt.Errorf("deleted{idle,false} = %v, want 1", got)
			}
		})
		out := logs.String()
		for _, want := range []string{
			"template GC: deleted derived template",
			"atespace=" + tg8Atespace,
			"template=" + tg8Derived,
			"uid=u1",
			"image=" + tg8RootfsImage,
			"effective_last_use=" + lastUsed.UTC().Format("2006-01-02T15:04:05.000Z"),
			"reason=idle",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("log missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("truncates_long_logged_image", func(t *testing.T) {
		logs := captureTG5Logs(t)
		longImg := "example.com/" + strings.Repeat("r", 600) + "@sha256:0123456789ab" + strings.Repeat("c", 52)
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			name, err := ate.ImageTemplateName(tg8Base, longImg)
			if err != nil {
				bt.Fatal(err)
			}
			h.seedReady(bt, tg8Atespace, name, "u-long", longImg, now.Add(-2*time.Hour))
			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
		})
		out := logs.String()
		if !strings.Contains(out, "image_truncated=true") || strings.Contains(out, longImg) {
			t.Errorf("expected truncated image with image_truncated=true in log:\n%s", out)
		}
	})

	t.Run("run_loop_deletes_within_5m30s", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			// Becomes idle strictly after t0 (at t0 + 1ns), so the initial sweep
			// at t0 keeps it and the next sweep (within 5m30s) deletes it.
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0.Add(-time.Hour))
			ctx, cancel := context.WithCancel(bt.Context())
			done := make(chan struct{})
			go func() {
				defer close(done)
				h.srv.RunTemplateGCSweep(ctx)
			}()
			synctest.Wait()
			if h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
				bt.Fatal("deleted at exact D")
			}
			time.Sleep(5*time.Minute + 30*time.Second)
			synctest.Wait()
			cancel()
			<-done
			if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.maps.getRaw(tg4RecordName) != nil {
				bt.Fatal("expected idle template and record deleted within 5m30s")
			}
		})
	})

	t.Run("not_found_deletes_record_without_counting", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))
			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.NotFound, "already gone"), true
			}
			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if h.maps.getRaw(tg4RecordName) != nil {
				bt.Fatal("expected record deleted on NotFound")
			}
			if h.deletedCount(bt, tg8Atespace, "idle", "false") != 0 ||
				h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete) != 0 ||
				h.deleteFailedCount(bt, tg8Atespace) != 0 {
				bt.Fatal("NotFound must not increment delete or failure counters")
			}
		})
	})

	t.Run("golden_disabled_deleted_after_idle_as_idle", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			h.srv.TemplateGCIdle = 24 * time.Hour
			h.srv.TemplateGCFailedIdle = time.Hour
			now := time.Now()
			old := now.Add(-25 * time.Hour)
			tmpl := makeTG5Derived(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
			tmpl.SnapshotConfig.GoldenSnapshotConfig = &ateapipb.GoldenSnapshotConfig{
				Mode: ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
			}
			h.ctrl.AddTemplate(tmpl)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", old, "", time.Time{}, 0))
			synctest.Wait()

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			if got := h.deletedCount(bt, tg8Atespace, "idle", "false"); got != 1 {
				bt.Errorf("deleted{idle,false} = %v, want 1", got)
			}
		})
	})

	t.Run("waits_for_informer_sync", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			now := time.Now()
			ctrl := fakecontrol.New()
			addTG4Base(ctrl, tg8Atespace)
			ctrl.AddTemplate(makeTG5Ready(bt, ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour)))
			maps := newTG4Maps(
				makeTG4EpochCM(now.Add(-24*time.Hour), now.Add(-time.Minute)),
				makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0),
			)
			store := envstore.NewTemplateStore(maps, tg8Atespace)
			wrap := &tg5Control{ControlClient: ctrl.Client(), ctrl: ctrl}
			srv := New(ate.NewControlClient(wrap), "127.0.0.1:1", "")
			srv.TemplateStore = store
			srv.TemplateGCIdle = time.Hour

			done := make(chan int, 1)
			go func() {
				d, err := srv.SweepTemplates(bt.Context())
				if err != nil {
					bt.Errorf("SweepTemplates: %v", err)
				}
				done <- d
			}()
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if ops := wrap.opSnapshot(); len(ops) != 0 || len(maps.writes()) != 0 {
				bt.Fatalf("sweep acted before sync: ops=%v writes=%v", ops, maps.writes())
			}
			ctx, cancel := context.WithCancel(bt.Context())
			defer cancel()
			if err := store.Run(ctx, 5*time.Second); err != nil {
				bt.Fatal(err)
			}
			if d := <-done; d != 1 {
				bt.Fatalf("deleted = %d, want 1", d)
			}
		})
	})

	t.Run("slow_sweep_epoch_reset_drops_live_templates", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			old := t0.Add(-2 * time.Hour)
			spaces := []string{tg8Atespace, "sp-1", "sp-2", "sp-3"}
			for i, sp := range spaces {
				h.seedReady(bt, sp, tg8Derived, fmt.Sprintf("u-%d", i), tg8RootfsImage, old)
			}
			var epochFails atomic.Int32
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == envstore.TemplateEpochName {
					if off := time.Since(t0); off >= time.Second && off < 16*time.Minute {
						epochFails.Add(1)
						return nil, errors.New("epoch update blocked"), true
					}
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()
			// Four 4m ListActors calls stay within the 5m list timeout yet
			// span 16m (> 15m epoch heartbeat). With epoch refreshes failing
			// during ListActors, enabled_since resets before step 7.
			h.wrap.onListActors = func(ctx context.Context, _ *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
				if err := sleepCtx(ctx, 4*time.Minute); err != nil {
					return nil, err, true
				}
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if err == nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
			}
			if epochFails.Load() != 1 {
				bt.Errorf("latched epoch failures during ListActors = %d, want 1", epochFails.Load())
			}
			if len(h.wrap.deleteSnapshot()) != 0 {
				bt.Fatalf("expected no deletes after epoch reset, got %+v", h.wrap.deleteSnapshot())
			}
			for _, sp := range spaces {
				cm := h.maps.getRaw(envstore.TemplateObjectName(sp, tg8Derived))
				if cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(old) {
					bt.Errorf("%s record = %+v, want cleared keeping last_used=%s", sp, cm, old)
				}
			}
		})
	})

	t.Run("slow_sweep_epoch_refresh_keeps_epoch_alive", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			old := time.Now().Add(-2 * time.Hour)
			spaces := []string{tg8Atespace, "sp-1", "sp-2", "sp-3"}
			for i, sp := range spaces {
				h.seedReady(bt, sp, tg8Derived, fmt.Sprintf("u-%d", i), tg8RootfsImage, old)
			}
			h.wrap.onListActors = func(ctx context.Context, _ *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
				if err := sleepCtx(ctx, 4*time.Minute); err != nil {
					return nil, err, true
				}
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 4 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (4, nil)", d, err)
			}
		})
	})

	t.Run("canceled_mid_sweep_returns_context_canceled", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, time.Now().Add(-2*time.Hour))
			ctx, cancel := context.WithCancel(bt.Context())
			defer cancel()
			// Cancel after ListActors succeeds so the loop exits on ctx.Err() alone.
			h.wrap.onListActors = func(_ context.Context, _ *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
				cancel()
				return &ateapipb.ListActorsResponse{}, nil, true
			}

			d, err := h.srv.SweepTemplates(ctx)
			if d != 0 || !errors.Is(err, context.Canceled) {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, context.Canceled)", d, err)
			}
			if len(h.wrap.deleteSnapshot()) != 0 {
				bt.Fatalf("unexpected deletes after cancel: %+v", h.wrap.deleteSnapshot())
			}
		})
	})
}

// TestTG23SweepKeepsYoungTemplate checks TG-23: templates at or under D,
// templates refreshed on the API server behind a stale informer (EM-F), and
// templates whose record belongs to another uid are kept.
func TestTG23SweepKeepsYoungTemplate(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, true)
		now := time.Now()
		img1, exact := tg5ImageAndName(bt, 1)
		img2, young := tg5ImageAndName(bt, 2)
		img3, staleInf := tg5ImageAndName(bt, 3)
		img4, otherUID := tg5ImageAndName(bt, 4)

		h.seedReady(bt, tg8Atespace, exact, "u1", img1, now.Add(-time.Hour))
		h.seedReady(bt, tg8Atespace, young, "u2", img2, now.Add(-30*time.Minute))
		h.seedReady(bt, tg8Atespace, staleInf, "u3", img3, now.Add(-2*time.Hour))
		// Refresh on API server without delivering the watch event.
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, staleInf, "u3", now.Add(-10*time.Minute), "", time.Time{}, 0))
		// Record belongs to an older uid (u-old), template is u4.
		h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, otherUID, "u4", img4, now.Add(-2*time.Hour)))
		oldCM := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, otherUID, "u-old", now.Add(-2*time.Hour), "", time.Time{}, 0))
		h.events.Add(oldCM)
		synctest.Wait()

		d, err := h.srv.SweepTemplates(context.Background())
		if err != nil || d != 0 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
		}
		if len(h.wrap.deleteSnapshot()) != 0 {
			bt.Fatalf("unexpected deletes: %+v", h.wrap.deleteSnapshot())
		}
		for _, name := range []string{exact, young, staleInf, otherUID} {
			if h.ctrl.Template(tg8Atespace, name) == nil {
				bt.Errorf("template %s was deleted", name)
			}
		}
		// The stale other-uid record is cleaned by the orphan sweep.
		if h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, otherUID)) != nil {
			bt.Error("expected stale other-uid record removed by orphan sweep")
		}
	})
}

// TestTG24SweepNeverDeletesBase checks TG-24: base templates (including with
// an old record or delete_time) and non-derived templates ending in -<12 hex>
// are never deleted.
func TestTG24SweepNeverDeletesBase(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		now := time.Now()
		old := now.Add(-48 * time.Hour)

		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Base, "base-uid-"+tg8Atespace, old, "", time.Time{}, 0))
		deletingBase := &ateapipb.ActorTemplate{
			Metadata: &ateapipb.ResourceMetadata{
				Atespace:   tg8Atespace,
				Name:       "base-deleting",
				Uid:        "u-base-del",
				DeleteTime: timestamppb.New(old),
			},
			Containers: []*ateapipb.Container{{Name: "guest", Image: tg8GuestImage}},
		}
		lookalike := &ateapipb.ActorTemplate{
			Metadata: &ateapipb.ResourceMetadata{
				Atespace: tg8Atespace,
				Name:     "custom-0123456789ab",
				Uid:      "u-lookalike",
			},
			Containers: []*ateapipb.Container{{Name: "guest", Image: tg8GuestImage}},
		}
		h.ctrl.AddTemplate(deletingBase)
		h.ctrl.AddTemplate(lookalike)
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, "base-deleting", "u-base-del", old, "", time.Time{}, 0))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, "custom-0123456789ab", "u-lookalike", old, "", time.Time{}, 0))
		synctest.Wait()

		d, err := h.srv.SweepTemplates(context.Background())
		if err != nil || d != 0 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
		}
		if len(h.wrap.deleteSnapshot()) != 0 {
			bt.Fatalf("unexpected deletes: %+v", h.wrap.deleteSnapshot())
		}
		for _, name := range []string{tg8Base, "base-deleting", "custom-0123456789ab"} {
			if h.ctrl.Template(tg8Atespace, name) == nil {
				bt.Errorf("non-derived template %s was deleted", name)
			}
		}
	})
}

// TestTG25SweepKeepsTemplateWithActorInAnyState checks TG-25: any actor in the
// atespace naming the template in any state (including snapshot-less CRASHED)
// keeps it and writes last_used = now; only the golden actor in the same
// atespace is ignored.
func TestTG25SweepKeepsTemplateWithActorInAnyState(t *testing.T) {
	states := []ateapipb.ActorState{
		ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED,
		ateapipb.ActorState_ACTOR_STATE_RESUMING,
		ateapipb.ActorState_ACTOR_STATE_RUNNING,
		ateapipb.ActorState_ACTOR_STATE_SUSPENDING,
		ateapipb.ActorState_ACTOR_STATE_SUSPENDED,
		ateapipb.ActorState_ACTOR_STATE_CRASHED,
		ateapipb.ActorState_ACTOR_STATE_DELETING,
		ateapipb.ActorState_ACTOR_STATE_REVERTING,
	}
	for _, st := range states {
		t.Run(st.String(), func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				h.ctrl.MaxPageSize = 1
				now := time.Now()
				h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))
				// Put an unrelated actor first so pagination reaches page 2.
				h.addActor(bt, tg8Atespace, "aaa-other", tg8Atespace, tg8Base, ateapipb.ActorState_ACTOR_STATE_RUNNING)
				h.addActor(bt, tg8Atespace, "zzz-user", tg8Atespace, tg8Derived, st)

				d, err := h.srv.SweepTemplates(context.Background())
				if err != nil || d != 0 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
				}
				if h.wrap.listActors < 2 {
					bt.Errorf("ListActors calls = %d, want >= 2 (paginated)", h.wrap.listActors)
				}
				if h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
					bt.Fatalf("template deleted with actor in state %s", st)
				}
				cm := h.maps.getRaw(tg4RecordName)
				if cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(now) {
					bt.Fatalf("record = %+v, want cleared with last_used=%s", cm, now)
				}
			})
		})
	}

	t.Run("ignores_golden_actor_and_other_template_atespace", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))
			addTG4Base(h.ctrl, "other")
			h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, "other", tg8Derived, "u-other", tg8RootfsImage, now))
			// Golden actor in same atespace, plus actor referencing other/tg8Derived.
			h.addActor(bt, tg8Atespace, "u1", tg8Atespace, tg8Derived, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
			h.addActor(bt, tg8Atespace, "env-cross", "other", tg8Derived, ateapipb.ActorState_ACTOR_STATE_RUNNING)

			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			if h.ctrl.Template(tg8Atespace, tg8Derived) != nil {
				bt.Fatal("expected template deleted")
			}
		})
	})

	t.Run("actor_named_uid_in_other_metadata_atespace_keeps", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))
			h.wrap.onListActors = func(context.Context, *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
				return &ateapipb.ListActorsResponse{
					Actors: []*ateapipb.Actor{{
						Metadata:      &ateapipb.ResourceMetadata{Atespace: "other", Name: "u1"},
						ActorTemplate: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: tg8Derived},
					}},
				}, nil, true
			}
			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
		})
	})
}

// TestTG26SweepKeepsTemplateWithTag checks TG-26: ListTags runs with empty
// atespace before ListActors (across all pages) and again after ListActors when
// any live candidate remains unused, any tag with matching actor_template_uid in
// any atespace keeps the template and writes last_used = now, and only the
// golden tag in the template's own atespace is ignored.
func TestTG26SweepKeepsTemplateWithTag(t *testing.T) {
	for _, tc := range []struct {
		name     string
		tagSpace string
		tagName  string
		wantDel  int
	}{
		{"same_atespace_user_tag", tg8Atespace, "snap-1", 0},
		{"other_atespace_user_tag", "other", "snap-1", 0},
		{"other_atespace_named_uid", "other", "u1", 0},
		{"golden_tag_same_atespace", tg8Atespace, "u1", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				h.ctrl.MaxPageSize = 1
				now := time.Now()
				h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))
				h.ctrl.AddTag(makeTG5Tag("aaa", "unrelated", "u-other"))
				h.ctrl.AddTag(makeTG5Tag(tc.tagSpace, tc.tagName, "u1"))

				d, err := h.srv.SweepTemplates(context.Background())
				if err != nil || d != tc.wantDel {
					bt.Fatalf("SweepTemplates = (%d, %v), want (%d, nil)", d, err, tc.wantDel)
				}
				if h.wrap.listTags < 2 {
					bt.Errorf("ListTags calls = %d, want >= 2 (paginated)", h.wrap.listTags)
				}
				for _, sp := range h.wrap.listTagSpaces {
					if sp != "" {
						bt.Errorf("ListTags atespace = %q, want empty", sp)
					}
				}
				if tc.wantDel == 0 {
					cm := h.maps.getRaw(tg4RecordName)
					if cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(now) {
						bt.Fatalf("record = %+v, want cleared with last_used=%s", cm, now)
					}
				}
			})
		})
	}

	t.Run("list_tags_before_and_after_list_actors", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			h.seedReady(bt, "alpha", tg8Derived, "u-a", tg8RootfsImage, now.Add(-2*time.Hour))
			h.seedReady(bt, "beta", tg8Derived, "u-b", tg8RootfsImage, now.Add(-2*time.Hour))

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 2 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (2, nil)", d, err)
			}
			want := []string{
				"list_templates:",
				"list_templates:", // after marking (TG-27)
				"list_tags:",
				"list_actors:alpha",
				"list_actors:beta",
				"list_tags:",
				"delete_template:alpha/" + tg8Derived,
				"delete_template:beta/" + tg8Derived,
			}
			if got := h.wrap.opSnapshot(); !slices.Equal(got, want) {
				bt.Fatalf("ops = %v, want %v", got, want)
			}
		})
	})

	t.Run("second_list_tags_skipped_when_no_live_unused", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			old := time.Now().Add(-2 * time.Hour)
			imgA, nameA := tg5ImageAndName(bt, 1)
			imgB, nameB := tg5ImageAndName(bt, 2)
			imgD, nameD := tg5ImageAndName(bt, 3)
			h.seedReady(bt, tg8Atespace, nameA, "u-a", imgA, old)
			h.seedReady(bt, tg8Atespace, nameB, "u-b", imgB, old)
			h.addActor(bt, tg8Atespace, "env-a", tg8Atespace, nameA, ateapipb.ActorState_ACTOR_STATE_RUNNING)
			h.ctrl.AddTag(makeTG5Tag("other", "snap-b", "u-b"))
			delTmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, nameD, "u-d", imgD, old)
			delTmpl.Metadata.DeleteTime = timestamppb.New(old)
			h.ctrl.AddTemplate(delTmpl)

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			want := []string{
				"list_templates:",
				"list_templates:", // after marking (TG-27)
				"list_tags:",
				"list_actors:" + tg8Atespace,
				"delete_template:" + tg8Atespace + "/" + nameD,
			}
			if got := h.wrap.opSnapshot(); !slices.Equal(got, want) {
				bt.Fatalf("ops = %v, want %v", got, want)
			}
		})
	})

	t.Run("fork_and_delete_source_between_list_tags_and_list_actors", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			t0 := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0.Add(-2*time.Hour))
			h.addActor(bt, tg8Atespace, "env-src", tg8Atespace, tg8Derived, ateapipb.ActorState_ACTOR_STATE_RUNNING)

			firstTagsDone := make(chan struct{})
			proceedToActors := make(chan struct{})
			forkTagCreated := make(chan struct{})
			releaseForkCopy := make(chan struct{})
			closeProceed := sync.OnceFunc(func() { close(proceedToActors) })
			closeRelease := sync.OnceFunc(func() { close(releaseForkCopy) })
			defer closeProceed()
			defer closeRelease()
			var tagCalls atomic.Int32
			var actorsSeen atomic.Int32
			actorsSeen.Store(-1)

			h.wrap.onListTags = func(ctx context.Context, req *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
				if tagCalls.Add(1) == 1 {
					resp, err := h.wrap.ControlClient.ListTags(ctx, req)
					close(firstTagsDone)
					<-proceedToActors
					return resp, err, true
				}
				return nil, nil, false
			}
			h.wrap.onListActors = func(ctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
				resp, err := h.wrap.ControlClient.ListActors(ctx, req)
				if err == nil {
					actorsSeen.Store(int32(len(resp.GetActors())))
				}
				return resp, err, true
			}
			h.wrap.onCreateActor = func(_ context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				if req.GetActor().GetMetadata().GetName() == "env-fork" {
					close(forkTagCreated)
					<-releaseForkCopy
				}
				return nil, nil, false
			}

			type sweepRes struct {
				d   int
				err error
			}
			sweepDone := make(chan sweepRes, 1)
			go func() {
				d, err := h.srv.SweepTemplates(bt.Context())
				sweepDone <- sweepRes{d, err}
			}()
			<-firstTagsDone

			// Start ForkEnvironment after the first ListTags, wait until its
			// fork tag is created (copy still paused), then delete env-src so
			// ListActors observes neither actor.
			forkDone := make(chan error, 1)
			go func() {
				_, err := h.srv.ForkEnvironment(bt.Context(), &ateenvv1alpha.ForkEnvironmentRequest{
					Id: "env-src", Count: 1, Ids: []string{"env-fork"},
				})
				forkDone <- err
			}()
			<-forkTagCreated
			if _, err := h.srv.DeleteEnvironment(bt.Context(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-src"}); err != nil {
				bt.Fatalf("DeleteEnvironment(env-src): %v", err)
			}
			time.Sleep(5 * time.Second)
			clearedAt := time.Now()
			closeProceed()

			res := <-sweepDone
			if res.err != nil || res.d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", res.d, res.err)
			}
			if actorsSeen.Load() != 0 {
				bt.Fatalf("ListActors saw %d actors, want 0", actorsSeen.Load())
			}
			wantOps := []string{"list_templates:", "list_templates:", "list_tags:", "list_actors:" + tg8Atespace, "list_tags:"}
			if got := h.wrap.opSnapshot(); !slices.Equal(got, wantOps) {
				bt.Fatalf("ops = %v, want %v", got, wantOps)
			}
			if h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
				bt.Fatal("template deleted despite fork tag created before source delete")
			}
			cm := h.maps.getRaw(tg4RecordName)
			if cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(clearedAt) {
				bt.Fatalf("record = %+v, want cleared with last_used=%s", cm, clearedAt)
			}

			closeRelease()
			if err := <-forkDone; err != nil {
				bt.Fatalf("ForkEnvironment: %v", err)
			}
			if !slices.Contains(h.ctrl.ActorNames(), "env-fork") {
				bt.Fatalf("expected env-fork in %v", h.ctrl.ActorNames())
			}
		})
	})
}

// TestTG27SweepKeepsTemplateUsedAsBase checks TG-27: a template is kept when
// another template in the same atespace is named <its name>-<12 lowercase hex>,
// including when the child has delete_time set.
func TestTG27SweepKeepsTemplateUsedAsBase(t *testing.T) {
	for _, tc := range []struct {
		name     string
		space    string
		suffix   string
		deleting bool
		wantDel  int
	}{
		{"same_space_child", tg8Atespace, "-abcdef012345", false, 0},
		{"same_space_deleting_child", tg8Atespace, "-abcdef012345", true, 0},
		{"other_space_child", "other", "-abcdef012345", false, 1},
		{"eleven_hex", tg8Atespace, "-abcdef01234", false, 1},
		{"thirteen_hex", tg8Atespace, "-abcdef0123456", false, 1},
		{"non_hex", tg8Atespace, "-abcdef01234g", false, 1},
		{"uppercase_hex", tg8Atespace, "-ABCDEF012345", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				now := time.Now()
				h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))
				child := &ateapipb.ActorTemplate{
					Metadata: &ateapipb.ResourceMetadata{
						Atespace: tc.space,
						Name:     tg8Derived + tc.suffix,
						Uid:      "u-child",
					},
					Containers: []*ateapipb.Container{{Name: "guest", Image: tg8GuestImage}},
				}
				if tc.deleting {
					child.Metadata.DeleteTime = timestamppb.New(now)
				}
				h.ctrl.AddTemplate(child)

				d, err := h.srv.SweepTemplates(context.Background())
				if err != nil || d != tc.wantDel {
					bt.Fatalf("SweepTemplates = (%d, %v), want (%d, nil)", d, err, tc.wantDel)
				}
				if tc.wantDel == 0 {
					cm := h.maps.getRaw(tg4RecordName)
					if cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(now) {
						bt.Fatalf("record = %+v, want cleared with last_used=%s", cm, now)
					}
				}
			})
		})
	}
}

// TestTG27DerivationProtectsTrackedParent checks TG-27 for a derivation from a
// tracked derived parent: a derivation that starts while the sweep holds the
// parent's gc=deleting mark (during step 4's first ListTags) waits on the mark
// and fails with Unavailable instead of creating a child whose parent the sweep
// then deletes, a derivation before the sweep refreshes the parent's
// last_used so the sweep keeps it, and a child derived on another replica
// during an earlier batch of a slow sweep keeps a parent marked in a later
// batch.
func TestTG27DerivationProtectsTrackedParent(t *testing.T) {
	childImage := "docker.io/library/python@sha256:" + strings.Repeat("fe", 32)
	childName, err := ate.ImageTemplateName(tg8Derived, childImage)
	if err != nil {
		t.Fatal(err)
	}
	ensureChild := func(h *tg5Harness) error {
		_, err := h.srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
			Template:    &ateenvv1alpha.Template{Name: tg8Derived, Atespace: tg8Atespace},
			RootfsImage: childImage,
		})
		return err
	}

	t.Run("during_step_4", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, time.Now().Add(-2*time.Hour))

			var tagCalls atomic.Int32
			var ensureErr error
			h.wrap.onListTags = func(context.Context, *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
				if tagCalls.Add(1) == 1 {
					ensureErr = ensureChild(h)
				}
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			childPresent := h.ctrl.Template(tg8Atespace, childName) != nil
			parentPresent := h.ctrl.Template(tg8Atespace, tg8Derived) != nil
			if childPresent && !parentPresent {
				bt.Fatalf("child %s created (EnsureImageTemplate err=%v) but sweep deleted its parent (deleted=%d, err=%v)", childName, ensureErr, d, err)
			}
			if status.Code(ensureErr) != codes.Unavailable {
				bt.Fatalf("EnsureImageTemplate during step 4 = %v, want Unavailable", ensureErr)
			}
			if d != 1 || err != nil || childPresent || parentPresent {
				bt.Fatalf("SweepTemplates = (%d, %v), child=%v parent=%v; want (1, nil), neither present", d, err, childPresent, parentPresent)
			}
		})
	})

	t.Run("before_sweep", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))

			if err := ensureChild(h); err != nil {
				bt.Fatalf("EnsureImageTemplate: %v", err)
			}
			synctest.Wait()
			if cm := h.maps.getRaw(tg4RecordName); cm == nil || !parseTG4Time(bt, cm.Data["last_used"]).Equal(now) {
				bt.Fatalf("parent record = %+v, want last_used=%s", cm, now)
			}
			d, err := h.srv.SweepTemplates(context.Background())
			if d != 0 || err != nil {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if h.ctrl.Template(tg8Atespace, tg8Derived) == nil || h.ctrl.Template(tg8Atespace, childName) == nil {
				bt.Fatalf("parent or child missing after sweep")
			}
		})
	})
	t.Run("later_batch_of_slow_sweep", func(t *testing.T) {
		// A second replica derives a child from a failed parent in batch 2
		// during batch 1's first ListTags. Batch 1's 25 deletes take 50 s each
		// (20m50s), so the parent's refreshed last_used is older than F = 20m
		// when batch 2 reads and marks it. Batch 2 must see the child in a
		// template list taken after its marks.
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			h.srv.TemplateGCFailedIdle = 20 * time.Minute
			now := time.Now()
			for i := 1; i <= templateGCBatchSize; i++ {
				image, name := tg5ImageAndName(bt, i)
				h.seedReady(bt, tg8Atespace, name, fmt.Sprintf("u-ready-%d", i), image, now.Add(-2*time.Hour))
			}
			parent := makeTG5Derived(bt, h.ctrl, tg8Atespace, tg8Derived, "u-parent", tg8RootfsImage, now.Add(-2*time.Hour))
			parent.Status = &ateapipb.ActorTemplateStatus{
				GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "MANIFEST_UNKNOWN"},
			}
			h.ctrl.AddTemplate(parent)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u-parent", now.Add(-2*time.Hour), "", time.Time{}, 0))
			synctest.Wait()

			other := New(ate.NewControlClient(h.wrap), "127.0.0.1:1", "")
			other.Store = envstore.New(h.maps, tg8Atespace)
			other.TemplateStore = h.store
			other.TemplateGCIdle = h.srv.TemplateGCIdle
			other.TemplateGCFailedIdle = h.srv.TemplateGCFailedIdle
			other.Metrics = telemetry.NewMetrics()

			var tagCalls atomic.Int32
			var ensureErr error
			h.wrap.onListTags = func(context.Context, *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
				if tagCalls.Add(1) == 1 {
					_, ensureErr = other.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
						Template:    &ateenvv1alpha.Template{Name: tg8Derived, Atespace: tg8Atespace},
						RootfsImage: childImage,
					})
				}
				return nil, nil, false
			}
			h.wrap.onDeleteTmpl = func(ctx context.Context, _ *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if err := sleepCtx(ctx, 50*time.Second); err != nil {
					return nil, err, true
				}
				return nil, nil, false
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if ensureErr != nil {
				bt.Fatalf("EnsureImageTemplate on the second server: %v", ensureErr)
			}
			childPresent := h.ctrl.Template(tg8Atespace, childName) != nil
			parentPresent := h.ctrl.Template(tg8Atespace, tg8Derived) != nil
			if !childPresent || !parentPresent || d != templateGCBatchSize || err != nil {
				bt.Fatalf("SweepTemplates = (%d, %v), child=%v parent=%v; want (%d, nil) with both present",
					d, err, childPresent, parentPresent, templateGCBatchSize)
			}
		})
	})
}

// TestTG28SweepDeletesNothingWhenAListFails checks TG-28: failures of
// ListActorTemplates, ListTags, or ListActors (including PermissionDenied and
// incomplete metadata) fail closed, clear marks without bumping last_used, and
// count one sample in ate_env_api_template_gc_sweep_failed_total.
func TestTG28SweepDeletesNothingWhenAListFails(t *testing.T) {
	for _, tc := range []struct {
		code codes.Code
		step string
	}{
		{codes.Unavailable, telemetry.TemplateGCStepList},
		{codes.PermissionDenied, telemetry.TemplateGCStepPermission},
	} {
		t.Run("list_templates_"+tc.step, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				old := time.Now().Add(-2 * time.Hour)
				h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, "orphan-0123456789ab", "u-o", old, "", time.Time{}, 0))
				synctest.Wait()
				h.wrap.onListTemplates = func(context.Context, *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool) {
					return nil, status.Error(tc.code, "fail"), true
				}
				d, err := h.srv.SweepTemplates(context.Background())
				if err == nil || d != 0 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
				}
				if h.sweepFailedCount(bt, tc.step) != 1 {
					bt.Errorf("sweep_failed{%s} = %v, want 1", tc.step, h.sweepFailedCount(bt, tc.step))
				}
				if h.ctrl.Template(tg8Atespace, tg8Derived) == nil ||
					h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, "orphan-0123456789ab")) == nil {
					bt.Fatal("expected template and orphan record kept")
				}
			})
		})

		t.Run("list_templates_after_marking_"+tc.step, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				old := time.Now().Add(-2 * time.Hour)
				h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
				var calls atomic.Int32
				h.wrap.onListTemplates = func(context.Context, *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool) {
					if calls.Add(1) == 1 {
						return nil, nil, false
					}
					return nil, status.Error(tc.code, "fail"), true
				}
				d, err := h.srv.SweepTemplates(context.Background())
				if err == nil || d != 0 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
				}
				if h.wrap.listTags != 0 {
					bt.Errorf("listTags = %d, want 0", h.wrap.listTags)
				}
				if h.sweepFailedCount(bt, tc.step) != 1 {
					bt.Errorf("sweep_failed{%s} = %v, want 1", tc.step, h.sweepFailedCount(bt, tc.step))
				}
				cm := h.maps.getRaw(tg4RecordName)
				if h.ctrl.Template(tg8Atespace, tg8Derived) == nil || cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(old) {
					bt.Fatalf("template kept=%v record=%+v, want kept and unmarked with last_used=%s",
						h.ctrl.Template(tg8Atespace, tg8Derived) != nil, cm, old)
				}
			})
		})

		t.Run("list_tags_multibatch_and_deleting_"+tc.step, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				old := time.Now().Add(-2 * time.Hour)
				// 30 live candidates (2 batches) plus 1 deleting template in batch 1 and 1 in batch 2.
				var liveNames []string
				for i := 1; i <= 30; i++ {
					img, name := tg5ImageAndName(bt, i)
					h.seedReady(bt, tg8Atespace, name, fmt.Sprintf("u-%d", i), img, old)
					liveNames = append(liveNames, name)
				}
				delImg1, delName1 := tg5ImageAndName(bt, 0)
				del1 := makeTG5Ready(bt, h.ctrl, tg8Atespace, delName1, "u-del1", delImg1, old)
				del1.Metadata.DeleteTime = timestamppb.New(old)
				h.ctrl.AddTemplate(del1)
				staleImg, staleName := tg5ImageAndName(bt, 98)
				h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, staleName, "u-stale", staleImg, old))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, staleName, "u-stale", old,
					envstore.TemplateGCDeleting, time.Now().Add(-3*time.Minute), 0))
				synctest.Wait()
				liveNames = append(liveNames, staleName)
				delImg2, delName2 := tg5ImageAndName(bt, 99)
				del2 := makeTG5Ready(bt, h.ctrl, tg8Atespace, delName2, "u-del2", delImg2, old)
				del2.Metadata.DeleteTime = timestamppb.New(old)
				h.ctrl.AddTemplate(del2)

				h.wrap.onListTags = func(context.Context, *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
					return nil, status.Error(tc.code, "fail"), true
				}
				d, err := h.srv.SweepTemplates(context.Background())
				if err == nil || d != 2 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (2 deleting templates, err)", d, err)
				}
				if h.wrap.listTags != 1 || h.wrap.listActors != 0 {
					bt.Errorf("listTags=%d listActors=%d, want 1/0", h.wrap.listTags, h.wrap.listActors)
				}
				if h.sweepFailedCount(bt, tc.step) != 1 {
					bt.Errorf("sweep_failed{%s} = %v, want 1", tc.step, h.sweepFailedCount(bt, tc.step))
				}
				if h.ctrl.Template(tg8Atespace, delName1) != nil || h.ctrl.Template(tg8Atespace, delName2) != nil {
					bt.Error("expected delete_time templates to finish despite ListTags failure")
				}
				for _, name := range liveNames {
					if h.ctrl.Template(tg8Atespace, name) == nil {
						bt.Fatalf("live template %s deleted on ListTags failure", name)
					}
					cm := h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, name))
					if cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(old) {
						bt.Fatalf("%s record = %+v, want unmarked with unchanged last_used=%s", name, cm, old)
					}
				}
			})
		})

		t.Run("second_list_tags_multibatch_and_deleting_"+tc.step, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				now := time.Now()
				old := now.Add(-2 * time.Hour)
				var unusedNames []string
				for i := 1; i <= 30; i++ {
					img, name := tg5ImageAndName(bt, i)
					h.seedReady(bt, tg8Atespace, name, fmt.Sprintf("u-%d", i), img, old)
					if i == 1 {
						h.addActor(bt, tg8Atespace, "env-used", tg8Atespace, name, ateapipb.ActorState_ACTOR_STATE_RUNNING)
						continue
					}
					unusedNames = append(unusedNames, name)
				}
				_, usedName := tg5ImageAndName(bt, 1)
				delImg1, delName1 := tg5ImageAndName(bt, 0)
				del1 := makeTG5Ready(bt, h.ctrl, tg8Atespace, delName1, "u-del1", delImg1, old)
				del1.Metadata.DeleteTime = timestamppb.New(old)
				h.ctrl.AddTemplate(del1)
				delImg2, delName2 := tg5ImageAndName(bt, 99)
				del2 := makeTG5Ready(bt, h.ctrl, tg8Atespace, delName2, "u-del2", delImg2, old)
				del2.Metadata.DeleteTime = timestamppb.New(old)
				h.ctrl.AddTemplate(del2)

				var tagCalls atomic.Int32
				h.wrap.onListTags = func(context.Context, *ateapipb.ListTagsRequest) (*ateapipb.ListTagsResponse, error, bool) {
					if tagCalls.Add(1) == 2 {
						return nil, status.Error(tc.code, "fail"), true
					}
					return nil, nil, false
				}
				d, err := h.srv.SweepTemplates(context.Background())
				if err == nil || d != 2 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (2 deleting templates, err)", d, err)
				}
				if h.wrap.listTags != 2 || h.wrap.listActors != 1 {
					bt.Errorf("listTags=%d listActors=%d, want 2/1", h.wrap.listTags, h.wrap.listActors)
				}
				if h.sweepFailedCount(bt, tc.step) != 1 {
					bt.Errorf("sweep_failed{%s} = %v, want 1", tc.step, h.sweepFailedCount(bt, tc.step))
				}
				if h.ctrl.Template(tg8Atespace, delName1) != nil || h.ctrl.Template(tg8Atespace, delName2) != nil {
					bt.Error("expected delete_time templates to finish despite second ListTags failure")
				}
				usedCM := h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, usedName))
				if usedCM == nil || usedCM.Data["gc"] != "" || !parseTG4Time(bt, usedCM.Data["last_used"]).Equal(now) {
					bt.Fatalf("in-use record = %+v, want unmarked with refreshed last_used=%s", usedCM, now)
				}
				for _, name := range unusedNames {
					if h.ctrl.Template(tg8Atespace, name) == nil {
						bt.Fatalf("live template %s deleted on second ListTags failure", name)
					}
					cm := h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, name))
					if cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(old) {
						bt.Fatalf("%s record = %+v, want unmarked with unchanged last_used=%s", name, cm, old)
					}
				}
			})
		})

		t.Run("list_actors_per_atespace_"+tc.step, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				old := time.Now().Add(-2 * time.Hour)
				h.seedReady(bt, "space-a", tg8Derived, "u-a", tg8RootfsImage, old)
				h.seedReady(bt, "space-b", tg8Derived, "u-b", tg8RootfsImage, old)
				delImg, delName := tg5ImageAndName(bt, 1)
				delA := makeTG5Ready(bt, h.ctrl, "space-a", delName, "u-a-del", delImg, old)
				delA.Metadata.DeleteTime = timestamppb.New(old)
				h.ctrl.AddTemplate(delA)

				h.wrap.onListActors = func(_ context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
					if req.GetAtespace() == "space-a" {
						return nil, status.Error(tc.code, "fail"), true
					}
					return nil, nil, false
				}
				d, err := h.srv.SweepTemplates(context.Background())
				if err == nil || d != 2 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (2, err)", d, err)
				}
				if h.sweepFailedCount(bt, tc.step) != 1 {
					bt.Errorf("sweep_failed{%s} = %v, want 1", tc.step, h.sweepFailedCount(bt, tc.step))
				}
				if h.ctrl.Template("space-a", tg8Derived) == nil {
					bt.Fatal("space-a live template was deleted")
				}
				cmA := h.maps.getRaw(envstore.TemplateObjectName("space-a", tg8Derived))
				if cmA == nil || cmA.Data["gc"] != "" || !parseTG4Time(bt, cmA.Data["last_used"]).Equal(old) {
					bt.Fatalf("space-a record = %+v, want cleared without bumping last_used", cmA)
				}
				if h.ctrl.Template("space-b", tg8Derived) != nil || h.ctrl.Template("space-a", delName) != nil {
					bt.Fatal("expected space-b live and space-a deleting templates deleted")
				}
			})
		})
	}

	t.Run("incomplete_template_metadata", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			old := time.Now().Add(-2 * time.Hour)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
			delImg, delName := tg5ImageAndName(bt, 1)
			delTmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, delName, "u-del", delImg, old)
			delTmpl.Metadata.DeleteTime = timestamppb.New(old)
			h.ctrl.AddTemplate(delTmpl)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, "orphan-0123456789ab", "u-o", old, "", time.Time{}, 0))
			synctest.Wait()

			h.wrap.onListTemplates = func(ctx context.Context, req *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool) {
				resp, err := h.wrap.ControlClient.ListActorTemplates(ctx, req)
				if err != nil {
					return nil, err, true
				}
				resp.ActorTemplates = append(resp.ActorTemplates, &ateapipb.ActorTemplate{
					Metadata: &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: "missing-uid"},
				})
				return resp, nil, true
			}
			d, err := h.srv.SweepTemplates(context.Background())
			if err == nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
			}
			if h.sweepFailedCount(bt, telemetry.TemplateGCStepList) != 1 {
				bt.Errorf("sweep_failed{list} = %v, want 1", h.sweepFailedCount(bt, telemetry.TemplateGCStepList))
			}
			if h.ctrl.Template(tg8Atespace, tg8Derived) == nil ||
				h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, "orphan-0123456789ab")) == nil {
				bt.Fatal("expected template and orphan kept")
			}
			if cm := h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, delName)); cm == nil || cm.Data["uid"] != "u-del" {
				bt.Fatalf("expected deleting template adopted on incomplete list, got %+v", cm)
			}
		})
	})

	t.Run("ambiguous_template_uids", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			old := time.Now().Add(-2 * time.Hour)
			// Failed record on u1, idle record on u1, and untracked template on u1.
			h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", old, envstore.TemplateGCFailed, old, 5))
			idleImg, idleName := tg5ImageAndName(bt, 1)
			h.seedReady(bt, tg8Atespace, idleName, "u1", idleImg, old)
			newImg, newName := tg5ImageAndName(bt, 2)
			h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, newName, "u1", newImg, old))
			orphanName := "orphan-0123456789ab"
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, orphanName, "u-o", old, "", time.Time{}, 0))
			synctest.Wait()

			h.wrap.onListTemplates = func(ctx context.Context, req *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool) {
				resp, err := h.wrap.ControlClient.ListActorTemplates(ctx, req)
				if err != nil {
					return nil, err, true
				}
				resp.ActorTemplates = append(resp.ActorTemplates,
					makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u2", tg8RootfsImage, old),
					makeTG5Ready(bt, h.ctrl, tg8Atespace, idleName, "u2", idleImg, old),
					makeTG5Ready(bt, h.ctrl, tg8Atespace, newName, "u2", newImg, old),
				)
				return resp, nil, true
			}

			d, err := h.srv.SweepTemplates(context.Background())
			if err == nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
			}
			if a, od, err := h.srv.SweepTemplateRecords(context.Background()); err == nil || a != 0 || od != 0 {
				bt.Fatalf("SweepTemplateRecords = (%d, %d, %v), want (0, 0, err)", a, od, err)
			}
			if h.ctrl.Template(tg8Atespace, idleName) == nil {
				bt.Fatal("ambiguous idle template was deleted")
			}
			if cm := h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, newName)); cm != nil {
				bt.Fatalf("ambiguous untracked template was adopted: %+v", cm.Data)
			}
			if cm := h.maps.getRaw(tg4RecordName); cm == nil || cm.Data["uid"] != "u1" || cm.Data["gc"] != envstore.TemplateGCFailed {
				bt.Fatalf("u1 gc=failed record = %+v, want kept", cm)
			}
			if h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, orphanName)) == nil {
				bt.Fatal("orphan record deleted despite ambiguous template list")
			}
		})
	})
}

// TestTG29MarkConflictSkipsDelete checks TG-29: a conflict on step 3's mark
// Update (or Create for a deleting template without a record) deletes nothing.
func TestTG29MarkConflictSkipsDelete(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		now := time.Now()
		old := now.Add(-2 * time.Hour)
		h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
		delImg, delName := tg5ImageAndName(bt, 1)
		delTmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, delName, "u-del", delImg, old)
		delTmpl.Metadata.DeleteTime = timestamppb.New(old)
		h.ctrl.AddTemplate(delTmpl)
		delRec := envstore.TemplateObjectName(tg8Atespace, delName)

		h.maps.mu.Lock()
		h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if cm.Name == tg4RecordName {
				// Simulate a concurrent use refreshing last_used before step 3.
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
			}
			return nil, nil, false
		}
		h.maps.onCreate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if cm.Name == delRec {
				// Simulate another sweep winning the Create.
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, delName, "u-del", time.Now(), envstore.TemplateGCDeleting, time.Now(), 0))
			}
			return nil, nil, false
		}
		h.maps.mu.Unlock()

		d, err := h.srv.SweepTemplates(context.Background())
		if err != nil || d != 0 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
		}
		if len(h.wrap.deleteSnapshot()) != 0 || h.wrap.listTags != 0 || h.wrap.listActors != 0 {
			bt.Fatalf("unexpected calls after mark conflicts: ops=%v", h.wrap.opSnapshot())
		}
		if h.sweepFailedCount(bt, telemetry.TemplateGCStepStore) != 0 {
			bt.Errorf("sweep_failed{store} = %v, want 0", h.sweepFailedCount(bt, telemetry.TemplateGCStepStore))
		}
	})
}

// TestTG31AbortedOnRecreatedTemplateClearsMark checks TG-31: Aborted on a
// template with another uid clears the mark and refreshes the record; same uid
// keeps the mark; NotFound deletes the record; read error clears and counts.
func TestTG31AbortedOnRecreatedTemplateClearsMark(t *testing.T) {
	t.Run("other_uid_clears_and_refreshes", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			old := now.Add(-2 * time.Hour)
			h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old))
			cm := makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", old, "", time.Time{}, 3)
			cm.Data["delete_failure_time"] = now.Add(-time.Minute).UTC().Format(time.RFC3339Nano)
			h.maps.putRaw(cm)
			synctest.Wait()

			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				// Replace template with u2 so fakecontrol rejects uid=u1 with Aborted.
				h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u2", tg8RootfsImage, time.Now()))
				return nil, nil, false
			}
			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if got := h.ctrl.Template(tg8Atespace, tg8Derived); got == nil || got.Metadata.Uid != "u2" {
				bt.Fatalf("template = %+v, want u2 kept", got)
			}
			rec := h.maps.getRaw(tg4RecordName)
			if rec == nil || rec.Data["uid"] != "u2" || rec.Data["gc"] != "" || rec.Data["gc_time"] != "" ||
				rec.Data["delete_failures"] != "" || rec.Data["delete_failure_time"] != "" ||
				!parseTG4Time(bt, rec.Data["last_used"]).Equal(now) {
				bt.Fatalf("record = %+v, want refreshed u2 at %s with no failures", rec, now)
			}
		})
	})

	t.Run("same_uid_keeps_mark", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))
			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.Aborted, "lease held"), true
			}
			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			rec := h.maps.getRaw(tg4RecordName)
			if rec == nil || rec.Data["gc"] != envstore.TemplateGCDeleting || rec.Data["delete_failures"] != "" {
				bt.Fatalf("record = %+v, want gc=deleting with no failure count", rec)
			}
			if h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete) != 0 {
				bt.Errorf("sweep_failed{delete} = %v, want 0", h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete))
			}
		})
	})

	t.Run("not_found_after_aborted_deletes_record", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour))
			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.Aborted, "lease held"), true
			}
			h.wrap.onGetTemplate = func(context.Context, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.NotFound, "gone"), true
			}
			d, err := h.srv.SweepTemplates(context.Background())
			if err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if h.maps.getRaw(tg4RecordName) != nil {
				bt.Fatal("expected record deleted when template is gone after Aborted")
			}
			if h.deletedCount(bt, tg8Atespace, "idle", "false") != 0 {
				bt.Error("expected deleted_total = 0")
			}
		})
	})

	t.Run("read_error_after_aborted_clears_and_counts", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			old := time.Now().Add(-2 * time.Hour)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.Aborted, "lease held"), true
			}
			h.wrap.onGetTemplate = func(context.Context, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.Unavailable, "down"), true
			}
			d, err := h.srv.SweepTemplates(context.Background())
			if err == nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
			}
			rec := h.maps.getRaw(tg4RecordName)
			if rec == nil || rec.Data["gc"] != "" || !parseTG4Time(bt, rec.Data["last_used"]).Equal(old) {
				bt.Fatalf("record = %+v, want cleared keeping last_used", rec)
			}
			if h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete) != 1 {
				bt.Errorf("sweep_failed{delete} = %v, want 1", h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete))
			}
		})
	})
}

// TestTG32DryRunDeletesNothing checks TG-32: under --template-gc-dry-run, the
// sweep deletes no template and no record (including orphans), releases the
// lock before clearing each mark, logs each would-be delete, and counts
// dry_run="true".
func TestTG32DryRunDeletesNothing(t *testing.T) {
	logs := captureTG5Logs(t)
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		h.srv.TemplateGCDryRun = true
		old := time.Now().Add(-2 * time.Hour)

		h.seedReady(bt, tg8Atespace, tg8Derived, "u-idle", tg8RootfsImage, old)
		fImg, fName := tg5ImageAndName(bt, 1)
		fTmpl := makeTG5Derived(bt, h.ctrl, tg8Atespace, fName, "u-failed", fImg, old)
		fTmpl.Status = &ateapipb.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "boom"},
		}
		h.ctrl.AddTemplate(fTmpl)
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, fName, "u-failed", old, "", time.Time{}, 0))

		sImg, sName := tg5ImageAndName(bt, 2)
		h.ctrl.AddTemplate(makeTG5Derived(bt, h.ctrl, tg8Atespace, sName, "u-stuck", sImg, old))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, sName, "u-stuck", old, "", time.Time{}, 0))

		dImg, dName := tg5ImageAndName(bt, 3)
		dTmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, dName, "u-del", dImg, old)
		dTmpl.Metadata.DeleteTime = timestamppb.New(old)
		h.ctrl.AddTemplate(dTmpl)
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, dName, "u-del", old, "", time.Time{}, 0))

		mImg, mName := tg5ImageAndName(bt, 4)
		mTmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, mName, "u-del-missing", mImg, old)
		mTmpl.Metadata.DeleteTime = timestamppb.New(old)
		h.ctrl.AddTemplate(mTmpl)

		orphanRec := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, "orphan-0123456789ab", "u-orphan", old, "", time.Time{}, 0))
		synctest.Wait()
		h.maps.reset()

		lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
		var checkedUnlock bool
		h.maps.mu.Lock()
		h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if cm.Name == tg4RecordName && cm.Data["gc"] == "" {
				checkedUnlock = true
				if !lock.mu.TryLock() {
					bt.Error("template lock was still held while clearing mark in dry run")
				} else {
					lock.mu.Unlock()
				}
			}
			return nil, nil, false
		}
		h.maps.mu.Unlock()

		d, err := h.srv.SweepTemplates(context.Background())
		if err != nil || d != 0 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
		}
		if !checkedUnlock {
			bt.Fatal("expected mark-clear update for idle template")
		}
		if len(h.wrap.deleteSnapshot()) != 0 {
			bt.Fatalf("dry run called DeleteActorTemplate: %+v", h.wrap.deleteSnapshot())
		}
		for _, w := range h.maps.writes() {
			if w.verb == "delete" {
				bt.Fatalf("dry run deleted record: %+v", w)
			}
		}
		for _, name := range []string{tg8Derived, fName, sName, dName} {
			if h.ctrl.Template(tg8Atespace, name) == nil {
				bt.Errorf("template %s deleted in dry run", name)
			}
			cm := h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, name))
			if cm == nil || cm.Data["gc"] != "" || !parseTG4Time(bt, cm.Data["last_used"]).Equal(old) {
				bt.Errorf("%s record = %+v, want cleared keeping last_used=%s", name, cm, old)
			}
		}
		if h.ctrl.Template(tg8Atespace, mName) == nil {
			bt.Errorf("missing-record deleting template %s deleted in dry run", mName)
		}
		if cm := h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, mName)); cm == nil ||
			cm.Data["uid"] != "u-del-missing" || cm.Data["gc"] != "" {
			bt.Errorf("missing-record deleting template record = %+v, want created and cleared", cm)
		}
		if h.maps.getRaw(orphanRec.Name) == nil {
			bt.Fatal("orphan record deleted in dry run")
		}
		if _, od, err := h.srv.SweepTemplateRecords(context.Background()); err != nil || od != 0 {
			bt.Fatalf("SweepTemplateRecords in dry run = (%d, %v), want (0, nil)", od, err)
		}
		if got := h.deletedCount(bt, tg8Atespace, "idle", "true"); got != 3 {
			bt.Errorf("deleted{idle,true} = %v, want 3 (idle + 2 deleting)", got)
		}
		if got := h.deletedCount(bt, tg8Atespace, "failed", "true"); got != 1 {
			bt.Errorf("deleted{failed,true} = %v, want 1", got)
		}
		if got := h.deletedCount(bt, tg8Atespace, "stuck", "true"); got != 1 {
			bt.Errorf("deleted{stuck,true} = %v, want 1", got)
		}
		if got := h.deletedCount(bt, tg8Atespace, "idle", "false"); got != 0 {
			bt.Errorf("deleted{idle,false} = %v, want 0", got)
		}
	})
	if n := strings.Count(logs.String(), "template GC: would delete derived template (dry run)"); n != 5 {
		t.Errorf("dry-run log lines = %d, want 5:\n%s", n, logs.String())
	}

	t.Run("clear_mark_conflict_skips_log_and_count", func(t *testing.T) {
		subLogs := captureTG5Logs(t)
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			h.srv.TemplateGCDryRun = true
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, time.Now().Add(-2*time.Hour))
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == tg4RecordName && cm.Data["gc"] == "" {
					return nil, apierrors.NewConflict(tg4CMGR, tg4RecordName, errors.New("raced")), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if got := h.deletedCount(bt, tg8Atespace, "idle", "true"); got != 0 {
				bt.Errorf("deleted{idle,true} = %v, want 0 on clear conflict", got)
			}
		})
		if strings.Contains(subLogs.String(), "would delete derived template (dry run)") {
			t.Errorf("unexpected dry-run log on clear conflict:\n%s", subLogs.String())
		}
	})
}

// TestTG33SweepDeletesFailedTemplateAndGoldenActor checks TG-33: a failed
// derived template older than default F (1h) is deleted with its golden actor
// and golden tag via DeleteActorTemplate (no direct DeleteActor), counted with
// reason="failed".
func TestTG33SweepDeletesFailedTemplateAndGoldenActor(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		h.srv.TemplateGCIdle = 24 * time.Hour
		h.srv.TemplateGCFailedIdle = 0 // default 1h
		now := time.Now()
		old := now.Add(-time.Hour - time.Nanosecond)
		tmpl := makeTG5Derived(bt, h.ctrl, tg8Atespace, tg8Derived, "u-fail", tg8RootfsImage, old)
		tmpl.Status = &ateapipb.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "MANIFEST_UNKNOWN"},
		}
		h.ctrl.AddTemplate(tmpl)
		h.addActor(bt, tg8Atespace, "u-fail", tg8Atespace, tg8Derived, ateapipb.ActorState_ACTOR_STATE_CRASHED)
		h.ctrl.AddTag(makeTG5Tag(tg8Atespace, "u-fail", "u-fail"))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u-fail", old, "", time.Time{}, 0))
		synctest.Wait()

		d, err := h.srv.SweepTemplates(context.Background())
		if err != nil || d != 1 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
		}
		if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.ctrl.ActorCount() != 0 || len(h.ctrl.TagNames()) != 0 {
			bt.Fatalf("leftovers: tmpl=%v actors=%v tags=%v",
				h.ctrl.Template(tg8Atespace, tg8Derived), h.ctrl.ActorNames(), h.ctrl.TagNames())
		}
		if len(h.wrap.deleteActors) != 0 {
			bt.Errorf("unexpected direct DeleteActor calls: %v", h.wrap.deleteActors)
		}
		if got := h.deletedCount(bt, tg8Atespace, "failed", "false"); got != 1 {
			bt.Errorf("deleted{failed,false} = %v, want 1", got)
		}
	})
}

// TestTG33NextCreateRecreatesTemplate checks TG-33: after the sweep deletes a
// failed template, the next CreateEnvironment creates a new template uid and
// succeeds.
func TestTG33NextCreateRecreatesTemplate(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		h.srv.TemplateGCIdle = 24 * time.Hour
		old := time.Now().Add(-2 * time.Hour)
		tmpl := makeTG5Derived(bt, h.ctrl, tg8Atespace, tg8Derived, "u-fail", tg8RootfsImage, old)
		tmpl.Status = &ateapipb.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "MANIFEST_UNKNOWN"},
		}
		h.ctrl.AddTemplate(tmpl)
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u-fail", old, "", time.Time{}, 0))
		synctest.Wait()

		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
		}
		synctest.Wait()
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-new", RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatalf("CreateEnvironment: %v", err)
		}
		got := h.ctrl.Template(tg8Atespace, tg8Derived)
		if got == nil || got.Metadata.Uid == "" || got.Metadata.Uid == "u-fail" {
			bt.Fatalf("recreated template = %+v, want new uid", got)
		}
		if cm := h.maps.getRaw(tg4RecordName); cm == nil || cm.Data["uid"] != got.Metadata.Uid {
			bt.Fatalf("record = %+v, want uid=%s", cm, got.Metadata.Uid)
		}
	})
}

// TestTG34SweepDeletesStuckBake checks TG-34: a template still baking with both
// create_time and effective last use older than F is deleted with its golden
// actor and counted with reason="stuck".
func TestTG34SweepDeletesStuckBake(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		h.srv.TemplateGCIdle = 24 * time.Hour
		h.srv.TemplateGCFailedIdle = 30 * time.Minute
		old := time.Now().Add(-30*time.Minute - time.Nanosecond)
		h.ctrl.AddTemplate(makeTG5Derived(bt, h.ctrl, tg8Atespace, tg8Derived, "u-stuck", tg8RootfsImage, old))
		h.addActor(bt, tg8Atespace, "u-stuck", tg8Atespace, tg8Derived, ateapipb.ActorState_ACTOR_STATE_RESUMING)
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u-stuck", old, "", time.Time{}, 0))
		synctest.Wait()

		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
		}
		if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.ctrl.ActorCount() != 0 {
			bt.Fatalf("expected stuck template and golden actor removed, actors=%v", h.ctrl.ActorNames())
		}
		if got := h.deletedCount(bt, tg8Atespace, "stuck", "false"); got != 1 {
			bt.Errorf("deleted{stuck,false} = %v, want 1", got)
		}
	})
}

// TestTG34SweepKeepsYoungBake checks TG-34: a still-baking template stays when
// create_time or effective last use is within F (including exact F, D < F, and
// nil/invalid create_time), and GOLDEN_SNAPSHOT_MODE_DISABLED is never treated
// as stuck.
func TestTG34SweepKeepsYoungBake(t *testing.T) {
	for _, tc := range []struct {
		name      string
		idle      time.Duration
		failed    time.Duration
		createAgo time.Duration
		usedAgo   time.Duration
		nilCT     bool
		invalidCT bool
		disabled  bool
		errMsg    string
	}{
		{name: "young_create_old_use", idle: 24 * time.Hour, failed: time.Hour, createAgo: 30 * time.Minute, usedAgo: 2 * time.Hour},
		{name: "old_create_young_use", idle: 24 * time.Hour, failed: time.Hour, createAgo: 2 * time.Hour, usedAgo: 30 * time.Minute},
		{name: "exact_f_create", idle: 24 * time.Hour, failed: time.Hour, createAgo: time.Hour, usedAgo: 2 * time.Hour},
		{name: "exact_f_use", idle: 24 * time.Hour, failed: time.Hour, createAgo: 2 * time.Hour, usedAgo: time.Hour},
		{name: "idle_shorter_than_failed", idle: time.Hour, failed: 24 * time.Hour, createAgo: 2 * time.Hour, usedAgo: 2 * time.Hour},
		{name: "failed_idle_longer_than_idle", idle: time.Hour, failed: 24 * time.Hour, createAgo: 2 * time.Hour, usedAgo: 2 * time.Hour, errMsg: "boom"},
		{name: "nil_create_time", idle: time.Hour, failed: time.Hour, usedAgo: 2 * time.Hour, nilCT: true},
		{name: "invalid_create_time", idle: time.Hour, failed: time.Hour, usedAgo: 2 * time.Hour, invalidCT: true},
		{name: "golden_disabled_past_f_under_d", idle: 24 * time.Hour, failed: time.Hour, createAgo: 2 * time.Hour, usedAgo: 2 * time.Hour, disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				h.srv.TemplateGCIdle = tc.idle
				h.srv.TemplateGCFailedIdle = tc.failed
				now := time.Now()
				var ct time.Time
				if !tc.nilCT && !tc.invalidCT {
					ct = now.Add(-tc.createAgo)
				}
				tmpl := makeTG5Derived(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, ct)
				if tc.invalidCT {
					tmpl.Metadata.CreateTime = &timestamppb.Timestamp{Nanos: -1}
				}
				if tc.disabled {
					tmpl.SnapshotConfig.GoldenSnapshotConfig = &ateapipb.GoldenSnapshotConfig{
						Mode: ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
					}
				}
				if tc.errMsg != "" {
					tmpl.Status = &ateapipb.ActorTemplateStatus{
						GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: tc.errMsg},
					}
				}
				h.ctrl.AddTemplate(tmpl)
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-tc.usedAgo), "", time.Time{}, 0))
				synctest.Wait()

				if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
				}
				if h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
					bt.Fatal("template was deleted")
				}
			})
		})
	}
}

// TestTG35SweepStopsAfterFiveRefusals checks TG-35: FailedPrecondition counts
// in delete_failures (with or without delete_time), failures < 15 s apart count
// once and still clear the mark, the 5th marks gc=failed with one log line and
// one metric sample, and a conflict on the 5th update neither logs nor counts.
func TestTG35SweepStopsAfterFiveRefusals(t *testing.T) {
	for _, setDeleteTime := range []bool{false, true} {
		t.Run(fmt.Sprintf("delete_time=%v", setDeleteTime), func(t *testing.T) {
			logs := captureTG5Logs(t)
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				old := time.Now().Add(-2 * time.Hour)
				h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
				h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if setDeleteTime {
						markTG8Deleting(h.ctrl)
					}
					return nil, status.Error(codes.FailedPrecondition, "golden actor cannot be deleted"), true
				}

				// Try 1.
				if d, err := h.srv.SweepTemplates(context.Background()); err == nil || d != 0 {
					bt.Fatalf("try 1 = (%d, %v), want (0, err)", d, err)
				}
				synctest.Wait()
				firstFail := time.Now()

				// 15s - 1ns later: deduplicated, still clears gc=deleting.
				time.Sleep(15*time.Second - time.Nanosecond)
				if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
					bt.Fatalf("dedup sweep = (%d, %v), want (0, nil)", d, err)
				}
				synctest.Wait()
				cm := h.maps.getRaw(tg4RecordName)
				if cm.Data["delete_failures"] != "1" || cm.Data["gc"] != "" ||
					!parseTG4Time(bt, cm.Data["delete_failure_time"]).Equal(firstFail) {
					bt.Fatalf("after dedup record = %+v, want failures=1 unmarked failAt=%s", cm.Data, firstFail)
				}

				// Exact 15s after try 1 counts as try 2; then tries 3 and 4.
				time.Sleep(time.Nanosecond)
				for want := 2; want <= 4; want++ {
					if want > 2 {
						time.Sleep(15 * time.Second)
					}
					if d, err := h.srv.SweepTemplates(context.Background()); err == nil || d != 0 {
						bt.Fatalf("try %d = (%d, %v), want (0, err)", want, d, err)
					}
					synctest.Wait()
					if got := h.maps.getRaw(tg4RecordName).Data["delete_failures"]; got != fmt.Sprint(want) {
						bt.Fatalf("try %d delete_failures = %q, want %d", want, got, want)
					}
				}

				// Try 5 marks gc=failed and stops.
				time.Sleep(15 * time.Second)
				fifthAt := time.Now()
				if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
					bt.Fatalf("try 5 = (%d, %v), want (0, nil)", d, err)
				}
				synctest.Wait()
				cm = h.maps.getRaw(tg4RecordName)
				if cm.Data["gc"] != envstore.TemplateGCFailed || cm.Data["delete_failures"] != "5" ||
					!parseTG4Time(bt, cm.Data["gc_time"]).Equal(fifthAt) {
					bt.Fatalf("after try 5 record = %+v, want gc=failed at %s", cm.Data, fifthAt)
				}
				if got := h.deleteFailedCount(bt, tg8Atespace); got != 1 {
					bt.Fatalf("delete_failed_total = %v, want 1", got)
				}
				callsAt5 := len(h.wrap.deleteSnapshot())

				// Later sweeps do nothing.
				time.Sleep(time.Minute)
				if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
					bt.Fatalf("sweep after failed = (%d, %v), want (0, nil)", d, err)
				}
				if len(h.wrap.deleteSnapshot()) != callsAt5 || h.deleteFailedCount(bt, tg8Atespace) != 1 {
					bt.Fatal("sweep retried or re-counted after gc=failed")
				}

				// CreateEnvironment returns FailedPrecondition immediately (TG-45).
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-blocked", RootfsImage: tg8RootfsImage,
				})
				assertTG4FailedErr(bt, err)
			})
			out := logs.String()
			if n := strings.Count(out, "template GC: stopping deletes for derived template after repeated failures"); n != 1 {
				t.Errorf("stop log lines = %d, want 1:\n%s", n, out)
			}
		})
	}

	t.Run("conflict_on_fifth_update_does_not_log_or_count", func(t *testing.T) {
		logs := captureTG5Logs(t)
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			now := time.Now()
			old := now.Add(-2 * time.Hour)
			h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old))
			cm := makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", old, "", time.Time{}, 4)
			cm.Data["delete_failure_time"] = now.Add(-time.Minute).UTC().Format(time.RFC3339Nano)
			h.maps.putRaw(cm)
			synctest.Wait()

			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.FailedPrecondition, "refused"), true
			}
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == tg4RecordName && cm.Data["gc"] == envstore.TemplateGCFailed {
					return nil, apierrors.NewConflict(tg4CMGR, tg4RecordName, errors.New("raced")), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if got := h.deleteFailedCount(bt, tg8Atespace); got != 0 {
				bt.Errorf("delete_failed_total = %v, want 0", got)
			}
		})
		if strings.Contains(logs.String(), "stopping deletes for derived template") {
			t.Errorf("unexpected stop log on conflict:\n%s", logs.String())
		}
	})
}

// TestTG35SweepCountsDeleteTimeoutsTowardFailed checks TG-35: 60 s
// DeleteActorTemplate timeouts (and server-side DeadlineExceeded just before
// 60 s) increment delete_failures and sweep_failed_total{step="delete"},
// deduplicate within 15 s of FailedPrecondition, and mark gc=failed at 5.
func TestTG35SweepCountsDeleteTimeoutsTowardFailed(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		old := time.Now().Add(-2 * time.Hour)
		h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)

		call := 0
		h.wrap.onDeleteTmpl = func(ctx context.Context, _ *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			call++
			markTG8Deleting(h.ctrl)
			switch call {
			case 2:
				// Immediate FailedPrecondition 5s after timeout 1: deduplicated.
				return nil, status.Error(codes.FailedPrecondition, "refused"), true
			case 6:
				// Server-side grpc-timeout slightly ahead of the 60s client timer.
				_ = sleepCtx(ctx, 59*time.Second)
				return nil, status.Error(codes.DeadlineExceeded, "server deadline"), true
			default:
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
		}

		// Call 1: 60s timeout -> failure 1.
		if d, err := h.srv.SweepTemplates(context.Background()); err == nil || d != 0 {
			bt.Fatalf("call 1 = (%d, %v), want (0, err)", d, err)
		}
		synctest.Wait()
		// Call 2: 5s later FailedPrecondition -> deduplicated (stays 1).
		time.Sleep(5 * time.Second)
		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
			bt.Fatalf("call 2 = (%d, %v), want (0, nil)", d, err)
		}
		synctest.Wait()
		if got := h.maps.getRaw(tg4RecordName).Data["delete_failures"]; got != "1" {
			bt.Fatalf("after mixed dedup delete_failures = %q, want 1", got)
		}
		// Calls 3, 4, 5 (60s each -> failures 2, 3, 4) and call 6 (59s -> failure 5).
		for want := 2; want <= 5; want++ {
			d, err := h.srv.SweepTemplates(context.Background())
			if want < 5 && (err == nil || d != 0) {
				bt.Fatalf("failure %d = (%d, %v), want (0, err)", want, d, err)
			}
			if want == 5 && (err != nil || d != 0) {
				bt.Fatalf("failure 5 = (%d, %v), want (0, nil)", d, err)
			}
			synctest.Wait()
		}
		cm := h.maps.getRaw(tg4RecordName)
		if cm.Data["gc"] != envstore.TemplateGCFailed || cm.Data["delete_failures"] != "5" {
			bt.Fatalf("record = %+v, want gc=failed with 5 failures", cm.Data)
		}
		if got := h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete); got != 5 {
			bt.Errorf("sweep_failed{delete} = %v, want 5", got)
		}
		if got := h.deleteFailedCount(bt, tg8Atespace); got != 1 {
			bt.Errorf("delete_failed_total = %v, want 1", got)
		}
	})
}

// TestTG35SweepClearsMarkBeforeFiveRefusals checks TG-35: tries 1 to 4 clear
// gc=deleting while keeping delete_failures and delete_failure_time, and the
// next sweep picks up the template again via delete_time and succeeds.
func TestTG35SweepClearsMarkBeforeFiveRefusals(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		now := time.Now()
		// Young last_used with delete_time set proves retry is via delete_time.
		tmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now)
		tmpl.Metadata.DeleteTime = timestamppb.New(now)
		h.ctrl.AddTemplate(tmpl)
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
		synctest.Wait()

		tries := 0
		h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			tries++
			if tries <= 4 {
				return nil, status.Error(codes.FailedPrecondition, "busy"), true
			}
			return nil, nil, false
		}
		for i := 1; i <= 4; i++ {
			if i > 1 {
				time.Sleep(15 * time.Second)
			}
			at := time.Now()
			if d, err := h.srv.SweepTemplates(context.Background()); err == nil || d != 0 {
				bt.Fatalf("try %d = (%d, %v), want (0, err)", i, d, err)
			}
			synctest.Wait()
			cm := h.maps.getRaw(tg4RecordName)
			if cm.Data["gc"] != "" || cm.Data["gc_time"] != "" ||
				cm.Data["delete_failures"] != fmt.Sprint(i) ||
				!parseTG4Time(bt, cm.Data["delete_failure_time"]).Equal(at) {
				bt.Fatalf("try %d record = %+v, want unmarked failures=%d at %s", i, cm.Data, i, at)
			}
		}
		time.Sleep(15 * time.Second)
		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
			bt.Fatalf("try 5 = (%d, %v), want (1, nil)", d, err)
		}
		if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.maps.getRaw(tg4RecordName) != nil {
			bt.Fatal("expected template and record deleted on try 5")
		}
	})
}

// TestTG35OtherFailuresDoNotCount checks TG-35: other non-terminal failures
// clear gc=deleting without counting delete_failures, and parent cancellation
// or an earlier/equal parent deadline counts neither delete_failures nor
// sweep_failed_total.
func TestTG35OtherFailuresDoNotCount(t *testing.T) {
	for _, tc := range []struct {
		code codes.Code
		step string
	}{
		{codes.Unavailable, telemetry.TemplateGCStepDelete},
		{codes.Internal, telemetry.TemplateGCStepDelete},
		{codes.ResourceExhausted, telemetry.TemplateGCStepDelete},
		{codes.PermissionDenied, telemetry.TemplateGCStepPermission},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				now := time.Now()
				old := now.Add(-2 * time.Hour)
				failAt := now.Add(-time.Minute)
				h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old))
				cm := makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", old, "", time.Time{}, 2)
				cm.Data["delete_failure_time"] = failAt.UTC().Format(time.RFC3339Nano)
				h.maps.putRaw(cm)
				synctest.Wait()

				h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					return nil, status.Error(tc.code, "err"), true
				}
				if d, err := h.srv.SweepTemplates(context.Background()); err == nil || d != 0 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
				}
				got := h.maps.getRaw(tg4RecordName)
				if got.Data["gc"] != "" || got.Data["delete_failures"] != "2" ||
					!parseTG4Time(bt, got.Data["last_used"]).Equal(old) ||
					!parseTG4Time(bt, got.Data["delete_failure_time"]).Equal(failAt) {
					bt.Fatalf("record = %+v, want cleared keeping failures=2 failAt=%s", got.Data, failAt)
				}
				if h.sweepFailedCount(bt, tc.step) != 1 {
					bt.Errorf("sweep_failed{%s} = %v, want 1", tc.step, h.sweepFailedCount(bt, tc.step))
				}
			})
		})
	}

	for _, tc := range []struct {
		name    string
		timeout time.Duration
		cancel  bool
	}{
		{name: "parent_canceled", cancel: true},
		{name: "parent_deadline_earlier", timeout: 10 * time.Second},
		{name: "parent_deadline_equal", timeout: 60 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, time.Now().Add(-2*time.Hour))
				var ctx context.Context
				var cancel context.CancelFunc
				if tc.cancel {
					ctx, cancel = context.WithCancel(context.Background())
				} else {
					ctx, cancel = context.WithTimeout(context.Background(), tc.timeout)
				}
				defer cancel()
				h.wrap.onDeleteTmpl = func(delCtx context.Context, _ *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if tc.cancel {
						cancel()
					}
					<-delCtx.Done()
					return nil, status.FromContextError(delCtx.Err()).Err(), true
				}
				if d, err := h.srv.SweepTemplates(ctx); err == nil || d != 0 {
					bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
				}
				got := h.maps.getRaw(tg4RecordName)
				if got.Data["delete_failures"] != "" || got.Data["gc"] != envstore.TemplateGCDeleting {
					bt.Fatalf("record = %+v, want uncounted mark left to go stale", got.Data)
				}
				if h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete) != 0 ||
					h.sweepFailedCount(bt, telemetry.TemplateGCStepStore) != 0 {
					bt.Errorf("unexpected sweep_failed counts: delete=%v store=%v",
						h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete),
						h.sweepFailedCount(bt, telemetry.TemplateGCStepStore))
				}
			})
		})
	}

	t.Run("server_deadline_under_shorter_parent_deadline", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			old := time.Now().Add(-2 * time.Hour)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
			ctx, cancel := context.WithTimeout(bt.Context(), 30*time.Second)
			defer cancel()
			h.wrap.onDeleteTmpl = func(delCtx context.Context, _ *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				_ = sleepCtx(delCtx, 5*time.Second)
				return nil, status.Error(codes.DeadlineExceeded, "server deadline"), true
			}
			if d, err := h.srv.SweepTemplates(ctx); err == nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
			}
			got := h.maps.getRaw(tg4RecordName)
			if got.Data["delete_failures"] != "" || got.Data["gc"] != "" || !parseTG4Time(bt, got.Data["last_used"]).Equal(old) {
				bt.Fatalf("record = %+v, want uncounted and cleared keeping last_used=%s", got.Data, old)
			}
			if h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete) != 0 ||
				h.sweepFailedCount(bt, telemetry.TemplateGCStepStore) != 0 {
				bt.Errorf("unexpected sweep_failed counts: delete=%v store=%v",
					h.sweepFailedCount(bt, telemetry.TemplateGCStepDelete),
					h.sweepFailedCount(bt, telemetry.TemplateGCStepStore))
			}
		})
	})
}

func TestTemplateRecordLastDeleteFailureOnUse(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		now := time.Now()
		failAt := now.Add(-5 * time.Second)
		h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-time.Hour)))
		cm := makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-30*time.Minute), "", time.Time{}, 2)
		cm.Data["delete_failure_time"] = failAt.UTC().Format(time.RFC3339Nano)
		h.maps.putRaw(cm)
		synctest.Wait()

		// Same-uid use preserves delete_failures and delete_failure_time.
		if _, err := h.srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatal(err)
		}
		got := h.maps.getRaw(tg4RecordName)
		if got.Data["delete_failures"] != "2" || !parseTG4Time(bt, got.Data["delete_failure_time"]).Equal(failAt) {
			bt.Fatalf("same-uid record = %+v, want failures=2 failAt=%s", got.Data, failAt)
		}

		// New-uid use resets both.
		h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u2", tg8RootfsImage, now))
		synctest.Wait()
		if _, err := h.srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
			RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatal(err)
		}
		got = h.maps.getRaw(tg4RecordName)
		if got.Data["uid"] != "u2" || got.Data["delete_failures"] != "" || got.Data["delete_failure_time"] != "" {
			bt.Fatalf("new-uid record = %+v, want u2 with cleared failures", got.Data)
		}
	})
}

// TestTG40PreDeleteMarkCheckDropsOnConflict checks TG-40: step 7's pre-delete
// gc_time update drops the template without calling DeleteActorTemplate on
// conflict, non-conflict store error, or when the update takes >= 30 s.
func TestTG40PreDeleteMarkCheckDropsOnConflict(t *testing.T) {
	t.Run("conflict", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, time.Now().Add(-2*time.Hour))
			var updates atomic.Int32
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == tg4RecordName && updates.Add(1) == 2 {
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if len(h.wrap.deleteSnapshot()) != 0 || h.sweepFailedCount(bt, telemetry.TemplateGCStepStore) != 0 {
				bt.Fatalf("deletes=%+v storeFail=%v, want 0/0",
					h.wrap.deleteSnapshot(), h.sweepFailedCount(bt, telemetry.TemplateGCStepStore))
			}
		})
	})

	t.Run("store_error_clears_mark", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			old := time.Now().Add(-2 * time.Hour)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old)
			var updates atomic.Int32
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == tg4RecordName && updates.Add(1) == 2 {
					return nil, errors.New("etcd down"), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			if d, err := h.srv.SweepTemplates(context.Background()); err == nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
			}
			if len(h.wrap.deleteSnapshot()) != 0 {
				bt.Fatal("expected no DeleteActorTemplate call")
			}
			if cm := h.maps.getRaw(tg4RecordName); cm.Data["gc"] != "" {
				bt.Fatalf("expected mark cleared, got %+v", cm.Data)
			}
			if h.sweepFailedCount(bt, telemetry.TemplateGCStepStore) != 1 {
				bt.Errorf("sweep_failed{store} = %v, want 1", h.sweepFailedCount(bt, telemetry.TemplateGCStepStore))
			}
		})
	})

	t.Run("slow_update_at_30s_drops_and_clears", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG5Harness(bt, false)
			h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, time.Now().Add(-2*time.Hour))
			var updates atomic.Int32
			h.maps.mu.Lock()
			h.maps.onUpdate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == tg4RecordName && updates.Add(1) == 2 {
					time.Sleep(30 * time.Second)
					out, err := h.maps.ConfigMapInterface.Update(context.Background(), cm, metav1.UpdateOptions{})
					return out, err, true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			if d, err := h.srv.SweepTemplates(context.Background()); err == nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
			}
			if len(h.wrap.deleteSnapshot()) != 0 {
				bt.Fatal("expected no DeleteActorTemplate call after 30s pre-delete update")
			}
			if cm := h.maps.getRaw(tg4RecordName); cm.Data["gc"] != "" {
				bt.Fatalf("expected mark cleared, got %+v", cm.Data)
			}
		})
	})
}

// TestTG40DeleteCallBoundedBelowStaleLimit checks TG-40: each
// DeleteActorTemplate call carries a 60 s deadline, below the 2 m stale limit.
func TestTG40DeleteCallBoundedBelowStaleLimit(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, time.Now().Add(-2*time.Hour))
		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
		}
		dels := h.wrap.deleteSnapshot()
		if len(dels) != 1 || !dels[0].hasDL {
			bt.Fatalf("deletes = %+v, want one with deadline", dels)
		}
		budget := dels[0].deadline.Sub(dels[0].at)
		if budget != 60*time.Second || budget >= templateMarkStaleAfter {
			bt.Fatalf("delete budget = %s, want 60s (< %s)", budget, templateMarkStaleAfter)
		}
	})
}

// TestTG40BoundedBatchMarks checks TG-40: 60 candidates are marked and
// processed in 3 batches of 25, 25, and 10, with at most 25 concurrently
// marked gc=deleting.
func TestTG40BoundedBatchMarks(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		old := time.Now().Add(-2 * time.Hour)
		var recNames []string
		for i := range 60 {
			img, name := tg5ImageAndName(bt, i)
			h.seedReady(bt, tg8Atespace, name, fmt.Sprintf("u-%d", i), img, old)
			recNames = append(recNames, envstore.TemplateObjectName(tg8Atespace, name))
		}
		countMarked := func() int {
			n := 0
			for _, rn := range recNames {
				if cm := h.maps.getRaw(rn); cm != nil && cm.Data["gc"] == envstore.TemplateGCDeleting {
					n++
				}
			}
			return n
		}
		var maxMarked atomic.Int32
		h.maps.mu.Lock()
		h.maps.onUpdate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			out, err := h.maps.ConfigMapInterface.Update(ctx, cm, metav1.UpdateOptions{})
			if n := int32(countMarked()); n > maxMarked.Load() {
				maxMarked.Store(n)
			}
			return out, err, true
		}
		h.maps.mu.Unlock()

		var batchSizes []int
		h.wrap.onListActors = func(context.Context, *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
			batchSizes = append(batchSizes, countMarked())
			return nil, nil, false
		}

		d, err := h.srv.SweepTemplates(context.Background())
		if err != nil || d != 60 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (60, nil)", d, err)
		}
		if !slices.Equal(batchSizes, []int{25, 25, 10}) {
			bt.Fatalf("batch sizes = %v, want [25 25 10]", batchSizes)
		}
		if h.wrap.listTags != 6 {
			bt.Fatalf("ListTags calls = %d, want 6 (before and after ListActors per batch)", h.wrap.listTags)
		}
		if maxMarked.Load() != 25 {
			bt.Fatalf("max concurrently marked = %d, want 25", maxMarked.Load())
		}
	})
}

// TestTG41SweepClearsStaleMarkWithoutDeleteTime checks TG-41: a stale
// gc=deleting mark (> 2m) without delete_time is cleared without deleting on
// the first sweep, and deleted on the next sweep if still idle and unused.
func TestTG41SweepClearsStaleMarkWithoutDeleteTime(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		now := time.Now()
		old := now.Add(-2 * time.Hour)
		h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, old))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", old,
			envstore.TemplateGCDeleting, now.Add(-2*time.Minute-time.Second), 0))
		synctest.Wait()

		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
			bt.Fatalf("sweep 1 = (%d, %v), want (0, nil)", d, err)
		}
		if len(h.wrap.deleteSnapshot()) != 0 || h.ctrl.Template(tg8Atespace, tg8Derived) == nil {
			bt.Fatal("sweep 1 deleted template instead of only clearing stale mark")
		}
		if cm := h.maps.getRaw(tg4RecordName); cm == nil || cm.Data["gc"] != "" {
			bt.Fatalf("after sweep 1 record = %+v, want cleared", cm)
		}
		synctest.Wait()

		if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
			bt.Fatalf("sweep 2 = (%d, %v), want (1, nil)", d, err)
		}
		if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.maps.getRaw(tg4RecordName) != nil {
			bt.Fatal("expected sweep 2 to delete template and record")
		}
	})
}

// TestTG41SweepFinishesDeleteWithDeleteTime checks TG-41: a derived template
// with delete_time set is finished when its mark is stale, its record is
// missing, or its record belongs to an older uid (confirmed still deleting);
// fresh marks, gc=failed, and templates replaced by a newer uid are skipped.
func TestTG41SweepFinishesDeleteWithDeleteTime(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		now := time.Now()
		addDel := func(idx int, uid string) string {
			img, name := tg5ImageAndName(bt, idx)
			tmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, name, uid, img, now)
			tmpl.Metadata.DeleteTime = timestamppb.New(now)
			h.ctrl.AddTemplate(tmpl)
			return name
		}
		stale := addDel(1, "u-stale")
		missing := addDel(2, "u-missing")
		otherUID := addDel(3, "u-other-live")
		replaced := addDel(4, "u-replaced-old")
		fresh := addDel(5, "u-fresh")
		failed := addDel(6, "u-failed")

		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, stale, "u-stale", now, envstore.TemplateGCDeleting, now.Add(-3*time.Minute), 1))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, otherUID, "u-prev", now, "", time.Time{}, 0))
		replacedCM := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, replaced, "u-new", now, "", time.Time{}, 0))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, fresh, "u-fresh", now, envstore.TemplateGCDeleting, now.Add(-time.Minute), 0))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, failed, "u-failed", now, envstore.TemplateGCFailed, now.Add(-time.Hour), 5))
		synctest.Wait()

		// Simulate replaced being recreated as u-new before step 2 confirms it.
		repImg, _ := tg5ImageAndName(bt, 4)
		h.wrap.onGetTemplate = func(_ context.Context, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			if req.GetActorTemplate().GetName() == replaced {
				return makeTG5Ready(bt, h.ctrl, tg8Atespace, replaced, "u-new", repImg, now), nil, true
			}
			return nil, nil, false
		}

		d, err := h.srv.SweepTemplates(context.Background())
		if err != nil || d != 3 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (3, nil)", d, err)
		}
		for _, name := range []string{stale, missing, otherUID} {
			if h.ctrl.Template(tg8Atespace, name) != nil || h.maps.getRaw(envstore.TemplateObjectName(tg8Atespace, name)) != nil {
				bt.Errorf("expected %s template and record deleted", name)
			}
		}
		for _, name := range []string{replaced, fresh, failed} {
			if h.ctrl.Template(tg8Atespace, name) == nil {
				bt.Errorf("expected %s kept", name)
			}
		}
		if got := h.maps.getRaw(replacedCM.Name); got.ResourceVersion != replacedCM.ResourceVersion {
			bt.Errorf("replaced record was overwritten: %+v", got)
		}
	})
}

// TestTG41DeleteTimeSkipsInUseCheck checks TG-41: step 4 skips the in-use rule
// (and skips ListTags/ListActors for a delete_time-only batch) even when a
// snapshot-less CRASHED actor, RUNNING actor, tag, and child template exist.
func TestTG41DeleteTimeSkipsInUseCheck(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		now := time.Now()
		tmpl := makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now)
		tmpl.Metadata.DeleteTime = timestamppb.New(now)
		h.ctrl.AddTemplate(tmpl)
		h.addActor(bt, tg8Atespace, "crashed", tg8Atespace, tg8Derived, ateapipb.ActorState_ACTOR_STATE_CRASHED)
		h.addActor(bt, tg8Atespace, "running", tg8Atespace, tg8Derived, ateapipb.ActorState_ACTOR_STATE_RUNNING)
		h.ctrl.AddTag(makeTG5Tag("other", "snap", "u1"))
		h.ctrl.AddTemplate(&ateapipb.ActorTemplate{
			Metadata:   &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: tg8Derived + "-abcdef012345", Uid: "u-child"},
			Containers: []*ateapipb.Container{{Name: "guest", Image: tg8GuestImage}},
		})
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
		synctest.Wait()

		d, err := h.srv.SweepTemplates(context.Background())
		if err != nil || d != 1 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
		}
		if h.wrap.listTags != 0 || h.wrap.listActors != 0 {
			bt.Errorf("listTags=%d listActors=%d, want 0/0 for delete_time-only batch", h.wrap.listTags, h.wrap.listActors)
		}
		if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.maps.getRaw(tg4RecordName) != nil {
			bt.Fatal("expected deleting template and record removed")
		}
	})
}

// TestTG42ReusedTemplateBeforeIdleKeepsGolden checks TG-42: a derived template
// whose environments are all deleted and that a create reuses before D passes
// keeps its uid and golden snapshot across the sweep.
func TestTG42ReusedTemplateBeforeIdleKeepsGolden(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		h.srv.TemplateGCIdle = time.Hour
		ctx := context.Background()

		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-1", RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatal(err)
		}
		tmpl := h.ctrl.Template(tg8Atespace, tg8Derived)
		uid := tmpl.Metadata.Uid
		tmpl.Status = &ateapipb.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{
				GoldenTag:    &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: uid},
				SnapshotTime: timestamppb.New(time.Now()),
			},
		}
		h.ctrl.AddTemplate(tmpl)
		h.ctrl.AddTag(makeTG5Tag(tg8Atespace, uid, uid))
		if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-1"}); err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()

		// Wait 50m (< 1h) with no actor holding the template, sweeping every 10m.
		for range 5 {
			time.Sleep(10 * time.Minute)
			if d, err := h.srv.SweepTemplates(ctx); err != nil || d != 0 {
				bt.Fatalf("sweep during gap = (%d, %v), want (0, nil)", d, err)
			}
		}

		// Reuse, delete the second actor, and advance another 30m (80m after first create).
		if _, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-2", RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatal(err)
		}
		if _, err := h.srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-2"}); err != nil {
			bt.Fatal(err)
		}
		synctest.Wait()
		for range 3 {
			time.Sleep(10 * time.Minute)
			if d, err := h.srv.SweepTemplates(ctx); err != nil || d != 0 {
				bt.Fatalf("sweep after reuse = (%d, %v), want (0, nil)", d, err)
			}
		}

		got := h.ctrl.Template(tg8Atespace, tg8Derived)
		if got == nil || got.Metadata.Uid != uid || got.GetStatus().GetGoldenSnapshotStatus().GetGoldenTag().GetName() != uid {
			bt.Fatalf("template = %+v, want uid=%s with golden tag preserved", got, uid)
		}
		if !slices.Contains(h.ctrl.TagNames(), uid) {
			bt.Fatalf("golden tag missing from %v", h.ctrl.TagNames())
		}
	})
}

func TestTemplateGCAdoptStampsNowPerTemplate(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		t0 := time.Now()
		imgA, nameA := tg5ImageAndName(bt, 1)
		imgB, nameB := tg5ImageAndName(bt, 2)
		h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, nameA, "u-a", imgA, t0.Add(-2*time.Hour)))
		h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, nameB, "u-b", imgB, t0.Add(-2*time.Hour)))

		var order []string
		h.maps.mu.Lock()
		h.maps.onCreate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			order = append(order, cm.Name)
			if len(order) == 1 {
				if err := sleepCtx(ctx, 5*time.Second); err != nil {
					return nil, err, true
				}
			}
			return nil, nil, false
		}
		h.maps.mu.Unlock()

		if d, err := h.srv.SweepTemplates(bt.Context()); err != nil || d != 0 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
		}
		if len(order) != 2 {
			bt.Fatalf("adopted = %v, want 2 records", order)
		}
		first := parseTG4Time(bt, h.maps.getRaw(order[0]).Data["last_used"])
		second := parseTG4Time(bt, h.maps.getRaw(order[1]).Data["last_used"])
		if !first.Equal(t0) || !second.Equal(t0.Add(5*time.Second)) {
			bt.Fatalf("adopted last_used = (%s, %s), want (%s, %s)", first, second, t0, t0.Add(5*time.Second))
		}
	})
}

func TestTemplateGCEpochResetConfirmsLiveUID(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, true)
		t0 := time.Now()
		h.seedReady(bt, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0.Add(-2*time.Hour))

		var getCalls atomic.Int32
		h.wrap.onGetTemplate = func(ctx context.Context, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			if req.GetActorTemplate().GetName() != tg8Derived {
				return nil, nil, false
			}
			if getCalls.Add(1) == 1 {
				// Linearize live u1, then simulate a partial delete under the
				// old epoch followed by an epoch reset while the informer lags.
				resp, err := h.wrap.ControlClient.GetActorTemplate(ctx, req)
				markTG8Deleting(h.ctrl)
				time.Sleep(16 * time.Minute)
				now := time.Now()
				h.maps.putRaw(makeTG4EpochCM(now, now))
				return resp, err, true
			}
			return nil, nil, false
		}
		h.maps.mu.Lock()
		h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if cm.Name == tg4RecordName {
				return nil, errors.New("transient etcd error"), true
			}
			return nil, nil, false
		}
		h.maps.mu.Unlock()

		_, err := h.srv.CreateEnvironment(bt.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-1", RootfsImage: tg8RootfsImage,
		})
		if status.Code(err) != codes.Unavailable {
			bt.Fatalf("CreateEnvironment err = %v, want Unavailable", err)
		}
		if getCalls.Load() < 2 {
			bt.Errorf("GetActorTemplate calls = %d, want >= 2", getCalls.Load())
		}
		if h.ctrl.ActorCount() != 0 {
			bt.Fatalf("actors created = %v, want none", h.ctrl.ActorNames())
		}
	})
}

func TestTemplateGCRecordCreateBoundedByStoreWriteTimeout(t *testing.T) {
	for _, path := range []string{"ensure", "create"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG5Harness(bt, false)
				t0 := time.Now()
				h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, t0))

				var hasDL bool
				var budget time.Duration
				h.maps.mu.Lock()
				h.maps.onCreate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
					if cm.Name != tg4RecordName {
						return nil, nil, false
					}
					dl, ok := ctx.Deadline()
					hasDL = ok
					if !ok {
						return nil, errors.New("missing deadline"), true
					}
					budget = dl.Sub(time.Now())
					<-ctx.Done()
					return nil, ctx.Err(), true
				}
				h.maps.mu.Unlock()

				var err error
				if path == "ensure" {
					_, err = h.srv.EnsureImageTemplate(bt.Context(), &ateenvv1alpha.EnsureImageTemplateRequest{
						RootfsImage: tg8RootfsImage,
					})
				} else {
					_, err = h.srv.CreateEnvironment(bt.Context(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", RootfsImage: tg8RootfsImage,
					})
				}
				if status.Code(err) != codes.Unavailable {
					bt.Fatalf("%s err = %v, want Unavailable", path, err)
				}
				if !hasDL || budget != storeWriteTimeout {
					bt.Fatalf("Create deadline = (%v, %s), want (true, %s)", hasDL, budget, storeWriteTimeout)
				}
				if elapsed := time.Since(t0); elapsed != storeWriteTimeout {
					bt.Fatalf("elapsed = %s, want %s", elapsed, storeWriteTimeout)
				}
			})
		})
	}
}

func TestTemplateGCReadNextBatchLatchesEpochFailure(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG5Harness(bt, false)
		h.srv.TemplateGCDryRun = true // skip the separate pre-orphan epoch touch
		t0 := time.Now()
		old := t0.Add(-2 * time.Hour)
		for i := 1; i <= 10; i++ {
			img, name := tg5ImageAndName(bt, i)
			h.seedReady(bt, tg8Atespace, name, fmt.Sprintf("u-%d", i), img, old)
		}
		staleImg, staleName := tg5ImageAndName(bt, 11)
		h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, staleName, "u-stale", staleImg, old))
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, staleName, "u-stale", old,
			envstore.TemplateGCDeleting, t0.Add(-3*time.Minute), 0))
		synctest.Wait()
		staleRec := envstore.TemplateObjectName(tg8Atespace, staleName)

		h.wrap.onListTemplates = func(ctx context.Context, _ *ateapipb.ListActorTemplatesRequest) (*ateapipb.ListActorTemplatesResponse, error, bool) {
			if err := sleepCtx(ctx, templateGCEpochRefreshInterval+time.Second); err != nil {
				return nil, err, true
			}
			return nil, nil, false
		}
		var epochFails atomic.Int32
		var recordReads []string
		var mu sync.Mutex
		h.maps.mu.Lock()
		h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if cm.Name == envstore.TemplateEpochName && time.Since(t0) > 0 {
				epochFails.Add(1)
				return nil, errors.New("epoch write failed"), true
			}
			return nil, nil, false
		}
		h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
			if name, ok := strings.CutPrefix(opts.FieldSelector, "metadata.name="); ok && name != envstore.TemplateEpochName {
				mu.Lock()
				recordReads = append(recordReads, name)
				mu.Unlock()
			}
			return nil, nil, false
		}
		h.maps.mu.Unlock()

		d, err := h.srv.SweepTemplates(bt.Context())
		if err == nil || d != 0 {
			bt.Fatalf("SweepTemplates = (%d, %v), want (0, err)", d, err)
		}
		// One failure before selectCandidates plus one latched failure in readNextBatch.
		if epochFails.Load() != 2 {
			bt.Fatalf("epoch failures = %d, want 2 (1 pre-select + 1 latched in readNextBatch)", epochFails.Load())
		}
		mu.Lock()
		gotReads := slices.Clone(recordReads)
		mu.Unlock()
		if !slices.Equal(gotReads, []string{staleRec}) {
			bt.Fatalf("step 2 record reads = %v, want only [%s]", gotReads, staleRec)
		}
		if cm := h.maps.getRaw(staleRec); cm == nil || cm.Data["gc"] != "" {
			bt.Fatalf("stale record = %+v, want cleared despite epoch failure", cm)
		}
	})
}
