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
	"github.com/agent-substrate/env/internal/internaltest/synctestrapid"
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
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"pgregory.net/rapid"
)

type tg30SweepCtxKey struct{}
type tg30UseCtxKey struct{}

type tg30DeleteFault int

const (
	tg30FaultNone tg30DeleteFault = iota
	tg30FaultAbortedSame
	tg30FaultPartialDeleteTime
)

type tg30FlagCfg struct {
	idle   time.Duration
	failed time.Duration
}

func (f tg30FlagCfg) String() string {
	return fmt.Sprintf("{idle:%s failed:%s}", f.idle, f.failed)
}

type tg30SweepOpts struct {
	step2Delay         time.Duration
	step2Used          atomic.Bool
	listTagsDelay      time.Duration
	listActorsDelay    time.Duration
	sawListActors      atomic.Bool
	pastStep4          atomic.Bool
	preDeleteDelay     time.Duration
	preDeleteUsed      atomic.Bool
	preMarkDeleteDelay time.Duration
	deleteDelay        time.Duration
	failRenewals       atomic.Bool
	failEpoch          atomic.Bool
	marked             atomic.Bool
	keepFailOnDelete   bool
	deleteFault        tg30DeleteFault
	faultUsed          atomic.Bool
	expectErr          atomic.Bool
	isLiveness         bool
	// targetOnlyFault applies deleteFault and delete delays only to the target.
	targetOnlyFault bool
	// onBeforeDelete fires once right after preDeleteRenew and before
	// DeleteActorTemplate executes on the target template.
	onBeforeDelete func(ctx context.Context)
	beforeUsed     atomic.Bool
}

type tg30UseOpts struct {
	path             string
	createDelay      time.Duration
	getTemplateDelay time.Duration
	getDelayed       atomic.Bool
	sawTemplate      atomic.Bool
	failWrite        bool
	writeFailed      atomic.Bool
	youngEpoch       bool
}

type tg30QueuedEvent struct {
	ev watch.Event
	at time.Time
}

// tg30GatedMaps wraps a shared tg4Maps with per-replica watch pausing so each
// replica's informer can lag independently without blocking the shared tracker.
type tg30GatedMaps struct {
	corev1client.ConfigMapInterface
	rootCtx context.Context

	mu       sync.Mutex
	paused   bool
	watchers []*tg30GatedWatch
}

func (g *tg30GatedMaps) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	up, err := g.ConfigMapInterface.Watch(ctx, opts)
	if err != nil {
		return nil, err
	}
	w := &tg30GatedWatch{
		parent: g,
		up:     up,
		out:    make(chan watch.Event, 16),
		wake:   make(chan struct{}, 1),
		stopCh: make(chan struct{}),
	}
	g.mu.Lock()
	g.watchers = append(g.watchers, w)
	g.mu.Unlock()
	go w.pump()
	go w.forward()
	return w, nil
}

func (g *tg30GatedMaps) setPaused(paused bool) {
	g.mu.Lock()
	g.paused = paused
	ws := append([]*tg30GatedWatch(nil), g.watchers...)
	g.mu.Unlock()
	if !paused {
		for _, w := range ws {
			w.signal()
		}
	}
}

func (g *tg30GatedMaps) isPaused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.paused
}

// flush delivers all currently queued watch events, leaving paused unchanged.
func (g *tg30GatedMaps) flush() {
	g.mu.Lock()
	ws := append([]*tg30GatedWatch(nil), g.watchers...)
	g.mu.Unlock()
	for _, w := range ws {
		w.mu.Lock()
		w.releaseUpTo = w.enqueued
		w.mu.Unlock()
		w.signal()
	}
}

// hasOldQueuedAdded reports whether a queued Added event for name has waited
// at least maxAge. Direct-name creates require the informer to see a record's
// initial Added within T - 10m - 30s because TG-11 forbids a Kubernetes call
// when the informer holds no record.
func (g *tg30GatedMaps) hasOldQueuedAdded(name string, maxAge time.Duration) bool {
	g.mu.Lock()
	ws := append([]*tg30GatedWatch(nil), g.watchers...)
	g.mu.Unlock()
	now := time.Now()
	for _, w := range ws {
		w.mu.Lock()
		for _, q := range w.queue {
			if q.ev.Type == watch.Added {
				if cm, ok := q.ev.Object.(*corev1.ConfigMap); ok && cm.Name == name && now.Sub(q.at) >= maxAge {
					w.mu.Unlock()
					return true
				}
			}
		}
		w.mu.Unlock()
	}
	return false
}

func (g *tg30GatedMaps) stopAll() {
	g.mu.Lock()
	ws := append([]*tg30GatedWatch(nil), g.watchers...)
	g.mu.Unlock()
	for _, w := range ws {
		w.Stop()
	}
}

type tg30GatedWatch struct {
	parent *tg30GatedMaps
	up     watch.Interface
	out    chan watch.Event
	wake   chan struct{}
	stopCh chan struct{}
	once   sync.Once

	mu          sync.Mutex
	queue       []tg30QueuedEvent
	enqueued    uint64
	delivered   uint64
	releaseUpTo uint64
	upClosed    bool
}

func (w *tg30GatedWatch) ResultChan() <-chan watch.Event { return w.out }

func (w *tg30GatedWatch) Stop() {
	w.once.Do(func() {
		close(w.stopCh)
		w.up.Stop()
	})
}

func (w *tg30GatedWatch) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *tg30GatedWatch) pump() {
	for {
		select {
		case <-w.stopCh:
			return
		case <-w.parent.rootCtx.Done():
			w.Stop()
			return
		case ev, ok := <-w.up.ResultChan():
			w.mu.Lock()
			if !ok {
				w.upClosed = true
				w.mu.Unlock()
				w.signal()
				return
			}
			w.queue = append(w.queue, tg30QueuedEvent{ev: ev, at: time.Now()})
			w.enqueued++
			w.mu.Unlock()
			w.signal()
		}
	}
}

func (w *tg30GatedWatch) forward() {
	defer close(w.out)
	for {
		paused := w.parent.isPaused()
		w.mu.Lock()
		canSend := len(w.queue) > 0 && (!paused || w.delivered < w.releaseUpTo)
		if canSend {
			q := w.queue[0]
			w.queue = w.queue[1:]
			w.delivered++
			w.mu.Unlock()
			select {
			case w.out <- q.ev:
			case <-w.stopCh:
				return
			case <-w.parent.rootCtx.Done():
				return
			}
			continue
		}
		closed := w.upClosed && len(w.queue) == 0
		w.mu.Unlock()
		if closed {
			return
		}
		select {
		case <-w.wake:
		case <-w.stopCh:
			return
		case <-w.parent.rootCtx.Done():
			return
		}
	}
}

type tg30ActorInfo struct {
	id       string
	space    string
	template string
	uid      string
}

type tg30TagInfo struct {
	space string
	name  string
	uid   string
}

type tg30Reach struct {
	cases              atomic.Int64
	createsOK          atomic.Int64
	createsUnavailable atomic.Int64
	createsDeadline    atomic.Int64
	createsFailedPre   atomic.Int64
	ensuresOK          atomic.Int64
	warmsOK            atomic.Int64
	forksOK            atomic.Int64
	directUses         atomic.Int64
	sweepDeletes       atomic.Int64
	bodyTargetDeletes  atomic.Int64
	multiBatch         atomic.Int64
	skewNeg            atomic.Int64
	skewPos            atomic.Int64
	minFailedIdle      atomic.Int64
	defaultFlags       atomic.Int64
	kindIdle           atomic.Int64
	kindFailedRecent   atomic.Int64
	kindFailedDue      atomic.Int64
	kindStuck          atomic.Int64
	kindDisabled       atomic.Int64
	tg14Continued      atomic.Int64
	tg14Refused        atomic.Int64
	tg14EpochContinued atomic.Int64
	staleMarkCleared   atomic.Int64
	step2Fresh         atomic.Int64
	step3Conflicts     atomic.Int64
	preDeleteConflicts atomic.Int64
	deleteTimeouts     atomic.Int64
	epochResetDrops    atomic.Int64
	abortedSame        atomic.Int64
	uidMismatchAborted atomic.Int64
	partialDelete      atomic.Int64
	crashedActors      atomic.Int64
	tagsAdded          atomic.Int64
	watchPausedUses    atomic.Int64
	ae5Race            atomic.Int64
	concurrentSweeps   atomic.Int64
	livenessDeletes    atomic.Int64
}

// tg30Control wraps fakecontrol.Server with a linearizable oracle tracking
// live actors, non-golden tags, and whether a sweep or an AE-5 recreate first
// marked each template uid with delete_time.
type tg30Control struct {
	ateapipb.ControlClient
	ctrl  *fakecontrol.Server
	reach *tg30Reach

	stateMu      sync.Mutex
	liveActors   map[string]tg30ActorInfo
	liveTags     map[string]tg30TagInfo
	sweepMarked  map[string]bool
	sweepDeleted map[string]bool
	ae5Marked    map[string]bool
	violations   []string
}

func newTG30Control(ctrl *fakecontrol.Server, reach *tg30Reach) *tg30Control {
	return &tg30Control{
		ControlClient: ctrl.Client(),
		ctrl:          ctrl,
		reach:         reach,
		liveActors:    make(map[string]tg30ActorInfo),
		liveTags:      make(map[string]tg30TagInfo),
		sweepMarked:   make(map[string]bool),
		sweepDeleted:  make(map[string]bool),
		ae5Marked:     make(map[string]bool),
	}
}

func (c *tg30Control) violateLocked(format string, args ...any) {
	c.violations = append(c.violations, fmt.Sprintf(format, args...))
}

func (c *tg30Control) checkNoLiveUsersLocked(action, space, name, uid string) {
	for _, a := range c.liveActors {
		if a.space == space && a.template == name {
			c.violateLocked("sweep %s template %s/%s uid=%s while live actor %s uses it (at %s)",
				action, space, name, uid, a.id, time.Now().UTC().Format(time.RFC3339Nano))
		}
	}
	for _, tag := range c.liveTags {
		if tag.uid == uid {
			c.violateLocked("sweep %s template %s/%s uid=%s while live tag %s/%s uses it (at %s)",
				action, space, name, uid, tag.space, tag.name, time.Now().UTC().Format(time.RFC3339Nano))
		}
	}
}

func (c *tg30Control) GetActorTemplate(ctx context.Context, req *ateapipb.GetActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.stateMu.Lock()
	if err := ctx.Err(); err != nil {
		c.stateMu.Unlock()
		return nil, status.FromContextError(err).Err()
	}
	out, err := c.ControlClient.GetActorTemplate(ctx, req, opts...)
	c.stateMu.Unlock()
	if uo, _ := ctx.Value(tg30UseCtxKey{}).(*tg30UseOpts); uo != nil && req.GetActorTemplate().GetName() == tg8Derived {
		if err == nil && out != nil {
			uo.sawTemplate.Store(true)
		}
		if uo.getTemplateDelay > 0 && uo.getDelayed.CompareAndSwap(false, true) {
			if serr := sleepCtx(ctx, uo.getTemplateDelay); serr != nil {
				return nil, serr
			}
		}
	}
	return out, err
}

func (c *tg30Control) CreateActorTemplate(ctx context.Context, req *ateapipb.CreateActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return c.ControlClient.CreateActorTemplate(ctx, req, opts...)
}

func (c *tg30Control) ListActorTemplates(ctx context.Context, req *ateapipb.ListActorTemplatesRequest, opts ...grpc.CallOption) (*ateapipb.ListActorTemplatesResponse, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return c.ControlClient.ListActorTemplates(ctx, req, opts...)
}

func (c *tg30Control) ListTags(ctx context.Context, req *ateapipb.ListTagsRequest, opts ...grpc.CallOption) (*ateapipb.ListTagsResponse, error) {
	c.stateMu.Lock()
	if err := ctx.Err(); err != nil {
		c.stateMu.Unlock()
		return nil, status.FromContextError(err).Err()
	}
	resp, err := c.ControlClient.ListTags(ctx, req, opts...)
	c.stateMu.Unlock()
	if err != nil {
		return nil, err
	}
	if so, _ := ctx.Value(tg30SweepCtxKey{}).(*tg30SweepOpts); so != nil {
		isSecond := so.sawListActors.Swap(false)
		if !isSecond && so.listTagsDelay > 0 {
			if serr := sleepCtx(ctx, so.listTagsDelay); serr != nil {
				return nil, serr
			}
			if so.marked.Load() && !so.keepFailOnDelete && so.listActorsDelay == 0 {
				so.failRenewals.Store(false)
			}
		}
		if isSecond && so.marked.Load() {
			so.pastStep4.Store(true)
		}
	}
	return resp, nil
}

func (c *tg30Control) CreateTag(ctx context.Context, req *ateapipb.CreateTagRequest, opts ...grpc.CallOption) (*ateapipb.Tag, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	out, err := c.ControlClient.CreateTag(ctx, req, opts...)
	if err == nil {
		md := out.GetMetadata()
		if uid := out.GetStatus().GetActorTemplateUid(); uid != "" {
			c.liveTags[md.GetAtespace()+"/"+md.GetName()] = tg30TagInfo{
				space: md.GetAtespace(), name: md.GetName(), uid: uid,
			}
			c.reach.tagsAdded.Add(1)
		}
	}
	return out, err
}

func (c *tg30Control) DeleteTag(ctx context.Context, req *ateapipb.DeleteTagRequest, opts ...grpc.CallOption) (*ateapipb.Tag, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	out, err := c.ControlClient.DeleteTag(ctx, req, opts...)
	if err == nil {
		ref := req.GetTag()
		delete(c.liveTags, ref.GetAtespace()+"/"+ref.GetName())
	}
	return out, err
}

func (c *tg30Control) ListActors(ctx context.Context, req *ateapipb.ListActorsRequest, opts ...grpc.CallOption) (*ateapipb.ListActorsResponse, error) {
	c.stateMu.Lock()
	if err := ctx.Err(); err != nil {
		c.stateMu.Unlock()
		return nil, status.FromContextError(err).Err()
	}
	// Linearize at call start so concurrent creates during the sleep test the
	// mark and pre-delete checks rather than being hidden by a late read.
	resp, err := c.ControlClient.ListActors(ctx, req, opts...)
	c.stateMu.Unlock()
	if err != nil {
		return nil, err
	}
	if so, _ := ctx.Value(tg30SweepCtxKey{}).(*tg30SweepOpts); so != nil {
		so.sawListActors.Store(true)
		if so.listActorsDelay > 0 {
			if serr := sleepCtx(ctx, so.listActorsDelay); serr != nil {
				return nil, serr
			}
		}
		if so.marked.Load() && !so.keepFailOnDelete && req.GetAtespace() == tg8Atespace {
			so.failRenewals.Store(false)
		}
	}
	return resp, nil
}

func (c *tg30Control) CreateActor(ctx context.Context, req *ateapipb.CreateActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	uo, _ := ctx.Value(tg30UseCtxKey{}).(*tg30UseOpts)
	if uo != nil && uo.createDelay > 0 {
		if err := sleepCtx(ctx, uo.createDelay); err != nil {
			return nil, err
		}
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	ref := req.GetActor().GetActorTemplate()
	space := ref.GetAtespace()
	if space == "" {
		space = req.GetActor().GetMetadata().GetAtespace()
	}
	tmpl := c.ctrl.Template(space, ref.GetName())
	if tmpl == nil && uo != nil && len(c.ae5Marked) == 0 &&
		(uo.path == "rootfs" || uo.path == "warm" || uo.path == "fork" || (uo.path == "direct" && uo.sawTemplate.Load())) {
		c.violateLocked("%s CreateActor reached missing template %s/%s (at %s)",
			uo.path, space, ref.GetName(), time.Now().UTC().Format(time.RFC3339Nano))
	}
	actor, err := c.ControlClient.CreateActor(ctx, req, opts...)
	if err != nil {
		return nil, err
	}
	id := actor.GetMetadata().GetName()
	uid := tmpl.GetMetadata().GetUid()
	if tmpl == nil {
		c.violateLocked("actor %s created on missing template %s/%s", id, space, ref.GetName())
		return actor, nil
	}
	c.liveActors[space+"/"+id] = tg30ActorInfo{id: id, space: space, template: ref.GetName(), uid: uid}
	if c.sweepDeleted[uid] || c.sweepMarked[uid] {
		c.violateLocked("actor %s landed on sweep-deleting/deleted template %s/%s uid=%s (at %s)",
			id, space, ref.GetName(), uid, time.Now().UTC().Format(time.RFC3339Nano))
	} else if tmpl.GetMetadata().GetDeleteTime() != nil && c.ae5Marked[uid] {
		c.reach.ae5Race.Add(1)
	}
	return actor, nil
}

func (c *tg30Control) DeleteActor(ctx context.Context, req *ateapipb.DeleteActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	out, err := c.ControlClient.DeleteActor(ctx, req, opts...)
	if err == nil {
		ref := req.GetActor()
		delete(c.liveActors, ref.GetAtespace()+"/"+ref.GetName())
	}
	return out, err
}

func (c *tg30Control) DeleteActorTemplate(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	so, isSweep := ctx.Value(tg30SweepCtxKey{}).(*tg30SweepOpts)
	ref := req.GetActorTemplate()
	space, name := ref.GetAtespace(), ref.GetName()
	isTarget := space == tg8Atespace && name == tg8Derived
	if isSweep && so != nil && isTarget && so.onBeforeDelete != nil && so.beforeUsed.CompareAndSwap(false, true) {
		so.onBeforeDelete(ctx)
	}

	applyFault := isSweep && so != nil && (!so.targetOnlyFault || isTarget)
	if applyFault && so.preMarkDeleteDelay > 0 {
		if err := sleepCtx(ctx, so.preMarkDeleteDelay); err != nil {
			if status.Code(err) == codes.DeadlineExceeded {
				so.expectErr.Store(true)
				c.reach.deleteTimeouts.Add(1)
			}
			return nil, err
		}
	}
	fault := tg30FaultNone
	if applyFault && so.deleteFault != tg30FaultNone && so.faultUsed.CompareAndSwap(false, true) {
		fault = so.deleteFault
	}

	c.stateMu.Lock()
	if err := ctx.Err(); err != nil {
		c.stateMu.Unlock()
		return nil, status.FromContextError(err).Err()
	}
	tmpl := c.ctrl.Template(space, name)
	if tmpl == nil {
		c.stateMu.Unlock()
		return nil, status.Errorf(codes.NotFound, "ActorTemplate %s not found", name)
	}
	uid := tmpl.GetMetadata().GetUid()
	if reqUID := req.GetOptions().GetUid(); reqUID != "" && reqUID != uid {
		c.stateMu.Unlock()
		c.reach.uidMismatchAborted.Add(1)
		return nil, status.Errorf(codes.Aborted, "ActorTemplate %s does not have uid %s", name, reqUID)
	}
	if fault == tg30FaultAbortedSame {
		c.stateMu.Unlock()
		c.reach.abortedSame.Add(1)
		return nil, status.Errorf(codes.Aborted, "lease held on %s", name)
	}
	if tmpl.GetMetadata().GetDeleteTime() == nil {
		now := timestamppb.New(time.Now())
		tmpl.Metadata.DeleteTime = now
		tmpl.Metadata.UpdateTime = now
		c.ctrl.AddTemplate(tmpl)
		if isSweep {
			c.sweepMarked[uid] = true
			c.checkNoLiveUsersLocked("marked delete_time on", space, name, uid)
		} else {
			c.ae5Marked[uid] = true
		}
	}
	c.stateMu.Unlock()

	if applyFault && so.deleteDelay > 0 {
		if err := sleepCtx(ctx, so.deleteDelay); err != nil {
			if status.Code(err) == codes.DeadlineExceeded {
				so.expectErr.Store(true)
				c.reach.deleteTimeouts.Add(1)
			}
			return nil, err
		}
	}
	if fault == tg30FaultPartialDeleteTime {
		so.expectErr.Store(true)
		c.reach.partialDelete.Add(1)
		return nil, status.Error(codes.FailedPrecondition, "golden actor busy")
	}

	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	out, err := c.ControlClient.DeleteActorTemplate(ctx, req, opts...)
	if err == nil && isSweep {
		delUID := out.GetMetadata().GetUid()
		if !c.ae5Marked[delUID] {
			c.sweepDeleted[delUID] = true
			c.checkNoLiveUsersLocked("deleted", space, name, delUID)
		}
		c.reach.sweepDeletes.Add(1)
		if isTarget && (so == nil || !so.isLiveness) {
			c.reach.bodyTargetDeletes.Add(1)
		}
	}
	return out, err
}

func (c *tg30Control) addTag(space, name string, requireActor bool) bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	tmpl := c.ctrl.Template(tg8Atespace, tg8Derived)
	if tmpl == nil || tmpl.GetMetadata().GetDeleteTime() != nil {
		return false
	}
	uid := tmpl.GetMetadata().GetUid()
	if requireActor {
		hasActor := false
		for _, a := range c.liveActors {
			if a.uid == uid {
				hasActor = true
				break
			}
		}
		if !hasActor {
			return false
		}
	}
	c.ctrl.AddTag(makeTG5Tag(space, name, uid))
	c.liveTags[space+"/"+name] = tg30TagInfo{space: space, name: name, uid: uid}
	c.reach.tagsAdded.Add(1)
	return true
}

func (c *tg30Control) clearTags() {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	for k, tag := range c.liveTags {
		_, _ = c.ctrl.DeleteTag(context.Background(), &ateapipb.DeleteTagRequest{
			Tag: &ateapipb.ObjectRef{Atespace: tag.space, Name: tag.name},
		})
		delete(c.liveTags, k)
	}
}

func (c *tg30Control) actorIDs() []string {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	out := make([]string, 0, len(c.liveActors))
	for _, a := range c.liveActors {
		out = append(out, a.id)
	}
	slices.Sort(out)
	return out
}

func (c *tg30Control) snapshotViolations() []string {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return append([]string(nil), c.violations...)
}

func (c *tg30Control) hadAE5() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return len(c.ae5Marked) > 0
}

// TestTG30PropNoUseLandsOnSweptTemplate checks TG-30 across two Server
// replicas sharing one control plane and one ConfigMap store with independent
// gated informers, 30 s clock skew, slow sweeps, stalled renewals, TG-14
// failed last_used writes, and epoch resets.
func TestTG30PropNoUseLandsOnSweptTemplate(t *testing.T) {
	setDefaultRapidChecks(t, 500)
	prev := slog.Default()
	prevOut := log.Writer()
	prevFlags := log.Flags()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	t.Cleanup(func() {
		slog.SetDefault(prev)
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	})

	var reach tg30Reach
	flagCfgs := []tg30FlagCfg{
		{time.Hour, time.Hour},
		{time.Hour, 0},
		{24 * time.Hour, time.Hour},
		{time.Hour, 20 * time.Minute},
		{24 * time.Hour, 20 * time.Minute},
		{24 * time.Hour, 24 * time.Hour},
		{time.Hour, 2 * time.Hour},
	}

	synctestrapid.Check(t, func(bt *testing.T, rt *rapid.T) {
		reach.cases.Add(1)
		rootCtx, cancelRoot := context.WithCancel(bt.Context())
		bt.Cleanup(cancelRoot)

		mode := rapid.SampledFrom([]string{
			"general", "general", "general", "general", "general",
			"stale_mark_race", "stale_mark_race", "stale_mark_race",
			"tg14_boundary", "tg14_boundary",
			"step2_step3_race",
			"partial_delete_race",
			"slow_epoch_reset",
			"uid_recreate_race",
			"fork_delete_race",
		}).Draw(rt, "mode")
		var tg14Sub string
		if mode == "tg14_boundary" {
			tg14Sub = rapid.SampledFrom([]string{"fail_write", "fail_write", "fresh_g_skip", "over_cap"}).Draw(rt, "tg14_sub")
		}
		var fc tg30FlagCfg
		switch tg14Sub {
		case "fresh_g_skip":
			fc = rapid.SampledFrom([]tg30FlagCfg{{24 * time.Hour, 20 * time.Minute}, {24 * time.Hour, time.Hour}}).Draw(rt, "flags")
		case "over_cap":
			fc = rapid.SampledFrom([]tg30FlagCfg{{time.Hour, 20 * time.Minute}, {24 * time.Hour, 20 * time.Minute}}).Draw(rt, "flags")
		default:
			fc = rapid.SampledFrom(flagCfgs).Draw(rt, "flags")
		}
		effFailed := fc.failed
		if effFailed == 0 {
			effFailed = time.Hour
		}
		if effFailed == 20*time.Minute {
			reach.minFailedIdle.Add(1)
		}
		if fc.failed == 0 || fc.failed == time.Hour {
			reach.defaultFlags.Add(1)
		}
		tMin := min(fc.idle, effFailed)
		g := min(tMin/10, time.Hour)

		var kind string
		switch {
		case tg14Sub == "fresh_g_skip" || tg14Sub == "over_cap":
			kind = rapid.SampledFrom([]string{"stuck", "failed_recent"}).Draw(rt, "kind")
		case mode == "slow_epoch_reset" || mode == "fork_delete_race":
			kind = rapid.SampledFrom([]string{"idle", "stuck", "disabled"}).Draw(rt, "kind")
		case mode == "partial_delete_race":
			kind = rapid.SampledFrom([]string{"idle", "failed_recent", "stuck", "disabled"}).Draw(rt, "kind")
		default:
			kind = rapid.SampledFrom([]string{"idle", "failed_recent", "failed_due", "stuck", "disabled"}).Draw(rt, "kind")
		}
		switch kind {
		case "idle":
			reach.kindIdle.Add(1)
		case "failed_recent":
			reach.kindFailedRecent.Add(1)
		case "failed_due":
			reach.kindFailedDue.Add(1)
		case "stuck":
			reach.kindStuck.Add(1)
		case "disabled":
			reach.kindDisabled.Add(1)
		}
		thresh := fc.idle
		if kind == "failed_recent" || kind == "failed_due" || kind == "stuck" {
			thresh = effFailed
		}

		skew := rapid.SampledFrom([]time.Duration{0, -30 * time.Second, 30 * time.Second}).Draw(rt, "skew")
		if skew < 0 {
			reach.skewNeg.Add(1)
		} else if skew > 0 {
			reach.skewPos.Add(1)
		}

		t0 := time.Now()
		var initialAge time.Duration
		epochAge := 72 * time.Hour
		initState := "normal"
		switch mode {
		case "stale_mark_race", "slow_epoch_reset", "uid_recreate_race", "step2_step3_race", "partial_delete_race", "fork_delete_race":
			initialAge = thresh + 5*time.Minute
		case "tg14_boundary":
			switch tg14Sub {
			case "fresh_g_skip":
				initialAge = rapid.SampledFrom([]time.Duration{thresh - 5*time.Minute, thresh - 5*time.Minute, g - time.Second}).Draw(rt, "tg14_age")
			case "over_cap":
				initialAge = rapid.SampledFrom([]time.Duration{0, thresh - 5*time.Minute}).Draw(rt, "tg14_age")
			default:
				initialAge = rapid.SampledFrom([]time.Duration{
					thresh - 5*time.Minute,
					thresh + time.Second,
					thresh - 5*time.Minute,
					tMin/4 - 35*time.Second,
					tMin/4 - time.Second,
					tMin/4 + time.Second,
				}).Draw(rt, "tg14_age")
			}
		case "general":
			if rapid.IntRange(0, 5).Draw(rt, "young_epoch") == 5 {
				epochAge = tMin/4 - time.Minute
				initialAge = thresh + 2*time.Hour
			} else {
				initialAge = rapid.SampledFrom([]time.Duration{
					thresh + 5*time.Minute,
					thresh + time.Second,
					thresh + 2*time.Hour,
					thresh + 5*time.Minute,
					thresh + 2*time.Hour,
					thresh - 30*time.Second,
					thresh - 10*time.Minute - 10*time.Second,
					tMin/4 - 10*time.Second,
					tMin/4 + 10*time.Second,
					g - time.Second,
					g + time.Second,
					0,
				}).Draw(rt, "initial_age")
			}
			switch rapid.IntRange(0, 9).Draw(rt, "init_state") {
			case 7:
				initState = "missing"
			case 8:
				initState = "stale_mark"
			case 9:
				initState = "deleting"
			}
		}

		ctrl := fakecontrol.New()
		ctrl.RequireTemplate = true
		addTG4Base(ctrl, tg8Atespace)
		ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-1", map[string]string{"workload": "default-env"}, 64))

		createdAt := t0.Add(-48 * time.Hour)
		target := makeTG5Derived(rt, ctrl, tg8Atespace, tg8Derived, "u-init", tg8RootfsImage, createdAt)
		switch kind {
		case "idle":
			target.Status = &ateapipb.ActorTemplateStatus{
				GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{
					GoldenTag:    &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: "u-init"},
					SnapshotTime: timestamppb.New(createdAt.Add(time.Minute)),
				},
			}
		case "failed_recent":
			target.Metadata.UpdateTime = timestamppb.New(t0.Add(-5 * time.Minute))
			target.Status = &ateapipb.ActorTemplateStatus{
				GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "GoldenActorCrashed"},
			}
		case "failed_due":
			target.Metadata.UpdateTime = timestamppb.New(t0.Add(-2 * time.Hour))
			target.Status = &ateapipb.ActorTemplateStatus{
				GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "GoldenActorCrashed"},
			}
		case "disabled":
			target.SnapshotConfig.GoldenSnapshotConfig = &ateapipb.GoldenSnapshotConfig{
				Mode: ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
			}
		}
		if initState == "deleting" {
			target.Metadata.DeleteTime = timestamppb.New(t0.Add(-5 * time.Minute))
		}
		ctrl.AddTemplate(target)

		seedObjs := []runtime.Object{
			makeTG4EpochCM(t0.Add(-epochAge), t0.Add(-time.Minute)),
		}
		switch initState {
		case "missing":
		case "stale_mark":
			seedObjs = append(seedObjs, makeTG4RecordCM(tg8Atespace, tg8Derived, "u-init",
				t0.Add(-initialAge), envstore.TemplateGCDeleting, t0.Add(-3*time.Minute), 0))
		case "deleting":
			seedObjs = append(seedObjs, makeTG4RecordCM(tg8Atespace, tg8Derived, "u-init",
				t0.Add(-initialAge), envstore.TemplateGCDeleting, t0.Add(-3*time.Minute), 1))
		default:
			seedObjs = append(seedObjs, makeTG4RecordCM(tg8Atespace, tg8Derived, "u-init",
				t0.Add(-initialAge), "", time.Time{}, 0))
		}

		extra := 0
		extraBase := 1
		if mode == "general" {
			extra = rapid.SampledFrom([]int{0, 0, 1, 3, 27}).Draw(rt, "extra")
			if extra > 0 && rapid.Bool().Draw(rt, "extra_after") {
				extraBase = 0x020000000000
			}
		}
		if extra > 24 {
			reach.multiBatch.Add(1)
		}
		for i := range extra {
			img, name := tg5ImageAndName(rt, extraBase+i)
			uid := fmt.Sprintf("u-extra-%d", i)
			ctrl.AddTemplate(makeTG5Ready(rt, ctrl, tg8Atespace, name, uid, img, t0.Add(-48*time.Hour)))
			seedObjs = append(seedObjs, makeTG4RecordCM(tg8Atespace, name, uid, t0.Add(-48*time.Hour), "", time.Time{}, 0))
		}
		if mode == "slow_epoch_reset" {
			for i, sp := range []string{"sp-1", "sp-2", "sp-3"} {
				addTG4Base(ctrl, sp)
				uid := fmt.Sprintf("u-sp-%d", i)
				ctrl.AddTemplate(makeTG5Ready(rt, ctrl, sp, tg8Derived, uid, tg8RootfsImage, t0.Add(-48*time.Hour)))
				seedObjs = append(seedObjs, makeTG4RecordCM(sp, tg8Derived, uid, t0.Add(-48*time.Hour), "", time.Time{}, 0))
			}
		}

		shared := newTG4Maps(seedObjs...)
		shared.mu.Lock()
		shared.onList = func(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
			if opts.FieldSelector != "metadata.name="+tg4RecordName {
				return nil, nil, false
			}
			so, _ := ctx.Value(tg30SweepCtxKey{}).(*tg30SweepOpts)
			if so == nil || so.step2Delay <= 0 || !so.step2Used.CompareAndSwap(false, true) {
				return nil, nil, false
			}
			if err := ctx.Err(); err != nil {
				return nil, err, true
			}
			out, err := shared.ConfigMapInterface.List(ctx, opts)
			if err != nil {
				return nil, err, true
			}
			if serr := sleepCtx(ctx, so.step2Delay); serr != nil {
				return nil, ctx.Err(), true
			}
			return out, nil, true
		}
		shared.onCreate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if cm.Name != tg4RecordName {
				return nil, nil, false
			}
			if err := ctx.Err(); err != nil {
				return nil, err, true
			}
			if uo, _ := ctx.Value(tg30UseCtxKey{}).(*tg30UseOpts); uo != nil && uo.failWrite {
				uo.writeFailed.Store(true)
				return nil, errors.New("injected transient record create failure"), true
			}
			return nil, nil, false
		}
		shared.onUpdate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if cm.Name == envstore.TemplateEpochName {
				if so, _ := ctx.Value(tg30SweepCtxKey{}).(*tg30SweepOpts); so != nil && so.failEpoch.Load() {
					so.expectErr.Store(true)
					return nil, errors.New("injected epoch update failure"), true
				}
				return nil, nil, false
			}
			if cm.Name != tg4RecordName {
				return nil, nil, false
			}
			if err := ctx.Err(); err != nil {
				return nil, err, true
			}
			if uo, _ := ctx.Value(tg30UseCtxKey{}).(*tg30UseOpts); uo != nil {
				if uo.failWrite {
					uo.writeFailed.Store(true)
					return nil, errors.New("injected transient last_used write failure"), true
				}
				cur := shared.getRaw(tg4RecordName)
				out, err := shared.ConfigMapInterface.Update(ctx, cm, metav1.UpdateOptions{})
				if err == nil && cur != nil && cur.Data["gc"] == envstore.TemplateGCDeleting &&
					cur.Data["uid"] == cm.Data["uid"] && cm.Data["gc"] == "" {
					reach.staleMarkCleared.Add(1)
				}
				return out, err, true
			}
			if so, _ := ctx.Value(tg30SweepCtxKey{}).(*tg30SweepOpts); so != nil && cm.Data["gc"] == envstore.TemplateGCDeleting {
				if so.failRenewals.Load() && so.marked.Load() {
					so.expectErr.Store(true)
					return nil, errors.New("injected renewal failure"), true
				}
				writeCtx := ctx
				if so.preDeleteDelay > 0 && so.marked.Load() && so.pastStep4.Load() && so.preDeleteUsed.CompareAndSwap(false, true) {
					// Simulate a slow store write returning after writeStart to
					// exercise the 30 s pre-delete freshness bound.
					if so.preDeleteDelay >= 30*time.Second {
						so.expectErr.Store(true)
					}
					if serr := sleepCtx(rootCtx, so.preDeleteDelay); serr != nil {
						return nil, rootCtx.Err(), true
					}
					writeCtx = context.Background()
				}
				cur := shared.getRaw(tg4RecordName)
				out, err := shared.ConfigMapInterface.Update(writeCtx, cm, metav1.UpdateOptions{})
				if err == nil {
					so.marked.Store(true)
				} else if apierrors.IsConflict(err) {
					if !so.marked.Load() {
						reach.step3Conflicts.Add(1)
					} else if !so.failRenewals.Load() && cur != nil && cur.Data["gc"] == "" {
						reach.preDeleteConflicts.Add(1)
					}
				}
				return out, err, true
			}
			return nil, nil, false
		}
		shared.mu.Unlock()

		wrap := newTG30Control(ctrl, &reach)
		if initState == "deleting" {
			wrap.sweepMarked["u-init"] = true
		}
		var gated [2]*tg30GatedMaps
		var stores [2]*envstore.TemplateStore
		var srvs [2]*Server
		var metrics [2]*telemetry.Metrics
		for i := range 2 {
			gated[i] = &tg30GatedMaps{ConfigMapInterface: shared, rootCtx: rootCtx}
			g := gated[i]
			bt.Cleanup(g.stopAll)
			stores[i] = envstore.NewTemplateStore(g, tg8Atespace)
			if err := stores[i].Run(rootCtx, 5*time.Second); err != nil {
				rt.Fatalf("store[%d].Run: %v", i, err)
			}
			metrics[i] = telemetry.NewMetrics()
			srvs[i] = New(ate.NewControlClient(wrap), "127.0.0.1:1", "")
			srvs[i].Store = envstore.New(g, tg8Atespace)
			srvs[i].TemplateStore = stores[i]
			srvs[i].TemplateGCIdle = fc.idle
			srvs[i].TemplateGCFailedIdle = fc.failed
			srvs[i].Metrics = metrics[i]
			if i == 1 && skew != 0 {
				s := skew
				srvs[i].now = func() time.Time { return time.Now().Add(s) }
			}
		}
		synctest.Wait()

		var actorSeq, tagSeq atomic.Int64
		if mode == "general" && initState != "deleting" {
			switch rapid.IntRange(0, 4).Draw(rt, "seed_holder") {
			case 2, 3:
				id := fmt.Sprintf("env-%d", actorSeq.Add(1))
				if _, err := wrap.CreateActor(rootCtx, &ateapipb.CreateActorRequest{
					Actor: &ateapipb.Actor{
						Metadata:      &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: id},
						ActorTemplate: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: tg8Derived},
					},
				}); err != nil {
					rt.Fatalf("seed actor: %v", err)
				}
				if rapid.SampledFrom([]bool{false, true, true}).Draw(rt, "seed_crashed") {
					ctrl.SetState(id, ateapipb.ActorState_ACTOR_STATE_CRASHED)
					reach.crashedActors.Add(1)
				}
			case 4:
				sp := rapid.SampledFrom([]string{tg8Atespace, "other"}).Draw(rt, "seed_tag_sp")
				wrap.addTag(sp, fmt.Sprintf("tag-%d", tagSeq.Add(1)), false)
			}
		}
		var wg sync.WaitGroup
		var activeSweeps, activeForks atomic.Int32
		var errMu sync.Mutex
		var badErrs []string
		recordBadErr := func(msg string) {
			errMu.Lock()
			badErrs = append(badErrs, msg)
			errMu.Unlock()
		}

		sleepKeepingHB := func(dt time.Duration) {
			rem := dt
			for rem > 0 {
				chunk := min(rem, 10*time.Minute)
				time.Sleep(chunk)
				rem -= chunk
				_, _ = stores[0].TouchEpoch(rootCtx, srvs[0].now())
			}
		}

		startSweep := func(rep int, so *tg30SweepOpts) {
			if so == nil {
				so = &tg30SweepOpts{}
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				if activeSweeps.Add(1) > 1 {
					reach.concurrentSweeps.Add(1)
				}
				defer activeSweeps.Add(-1)
				ctx := context.WithValue(rootCtx, tg30SweepCtxKey{}, so)
				if _, err := srvs[rep].SweepTemplates(ctx); err != nil && !so.expectErr.Load() && rootCtx.Err() == nil {
					recordBadErr(fmt.Sprintf("unexpected SweepTemplates error (rep=%d): %v", rep, err))
				}
			}()
		}

		startUseOpts := func(rep int, path string, createDelay, getDelay time.Duration, failWrite, youngEpoch bool) {
			if path == "direct" {
				// Respect the documented TG-11/TG-44 initial-Added lag bound.
				if _, found, _ := stores[rep].Get(tg8Atespace, tg8Derived); !found &&
					gated[rep].hasOldQueuedAdded(tg4RecordName, tMin-10*time.Minute-31*time.Second) {
					gated[rep].flush()
					synctest.Wait()
				}
				reach.directUses.Add(1)
			}
			if gated[rep].isPaused() {
				reach.watchPausedUses.Add(1)
			}
			_, hadRecBefore, _ := stores[rep].Get(tg8Atespace, tg8Derived)
			id := fmt.Sprintf("env-%d", actorSeq.Add(1))
			wg.Add(1)
			go func() {
				defer wg.Done()
				uo := &tg30UseOpts{
					path:             path,
					createDelay:      createDelay,
					getTemplateDelay: getDelay,
					failWrite:        failWrite,
					youngEpoch:       youngEpoch,
				}
				ctx := context.WithValue(rootCtx, tg30UseCtxKey{}, uo)
				var err error
				switch path {
				case "rootfs":
					_, err = srvs[rep].CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
						Id: id, RootfsImage: tg8RootfsImage,
					})
				case "direct":
					_, err = srvs[rep].CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
						Id: id, Template: &ateenvv1alpha.Template{Name: tg8Derived},
					})
				case "ensure":
					_, err = srvs[rep].EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
						RootfsImage: tg8RootfsImage,
					})
				case "warm":
					err = srvs[rep].WarmImage(&ateenvv1alpha.WarmImageRequest{
						RootfsImage: tg8RootfsImage, Nodes: 1, ProbesPerNode: 1, MaxRounds: 2,
					}, &tg8WarmStream{ctx: ctx})
				}
				code := status.Code(err)
				switch code {
				case codes.OK:
					if (path == "rootfs" || path == "direct") && createDelay > 10*time.Minute {
						recordBadErr(fmt.Sprintf("%s succeeded past 10m cap (rep=%d delay=%s)", path, rep, createDelay))
					}
					switch path {
					case "ensure":
						reach.ensuresOK.Add(1)
					case "warm":
						reach.warmsOK.Add(1)
					default:
						reach.createsOK.Add(1)
					}
					if uo.writeFailed.Load() {
						reach.tg14Continued.Add(1)
						if uo.youngEpoch {
							reach.tg14EpochContinued.Add(1)
						}
					}
				case codes.Unavailable:
					reach.createsUnavailable.Add(1)
					if failWrite && strings.Contains(err.Error(), "writing template") {
						reach.tg14Refused.Add(1)
					}
				case codes.DeadlineExceeded:
					reach.createsDeadline.Add(1)
				case codes.Canceled:
					if rootCtx.Err() == nil {
						recordBadErr(fmt.Sprintf("unexpected Canceled on %s (rep=%d): %v", path, rep, err))
					}
				case codes.FailedPrecondition:
					reach.createsFailedPre.Add(1)
					isGCFailed := strings.Contains(err.Error(), "could not be deleted after 5 tries")
					if path == "direct" || isGCFailed || wrap.hadAE5() || !hadRecBefore {
						return
					}
					recordBadErr(fmt.Sprintf("unexpected FailedPrecondition on %s (rep=%d): %v", path, rep, err))
				default:
					recordBadErr(fmt.Sprintf("unexpected error on %s (rep=%d): %v", path, rep, err))
				}
			}()
		}
		startUse := func(rep int, path string, createDelay time.Duration, failWrite bool) {
			startUseOpts(rep, path, createDelay, 0, failWrite, false)
		}

		startFork := func(rep int, srcID string, createDelay time.Duration) {
			copyID := fmt.Sprintf("env-fork-%d", actorSeq.Add(1))
			activeForks.Add(1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer activeForks.Add(-1)
				ctx := context.WithValue(rootCtx, tg30UseCtxKey{}, &tg30UseOpts{
					path:        "fork",
					createDelay: createDelay,
				})
				_, err := srvs[rep].ForkEnvironment(ctx, &ateenvv1alpha.ForkEnvironmentRequest{
					Id: srcID, Count: 1, Ids: []string{copyID},
				})
				switch status.Code(err) {
				case codes.OK:
					reach.forksOK.Add(1)
				case codes.NotFound, codes.FailedPrecondition, codes.Unavailable, codes.Aborted:
					// Source may be deleted, CRASHED, or mid-transition; missing
					// template at CreateActor is caught by tg30Control.
				case codes.Canceled:
					if rootCtx.Err() == nil {
						recordBadErr(fmt.Sprintf("unexpected Canceled on fork (rep=%d): %v", rep, err))
					}
				default:
					recordBadErr(fmt.Sprintf("unexpected error on fork (rep=%d): %v", rep, err))
				}
			}()
		}

		switch mode {
		case "general":
			nSteps := rapid.IntRange(1, 12).Draw(rt, "steps")
			for step := range nSteps {
				act := rapid.SampledFrom([]string{
					"use", "use", "use",
					"sweep", "sweep",
					"sleep", "sleep",
					"watch",
					"actor_op",
					"tag_op",
				}).Draw(rt, fmt.Sprintf("act_%d", step))
				switch act {
				case "use":
					rep := rapid.IntRange(0, 1).Draw(rt, fmt.Sprintf("u_rep_%d", step))
					path := rapid.SampledFrom([]string{"rootfs", "rootfs", "direct", "ensure", "warm"}).Draw(rt, fmt.Sprintf("u_path_%d", step))
					delay := rapid.SampledFrom([]time.Duration{
						0, 5 * time.Second, 30 * time.Second, 2 * time.Minute,
						9*time.Minute + 59*time.Second, 10*time.Minute + time.Second,
						15 * time.Minute, 21 * time.Minute,
					}).Draw(rt, fmt.Sprintf("u_delay_%d", step))
					failW := rapid.IntRange(0, 3).Draw(rt, fmt.Sprintf("u_fail_%d", step)) == 3
					startUseOpts(rep, path, delay, 0, failW, epochAge < tMin/4)
				case "sweep":
					rep := rapid.IntRange(0, 1).Draw(rt, fmt.Sprintf("s_rep_%d", step))
					so := &tg30SweepOpts{
						listTagsDelay:   rapid.SampledFrom([]time.Duration{0, 0, 10 * time.Second, 2*time.Minute + 30*time.Second}).Draw(rt, fmt.Sprintf("s_ltd_%d", step)),
						listActorsDelay: rapid.SampledFrom([]time.Duration{0, 0, 10 * time.Second, 2*time.Minute + 10*time.Second}).Draw(rt, fmt.Sprintf("s_lad_%d", step)),
						deleteDelay:     rapid.SampledFrom([]time.Duration{0, 0, 10 * time.Second, 55 * time.Second, 65 * time.Second}).Draw(rt, fmt.Sprintf("s_dd_%d", step)),
						deleteFault:     rapid.SampledFrom([]tg30DeleteFault{tg30FaultNone, tg30FaultNone, tg30FaultNone, tg30FaultAbortedSame, tg30FaultPartialDeleteTime}).Draw(rt, fmt.Sprintf("s_fault_%d", step)),
						targetOnlyFault: true,
					}
					if rapid.IntRange(0, 3).Draw(rt, fmt.Sprintf("s_fr_%d", step)) == 3 {
						so.failRenewals.Store(true)
					}
					startSweep(rep, so)
				case "sleep":
					dt := rapid.SampledFrom([]time.Duration{
						time.Second, 15 * time.Second, 30 * time.Second, time.Minute,
						2*time.Minute + time.Second, 5 * time.Minute, 10 * time.Minute,
						16 * time.Minute, min(thresh, 30*time.Minute),
					}).Draw(rt, fmt.Sprintf("dt_%d", step))
					keepHB := rapid.IntRange(0, 3).Draw(rt, fmt.Sprintf("hb_%d", step)) != 3
					if keepHB && dt > 10*time.Minute {
						sleepKeepingHB(dt)
					} else {
						time.Sleep(dt)
					}
				case "watch":
					rep := rapid.IntRange(0, 1).Draw(rt, fmt.Sprintf("w_rep_%d", step))
					switch rapid.IntRange(0, 2).Draw(rt, fmt.Sprintf("w_op_%d", step)) {
					case 0:
						gated[rep].setPaused(true)
					case 1:
						gated[rep].flush()
					case 2:
						gated[rep].setPaused(false)
					}
				case "actor_op":
					ids := wrap.actorIDs()
					if len(ids) > 0 {
						switch rapid.IntRange(0, 2).Draw(rt, fmt.Sprintf("a_op_%d", step)) {
						case 0:
							_, _ = wrap.DeleteActor(rootCtx, &ateapipb.DeleteActorRequest{
								Actor: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: ids[0]},
							})
						case 1:
							ctrl.SetState(ids[0], ateapipb.ActorState_ACTOR_STATE_CRASHED)
							reach.crashedActors.Add(1)
						case 2:
							rep := rapid.IntRange(0, 1).Draw(rt, fmt.Sprintf("f_rep_%d", step))
							fd := rapid.SampledFrom([]time.Duration{0, 20 * time.Second}).Draw(rt, fmt.Sprintf("f_delay_%d", step))
							startFork(rep, ids[0], fd)
						}
					}
				case "tag_op":
					if rapid.Bool().Draw(rt, fmt.Sprintf("t_add_%d", step)) {
						sp := rapid.SampledFrom([]string{tg8Atespace, "other"}).Draw(rt, fmt.Sprintf("t_sp_%d", step))
						wrap.addTag(sp, fmt.Sprintf("tag-%d", tagSeq.Add(1)), true)
					} else if activeSweeps.Load() == 0 && activeForks.Load() == 0 {
						// ate-env-api has no DeleteTag RPC; external DeleteTag
						// during a sweep or in-flight fork is the documented
						// residual window outside TG-30.
						wrap.clearTags()
					}
				}
				synctest.Wait()
			}

		case "stale_mark_race":
			r0 := rapid.IntRange(0, 1).Draw(rt, "r0")
			r1 := 1 - r0
			if rapid.Bool().Draw(rt, "pause_r1") {
				gated[r1].setPaused(true)
			}
			variant := rapid.SampledFrom([]string{
				"list_stall", "list_stall", "delete_stall", "delete_timeout", "slow_predelete",
			}).Draw(rt, "variant")
			so := &tg30SweepOpts{targetOnlyFault: true}
			switch variant {
			case "delete_stall":
				so.deleteDelay = 55 * time.Second
				so.keepFailOnDelete = true
				so.onBeforeDelete = func(context.Context) {
					so.failRenewals.Store(true)
				}
				startSweep(r0, so)
				time.Sleep(50 * time.Second)
			case "delete_timeout":
				so.preMarkDeleteDelay = rapid.SampledFrom([]time.Duration{
					2*time.Minute + 35*time.Second,
					2*time.Minute + 35*time.Second,
					65 * time.Second,
				}).Draw(rt, "pmdd")
				so.keepFailOnDelete = true
				so.onBeforeDelete = func(context.Context) {
					so.failRenewals.Store(true)
				}
				startSweep(r0, so)
				wait := rapid.SampledFrom([]time.Duration{
					2*time.Minute + 32*time.Second,
					2*time.Minute + 32*time.Second,
					time.Minute + 35*time.Second,
				}).Draw(rt, "wait")
				time.Sleep(wait)
			case "slow_predelete":
				so.preDeleteDelay = rapid.SampledFrom([]time.Duration{
					100 * time.Second,
					100 * time.Second,
					30 * time.Second,
					29 * time.Second,
				}).Draw(rt, "pdd")
				so.preMarkDeleteDelay = 55 * time.Second
				so.keepFailOnDelete = true
				so.onBeforeDelete = func(context.Context) {
					so.failRenewals.Store(true)
				}
				startSweep(r0, so)
				if so.preDeleteDelay < 30*time.Second {
					time.Sleep(80 * time.Second)
				} else {
					time.Sleep(2*time.Minute + 32*time.Second)
				}
			default:
				so.listActorsDelay = rapid.SampledFrom([]time.Duration{
					2*time.Minute + 35*time.Second,
					3*time.Minute + 30*time.Second,
				}).Draw(rt, "lad")
				so.failRenewals.Store(rapid.SampledFrom([]bool{true, true, false}).Draw(rt, "fail_renew"))
				startSweep(r0, so)
				// Wait until the mark is stale on r1 when renewals fail (even under -30s skew).
				wait := rapid.SampledFrom([]time.Duration{
					2*time.Minute + 32*time.Second,
					2*time.Minute + 5*time.Second,
					time.Minute + 35*time.Second,
				}).Draw(rt, "wait")
				time.Sleep(wait)
			}
			synctest.Wait()
			path := rapid.SampledFrom([]string{"rootfs", "direct"}).Draw(rt, "path")
			delay := rapid.SampledFrom([]time.Duration{0, 0, 10 * time.Second, time.Minute, 9*time.Minute + 59*time.Second}).Draw(rt, "u_delay")
			startUse(r1, path, delay, false)
			synctest.Wait()

		case "step2_step3_race":
			r0 := rapid.IntRange(0, 1).Draw(rt, "r0")
			r1 := 1 - r0
			path := rapid.SampledFrom([]string{"rootfs", "direct"}).Draw(rt, "path")
			delay := rapid.SampledFrom([]time.Duration{10 * time.Second, time.Minute}).Draw(rt, "u_delay")
			if rapid.Bool().Draw(rt, "step2_fresh") {
				gated[r0].setPaused(true)
				startUse(r1, path, delay, false)
				synctest.Wait()
				so := &tg30SweepOpts{targetOnlyFault: true}
				startSweep(r0, so)
				synctest.Wait()
				if !so.marked.Load() {
					reach.step2Fresh.Add(1)
				}
			} else {
				so := &tg30SweepOpts{step2Delay: 5 * time.Second, targetOnlyFault: true}
				startSweep(r0, so)
				time.Sleep(time.Second)
				synctest.Wait()
				startUse(r1, path, delay, false)
				synctest.Wait()
			}

		case "partial_delete_race":
			r0 := rapid.IntRange(0, 1).Draw(rt, "r0")
			r1 := 1 - r0
			if rapid.Bool().Draw(rt, "pause_r1") {
				gated[r1].setPaused(true)
			}
			fault := rapid.SampledFrom([]tg30DeleteFault{
				tg30FaultPartialDeleteTime,
				tg30FaultPartialDeleteTime,
				tg30FaultAbortedSame,
			}).Draw(rt, "fault")
			path := rapid.SampledFrom([]string{"rootfs", "direct"}).Draw(rt, "path")
			delay := rapid.SampledFrom([]time.Duration{0, 5 * time.Second}).Draw(rt, "u_delay")
			startUseOpts(r1, path, delay, 5*time.Second, false, false)
			time.Sleep(time.Second)
			synctest.Wait()
			startSweep(r0, &tg30SweepOpts{deleteFault: fault, targetOnlyFault: true})
			synctest.Wait()

		case "slow_epoch_reset":
			// Pause r1's watch so it retains the unmarked old record, then stall
			// r0 across 4 atespaces (4 x 4m = 16m > 15m epoch heartbeat) with
			// r0's mid-sweep epoch updates blocked after its initial touch.
			gated[1].setPaused(true)
			so := &tg30SweepOpts{listActorsDelay: 4 * time.Minute}
			startSweep(0, so)
			synctest.Wait()
			so.failEpoch.Store(true)
			time.Sleep(15*time.Minute + 35*time.Second)
			synctest.Wait()
			so.failEpoch.Store(false)
			// r1 resets enabled_since (even at skew=-30s, 15m05s > 15m).
			if _, err := stores[1].TouchEpoch(rootCtx, srvs[1].now()); err != nil {
				rt.Fatalf("r1 TouchEpoch: %v", err)
			}
			path := rapid.SampledFrom([]string{"rootfs", "direct"}).Draw(rt, "path")
			delay := rapid.SampledFrom([]time.Duration{0, 10 * time.Second, 2 * time.Minute}).Draw(rt, "u_delay")
			startUseOpts(1, path, delay, 0, true, true)
			synctest.Wait()
			wg.Wait()
			if tmpl := ctrl.Template(tg8Atespace, tg8Derived); tmpl != nil && tmpl.GetMetadata().GetUid() == "u-init" {
				if cm := shared.getRaw(tg4RecordName); cm != nil && cm.Data["gc"] == "" {
					reach.epochResetDrops.Add(1)
				}
			}

		case "tg14_boundary":
			r0 := rapid.IntRange(0, 1).Draw(rt, "r0")
			r1 := 1 - r0
			if rapid.Bool().Draw(rt, "pause_r1") {
				gated[r1].setPaused(true)
			}
			path := rapid.SampledFrom([]string{"rootfs", "direct"}).Draw(rt, "path")
			var delay, offset time.Duration
			var failW bool
			switch tg14Sub {
			case "fresh_g_skip":
				delay = rapid.SampledFrom([]time.Duration{9 * time.Minute, 9*time.Minute + 59*time.Second}).Draw(rt, "u_delay")
				offset = rapid.SampledFrom([]time.Duration{6 * time.Minute, 8*time.Minute + 50*time.Second}).Draw(rt, "s_offset")
			case "over_cap":
				delay = rapid.SampledFrom([]time.Duration{21 * time.Minute, 15 * time.Minute, 10*time.Minute + time.Second}).Draw(rt, "u_delay")
				offset = rapid.SampledFrom([]time.Duration{20*time.Minute + 35*time.Second, 11 * time.Minute}).Draw(rt, "s_offset")
			default:
				failW = true
				delay = rapid.SampledFrom([]time.Duration{
					9 * time.Minute, 9*time.Minute + 59*time.Second, 5 * time.Minute, 0,
				}).Draw(rt, "u_delay")
				offset = rapid.SampledFrom([]time.Duration{
					6 * time.Minute, time.Minute, 0, 9*time.Minute + 50*time.Second, 15 * time.Minute,
				}).Draw(rt, "s_offset")
			}
			startUse(r1, path, delay, failW)
			if offset > 10*time.Minute {
				sleepKeepingHB(offset)
			} else {
				time.Sleep(offset)
			}
			synctest.Wait()
			so := &tg30SweepOpts{
				listActorsDelay: rapid.SampledFrom([]time.Duration{0, 30 * time.Second, 3*time.Minute + 30*time.Second}).Draw(rt, "lad"),
				targetOnlyFault: true,
			}
			startSweep(r0, so)
			synctest.Wait()

		case "fork_delete_race":
			r0 := rapid.IntRange(0, 1).Draw(rt, "r0")
			r1 := 1 - r0
			srcID := fmt.Sprintf("env-src-%d", actorSeq.Add(1))
			if _, err := wrap.CreateActor(rootCtx, &ateapipb.CreateActorRequest{
				Actor: &ateapipb.Actor{
					Metadata:      &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: srcID},
					ActorTemplate: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: tg8Derived},
				},
			}); err != nil {
				rt.Fatalf("seed fork source: %v", err)
			}
			so := &tg30SweepOpts{
				listTagsDelay:   10 * time.Second,
				listActorsDelay: rapid.SampledFrom([]time.Duration{0, 5 * time.Second}).Draw(rt, "lad"),
				targetOnlyFault: true,
			}
			startSweep(r0, so)
			time.Sleep(2 * time.Second)
			synctest.Wait()
			copyDelay := rapid.SampledFrom([]time.Duration{20 * time.Second, 20 * time.Second, 0}).Draw(rt, "copy_delay")
			startFork(r1, srcID, copyDelay)
			time.Sleep(time.Second)
			synctest.Wait()
			if _, err := srvs[r1].DeleteEnvironment(rootCtx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: srcID}); err != nil {
				rt.Fatalf("delete fork source: %v", err)
			}
			synctest.Wait()

		case "uid_recreate_race":
			// Simulate another replica recreating u-init -> u-recreated with a
			// live actor right after r0's pre-delete mark update, before
			// DeleteActorTemplate arrives at Substrate.
			so := &tg30SweepOpts{
				targetOnlyFault: true,
				onBeforeDelete: func(context.Context) {
					wrap.stateMu.Lock()
					defer wrap.stateMu.Unlock()
					if cur := ctrl.Template(tg8Atespace, tg8Derived); cur == nil || cur.Metadata.Uid != "u-init" {
						return
					}
					repl, err := DeriveImageTemplate(ctrl.Template(tg8Atespace, tg8Base), tg8Derived, tg8RootfsImage)
					if err != nil {
						wrap.violateLocked("derive replacement: %v", err)
						return
					}
					repl.Metadata.Atespace = tg8Atespace
					repl.Metadata.Uid = "u-recreated"
					now := timestamppb.New(time.Now())
					repl.Metadata.CreateTime = now
					repl.Metadata.UpdateTime = now
					repl.Status = &ateapipb.ActorTemplateStatus{
						GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{
							GoldenTag: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: "u-recreated"},
						},
					}
					ctrl.AddTemplate(repl)
					id := fmt.Sprintf("env-repl-%d", actorSeq.Add(1))
					if _, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
						Actor: &ateapipb.Actor{
							Metadata:      &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: id},
							ActorTemplate: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: tg8Derived},
						},
					}); err != nil {
						wrap.violateLocked("create replacement actor: %v", err)
					} else {
						wrap.liveActors[tg8Atespace+"/"+id] = tg30ActorInfo{
							id: id, space: tg8Atespace, template: tg8Derived, uid: "u-recreated",
						}
					}
				},
			}
			startSweep(0, so)
			wg.Wait()
			synctest.Wait()
			if cm := shared.getRaw(tg4RecordName); cm == nil || cm.Data["uid"] != "u-recreated" || cm.Data["gc"] != "" {
				recordBadErr(fmt.Sprintf("uid_recreate_race record not refreshed to u-recreated: %+v", cm))
			}
			startUse(1, rapid.SampledFrom([]string{"rootfs", "direct"}).Draw(rt, "path"), 0, false)
			synctest.Wait()
		}

		// Wait for all in-flight uses and sweeps to finish.
		wg.Wait()
		synctest.Wait()

		if vs := wrap.snapshotViolations(); len(vs) > 0 {
			rt.Fatalf("safety violations (mode=%s flags=%s kind=%s skew=%s):\n%s",
				mode, fc, kind, skew, strings.Join(vs, "\n"))
		}
		if len(badErrs) > 0 {
			rt.Fatalf("unexpected use errors (mode=%s flags=%s kind=%s skew=%s):\n%s",
				mode, fc, kind, skew, strings.Join(badErrs, "\n"))
		}

		// Post-quiescence liveness: clean rootfs, direct, and ensure calls
		// succeed on both replicas (unless gc=failed) and a clean sweep deletes
		// the target once unused past max(D, F).
		gated[0].setPaused(false)
		gated[1].setPaused(false)
		synctest.Wait()
		if cm := shared.getRaw(tg4RecordName); cm == nil || cm.Data["gc"] != envstore.TemplateGCFailed {
			time.Sleep(2*time.Minute + 31*time.Second)
			synctest.Wait()
			if tmpl := ctrl.Template(tg8Atespace, tg8Derived); tmpl != nil && tmpl.GetMetadata().GetDeleteTime() != nil {
				ctx := context.WithValue(rootCtx, tg30SweepCtxKey{}, &tg30SweepOpts{isLiveness: true})
				if _, err := srvs[0].SweepTemplates(ctx); err != nil {
					rt.Fatalf("quiescent cleanup sweep: %v", err)
				}
				synctest.Wait()
			}
			cleanID := fmt.Sprintf("env-clean-%d", actorSeq.Add(1))
			if _, err := srvs[0].CreateEnvironment(rootCtx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: cleanID, RootfsImage: tg8RootfsImage,
			}); err != nil {
				rt.Fatalf("post-quiescence CreateEnvironment failed: %v", err)
			}
			synctest.Wait()
			for rep := range 2 {
				if _, err := srvs[rep].EnsureImageTemplate(rootCtx, &ateenvv1alpha.EnsureImageTemplateRequest{
					RootfsImage: tg8RootfsImage,
				}); err != nil {
					rt.Fatalf("post-quiescence EnsureImageTemplate(rep=%d) failed: %v", rep, err)
				}
				dirID := fmt.Sprintf("env-clean-dir-%d", actorSeq.Add(1))
				if _, err := srvs[rep].CreateEnvironment(rootCtx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: dirID, Template: &ateenvv1alpha.Template{Name: tg8Derived},
				}); err != nil {
					rt.Fatalf("post-quiescence direct CreateEnvironment(rep=%d) failed: %v", rep, err)
				}
			}
			// Remove all live actors and tags, age past max(D, F), and verify
			// the sweep actually deletes the idle target.
			for _, id := range wrap.actorIDs() {
				_, _ = wrap.DeleteActor(rootCtx, &ateapipb.DeleteActorRequest{
					Actor: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: id},
				})
			}
			wrap.clearTags()
			synctest.Wait()
			epBefore := time.Now()
			time.Sleep(max(fc.idle, effFailed) + time.Minute)
			// Keep epoch alive without resetting enabled_since (safe while quiescent).
			shared.putRaw(makeTG4EpochCM(epBefore.Add(-time.Hour), time.Now().Add(-time.Minute)))
			synctest.Wait()
			ctx := context.WithValue(rootCtx, tg30SweepCtxKey{}, &tg30SweepOpts{isLiveness: true})
			if _, err := srvs[0].SweepTemplates(ctx); err != nil {
				rt.Fatalf("post-quiescence delete sweep: %v", err)
			}
			if ctrl.Template(tg8Atespace, tg8Derived) != nil {
				rt.Fatalf("post-quiescence sweep failed to delete unused expired target (mode=%s flags=%s kind=%s)",
					mode, fc, kind)
			}
			reach.livenessDeletes.Add(1)
		}
		if vs := wrap.snapshotViolations(); len(vs) > 0 {
			rt.Fatalf("post-quiescence safety violations:\n%s", strings.Join(vs, "\n"))
		}
	})

	t.Logf("TG-30 reach: cases=%d createsOK=%d unavail=%d deadline=%d failedPre=%d ensuresOK=%d warmsOK=%d forksOK=%d direct=%d "+
		"sweepDel=%d bodyTargetDel=%d livenessDel=%d multiBatch=%d skewNeg=%d skewPos=%d minF=%d defaultF=%d "+
		"kinds(idle=%d failRec=%d failDue=%d stuck=%d disabled=%d) "+
		"tg14(cont=%d ref=%d epoch=%d) staleCleared=%d step2Fresh=%d step3Conflict=%d preDelConflict=%d delTimeout=%d epochResetDrop=%d "+
		"abortSame=%d uidMismatch=%d partialDel=%d crashed=%d tags=%d pausedUses=%d ae5Race=%d concSweeps=%d",
		reach.cases.Load(), reach.createsOK.Load(), reach.createsUnavailable.Load(), reach.createsDeadline.Load(),
		reach.createsFailedPre.Load(), reach.ensuresOK.Load(), reach.warmsOK.Load(), reach.forksOK.Load(), reach.directUses.Load(),
		reach.sweepDeletes.Load(), reach.bodyTargetDeletes.Load(), reach.livenessDeletes.Load(),
		reach.multiBatch.Load(), reach.skewNeg.Load(), reach.skewPos.Load(), reach.minFailedIdle.Load(), reach.defaultFlags.Load(),
		reach.kindIdle.Load(), reach.kindFailedRecent.Load(), reach.kindFailedDue.Load(), reach.kindStuck.Load(), reach.kindDisabled.Load(),
		reach.tg14Continued.Load(), reach.tg14Refused.Load(), reach.tg14EpochContinued.Load(),
		reach.staleMarkCleared.Load(), reach.step2Fresh.Load(), reach.step3Conflicts.Load(), reach.preDeleteConflicts.Load(), reach.deleteTimeouts.Load(), reach.epochResetDrops.Load(),
		reach.abortedSame.Load(), reach.uidMismatchAborted.Load(), reach.partialDelete.Load(),
		reach.crashedActors.Load(), reach.tagsAdded.Load(), reach.watchPausedUses.Load(),
		reach.ae5Race.Load(), reach.concurrentSweeps.Load())
}
