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
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func makePendingTG8Derived(t *testing.T, ctrl *fakecontrol.Server, uid, image string) *ateapipb.ActorTemplate {
	t.Helper()
	d := makeTG8Derived(t, ctrl, uid, image, false, 0)
	d.Status = nil // pending golden snapshot
	return d
}

// TestAE5PendingTemplate64CallerBurstCoalesced verifies that 64 concurrent
// CreateEnvironment calls on a pending derived template with 2 ms simulated
// Kubernetes RTT coalesce into one replica reader lease with 0 Unavailable
// errors and O(1) guard writes, and that releasing the last prior ref while a
// renewal is in flight does not delete the renewing token.
func TestAE5PendingTemplate64CallerBurstCoalesced(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		h.srv.TemplateGCIdle = 0
		h.srv.TemplateStore = nil
		h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))

		var guardWrites atomic.Int64
		h.maps.mu.Lock()
		h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
			if strings.Contains(opts.FieldSelector, "ate-env-recreate.") {
				time.Sleep(2 * time.Millisecond)
			}
			return nil, nil, false
		}
		h.maps.onCreate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if strings.HasPrefix(cm.Name, "ate-env-recreate.") {
				guardWrites.Add(1)
				time.Sleep(2 * time.Millisecond)
			}
			return nil, nil, false
		}
		h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
			if strings.HasPrefix(cm.Name, "ate-env-recreate.") {
				guardWrites.Add(1)
				time.Sleep(2 * time.Millisecond)
			}
			return nil, nil, false
		}
		h.maps.mu.Unlock()

		const callers = 64
		var reached atomic.Int32
		allAtCreate := make(chan struct{})
		h.wrap.onCreateActor = func(_ context.Context, _ int, _ *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
			if reached.Add(1) == callers {
				close(allAtCreate)
			}
			<-allAtCreate
			return nil, nil, false
		}
		errs := make([]error, callers)
		var wg sync.WaitGroup
		for i := range callers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id:          fmt.Sprintf("burst-%02d", idx),
					RootfsImage: tg8RootfsImage,
				})
			}(i)
		}
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				bt.Fatalf("caller %d failed: %v", i, err)
			}
		}
		if got := guardWrites.Load(); got > 2 {
			bt.Fatalf("guard create/update writes for 64 concurrent callers = %d, want <= 2 (coalesced)", got)
		}
		if len(h.wrap.actors()) != callers {
			bt.Fatalf("actors = %d, want %d", len(h.wrap.actors()), callers)
		}
	})

	t.Run("last_ref_released_during_renewal_keeps_token_live", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)

			// Caller 1 acquires the initial reader lease.
			rel1, _, wait1, err := h.srv.acquireCrossReplicaReader(context.Background(), lock, tg8Atespace, tg8Derived, "u1")
			if err != nil || wait1 {
				bt.Fatalf("caller 1 acquire: wait=%v err=%v", wait1, err)
			}

			// Advance past the 30 s renewal lead so Caller 2 triggers renewal.
			time.Sleep(35 * time.Second)
			renewStarted := make(chan struct{})
			resumeRenew := make(chan struct{})
			var renewIntercepted atomic.Bool
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if strings.HasPrefix(cm.Name, "ate-env-recreate.") && !renewIntercepted.Swap(true) {
					close(renewStarted)
					<-resumeRenew
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			type acqRes struct {
				rel  func()
				wait bool
				err  error
			}
			c2Done := make(chan acqRes, 1)
			go func() {
				r, _, w, e := h.srv.acquireCrossReplicaReader(context.Background(), lock, tg8Atespace, tg8Derived, "u1")
				c2Done <- acqRes{rel: r, wait: w, err: e}
			}()
			<-renewStarted
			// Caller 1 releases its ref WHILE Caller 2 is mid-renewal.
			rel1()
			close(resumeRenew)
			res2 := <-c2Done
			if res2.err != nil || res2.wait {
				bt.Fatalf("caller 2 renew: wait=%v err=%v", res2.wait, res2.err)
			}
			// Guard ConfigMap MUST still hold the active reader token (not deleted by rel1).
			st, found, err := h.srv.Store.ReadRecreateState(context.Background(), tg8Atespace, tg8Derived)
			if err != nil || !found || len(st.Readers) != 1 {
				bt.Fatalf("state after last-ref release during renewal = (%+v, found=%v, err=%v), want 1 live reader", st, found, err)
			}
			res2.rel()
			// After Caller 2 releases, the empty guard is cleaned up.
			if cm := h.maps.getRaw(envstore.RecreateObjectName(tg8Atespace, tg8Derived)); cm != nil {
				bt.Fatalf("expected guard ConfigMap deleted after last reader released, got %v", cm.Data)
			}
		})
	})

	t.Run("last_ref_released_and_renewer_canceled_cleans_up_token", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)

			rel1, _, wait1, err := h.srv.acquireCrossReplicaReader(context.Background(), lock, tg8Atespace, tg8Derived, "u1")
			if err != nil || wait1 {
				bt.Fatalf("caller 1 acquire: wait=%v err=%v", wait1, err)
			}
			time.Sleep(35 * time.Second)
			renewStarted := make(chan struct{})
			var intercepted atomic.Bool
			h.maps.mu.Lock()
			h.maps.onUpdate = func(ctx context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if strings.HasPrefix(cm.Name, "ate-env-recreate.") && !intercepted.Swap(true) {
					close(renewStarted)
					<-ctx.Done()
					return nil, ctx.Err(), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			c2Ctx, cancel2 := context.WithCancel(context.Background())
			c2Err := make(chan error, 1)
			go func() {
				_, _, _, e := h.srv.acquireCrossReplicaReader(c2Ctx, lock, tg8Atespace, tg8Derived, "u1")
				c2Err <- e
			}()
			<-renewStarted
			rel1()
			cancel2()
			if status.Code(<-c2Err) != codes.Canceled {
				bt.Fatal("expected caller 2 renewal to return Canceled")
			}
			// Token must have been released by leader unwind when refs dropped to 0.
			if cm := h.maps.getRaw(envstore.RecreateObjectName(tg8Atespace, tg8Derived)); cm != nil {
				bt.Fatalf("expected guard ConfigMap deleted after canceled renewal unwind, got %v", cm.Data)
			}
		})
	})

	t.Run("renewal_stalled_past_expiry_reconfirms_uid_replacement", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)

			rel1, _, wait1, err := h.srv.acquireCrossReplicaReader(context.Background(), lock, tg8Atespace, tg8Derived, "u1")
			if err != nil || wait1 {
				bt.Fatalf("caller 1 acquire: wait=%v err=%v", wait1, err)
			}

			// Start renewal at 59 s (before 60 s local expiry), stall List for
			// 2 s while another replica at +30 s replaces u1 -> u2 and releases.
			time.Sleep(59 * time.Second)
			var stalled atomic.Bool
			h.maps.mu.Lock()
			h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if strings.Contains(opts.FieldSelector, "ate-env-recreate.") && !stalled.Swap(true) {
					time.Sleep(2 * time.Second)
					rel1()
					skewedNow := time.Now().Add(30 * time.Second)
					wres, werr := h.srv.Store.AcquireRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "u1", "skewed-writer", 90*time.Second, failedTemplateRecreateAfter, skewedNow)
					if werr != nil || !wres.Acquired {
						bt.Errorf("skewed writer acquire: res=%+v err=%v", wres, werr)
					}
					h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage))
					if rerr := h.srv.Store.ReleaseRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "skewed-writer", "", time.Time{}, failedTemplateRecreateAfter, skewedNow); rerr != nil {
						bt.Errorf("skewed writer release: %v", rerr)
					}
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			_, _, wait2, err := h.srv.acquireCrossReplicaReader(context.Background(), lock, tg8Atespace, tg8Derived, "u1")
			if err != nil {
				bt.Fatalf("caller 2 renew err = %v", err)
			}
			if !wait2 {
				bt.Fatal("caller 2 renew returned wait=false despite u1->u2 replacement during stalled CAS")
			}
		})
	})

	t.Run("two_eligible_writers_second_sees_busy_and_waits", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 15*time.Minute))

			// Second replica backed by the same fake control plane and K8s maps.
			srvB := New(ate.NewControlClient(h.wrap), "127.0.0.1:1", "")
			srvB.Store = envstore.New(h.maps, tg8Atespace)

			delStarted := make(chan struct{})
			resumeDel := make(chan struct{})
			var delOnce atomic.Bool
			h.wrap.onDeleteTmpl = func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if !delOnce.Swap(true) {
					close(delStarted)
					<-resumeDel
				}
				return nil, nil, false
			}

			aDone := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-w1", RootfsImage: tg8RootfsImage,
				})
				aDone <- err
			}()
			<-delStarted

			// While A holds RecreatingOwner (0 readers), B is also eligible to
			// recreate u1 and must hit wres.Busy, wait, and create on u2.
			bDone := make(chan error, 1)
			go func() {
				_, err := srvB.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-w2", RootfsImage: tg8RootfsImage,
				})
				bDone <- err
			}()
			synctest.Wait()
			close(resumeDel)
			if err := <-aDone; err != nil {
				bt.Fatalf("replica A create: %v", err)
			}
			if err := <-bDone; err != nil {
				bt.Fatalf("replica B create after wres.Busy: %v", err)
			}
			if h.wrap.deleteTemplates != 1 {
				bt.Fatalf("deleteTemplates = %d, want 1 (only replica A deleted u1)", h.wrap.deleteTemplates)
			}
		})
	})
}

// TestAE5TrackedDirectNameGuardIntegration verifies tracked direct-name
// CreateEnvironment with TemplateGCIdle > 0: drops lock.mu during cross-replica
// waits, refreshes recordTemplateUse after u1 -> u2 replacement, waits on
// NotFound while another replica holds the recreate lock, obeys gc=failed
// during guard waits, shares one 30 s cap, and fails with FailedPrecondition
// when missing without an active writer.
func TestAE5TrackedDirectNameGuardIntegration(t *testing.T) {
	t.Run("drops_lock_during_wait_and_refreshes_record_on_u2", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			// Another replica holds the recreate write lock.
			wres, err := h.srv.Store.AcquireRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "u1", "other-replica", 90*time.Second, failedTemplateRecreateAfter, now)
			if err != nil || !wres.Acquired {
				bt.Fatalf("AcquireRecreateWriter: res=%+v err=%v", wres, err)
			}

			done := make(chan error, 1)
			go func() {
				_, cerr := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id:       "env-direct",
					Template: &ateenvv1alpha.Template{Name: tg8Derived},
				})
				done <- cerr
			}()
			synctest.Wait()

			// While CreateEnvironment waits on the cross-replica guard, lock.mu
			// must NOT be held so local writers/sweeps can TryLock.
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			if !lock.mu.TryLock() {
				bt.Fatal("lock.mu was held while tracked direct-name CreateEnvironment waited on cross-replica guard")
			}
			lock.mu.Unlock()

			// Replace u1 with u2 (ready) and release other-replica's writer lock.
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0))
			if err := h.srv.Store.ReleaseRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "other-replica", "", time.Time{}, failedTemplateRecreateAfter, time.Now()); err != nil {
				bt.Fatalf("ReleaseRecreateWriter: %v", err)
			}

			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment after u1->u2: %v", err)
			}
			rec, ok, err := h.store.Read(context.Background(), tg8Atespace, tg8Derived)
			if err != nil || !ok || rec.UID != "u2" {
				bt.Fatalf("template record after u1->u2 = (%+v, ok=%v, err=%v), want UID=u2", rec, ok, err)
			}
		})
	})

	t.Run("active_writer_not_found_waits_for_replacement", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			// Template is currently absent (delete-to-create gap) while tracked in TemplateStore
			// and another replica holds the cross-replica recreate write lock.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			wres, err := h.srv.Store.AcquireRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "u1", "other-replica", 90*time.Second, failedTemplateRecreateAfter, now)
			if err != nil || !wres.Acquired {
				bt.Fatalf("AcquireRecreateWriter: res=%+v err=%v", wres, err)
			}

			done := make(chan error, 1)
			go func() {
				_, cerr := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id:       "env-gap",
					Template: &ateenvv1alpha.Template{Name: tg8Derived},
				})
				done <- cerr
			}()
			synctest.Wait()

			// Other replica creates replacement u2 and releases the recreate lock.
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0))
			if err := h.srv.Store.ReleaseRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "other-replica", "", time.Time{}, failedTemplateRecreateAfter, time.Now()); err != nil {
				bt.Fatalf("ReleaseRecreateWriter: %v", err)
			}
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment across active-writer NotFound gap: %v", err)
			}
		})
	})

	t.Run("gc_failed_during_guard_wait_returns_failed_precondition", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			wres, err := h.srv.Store.AcquireRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "u1", "other-replica", 90*time.Second, failedTemplateRecreateAfter, now)
			if err != nil || !wres.Acquired {
				bt.Fatalf("AcquireRecreateWriter: res=%+v err=%v", wres, err)
			}

			done := make(chan error, 1)
			go func() {
				_, cerr := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id:       "env-gc-fail",
					Template: &ateenvv1alpha.Template{Name: tg8Derived},
				})
				done <- cerr
			}()
			synctest.Wait()

			// Inject gc=failed for u1 while CreateEnvironment waits on the guard.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), envstore.TemplateGCFailed, time.Now(), 5))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
				return ok && r.GC == envstore.TemplateGCFailed
			})
			start := time.Now()
			err = <-done
			if status.Code(err) != codes.FailedPrecondition {
				bt.Fatalf("err = %v, want FailedPrecondition on gc=failed", err)
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				bt.Fatalf("gc=failed took %s to wake waitForCrossReplicaRecreate, want <= 5s", elapsed)
			}
		})
	})

	t.Run("shared_30s_cap_across_guard_wait_and_delete_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			wres, err := h.srv.Store.AcquireRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "u1", "other-replica", 90*time.Second, failedTemplateRecreateAfter, now)
			if err != nil || !wres.Acquired {
				bt.Fatalf("AcquireRecreateWriter: res=%+v err=%v", wres, err)
			}

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, cerr := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id:       "env-shared-cap",
					Template: &ateenvv1alpha.Template{Name: tg8Derived},
				})
				done <- cerr
			}()
			time.Sleep(15 * time.Second)
			// Mark template deleting and release writer at 15 s; remaining delete wait must share the original 30 s budget.
			markTG8Deleting(h.ctrl)
			if err := h.srv.Store.ReleaseRecreateWriter(context.Background(), tg8Atespace, tg8Derived, "other-replica", "", time.Time{}, failedTemplateRecreateAfter, time.Now()); err != nil {
				bt.Fatalf("ReleaseRecreateWriter: %v", err)
			}
			err = <-done
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("err = %v, want Unavailable", err)
			}
			if elapsed := time.Since(start); elapsed > templateRecreateTimeout+time.Second {
				bt.Fatalf("shared cap elapsed = %s, want <= %s (not a second 30 s budget)", elapsed, templateRecreateTimeout)
			}
		})
	})

	t.Run("not_found_without_active_writer_returns_failed_precondition", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			// Derived-looking template does not exist and no active writer holds guard.
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id:       "env-gone",
				Template: &ateenvv1alpha.Template{Name: tg8Derived},
			})
			if status.Code(err) != codes.FailedPrecondition {
				bt.Fatalf("err = %v, want FailedPrecondition", err)
			}
			if len(h.wrap.actors()) != 0 {
				bt.Fatalf("CreateActor called unguarded on missing template: %+v", h.wrap.actors())
			}
		})
	})
}

// TestAE5RecreateDeadlineBoundsAndUnlockedRelease verifies that stalled
// AcquireRecreateWriter is bounded by deleteDeadline when sawDeleting, and
// stalled ReleaseRecreateWriter runs after lock.mu.Unlock().
func TestAE5RecreateDeadlineBoundsAndUnlockedRelease(t *testing.T) {
	t.Run("stalled_acquire_bounded_by_delete_deadline", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			// Deleting failed template due for resume (failed 15m ago, delete_time 15m ago).
			tmpl := makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, true, 15*time.Minute)
			tmpl.Metadata.DeleteTime = timestamppb.New(time.Now().Add(-15 * time.Minute))
			h.ctrl.AddTemplate(tmpl)

			h.maps.mu.Lock()
			h.maps.onList = func(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if strings.Contains(opts.FieldSelector, "ate-env-recreate.") {
					<-ctx.Done()
					return nil, ctx.Err(), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.Lock()
			start := time.Now()
			shortDL := start.Add(100 * time.Millisecond)
			_, _, _, relW, err := h.srv.recreateFailedImageTemplate(context.Background(), lock, tg8Atespace, tg8Base, tg8Derived, tg8RootfsImage, shortDL, true, nil)
			lock.mu.Unlock()
			if relW != nil {
				relW()
			}
			if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
				bt.Fatalf("stalled AcquireRecreateWriter waited %s, want <= 200ms (bounded by 100ms deleteDeadline)", elapsed)
			}
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("err = %v, want Unavailable", err)
			}
		})
	})

	t.Run("stalled_release_does_not_hold_lock_mu", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 15*time.Minute))

			releaseStarted := make(chan struct{})
			unblockRelease := make(chan struct{})
			var listCalls atomic.Int32
			h.maps.mu.Lock()
			h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if strings.Contains(opts.FieldSelector, "ate-env-recreate.") {
					// 1st list is AcquireRecreateWriter; 2nd list is ReleaseRecreateWriter.
					if listCalls.Add(1) == 2 {
						close(releaseStarted)
						<-unblockRelease
					}
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			done := make(chan error, 1)
			go func() {
				_, _, rel, _, _, err := h.srv.ensureImageTemplate(context.Background(), tg8Atespace, tg8Base, tg8RootfsImage, false)
				if rel != nil {
					rel()
				}
				done <- err
			}()
			<-releaseStarted
			// While ReleaseRecreateWriter is stalled, lock.mu must already be unlocked.
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			if !lock.mu.TryLock() {
				bt.Fatal("lock.mu was held while ReleaseRecreateWriter stalled")
			}
			lock.mu.Unlock()
			close(unblockRelease)
			if err := <-done; err != nil {
				bt.Fatalf("ensureImageTemplate: %v", err)
			}
		})
	})
}

// TestAE5RecreateWriterFenceReadBackAndQuotaInvalidation verifies that
// DeleteActorTemplate finishing at 60 s still runs post-delete read-back and
// recreates, uncertain delete timeout invalidates templateCounts so retry does
// not hit ResourceExhausted, and 40 s ListActors with delete_time appearing at
// 40 s returns recreateWaitReplace at 60 s.
func TestAE5RecreateWriterFenceReadBackAndQuotaInvalidation(t *testing.T) {
	t.Run("delete_succeeds_at_60s_readback_still_recreates", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 15*time.Minute))

			h.wrap.onDeleteTmpl = func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				// Simulate delete finishing right at writerLocalExpiry (60 s).
				<-ctx.Done()
				// Server actually deleted the template before replying nil.
				out, err := h.wrap.ControlClient.DeleteActorTemplate(context.Background(), req)
				return out, err, true
			}

			name, tmpl, rel, _, _, err := h.srv.ensureImageTemplate(context.Background(), tg8Atespace, tg8Base, tg8RootfsImage, false)
			if rel != nil {
				rel()
			}
			if err != nil {
				bt.Fatalf("ensureImageTemplate failed when delete succeeded at 60s: %v", err)
			}
			if name != tg8Derived || tmpl.GetMetadata().GetUid() == "u1" {
				bt.Fatalf("got name=%q uid=%q, want recreated uid != u1", name, tmpl.GetMetadata().GetUid())
			}
		})
	})

	t.Run("uncertain_delete_timeout_invalidates_quota_cache", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.srv.DerivedTemplatesPerAtespace = 1
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 15*time.Minute))

			// Warm quota cache to 1 by probing a distinct derived name (returns ResourceExhausted).
			if _, err := h.srv.checkDerivedTemplateQuota(context.Background(), tg8Atespace, "other-000000000000", tg8RootfsImage); status.Code(err) != codes.ResourceExhausted {
				bt.Fatalf("warm quota cache err = %v, want ResourceExhausted", err)
			}

			var firstDel atomic.Bool
			h.wrap.onDeleteTmpl = func(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if !firstDel.Swap(true) {
					// Wait until writerLocalExpiry cancels delCtx, delete on server,
					// and return DeadlineExceeded (lost reply).
					<-ctx.Done()
					_, _ = h.wrap.ControlClient.DeleteActorTemplate(context.Background(), req)
					return nil, status.Error(codes.DeadlineExceeded, "lost reply"), true
				}
				return nil, nil, false
			}
			// Fail the post-delete GetActorTemplate so recreate returns error without recreating.
			var failRead atomic.Bool
			h.wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if firstDel.Load() && !failRead.Swap(true) {
					return nil, status.Error(codes.Unavailable, "read-back blip"), true
				}
				return nil, nil, false
			}

			_, _, rel, _, _, err := h.srv.ensureImageTemplate(context.Background(), tg8Atespace, tg8Base, tg8RootfsImage, false)
			if rel != nil {
				rel()
			}
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("first call err = %v, want Unavailable from read-back blip", err)
			}
			// Retry must succeed (not ResourceExhausted) because quota cache was invalidated.
			_, _, rel2, _, _, err := h.srv.ensureImageTemplate(context.Background(), tg8Atespace, tg8Base, tg8RootfsImage, false)
			if rel2 != nil {
				rel2()
			}
			if err != nil {
				bt.Fatalf("retry after uncertain delete timeout failed (quota cache stale?): %v", err)
			}
		})
	})

	t.Run("slow_list_40s_with_delete_time_returns_wait_replace_at_60s", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 15*time.Minute))

			h.wrap.onListActors = func(ctx context.Context, _ *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
				time.Sleep(40 * time.Second)
				return &ateapipb.ListActorsResponse{}, nil, true
			}
			h.wrap.onDeleteTmpl = func(ctx context.Context, _ *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				// Template gets delete_time at 40 s and stays deleting past 60 s.
				markTG8Deleting(h.ctrl)
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}

			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.Lock()
			_, wait, waitUID, relW, err := h.srv.recreateFailedImageTemplate(context.Background(), lock, tg8Atespace, tg8Base, tg8Derived, tg8RootfsImage, time.Time{}, false, nil)
			lock.mu.Unlock()
			if relW != nil {
				relW()
			}
			if err != nil || wait != recreateWaitReplace || waitUID != "u1" {
				bt.Fatalf("got (wait=%v, uid=%q, err=%v), want (recreateWaitReplace, u1, nil)", wait, waitUID, err)
			}
		})
	})
}

// TestAE5WarmImageReaderFenceMessageAndSelectorRecheck verifies that the 60 s
// reader-guard fence returns a distinct message (not 10m0s) and that non-GC
// WarmImage re-checks warmSelector via ensureImageTemplate between entry and
// round start.
func TestAE5WarmImageReaderFenceMessageAndSelectorRecheck(t *testing.T) {
	t.Run("reader_fence_returns_distinct_60s_message", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			h.wrap.onCreateActor = func(ctx context.Context, _ int, _ *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			stream := &ae5WarmStream{ctx: context.Background()}
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage:   tg8RootfsImage,
				Nodes:         1,
				ProbesPerNode: 1,
				MaxRounds:     1,
			}, stream)
			if status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("WarmImage err = %v, want DeadlineExceeded", err)
			}
			if !strings.Contains(err.Error(), "cross-replica recreate reader fence") || strings.Contains(err.Error(), "10m0s") {
				bt.Fatalf("WarmImage err = %q, want 60s reader-guard fence message without 10m0s", err.Error())
			}
		})
	})

	t.Run("non_gc_warm_image_rechecks_selector_before_round", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			var switched atomic.Bool
			h.wrap.onListWorkers = func(ctx context.Context, req *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool) {
				if !switched.Swap(true) {
					// Mutate the derived template's WorkerSelector after entry
					// ensureImageTemplate and before round 1 re-check.
					changed := makePendingTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage)
					changed.WorkerSelector = &ateapipb.Selector{MatchLabels: map[string]string{"workload": "other-pool"}}
					h.ctrl.AddTemplate(changed)
				}
				return nil, nil, false
			}
			stream := &ae5WarmStream{ctx: context.Background()}
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage:   tg8RootfsImage,
				Nodes:         1,
				ProbesPerNode: 1,
				MaxRounds:     1,
			}, stream)
			if status.Code(err) != codes.Aborted || !strings.Contains(err.Error(), "worker selector") {
				bt.Fatalf("WarmImage selector change err = %v, want Aborted naming worker selector", err)
			}
			if len(h.wrap.actors()) != 0 {
				bt.Fatalf("WarmImage started probes despite changed selector: %+v", h.wrap.actors())
			}
		})
	})
}

// TestAE5GuardErrorMappingEligibilityAndEmptyUID verifies guard error mapping,
// logging, eligibility alignment, non-derived digest check, empty UID handling,
// and Server.Sweep cleanup.
func TestAE5GuardErrorMappingEligibilityAndEmptyUID(t *testing.T) {
	t.Run("invalid_atespace_returns_invalid_argument", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			_, _, err := h.srv.guardDirectFailedTemplate(context.Background(), "INVALID_SPACE", tg8Derived)
			if status.Code(err) != codes.InvalidArgument {
				bt.Fatalf("err = %v, want InvalidArgument", err)
			}
		})
	})

	t.Run("reconfirm_timeout_maps_to_unavailable", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			var calls atomic.Int32
			h.wrap.onGetTemplate = func(ctx context.Context, _ int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if calls.Add(1) == 2 {
					<-ctx.Done()
					return nil, ctx.Err(), true
				}
				return nil, nil, false
			}
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-reconfirm-to", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("reconfirm timeout err = %v, want Unavailable", err)
			}
		})
	})

	t.Run("corrupt_guard_fails_fast_and_forbidden_logs_once", func(t *testing.T) {
		var logBuf tg4SyncBuffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
		t.Cleanup(func() { slog.SetDefault(prev) })

		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.maps.putRaw(&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      envstore.RecreateObjectName(tg8Atespace, tg8Derived),
					Namespace: tg8Atespace,
					Labels:    map[string]string{envstore.LabelRecreateGuard: "true"},
				},
				Data: map[string]string{"state": "null"},
			})
			start := time.Now()
			err := h.srv.waitForCrossReplicaRecreate(context.Background(), tg8Atespace, tg8Derived, start.Add(30*time.Second), nil, "")
			if status.Code(err) != codes.Unavailable || time.Since(start) > time.Second {
				bt.Fatalf("corrupt guard wait = (%v, elapsed=%s), want fast Unavailable", err, time.Since(start))
			}

			// Now simulate Forbidden for 30 s and ensure warning is logged once.
			h.maps.mu.Lock()
			h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if strings.Contains(opts.FieldSelector, "ate-env-recreate.") {
					return nil, apierrors.NewForbidden(tg4CMGR, "guard", errors.New("denied")), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()
			err = h.srv.waitForCrossReplicaRecreate(context.Background(), tg8Atespace, tg8Derived, time.Now().Add(2*time.Second), nil, "")
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("forbidden wait err = %v, want Unavailable", err)
			}
		})
		if n := strings.Count(logBuf.String(), "reading cross-replica recreate guard failed while waiting"); n != 1 {
			t.Fatalf("expected 1 warning log during forbidden wait, got %d (%q)", n, logBuf.String())
		}
	})

	t.Run("reader_fence_deadline_returns_deadline_exceeded_not_internal", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makePendingTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage))
			h.wrap.onCreateActor = func(ctx context.Context, _ int, _ *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				<-ctx.Done()
				return nil, ctx.Err(), true
			}
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-fence", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.DeadlineExceeded || !strings.Contains(err.Error(), "cross-replica recreate reader fence") {
				bt.Fatalf("reader fence err = %v, want DeadlineExceeded naming reader fence", err)
			}
		})
	})

	t.Run("eligibility_disabled_with_error_mismatched_digest_and_empty_uid", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil

			// 1. DISABLED with non-empty ErrorMessage MUST be guarded.
			disErr := makeTG8Derived(bt, h.ctrl, "u-dis", tg8RootfsImage, false, 15*time.Minute)
			disErr.SnapshotConfig = &ateapipb.SnapshotConfig{
				GoldenSnapshotConfig: &ateapipb.GoldenSnapshotConfig{Mode: ateapipb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED},
			}
			if !templateCanFailGolden(disErr) {
				bt.Fatal("templateCanFailGolden(DISABLED with ErrorMessage) = false, want true")
			}

			// 2. Non-derived base named my-base-0123456789ab with mismatched digest makes 0 K8s calls.
			nonDerived := makePendingTG8Derived(bt, h.ctrl, "u-nd", tg8RootfsImage)
			nonDerived.Metadata.Name = "my-base-abcdef012345"
			h.ctrl.AddTemplate(nonDerived)
			h.maps.reset()
			rel, rDL, err := h.srv.guardDirectFailedTemplate(context.Background(), tg8Atespace, "my-base-abcdef012345")
			if err != nil {
				bt.Fatalf("guardDirectFailedTemplate non-derived: %v", err)
			}
			rel()
			if !rDL.IsZero() || len(h.maps.writes()) != 0 {
				bt.Fatalf("non-derived -<12 hex> template triggered guard: rDL=%v writes=%v", rDL, h.maps.writes())
			}

			// 3. Empty UID with Store != nil returns errTemplateNoUID (Internal) instead of skipping guard.
			emptyUID := makeTG8Derived(bt, h.ctrl, "", tg8RootfsImage, false, 15*time.Minute)
			h.ctrl.AddTemplate(emptyUID)
			_, _, _, _, _, err = h.srv.ensureImageTemplate(context.Background(), tg8Atespace, tg8Base, tg8RootfsImage, true)
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "no uid") {
				bt.Fatalf("empty UID err = %v, want Internal errTemplateNoUID", err)
			}
		})
	})

	t.Run("server_sweep_invokes_sweep_recreate_guards", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			guardName := envstore.RecreateObjectName(tg8Atespace, tg8Derived)
			h.maps.putRaw(&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      guardName,
					Namespace: tg8Atespace,
					Labels:    map[string]string{envstore.LabelRecreateGuard: "true"},
				},
				Data: map[string]string{"state": "{}"},
			})
			h.srv.Sweep(context.Background(), now)
			if cm := h.maps.getRaw(guardName); cm != nil {
				bt.Fatalf("Server.Sweep did not delete expired recreate guard %s", guardName)
			}
		})
	})
}

type ae5WarmStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *ae5WarmStream) Context() context.Context                 { return s.ctx }
func (s *ae5WarmStream) Send(*ateenvv1alpha.WarmImageEvent) error { return nil }
