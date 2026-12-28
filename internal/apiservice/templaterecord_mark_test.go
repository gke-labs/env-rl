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
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/envstore"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func assertTG4FailedErr(t *testing.T, err error) {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition || st.Message() != tg4WantFailedMsg {
		t.Fatalf("err = %v, want FailedPrecondition %q", err, tg4WantFailedMsg)
	}
}

// TestTG18UseWaitsForMarkedTemplate checks TG-18: a use that finds a fresh
// gc=deleting mark for the template's uid waits until the template is gone or
// the mark is cleared (including when the informer lags or the mark appears on
// a conflict re-read), then runs on a live template.
func TestTG18UseWaitsForMarkedTemplate(t *testing.T) {
	t.Run("template_deleted_then_recreated", func(t *testing.T) {
		for _, uc := range tg8Uses() {
			t.Run(uc.name, func(t *testing.T) {
				synctest.Test(t, func(bt *testing.T) {
					h := newTG4Harness(bt, false)
					now := time.Now()
					h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 2))
					h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

					start := time.Now()
					done := make(chan error, 1)
					go func() { done <- uc.call(context.Background(), h.srv) }()

					time.Sleep(4 * time.Second)
					synctest.Wait()
					select {
					case err := <-done:
						bt.Fatalf("returned early while marked: %v", err)
					default:
					}
					if len(h.wrap.actors()) != 0 {
						bt.Fatalf("created actor while marked: %+v", h.wrap.actors())
					}

					time.Sleep(time.Second)
					h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
					if err := <-done; err != nil {
						bt.Fatalf("%s: %v", uc.name, err)
					}
					if elapsed := time.Since(start); elapsed < 5*time.Second || elapsed > 5*time.Second+templateDeletePollMax {
						bt.Errorf("elapsed = %s, want in [5s, %s]", elapsed, 5*time.Second+templateDeletePollMax)
					}
					newUID := h.ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid()
					if newUID == "" || newUID == "u1" {
						bt.Fatalf("template uid = %q, want recreated", newUID)
					}
					rec := h.maps.getRaw(tg4RecordName)
					if rec == nil || rec.Data["uid"] != newUID || rec.Data["gc"] != "" || rec.Data["delete_failures"] != "" {
						bt.Fatalf("record = %+v, want clean record for %s", rec, newUID)
					}
					actors := h.wrap.actors()
					if len(actors) != uc.wantActors {
						bt.Fatalf("actors = %d, want %d", len(actors), uc.wantActors)
					}
					for _, a := range actors {
						if a.templateUID != newUID {
							bt.Errorf("actor %s templateUID = %q, want %q", a.id, a.templateUID, newUID)
						}
					}
				})
			})
		}
	})

	t.Run("mark_cleared_on_api_server_with_lagging_informer", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			marked := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.events.Add(marked)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(5 * time.Second)
			// Clear on API server without sending a watch event.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if elapsed := time.Since(start); elapsed < 5*time.Second || elapsed > 5*time.Second+templateDeletePollMax {
				bt.Errorf("elapsed = %s, want prompt wakeup despite lagging informer", elapsed)
			}
			if actors := h.wrap.actors(); len(actors) != 1 || actors[0].templateUID != "u1" {
				bt.Fatalf("actors = %+v, want 1 on u1", actors)
			}
		})
	})

	t.Run("mark_already_cleared_on_api_server_skips_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			marked := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.events.Add(marked)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
			h.maps.reset()

			start := time.Now()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				bt.Errorf("elapsed = %s, want 0", elapsed)
			}
			// One API read in checkInitialTemplateWaitRecord and one in
			// recordTemplateUse (forceAPIRead avoids a second wait round-trip).
			if got := h.maps.fieldLists(); len(got) != 2 {
				bt.Errorf("fieldLists = %d (%+v), want 2", len(got), got)
			}
		})
	})

	t.Run("mark_revealed_on_conflict_reread_is_obeyed", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
			h.events.Add(old)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			// Sweep marks gc=deleting on API server behind our informer.
			marked := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))

			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(3 * time.Second)
			synctest.Wait()
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != marked.ResourceVersion || got.Data["gc"] != envstore.TemplateGCDeleting {
				bt.Fatalf("mark was overwritten: %+v", got)
			}
			if len(h.wrap.actors()) != 0 {
				bt.Fatal("created actor while marked")
			}
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
			if err := <-done; err != nil {
				bt.Fatal(err)
			}
			if got := h.maps.getRaw(tg4RecordName); got.Data["gc"] != "" || len(h.wrap.actors()) != 1 {
				bt.Fatalf("after clear: rec=%+v actors=%d", got, len(h.wrap.actors()))
			}
		})
	})

	t.Run("failed_template_due_for_recreate_waits_for_mark", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
			old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
			h.events.Add(old)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))

			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if h.wrap.deleteTemplates != 0 {
				bt.Fatalf("recreate raced live sweep mark: deletes=%d", h.wrap.deleteTemplates)
			}
			h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatal(err)
			}
			if h.wrap.deleteTemplates != 0 || len(h.wrap.actors()) != 1 {
				bt.Fatalf("deletes=%d actors=%d, want 0/1", h.wrap.deleteTemplates, len(h.wrap.actors()))
			}
		})
	})

	// A same-uid gc=deleting mark that appears after the pre-lock check (here
	// during the recreate's own read of the failed template) stops the
	// recreate before its delete: the use drops lock.mu and waits.
	t.Run("mark_during_recreate_read_waits_without_delete", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			var once sync.Once
			h.wrap.onGetTemplate = func(context.Context, int, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if lock.mu.TryRLock() {
					lock.mu.RUnlock()
					return nil, nil, false
				}
				// lock.mu is held for writing: this is the recreate's read.
				once.Do(func() {
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, time.Now(), 0))
					h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
						return ok && r.GC == envstore.TemplateGCDeleting
					})
				})
				return nil, nil, false
			}

			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(2 * time.Second)
			synctest.Wait()
			select {
			case err := <-done:
				bt.Fatalf("returned while marked: %v (deletes=%d)", err, h.wrap.deleteTemplates)
			default:
			}
			if h.wrap.deleteTemplates != 0 || len(h.wrap.actors()) != 0 {
				bt.Fatalf("recreate deleted through a fresh mark: deletes=%d actors=%d", h.wrap.deleteTemplates, len(h.wrap.actors()))
			}
			if !lock.mu.TryRLock() {
				bt.Fatal("imageTemplateLock held during the mark wait")
			}
			lock.mu.RUnlock()
			h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatal(err)
			}
			if h.wrap.deleteTemplates != 0 || len(h.wrap.actors()) != 1 {
				bt.Fatalf("deletes=%d actors=%d, want 0/1", h.wrap.deleteTemplates, len(h.wrap.actors()))
			}
		})
	})

	t.Run("transient_record_read_error_and_hung_read_retry", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			var mu sync.Mutex
			listN := 0
			h.maps.mu.Lock()
			h.maps.onList = func(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if opts.FieldSelector == "" {
					return nil, nil, false
				}
				mu.Lock()
				listN++
				n := listN
				mu.Unlock()
				if n == 2 {
					<-ctx.Done()
					return nil, ctx.Err(), true
				}
				if n == 3 {
					return nil, errors.New("transient kube error"), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()
			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(time.Second)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
			if err := <-done; err != nil {
				bt.Fatal(err)
			}
			// 200ms + 5s (hung read cap) + 400ms (transient) + 800ms (success).
			want := 200*time.Millisecond + DefaultWakeStateReadCap + 400*time.Millisecond + 800*time.Millisecond
			if elapsed := time.Since(start); elapsed != want {
				bt.Errorf("elapsed = %s, want %s", elapsed, want)
			}
		})
	})

	t.Run("mark_at_exact_2m_is_fresh_then_turns_stale_during_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			// Exactly 2m old: fresh at t=0, stale on the first poll at t=200ms.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now.Add(-templateMarkStaleAfter), 1))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			start := time.Now()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != templateRecreatePoll {
				bt.Errorf("elapsed = %s, want %s (waited at exact 2m, cleared once stale)", elapsed, templateRecreatePoll)
			}
			rec := h.maps.getRaw(tg4RecordName)
			if rec.Data["gc"] != "" || rec.Data["delete_failures"] != "1" {
				bt.Errorf("record = %+v, want cleared with delete_failures=1", rec.Data)
			}
		})
	})
}

// TestTG18MarkWaitTimesOut checks TG-18: a mark wait past 30 s returns
// Unavailable, shares one 30 s deadline across gc=deleting and delete_time,
// bounds pre-lock and poll reads by that deadline, and preserves earlier or
// equal caller deadlines and cancellation.
func TestTG18MarkWaitTimesOut(t *testing.T) {
	t.Run("stays_marked_30s", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.reset()

			start := time.Now()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			deadline := start.Add(30 * time.Second)
			for _, c := range h.maps.fieldLists() {
				if !c.at.Before(deadline) || c.deadline.IsZero() || c.deadline.After(deadline) {
					bt.Errorf("record read outside deadline %s: %+v", deadline, c)
				}
			}
			for _, g := range h.wrap.getCalls {
				if !g.at.Before(deadline) || g.deadline.IsZero() || g.deadline.After(deadline) {
					bt.Errorf("GetActorTemplate outside deadline %s: %+v", deadline, g)
				}
			}
			if len(h.wrap.actors()) != 0 {
				bt.Fatal("created actor")
			}
		})
	})

	t.Run("shares_one_30s_deadline_with_delete_time", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			// At 20s, transition from gc=deleting to delete_time (and clear mark).
			time.Sleep(20 * time.Second)
			markTG8Deleting(h.ctrl)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 1))
			assertTG8DeletingErr(bt, <-done)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s (shared budget)", elapsed)
			}
		})
	})

	t.Run("shares_one_30s_deadline_across_separate_waits", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			// Once the mark clears at 20s, the poll's GetActorTemplate sees u1
			// live and exits waitForTemplate; the next GetActorTemplate (under
			// RLock in getOrCreateImageTemplate) sees delete_time set and must
			// reuse the remaining 30s deadline instead of starting a new one.
			var (
				mu      sync.Mutex
				cleared bool
				marked  bool
			)
			h.maps.mu.Lock()
			h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if opts.FieldSelector == "metadata.name="+tg4RecordName {
					mu.Lock()
					if cleared && !marked {
						marked = true
						markTG8Deleting(h.ctrl)
					}
					mu.Unlock()
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(20 * time.Second)
			mu.Lock()
			cleared = true
			mu.Unlock()
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
			assertTG8DeletingErr(bt, <-done)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s across separate waits", elapsed)
			}
		})
	})

	t.Run("mark_cleared_inside_final_200ms_returns_unavailable", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(30*time.Second - 100*time.Millisecond)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
			assertTG8DeletingErr(bt, <-done)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			for _, g := range h.wrap.getCalls {
				if g.at.After(start.Add(30*time.Second - templateRecreatePoll)) {
					bt.Errorf("poll started inside final 200ms: %+v", g)
				}
			}
		})
	})

	t.Run("stalled_prelock_get_bounded_by_30s", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.wrap.onGetTemplate = func(ctx context.Context, _ int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			start := time.Now()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
		})
	})

	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{"caller_deadline_before_30s", 5 * time.Second},
		{"caller_deadline_equal_30s", 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

				ctx, cancel := context.WithTimeout(context.Background(), tc.timeout)
				defer cancel()
				start := time.Now()
				_, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if status.Code(err) != codes.DeadlineExceeded {
					bt.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				if elapsed := time.Since(start); elapsed != tc.timeout {
					bt.Errorf("elapsed = %s, want %s", elapsed, tc.timeout)
				}
			})
		})
	}

	t.Run("caller_canceled", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(3 * time.Second)
			cancel()
			if err := <-done; status.Code(err) != codes.Canceled {
				bt.Fatalf("err = %v, want Canceled", err)
			}
		})
	})

	t.Run("mark_arrives_while_writer_holds_lock_anchors_to_lock_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.Lock()
			defer lock.mu.Unlock()

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(10 * time.Second)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, time.Now(), 0))
			assertTG8DeletingErr(bt, <-done)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s anchored to lockWaitStart", elapsed)
			}
		})
	})
}

// TestTG18MarkForOtherUIDIgnored checks TG-18: a fresh gc=deleting mark for
// another uid (or for a gone template) is ignored and replaced without waiting,
// resetting delete_failures to 0.
func TestTG18MarkForOtherUIDIgnored(t *testing.T) {
	t.Run("other_uid_replaced_without_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 4))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			start := time.Now()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				bt.Errorf("elapsed = %s, want 0", elapsed)
			}
			rec := h.maps.getRaw(tg4RecordName)
			if rec.Data["uid"] != "u2" || rec.Data["gc"] != "" || rec.Data["gc_time"] != "" || rec.Data["delete_failures"] != "" {
				bt.Fatalf("record = %+v, want clean u2 with 0 failures", rec.Data)
			}
		})
	})

	t.Run("gone_template_created_without_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 3))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			start := time.Now()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				bt.Errorf("elapsed = %s, want 0", elapsed)
			}
			newUID := h.ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid()
			rec := h.maps.getRaw(tg4RecordName)
			if rec.Data["uid"] != newUID || rec.Data["gc"] != "" || rec.Data["delete_failures"] != "" {
				bt.Fatalf("record = %+v, want clean %s", rec.Data, newUID)
			}
		})
	})

	t.Run("late_write_does_not_overwrite_newer_uid_mark", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			// First GetActorTemplate returns u1, then another replica replaces
			// the template with u2 and marks u2 gc=failed before record check.
			h.wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 1 {
					tmpl, err := h.wrap.ControlClient.GetActorTemplate(ctx, req)
					h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0))
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u2", now, envstore.TemplateGCFailed, now, 5))
					time.Sleep(time.Millisecond)
					return tmpl, err, true
				}
				return nil, nil, false
			}
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG4FailedErr(bt, err)
			rec := h.maps.getRaw(tg4RecordName)
			if rec.Data["uid"] != "u2" || rec.Data["gc"] != envstore.TemplateGCFailed {
				bt.Fatalf("newer uid mark was overwritten: %+v", rec.Data)
			}
		})
	})
}

// TestTG19StaleMarkIsCleared checks TG-19 stale-mark clearing on both uses and
// sweeps: a gc=deleting mark strictly older than 2 minutes is cleared
// (preserving delete_failures and delete_failure_time; refreshing last_used on
// a use and keeping it on a sweep) only when delete_time is unset; conflicts
// obey a renewed fresh mark or gc=failed; missing/zero/unparseable gc_time
// fails safe without clearing.
func TestTG19StaleMarkIsCleared(t *testing.T) {
	t.Run("cleared_at_2m_plus_1ns_preserving_failures", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			failAt := now.Add(-5 * time.Minute)
			cm := makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-templateMarkStaleAfter-time.Nanosecond), 3)
			cm.Data["delete_failure_time"] = failAt.UTC().Format(time.RFC3339Nano)
			h.maps.putRaw(cm)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			start := time.Now()
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				bt.Errorf("elapsed = %s, want 0", elapsed)
			}
			rec := h.wrap.actors()[0].recordAt
			if rec.Data["gc"] != "" || rec.Data["gc_time"] != "" || rec.Data["delete_failures"] != "3" ||
				!parseTG4Time(bt, rec.Data["last_used"]).Equal(now) ||
				!parseTG4Time(bt, rec.Data["delete_failure_time"]).Equal(failAt) {
				bt.Fatalf("record = %+v, want cleared at %s with delete_failures=3 and delete_failure_time=%s", rec.Data, now, failAt)
			}
		})
	})

	t.Run("not_cleared_when_delete_time_set", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, true, 0))
			seed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-10*time.Minute), 2))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.reset()

			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if ws := h.maps.writes(); len(ws) != 0 {
				bt.Fatalf("stale mark was modified while delete_time set: %+v", ws)
			}
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != seed.ResourceVersion {
				bt.Fatalf("record changed: %+v", got)
			}
		})
	})

	t.Run("not_cleared_when_delete_time_appears_before_clear", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-10*time.Minute), 1))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.reset()
			h.wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 2 {
					markTG8Deleting(h.ctrl)
				}
				return nil, nil, false
			}
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if ws := h.maps.writes(); len(ws) != 0 {
				bt.Fatalf("writes = %+v, want none", ws)
			}
		})
	})

	t.Run("conflict_obeys_renewed_fresh_mark", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			stale := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-5*time.Minute), 0))
			h.events.Add(stale)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			renewed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now, 0))

			start := time.Now()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != renewed.ResourceVersion {
				bt.Fatalf("renewed mark was overwritten: %+v", got)
			}
		})
	})

	t.Run("conflict_obeys_gc_failed", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			stale := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-5*time.Minute), 4))
			h.events.Add(stale)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			failed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCFailed, now, 5))

			start := time.Now()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG4FailedErr(bt, err)
			if elapsed := time.Since(start); elapsed != 0 {
				bt.Errorf("elapsed = %s, want 0", elapsed)
			}
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != failed.ResourceVersion {
				bt.Fatalf("failed mark was overwritten: %+v", got)
			}
		})
	})

	for _, tc := range []struct {
		name   string
		gcTime string
	}{
		{"missing_gc_time", ""},
		{"zero_gc_time", time.Time{}.UTC().Format(time.RFC3339Nano)},
		{"unparseable_gc_time", "not-a-time"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				cm := makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, time.Time{}, 0)
				if tc.gcTime != "" {
					cm.Data["gc_time"] = tc.gcTime
				}
				seed := h.maps.putRaw(cm)
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, err error) bool {
					return !ok && errors.Is(err, envstore.ErrInvalidRecord)
				})
				h.maps.reset()
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if status.Code(err) != codes.Unavailable {
					bt.Fatalf("err = %v, want Unavailable", err)
				}
				if len(h.maps.writes()) != 0 || len(h.wrap.actors()) != 0 {
					bt.Fatalf("writes=%v actors=%d, want 0/0", h.maps.writes(), len(h.wrap.actors()))
				}
				if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != seed.ResourceVersion {
					bt.Fatal("malformed record was modified")
				}
			})
		})
	}

	t.Run("sweep_clears_stale_mark_even_when_young_after_epoch_reset", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			lastUsed := now.Add(-2 * time.Hour)
			failAt := now.Add(-10 * time.Second)
			h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, lastUsed))
			// No epoch exists, so SweepTemplates resets enabled_since = now.
			cm := makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", lastUsed,
				envstore.TemplateGCDeleting, now.Add(-templateMarkStaleAfter-time.Nanosecond), 2)
			cm.Data["delete_failure_time"] = failAt.UTC().Format(time.RFC3339Nano)
			h.maps.putRaw(cm)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			got := h.maps.getRaw(tg4RecordName)
			if got == nil || got.Data["gc"] != "" || got.Data["gc_time"] != "" ||
				got.Data["delete_failures"] != "2" ||
				!parseTG4Time(bt, got.Data["last_used"]).Equal(lastUsed) ||
				!parseTG4Time(bt, got.Data["delete_failure_time"]).Equal(failAt) {
				bt.Fatalf("record = %+v, want cleared keeping last_used=%s failures=2 failAt=%s", got, lastUsed, failAt)
			}
			if h.wrap.deleteTemplates != 0 {
				bt.Fatalf("DeleteActorTemplate calls = %d, want 0", h.wrap.deleteTemplates)
			}
		})
	})

	t.Run("sweep_keeps_mark_at_exact_2m", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, false, makeTG4EpochCM(t0.Add(-24*time.Hour), t0.Add(-time.Minute)))
			now := time.Now()
			h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour)))
			seed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-templateMarkStaleAfter), 1))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != seed.ResourceVersion {
				bt.Fatalf("mark at exact 2m was modified: %+v", got)
			}
		})
	})

	t.Run("sweep_keeps_stale_mark_when_delete_time_appears_before_clear", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, false, makeTG4EpochCM(t0.Add(-24*time.Hour), t0.Add(-time.Minute)))
			now := time.Now()
			h.ctrl.AddTemplate(makeTG5Ready(bt, h.ctrl, tg8Atespace, tg8Derived, "u1", tg8RootfsImage, now.Add(-2*time.Hour)))
			seed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-10*time.Minute), 1))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.wrap.onGetTemplate = func(context.Context, int, *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(h.ctrl)
				return nil, nil, false
			}

			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 0 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (0, nil)", d, err)
			}
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != seed.ResourceVersion {
				bt.Fatalf("stale mark cleared after delete_time appeared: %+v", got)
			}
		})
	})

	t.Run("sweep_does_not_clear_stale_mark_when_delete_time_set", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			t0 := time.Now()
			h := newTG4Harness(bt, false, makeTG4EpochCM(t0.Add(-24*time.Hour), t0.Add(-time.Minute)))
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, true, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-10*time.Minute), 1))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.mu.Lock()
			h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				if cm.Name == tg4RecordName && cm.Data["gc"] == "" {
					bt.Errorf("sweep cleared mark while delete_time was set: %+v", cm.Data)
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()

			// Step 3 takes over the stale mark and finishes the delete instead of clearing it.
			if d, err := h.srv.SweepTemplates(context.Background()); err != nil || d != 1 {
				bt.Fatalf("SweepTemplates = (%d, %v), want (1, nil)", d, err)
			}
			if h.ctrl.Template(tg8Atespace, tg8Derived) != nil || h.maps.getRaw(tg4RecordName) != nil {
				bt.Fatal("expected deleting template and record removed")
			}
		})
	})
}

// TestTG20UseKeepsFailedMark checks TG-20: a use never clears gc=failed for the
// same uid (even when old or on a failed template due for AE-5 recreate); a
// template of another uid or an operator's delete of the record or template
// clears it.
func TestTG20UseKeepsFailedMark(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		now := time.Now()
		// Failed golden snapshot 2h ago (would otherwise be due for AE-5 recreate).
		h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 2*time.Hour))
		seed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-24*time.Hour),
			envstore.TemplateGCFailed, now.Add(-24*time.Hour), 5))
		h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
		h.maps.reset()

		_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-1", RootfsImage: tg8RootfsImage,
		})
		assertTG4FailedErr(bt, err)
		if len(h.maps.writes()) != 0 || h.wrap.deleteTemplates != 0 || len(h.wrap.actors()) != 0 {
			bt.Fatalf("writes=%v deletes=%d actors=%d, want all 0", h.maps.writes(), h.wrap.deleteTemplates, len(h.wrap.actors()))
		}
		if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != seed.ResourceVersion {
			bt.Fatal("gc=failed record changed")
		}

		// A template of another uid replaces the gc=failed record and resets failures.
		h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0))
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-2", RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatalf("Create on u2: %v", err)
		}
		rec := h.maps.getRaw(tg4RecordName)
		if rec.Data["uid"] != "u2" || rec.Data["gc"] != "" || rec.Data["delete_failures"] != "" {
			bt.Fatalf("record after u2 = %+v, want clean u2", rec.Data)
		}

		// Mark u2 failed again, then simulate an operator deleting the record.
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u2", now, envstore.TemplateGCFailed, now, 5))
		h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
			return ok && r.GC == envstore.TemplateGCFailed
		})
		h.maps.deleteRaw(tg4RecordName)
		h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return !ok })
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-3", RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatalf("Create after operator record delete: %v", err)
		}
		if rec := h.maps.getRaw(tg4RecordName); rec == nil || rec.Data["uid"] != "u2" || rec.Data["gc"] != "" {
			bt.Fatalf("record after recreate = %+v", rec)
		}

		// Mark u2 failed again, then simulate an operator deleting the template.
		h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u2", now, envstore.TemplateGCFailed, now, 5))
		h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
			return ok && r.GC == envstore.TemplateGCFailed
		})
		h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-4", RootfsImage: tg8RootfsImage,
		}); err != nil {
			bt.Fatalf("Create after operator template delete: %v", err)
		}
		u3 := h.ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid()
		if rec := h.maps.getRaw(tg4RecordName); rec.Data["uid"] != u3 || rec.Data["gc"] != "" {
			bt.Fatalf("record after template delete = %+v, want clean %s", rec.Data, u3)
		}
	})
}

// TestTG21MarkWaitHoldsNoLock checks the use-side portion of TG-21: a use
// waiting on a gc=deleting mark holds no per-template lock (pre-lock,
// post-lock conflict re-read, direct-name, and WarmImage). (The sweep's 30 s
// lock timeout belongs to PR 5.)
func TestTG21MarkWaitHoldsNoLock(t *testing.T) {
	cases := []struct {
		name        string
		manualWatch bool
		call        func(ctx context.Context, srv *Server) error
	}{
		{
			name: "prelock_rootfs",
			call: func(ctx context.Context, srv *Server) error {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e1", RootfsImage: tg8RootfsImage})
				return err
			},
		},
		{
			name:        "postlock_conflict_rootfs",
			manualWatch: true,
			call: func(ctx context.Context, srv *Server) error {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e1", RootfsImage: tg8RootfsImage})
				return err
			},
		},
		{
			name: "direct_name",
			call: func(ctx context.Context, srv *Server) error {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "e1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
				})
				return err
			},
		},
		{
			name: "warm_image",
			call: func(ctx context.Context, srv *Server) error {
				return srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
					RootfsImage: tg8RootfsImage, Nodes: 1, ProbesPerNode: 1, MaxRounds: 1,
				}, &tg8WarmStream{ctx: ctx})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, tc.manualWatch)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				if tc.manualWatch {
					old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
					h.events.Add(old)
					h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
				} else {
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
					h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				}

				done := make(chan error, 1)
				go func() { done <- tc.call(context.Background(), h.srv) }()
				time.Sleep(time.Second)
				synctest.Wait()

				lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
				if !lock.mu.TryLock() {
					bt.Fatal("mark wait held imageTemplateLock")
				}
				// Clear the mark while holding the write lock, then release.
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
				lock.mu.Unlock()

				if err := <-done; err != nil {
					bt.Fatalf("call after clear: %v", err)
				}
			})
		})
	}
}

// TestTG22UseIsCappedAtTenMinutes checks TG-22: the time from the record check
// to CreateActor is capped at 10 minutes across CreateEnvironment (rootfs_image
// and tracked direct name) and WarmImage probe rounds, returning
// DeadlineExceeded without calling CreateActor once past the cap and bounding
// CreateActor's context deadline while preserving earlier caller deadlines and
// cancellation.
func TestTG22UseIsCappedAtTenMinutes(t *testing.T) {
	createPaths := []struct {
		name string
		req  *ateenvv1alpha.CreateEnvironmentRequest
	}{
		{"rootfs_image", &ateenvv1alpha.CreateEnvironmentRequest{Id: "e1", RootfsImage: tg8RootfsImage}},
		{"direct_name", &ateenvv1alpha.CreateEnvironmentRequest{Id: "e1", Template: &ateenvv1alpha.Template{Name: tg8Derived}}},
	}

	for _, cp := range createPaths {
		t.Run(cp.name+"/slow_write_past_cap_no_create_actor", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				// Return a successful write right at 10m (ignoring ctx) to
				// verify the post-write cap check blocks CreateActor.
				h.maps.onUpdate = func(_ context.Context, cm *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
					time.Sleep(templateUseCap)
					out, err := h.maps.ConfigMapInterface.Update(context.Background(), cm, metav1.UpdateOptions{})
					return out, err, true
				}
				start := time.Now()
				_, err := h.srv.CreateEnvironment(context.Background(), cp.req)
				if status.Code(err) != codes.DeadlineExceeded {
					bt.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				if elapsed := time.Since(start); elapsed != templateUseCap {
					bt.Errorf("elapsed = %s, want %s", elapsed, templateUseCap)
				}
				if len(h.wrap.actors()) != 0 {
					bt.Fatalf("CreateActor was called past cap: %+v", h.wrap.actors())
				}
				if h.lastUseWriteFailed(bt) != 0 {
					bt.Error("metric incremented on cap expiry")
				}
			})
		})

		t.Run(cp.name+"/slow_ensure_atespace_past_cap_no_create_actor", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				h.wrap.onGetAtespace = func(_ context.Context, req *ateapipb.GetAtespaceRequest) (*ateapipb.Atespace, error, bool) {
					time.Sleep(templateUseCap)
					return &ateapipb.Atespace{Metadata: &ateapipb.ResourceMetadata{Name: req.GetAtespace().GetName()}}, nil, true
				}
				_, err := h.srv.CreateEnvironment(context.Background(), cp.req)
				if status.Code(err) != codes.DeadlineExceeded {
					bt.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				if len(h.wrap.actors()) != 0 {
					bt.Fatalf("CreateActor was called past cap: %+v", h.wrap.actors())
				}
			})
		})

		t.Run(cp.name+"/bounds_create_actor_from_check_not_after_write", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
					time.Sleep(9 * time.Minute)
					return nil, nil, false
				}
				h.wrap.onCreateActor = func(ctx context.Context, _ int, _ *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err(), true
				}
				start := time.Now()
				_, err := h.srv.CreateEnvironment(context.Background(), cp.req)
				if status.Code(err) != codes.DeadlineExceeded {
					bt.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				if elapsed := time.Since(start); elapsed != templateUseCap {
					bt.Errorf("elapsed = %s, want %s", elapsed, templateUseCap)
				}
				actors := h.wrap.actors()
				if len(actors) != 1 || !actors[0].deadline.Equal(start.Add(templateUseCap)) {
					bt.Fatalf("CreateActor deadline = %+v, want %s", actors, start.Add(templateUseCap))
				}
			})
		})
	}

	t.Run("preserves_earlier_caller_deadline_and_cancel", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.wrap.onCreateActor = func(ctx context.Context, _ int, _ *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			wantCallerMsg := status.FromContextError(context.DeadlineExceeded).Message()
			start := time.Now()
			dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer dcancel()
			if _, err := h.srv.CreateEnvironment(dctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e1", RootfsImage: tg8RootfsImage}); status.Code(err) != codes.DeadlineExceeded || status.Convert(err).Message() != wantCallerMsg {
				bt.Fatalf("err = %v, want caller DeadlineExceeded %q", err, wantCallerMsg)
			}
			if !h.wrap.actors()[0].deadline.Equal(start.Add(2 * time.Minute)) {
				bt.Errorf("deadline = %s, want %s", h.wrap.actors()[0].deadline, start.Add(2*time.Minute))
			}

			// Equal 10-minute caller deadline wins over errTemplateUseCap.
			eqStart := time.Now()
			ectx, ecancel := context.WithTimeout(context.Background(), templateUseCap)
			defer ecancel()
			if _, err := h.srv.CreateEnvironment(ectx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e-eq", RootfsImage: tg8RootfsImage}); status.Code(err) != codes.DeadlineExceeded || status.Convert(err).Message() != wantCallerMsg {
				bt.Fatalf("equal deadline err = %v, want caller DeadlineExceeded %q", err, wantCallerMsg)
			}
			if !h.wrap.actors()[1].deadline.Equal(eqStart.Add(templateUseCap)) {
				bt.Errorf("equal deadline = %s, want %s", h.wrap.actors()[1].deadline, eqStart.Add(templateUseCap))
			}

			cctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(cctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: "e2", RootfsImage: tg8RootfsImage})
				done <- err
			}()
			time.Sleep(time.Minute)
			cancel()
			if err := <-done; status.Code(err) != codes.Canceled {
				bt.Fatalf("cancel err = %v, want Canceled", err)
			}
		})
	})

	t.Run("untracked_direct_name_capped_without_kube_or_template_reads", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.wrap.onGetAtespace = func(ctx context.Context, _ *ateapipb.GetAtespaceRequest) (*ateapipb.Atespace, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			start := time.Now()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-untracked", Template: &ateenvv1alpha.Template{Name: tg8Derived},
			})
			want := status.Convert(errTemplateUseCap(tg8Derived))
			if st := status.Convert(err); st.Code() != want.Code() || st.Message() != want.Message() {
				bt.Fatalf("err = %v, want %v", err, want.Err())
			}
			if elapsed := time.Since(start); elapsed != templateUseCap {
				bt.Errorf("elapsed = %s, want %s", elapsed, templateUseCap)
			}
			if len(h.wrap.actors()) != 0 || h.wrap.getTemplates != 0 || len(h.maps.fieldLists()) != 0 || len(h.maps.writes()) != 0 {
				bt.Fatalf("actors=%d gets=%d fieldLists=%v writes=%v, want all 0",
					len(h.wrap.actors()), h.wrap.getTemplates, h.maps.fieldLists(), h.maps.writes())
			}
		})
	})

	t.Run("warm_image_slow_round_write_past_cap_no_probe_or_delete", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCFailedIdle = 20 * time.Minute // G = 2m
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.wrap.onListWorkers = func(context.Context, *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool) {
				time.Sleep(2*time.Minute + time.Second)
				return nil, nil, false
			}
			h.maps.onUpdate = func(ctx context.Context, _ *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				<-ctx.Done()
				return nil, ctx.Err(), true
			}
			start := time.Now()
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 1, ProbesPerNode: 1, MaxRounds: 1,
				ProbeTimeout: durationpb.New(20 * time.Minute),
			}, &tg8WarmStream{ctx: context.Background()})
			if status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("WarmImage = %v, want DeadlineExceeded", err)
			}
			if elapsed := time.Since(start); elapsed != 2*time.Minute+time.Second+templateUseCap {
				bt.Errorf("elapsed = %s, want %s", elapsed, 2*time.Minute+time.Second+templateUseCap)
			}
			if len(h.wrap.actors()) != 0 || len(h.wrap.deleteActors) != 0 {
				bt.Fatalf("actors=%d deletes=%v, want 0/none", len(h.wrap.actors()), h.wrap.deleteActors)
			}
			if got := h.srv.WarmProbesInFlight(); got != 0 {
				bt.Fatalf("WarmProbesInFlight = %d, want 0", got)
			}
		})
	})

	t.Run("warm_image_probe_create_bounded_by_cap", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCFailedIdle = 20 * time.Minute // G = 2m
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.wrap.onListWorkers = func(context.Context, *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error, bool) {
				time.Sleep(2*time.Minute + time.Second)
				return nil, nil, false
			}
			// Round 1 write takes 9m50s, leaving 10s (< warmCreateAttemptTimeout 30s).
			var roundCheck time.Time
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				roundCheck = time.Now()
				time.Sleep(9*time.Minute + 50*time.Second)
				return nil, nil, false
			}
			h.wrap.onCreateActor = func(ctx context.Context, _ int, _ *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 1, ProbesPerNode: 1, MaxRounds: 1,
				ProbeTimeout: durationpb.New(20 * time.Minute),
			}, &tg8WarmStream{ctx: context.Background()})
			if status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("WarmImage = %v, want DeadlineExceeded", err)
			}
			capDL := roundCheck.Add(templateUseCap)
			actors := h.wrap.actors()
			if len(actors) != 1 || !actors[0].deadline.Equal(capDL) {
				bt.Fatalf("probe CreateActor = %+v, want 1 call with deadline %s", actors, capDL)
			}
			// Cut-off probe was still deleted and slots released.
			if len(h.wrap.deleteActors) == 0 {
				bt.Error("expected cut-off probe delete")
			}
			if got := h.srv.WarmProbesInFlight(); got != 0 {
				bt.Fatalf("WarmProbesInFlight = %d, want 0", got)
			}
		})
	})

	t.Run("warm_probe_already_past_cap_does_not_mark_created", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			res := h.srv.warmProbe(context.Background(), tg8Atespace, tg8Derived, nil, "p-1", 20*time.Minute, time.Now(), false, nil)
			if status.Code(res.capErr) != codes.DeadlineExceeded {
				bt.Fatalf("capErr = %v, want DeadlineExceeded", res.capErr)
			}
			if res.created || res.uncertain || len(h.wrap.actors()) != 0 {
				bt.Fatalf("res = %+v actors=%d, want not created and 0 calls", res, len(h.wrap.actors()))
			}
		})
	})

	t.Run("warm_image_shorter_probe_timeout_stays_probe_error", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.wrap.onCreateActor = func(ctx context.Context, _ int, _ *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			stream := &tg8WarmStream{ctx: context.Background()}
			if err := h.srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
				RootfsImage: tg8RootfsImage, Nodes: 1, ProbesPerNode: 1, MaxRounds: 1,
				ProbeTimeout: durationpb.New(5 * time.Second),
			}, stream); err != nil {
				bt.Fatalf("WarmImage with 5s probe_timeout = %v, want nil (coverage)", err)
			}
			if stream.coverage.GetFailed() != 1 {
				bt.Fatalf("coverage = %v, want 1 failed probe", stream.coverage)
			}
		})
	})
}

// TestTG44DirectNameWaitsForDeleteTime checks TG-44: a tracked direct-name
// CreateEnvironment waits up to 30 s on delete_time (and gc=deleting), returns
// Unavailable when still deleting, and replaces the record and proceeds when
// replaced by a new uid without delete_time.
func TestTG44DirectNameWaitsForDeleteTime(t *testing.T) {
	t.Run("still_deleting_returns_unavailable", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, true, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			start := time.Now()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			if len(h.wrap.actors()) != 0 || h.wrap.createTemplates != 0 {
				bt.Fatalf("actors=%d creates=%d, want 0/0", len(h.wrap.actors()), h.wrap.createTemplates)
			}
		})
	})

	t.Run("replaced_with_new_uid_proceeds", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, true, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCDeleting, now, 3))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			var heldAtCreate bool
			h.wrap.onCreateActor = func(context.Context, int, *ateapipb.CreateActorRequest) (*ateapipb.Actor, error, bool) {
				got := lock.mu.TryLock()
				if got {
					lock.mu.Unlock()
				}
				heldAtCreate = !got
				return nil, nil, false
			}
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
				})
				done <- err
			}()
			time.Sleep(4 * time.Second)
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0))
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if !heldAtCreate {
				bt.Error("direct-name CreateActor did not hold imageTemplateLock")
			}
			actors := h.wrap.actors()
			if len(actors) != 1 || actors[0].templateUID != "u2" {
				bt.Fatalf("actors = %+v, want 1 on u2", actors)
			}
			rec := h.maps.getRaw(tg4RecordName)
			if rec.Data["uid"] != "u2" || rec.Data["gc"] != "" || rec.Data["delete_failures"] != "" {
				bt.Fatalf("record = %+v, want clean u2", rec.Data)
			}
		})
	})

	t.Run("obeys_stale_mark_and_tg14", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour),
				envstore.TemplateGCDeleting, now.Add(-3*time.Minute), 1))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
			}); err != nil {
				bt.Fatal(err)
			}
			if rec := h.maps.getRaw(tg4RecordName); rec.Data["gc"] != "" || rec.Data["delete_failures"] != "1" {
				bt.Fatalf("record = %+v, want cleared with delete_failures=1", rec.Data)
			}

			// TG-14 on direct-name: young record proceeds and counts; old refuses.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-10*time.Minute), "", time.Time{}, 1))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
				return ok && r.LastUsed.Equal(now.Add(-10*time.Minute))
			})
			h.maps.onUpdate = func(context.Context, *corev1.ConfigMap) (*corev1.ConfigMap, error, bool) {
				return nil, errors.New("kube down"), true
			}
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-2", Template: &ateenvv1alpha.Template{Name: tg8Derived},
			}); err != nil {
				bt.Fatalf("direct-name young write failure: %v", err)
			}
			if got := h.lastUseWriteFailed(bt); got != 1 {
				bt.Errorf("metric = %v, want 1", got)
			}
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-20*time.Minute), "", time.Time{}, 1))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
				return ok && r.LastUsed.Equal(now.Add(-20*time.Minute))
			})
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-3", Template: &ateenvv1alpha.Template{Name: tg8Derived},
			}); status.Code(err) != codes.Unavailable {
				bt.Fatalf("direct-name old write failure = %v, want Unavailable", err)
			}
			if len(h.wrap.actors()) != 2 || h.lastUseWriteFailed(bt) != 1 {
				bt.Fatalf("actors=%d metric=%v, want 2/1", len(h.wrap.actors()), h.lastUseWriteFailed(bt))
			}
		})
	})
}

// TestTG8ReplacementDeletingKeepsDeadline checks TG-8 and TG-44: when the
// record check confirms that the live template was replaced by another uid
// that already has delete_time, the use waits on that uid at most 30 s
// from that observation, so a stalled later read returns Unavailable
// at 30 s instead of running until the caller's deadline.
func TestTG8ReplacementDeletingKeepsDeadline(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  *ateenvv1alpha.CreateEnvironmentRequest
	}{
		{"image", &ateenvv1alpha.CreateEnvironmentRequest{Id: "env-1", RootfsImage: tg8RootfsImage}},
		{"direct_name", &ateenvv1alpha.CreateEnvironmentRequest{Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				// An old record of an earlier uid makes the record check
				// confirm the live uid with a second template read.
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u0", now.Add(-2*time.Hour), "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				var (
					mu    sync.Mutex
					reads int
				)
				h.wrap.onGetTemplate = func(ctx context.Context, _ int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					mu.Lock()
					reads++
					n := reads
					mu.Unlock()
					switch n {
					case 1:
						// Serve live u1, then replace it with u2 already deleting.
						out, err := h.wrap.ControlClient.GetActorTemplate(ctx, req)
						h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, true, 0))
						return out, err, true
					case 2:
						return nil, nil, false
					default:
						<-ctx.Done()
						return nil, ctx.Err(), true
					}
				}
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()
				start := time.Now()
				_, err := h.srv.CreateEnvironment(ctx, tc.req)
				assertTG8DeletingErr(bt, err)
				if elapsed := time.Since(start); elapsed > templateRecreateTimeout {
					bt.Errorf("elapsed = %s, want at most %s", elapsed, templateRecreateTimeout)
				}
				if actors := h.wrap.actors(); len(actors) != 0 {
					bt.Fatalf("actors = %+v, want none", actors)
				}
			})
		})
	}
}

// TestTG44DirectNameGoneReturnsFailedPrecondition checks TG-44: when a tracked
// direct-name template is gone initially or after waiting on delete_time or
// gc=deleting, CreateEnvironment returns FailedPrecondition naming the
// template and creates nothing.
func TestTG44DirectNameGoneReturnsFailedPrecondition(t *testing.T) {
	cases := []struct {
		name     string
		deleting bool
		gc       string
		present  bool
	}{
		{"initially_gone_unmarked", false, "", false},
		{"initially_gone_marked", false, envstore.TemplateGCDeleting, false},
		{"initially_gone_failed", false, envstore.TemplateGCFailed, false},
		{"gone_after_delete_time_wait", true, "", true},
		{"gone_after_mark_wait_and_record_deleted", false, envstore.TemplateGCDeleting, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				if tc.present {
					h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, tc.deleting, 0))
				}
				var gcTime time.Time
				if tc.gc != "" {
					gcTime = now
				}
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), tc.gc, gcTime, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

				done := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
					})
					done <- err
				}()
				if tc.present {
					time.Sleep(3 * time.Second)
					h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
					if tc.gc == envstore.TemplateGCDeleting {
						h.maps.deleteRaw(tg4RecordName)
					}
				}
				err := <-done
				st := status.Convert(err)
				wantMsg := status.Convert(errDirectTemplateGone(tg8Atespace, tg8Derived)).Message()
				if st.Code() != codes.FailedPrecondition || st.Message() != wantMsg {
					bt.Fatalf("err = %v, want FailedPrecondition %q", err, wantMsg)
				}
				if len(h.wrap.actors()) != 0 || h.wrap.createTemplates != 0 {
					bt.Fatalf("actors=%d creates=%d, want 0/0", len(h.wrap.actors()), h.wrap.createTemplates)
				}
			})
		})
	}
}

// TestTG44UntrackedDirectNameReadsNoTemplate checks TG-44: a direct-name
// CreateEnvironment with no record in the informer makes zero GetActorTemplate
// and zero Kubernetes calls, even when the template is derived and has
// delete_time set.
func TestTG44UntrackedDirectNameReadsNoTemplate(t *testing.T) {
	synctest.Test(t, func(bt *testing.T) {
		h := newTG4Harness(bt, false)
		h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, true, 0))
		if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
			Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
		}); err != nil {
			bt.Fatalf("CreateEnvironment: %v", err)
		}
		if h.wrap.getTemplates != 0 || len(h.maps.snapshot()) != 0 || len(h.maps.client.Actions()) != 0 {
			bt.Fatalf("gets=%d kube=%v actions=%v, want 0/none/none", h.wrap.getTemplates, h.maps.snapshot(), h.maps.client.Actions())
		}
	})
}

// TestTG45FailedMarkReturnsFailedPrecondition checks TG-45 across every use
// path (CreateEnvironment with rootfs_image, direct-name CreateEnvironment,
// EnsureImageTemplate, and WarmImage), including conflict re-reads and a
// failed template with a lagging informer.
func TestTG45FailedMarkReturnsFailedPrecondition(t *testing.T) {
	uses := append(tg8Uses(), tg8UseCase{
		name: "CreateEnvironmentDirect",
		call: func(ctx context.Context, srv *Server) error {
			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
			})
			return err
		},
	})
	for _, uc := range uses {
		t.Run(uc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCFailed, now, 5))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				h.maps.reset()

				start := time.Now()
				assertTG4FailedErr(bt, uc.call(context.Background(), h.srv))
				if elapsed := time.Since(start); elapsed != 0 {
					bt.Errorf("elapsed = %s, want 0", elapsed)
				}
				if len(h.wrap.actors()) != 0 || len(h.maps.writes()) != 0 {
					bt.Fatalf("actors=%d writes=%v, want 0/none", len(h.wrap.actors()), h.maps.writes())
				}
			})
		})
	}

	t.Run("revealed_on_conflict_reread", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 4))
			h.events.Add(old)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			failed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCFailed, now, 5))

			start := time.Now()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG4FailedErr(bt, err)
			if elapsed := time.Since(start); elapsed != 0 {
				bt.Errorf("elapsed = %s, want 0", elapsed)
			}
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != failed.ResourceVersion {
				bt.Fatal("gc=failed record was overwritten")
			}
		})
	})

	t.Run("failed_template_due_for_recreate_lagging_informer", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
			old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 4))
			h.events.Add(old)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCFailed, now, 5))

			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG4FailedErr(bt, err)
			if h.wrap.deleteTemplates != 0 || len(h.wrap.actors()) != 0 {
				bt.Fatalf("deletes=%d actors=%d, want 0/0", h.wrap.deleteTemplates, len(h.wrap.actors()))
			}
		})
	})
}

// TestTG45FailedMarkDoesNotWait checks TG-45: gc=failed returns
// FailedPrecondition immediately even when delete_time is set (including when
// the informer lags), and stops an in-progress gc=deleting or delete_time wait
// on the next poll when gc=failed appears.
func TestTG45FailedMarkDoesNotWait(t *testing.T) {
	t.Run("with_delete_time_in_informer_and_lagging", func(t *testing.T) {
		for _, lagging := range []bool{false, true} {
			name := "in_informer"
			if lagging {
				name = "lagging_informer"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(bt *testing.T) {
					h := newTG4Harness(bt, lagging)
					now := time.Now()
					h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, true, 0))
					if lagging {
						fresh := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 4))
						h.events.Add(fresh)
						h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
						h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCFailed, now, 5))
					} else {
						h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCFailed, now, 5))
						h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
					}

					for _, req := range []*ateenvv1alpha.CreateEnvironmentRequest{
						{Id: "e1", RootfsImage: tg8RootfsImage},
						{Id: "e2", Template: &ateenvv1alpha.Template{Name: tg8Derived}},
					} {
						start := time.Now()
						_, err := h.srv.CreateEnvironment(context.Background(), req)
						assertTG4FailedErr(bt, err)
						if elapsed := time.Since(start); elapsed != 0 {
							bt.Errorf("%s elapsed = %s, want 0", req.Id, elapsed)
						}
					}
					if len(h.wrap.actors()) != 0 {
						bt.Fatal("created actor")
					}
				})
			})
		}
	})

	t.Run("appears_during_mark_or_delete_time_wait", func(t *testing.T) {
		for _, deleting := range []bool{false, true} {
			name := "mark_wait"
			if deleting {
				name = "delete_time_wait"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(bt *testing.T) {
					h := newTG4Harness(bt, true)
					now := time.Now()
					h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, deleting, 0))
					gc := envstore.TemplateGCDeleting
					gcTime := now
					if deleting {
						gc, gcTime = "", time.Time{}
					}
					seed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), gc, gcTime, 4))
					h.events.Add(seed)
					h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

					start := time.Now()
					done := make(chan error, 1)
					go func() {
						_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
							Id: "env-1", RootfsImage: tg8RootfsImage,
						})
						done <- err
					}()
					time.Sleep(4 * time.Second)
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCFailed, time.Now(), 5))
					assertTG4FailedErr(bt, <-done)
					if elapsed := time.Since(start); elapsed < 4*time.Second || elapsed > 4*time.Second+templateDeletePollMax {
						bt.Errorf("elapsed = %s, want prompt stop in [4s, %s]", elapsed, 4*time.Second+templateDeletePollMax)
					}
					if len(h.wrap.actors()) != 0 {
						bt.Fatal("created actor")
					}
				})
			})
		}
	})
}

func makeTG4StuckDeletingFailed(t *testing.T, ctrl *fakecontrol.Server, uid string, age time.Duration) *ateapipb.ActorTemplate {
	t.Helper()
	tmpl := makeTG8Derived(t, ctrl, uid, tg8RootfsImage, true, age)
	tmpl.Metadata.DeleteTime = timestamppb.New(time.Now().Add(-age))
	return tmpl
}

// TestTemplateGCInterleavingsAndRecreate covers concurrent record/template
// interleavings, AE-5 recreate interactions, lock contention, and bounded
// reads when template GC is on (TG-8, TG-10, TG-18, TG-20, TG-21, TG-44,
// TG-45).
func TestTemplateGCInterleavingsAndRecreate(t *testing.T) {
	t.Run("unmarked_record_changed_after_get_confirms_delete_time", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.maps.reset()

			// Between GetActorTemplate and recordTemplateUse, another replica's
			// sweep sets delete_time, fails, and clears gc=deleting (new RV).
			var clearedRV string
			h.wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 1 {
					tmpl, err := h.wrap.ControlClient.GetActorTemplate(ctx, req)
					markTG8Deleting(h.ctrl)
					cm := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 1))
					clearedRV = cm.ResourceVersion
					time.Sleep(time.Millisecond)
					return tmpl, err, true
				}
				return nil, nil, false
			}
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if len(h.wrap.actors()) != 0 || len(h.maps.writes()) != 0 {
				bt.Fatalf("actors=%d writes=%+v, want 0/none", len(h.wrap.actors()), h.maps.writes())
			}
			if got := h.maps.getRaw(tg4RecordName); got.ResourceVersion != clearedRV {
				bt.Fatalf("record RV = %q, want untouched %q", got.ResourceVersion, clearedRV)
			}
		})
	})

	t.Run("record_and_template_deleted_after_get_rechecks_and_recreates", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			h.wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 1 {
					tmpl, err := h.wrap.ControlClient.GetActorTemplate(ctx, req)
					h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
					h.maps.deleteRaw(tg4RecordName)
					time.Sleep(time.Millisecond)
					return tmpl, err, true
				}
				return nil, nil, false
			}
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			newUID := h.ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid()
			if newUID == "" || newUID == "u1" {
				bt.Fatalf("newUID = %q, want recreated", newUID)
			}
			if actors := h.wrap.actors(); len(actors) != 1 || actors[0].templateUID != newUID {
				bt.Fatalf("actors = %+v, want 1 on %s", actors, newUID)
			}
			if rec := h.maps.getRaw(tg4RecordName); rec == nil || rec.Data["uid"] != newUID {
				bt.Fatalf("record = %+v, want uid %s", rec, newUID)
			}
		})
	})

	t.Run("repeated_uid_change_hits_recheck_limit", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u0", now, "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
			h.wrap.onGetTemplate = func(_ context.Context, call int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return makeTG8Derived(bt, h.ctrl, fmt.Sprintf("u-%d", call), tg8RootfsImage, false, 0), nil, true
			}
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "changed repeatedly") {
				bt.Fatalf("err = %v, want Unavailable changed repeatedly", err)
			}
		})
	})

	for _, direct := range []bool{false, true} {
		name := "prelock_other_uid_deleting_shares_30s_deadline/rootfs"
		if direct {
			name = "prelock_other_uid_deleting_shares_30s_deadline/direct"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, true, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				h.wrap.onGetTemplate = func(ctx context.Context, call int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call == 1 {
						time.Sleep(25 * time.Second)
						return nil, nil, false
					}
					if !direct && call == 2 {
						<-ctx.Done()
						return nil, status.FromContextError(ctx.Err()).Err(), true
					}
					return nil, nil, false
				}
				req := &ateenvv1alpha.CreateEnvironmentRequest{Id: "env-1", RootfsImage: tg8RootfsImage}
				if direct {
					req = &ateenvv1alpha.CreateEnvironmentRequest{Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived}}
				}
				start := time.Now()
				_, err := h.srv.CreateEnvironment(context.Background(), req)
				assertTG8DeletingErr(bt, err)
				if elapsed := time.Since(start); elapsed != 30*time.Second {
					bt.Errorf("elapsed = %s, want 30s shared deadline", elapsed)
				}
			})
		})
	}

	t.Run("prelock_malformed_recovered_and_bounded", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
			bad := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCDeleting, time.Time{}, 0))
			h.events.Add(bad)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, _ bool, err error) bool { return err != nil })
			// Operator fixed the record on the API server before the watch arrived.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment after recovery: %v", err)
			}

			// With a deleteDeadline, a stalled read returns Unavailable (or
			// DeadlineExceeded on an equal caller deadline).
			cfg, _, err := h.srv.templateGCConfig()
			if err != nil {
				bt.Fatal(err)
			}
			h.maps.mu.Lock()
			h.maps.onList = func(ctx context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if opts.FieldSelector == "metadata.name="+tg4RecordName {
					<-ctx.Done()
					return nil, ctx.Err(), true
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()
			dl := time.Now().Add(2 * time.Second)
			_, err = h.srv.preLockTemplateCheck(context.Background(), cfg, tg8Atespace, tg8Derived, tg8RootfsImage, false, true, dl, time.Now)
			assertTG8DeletingErr(bt, err)

			dl = time.Now().Add(2 * time.Second)
			ectx, ecancel := context.WithDeadline(context.Background(), dl)
			defer ecancel()
			_, err = h.srv.preLockTemplateCheck(ectx, cfg, tg8Atespace, tg8Derived, tg8RootfsImage, false, true, dl, time.Now)
			if status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("equal deadline err = %v, want DeadlineExceeded", err)
			}

			// With activeDeleting and gc=failed, GetActorTemplate is bounded by
			// deleteDeadline and starts no read at or after deadline.
			failed := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCFailed, now, 5))
			h.events.Modify(failed)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
				return ok && r.GC == envstore.TemplateGCFailed
			})
			getsBefore := h.wrap.getTemplates
			_, err = h.srv.preLockTemplateCheck(context.Background(), cfg, tg8Atespace, tg8Derived, tg8RootfsImage, false, true, time.Now(), time.Now)
			assertTG8DeletingErr(bt, err)
			if h.wrap.getTemplates != getsBefore {
				bt.Fatalf("started GetActorTemplate at deleteDeadline")
			}

			// When an earlier lock wait consumed candidate without a confirmed
			// deleteDeadline, one uid check stays capped at DefaultWakeStateReadCap.
			deleting := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCDeleting, time.Now(), 0))
			h.events.Modify(deleting)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
				return ok && r.GC == envstore.TemplateGCDeleting
			})
			h.wrap.onGetTemplate = func(ctx context.Context, _ int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			origin := time.Now().Add(-40 * time.Second)
			capStart := time.Now()
			_, err = h.srv.preLockTemplateCheck(context.Background(), cfg, tg8Atespace, tg8Derived, tg8RootfsImage, false, false, time.Time{}, func() time.Time { return origin })
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(capStart); elapsed != DefaultWakeStateReadCap {
				bt.Errorf("elapsed = %s, want %s", elapsed, DefaultWakeStateReadCap)
			}
		})
	})

	t.Run("seen_deleting_post_lock_gc_failed_stays_bounded", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG4StuckDeletingFailed(bt, h.ctrl, "u1", time.Hour))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			// Inside the final 200ms (after the 29.8s poll), mark gc=failed and
			// release the lock; any unbounded GetActorTemplate would hang.
			time.Sleep(29*time.Second + 900*time.Millisecond)
			synctest.Wait()
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCFailed, time.Now(), 5))
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
				return ok && r.GC == envstore.TemplateGCFailed
			})
			getsBefore := h.wrap.getTemplates
			h.wrap.mu.Lock()
			h.wrap.onGetTemplate = func(ctx context.Context, _ int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			h.wrap.mu.Unlock()
			lock.mu.RUnlock()
			assertTG4FailedErr(bt, <-done)
			if h.wrap.getTemplates != getsBefore || h.wrap.deleteTemplates != 0 {
				bt.Fatalf("gets=%d (before %d) deletes=%d, want unchanged/0", h.wrap.getTemplates, getsBefore, h.wrap.deleteTemplates)
			}
		})
	})

	t.Run("seen_deleting_post_lock_mark_clear_stays_bounded", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG4StuckDeletingFailed(bt, h.ctrl, "u1", time.Hour))
			old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
			h.events.Add(old)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(29*time.Second + 900*time.Millisecond)
			synctest.Wait()
			// Deliver a new gc=deleting to the informer while the API server
			// already cleared it, then stall any subsequent GetActorTemplate.
			marked := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, time.Now(), 0))
			h.events.Modify(marked)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
				return ok && r.GC == envstore.TemplateGCDeleting
			})
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 1))
			h.wrap.mu.Lock()
			h.wrap.onGetTemplate = func(ctx context.Context, _ int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err(), true
			}
			h.wrap.mu.Unlock()
			lock.mu.RUnlock()
			assertTG8DeletingErr(bt, <-done)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s bounded by deleteDeadline", elapsed)
			}
		})
	})

	t.Run("recreate_ignores_lagging_informer_mark_after_force_api_read", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
			marked := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
			h.events.Add(marked)
			h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

			var (
				mu      sync.Mutex
				cleared bool
				delayed bool
			)
			h.wrap.onGetTemplate = func(ctx context.Context, _ int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				// Delay the unbounded post-wait getOrCreateImageTemplate read
				// past the 30s deleteDeadline (poll reads carry a deadline).
				if _, hasDL := ctx.Deadline(); !hasDL {
					mu.Lock()
					doDelay := cleared && !delayed
					if doDelay {
						delayed = true
					}
					mu.Unlock()
					if doDelay {
						time.Sleep(300 * time.Millisecond)
					}
				}
				return nil, nil, false
			}
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(29*time.Second + 700*time.Millisecond)
			mu.Lock()
			cleared = true
			mu.Unlock()
			// Clear on API server without sending a watch event.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment = %v, want success on live failed template", err)
			}
			if len(h.wrap.actors()) != 1 {
				bt.Fatalf("actors = %d, want 1", len(h.wrap.actors()))
			}
		})
	})

	t.Run("seen_deleting_defer_lock_recreates_despite_lagging_informer", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG4StuckDeletingFailed(bt, h.ctrl, "u1", time.Hour))
			marked := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))

			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			if h.wrap.deleteTemplates != 0 {
				bt.Fatalf("recreated while marked: deletes=%d", h.wrap.deleteTemplates)
			}
			// Informer catches up to the mark, then API server clears it
			// without sending a watch event while delete_time stays set.
			h.events.Add(marked)
			time.Sleep(50 * time.Millisecond)
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 1))
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment = %v, want recreate success", err)
			}
			newUID := h.ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid()
			if newUID == "" || newUID == "u1" || h.wrap.deleteTemplates != 1 {
				bt.Fatalf("newUID=%q deletes=%d, want recreated/1", newUID, h.wrap.deleteTemplates)
			}
			if rec := h.maps.getRaw(tg4RecordName); rec == nil || rec.Data["uid"] != newUID {
				bt.Fatalf("record = %+v, want uid %s", rec, newUID)
			}
		})
	})

	t.Run("seen_deleting_transient_read_error_defers_recreate_until_gc_failed", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG4StuckDeletingFailed(bt, h.ctrl, "u1", time.Hour))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCFailed, now, 5))
			var mu sync.Mutex
			reads := 0
			h.maps.mu.Lock()
			h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
				if opts.FieldSelector == "metadata.name="+tg4RecordName {
					mu.Lock()
					reads++
					n := reads
					mu.Unlock()
					if n == 1 {
						return nil, errors.New("transient 503"), true
					}
				}
				return nil, nil, false
			}
			h.maps.mu.Unlock()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG4FailedErr(bt, err)
			if h.wrap.deleteTemplates != 0 || len(h.wrap.actors()) != 0 {
				bt.Fatalf("deletes=%d actors=%d, want 0/0", h.wrap.deleteTemplates, len(h.wrap.actors()))
			}
		})
	})

	t.Run("recreate_replaced_uid_gc_failed_and_deleting", func(t *testing.T) {
		for _, gc := range []string{envstore.TemplateGCFailed, envstore.TemplateGCDeleting} {
			t.Run(gc, func(t *testing.T) {
				synctest.Test(t, func(bt *testing.T) {
					h := newTG4Harness(bt, true)
					now := time.Now()
					h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
					u2 := makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, time.Hour)
					// Replace u1 with marked u2 on the entry read inside
					// recreateFailedImageTemplate.
					h.wrap.onGetTemplate = func(_ context.Context, call int, _ *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
						if call == 2 {
							h.ctrl.AddTemplate(u2)
							h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u2", now.Add(-2*time.Hour), gc, time.Now(), 5))
						}
						return nil, nil, false
					}
					done := make(chan error, 1)
					go func() {
						_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
							Id: "env-1", RootfsImage: tg8RootfsImage,
						})
						done <- err
					}()
					if gc == envstore.TemplateGCFailed {
						assertTG4FailedErr(bt, <-done)
						if h.wrap.deleteTemplates != 0 {
							bt.Fatalf("deleted gc=failed u2: deletes=%d", h.wrap.deleteTemplates)
						}
						return
					}
					time.Sleep(time.Second)
					synctest.Wait()
					lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
					if !lock.mu.TryLock() {
						bt.Fatal("held imageTemplateLock while waiting on replaced u2 mark")
					}
					lock.mu.Unlock()
					if h.wrap.deleteTemplates != 0 {
						bt.Fatalf("deleted marked u2: deletes=%d", h.wrap.deleteTemplates)
					}
					h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
					if err := <-done; err != nil {
						bt.Fatalf("CreateEnvironment: %v", err)
					}
					if len(h.wrap.actors()) != 1 || h.wrap.actors()[0].templateUID == "u2" {
						bt.Fatalf("actors = %+v, want 1 on new uid", h.wrap.actors())
					}
				})
			})
		}
	})

	t.Run("recreate_live_lock_wait_rechecks_api_and_breaks_on_mark", func(t *testing.T) {
		t.Run("lagging_informer_rechecked_after_wait", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, true)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
				fresh := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-5*time.Minute-59*time.Second), "", time.Time{}, 0))
				h.events.Add(fresh)
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

				lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.RLock()
				done := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", RootfsImage: tg8RootfsImage,
					})
					done <- err
				}()
				// Wait past G (6m) while the API server transitions to gc=failed
				// behind the lagging informer (the initial check skipped Read).
				time.Sleep(2 * time.Second)
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-5*time.Minute-59*time.Second), envstore.TemplateGCFailed, time.Now(), 5))
				lock.mu.RUnlock()
				assertTG4FailedErr(bt, <-done)
				if h.wrap.deleteTemplates != 0 {
					bt.Fatalf("deletes = %d, want 0", h.wrap.deleteTemplates)
				}
			})
		})

		t.Run("informer_mark_breaks_write_lock_wait", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
				lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.RLock()
				defer lock.mu.RUnlock()
				done := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", RootfsImage: tg8RootfsImage,
					})
					done <- err
				}()
				time.Sleep(100 * time.Millisecond)
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCFailed, time.Now(), 5))
				assertTG4FailedErr(bt, <-done)
			})
		})

		t.Run("cancel_and_antispin_on_other_uid_mark", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCDeleting, now, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })

				lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.Lock()
				cctx, cancel := context.WithCancel(context.Background())
				cdone := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(cctx, &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-cancel", RootfsImage: tg8RootfsImage,
					})
					cdone <- err
				}()
				time.Sleep(200 * time.Millisecond)
				synctest.Wait()
				if h.wrap.getTemplates != 1 {
					bt.Fatalf("lockCheckingMark spun on same other-uid mark: gets=%d, want 1", h.wrap.getTemplates)
				}
				cancel()
				if err := <-cdone; status.Code(err) != codes.Canceled {
					bt.Fatalf("cancel err = %v, want Canceled", err)
				}

				done := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-ok", RootfsImage: tg8RootfsImage,
					})
					done <- err
				}()
				time.Sleep(100 * time.Millisecond)
				lock.mu.Unlock()
				if err := <-done; err != nil {
					bt.Fatalf("CreateEnvironment after unlock: %v", err)
				}
			})
		})
	})

	t.Run("recreate_retry_loop_stops_on_gc_failed", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCFailed, time.Now(), 5))
				time.Sleep(time.Millisecond)
				return nil, status.Error(codes.Aborted, "lease held"), true
			}
			start := time.Now()
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG4FailedErr(bt, err)
			if h.wrap.deleteTemplates != 1 || time.Since(start) >= templateRecreatePoll {
				bt.Fatalf("deletes=%d elapsed=%s, want 1 and immediate stop", h.wrap.deleteTemplates, time.Since(start))
			}
		})
	})

	// TG-18: a fresh same-uid gc=deleting mark that arrives between delete
	// retries stops the loop before the next delete; the use waits outside
	// lock.mu.
	t.Run("recreate_retry_loop_waits_on_new_deleting_mark", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
			var once sync.Once
			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				once.Do(func() {
					h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, time.Now(), 0))
					h.waitInformer(bt, tg8Atespace, tg8Derived, func(r envstore.TemplateRecord, ok bool, _ error) bool {
						return ok && r.GC == envstore.TemplateGCDeleting
					})
				})
				return nil, status.Error(codes.Aborted, "lease held"), true
			}
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(2 * time.Second)
			synctest.Wait()
			select {
			case err := <-done:
				bt.Fatalf("returned while marked: %v (deletes=%d)", err, h.wrap.deleteTemplates)
			default:
			}
			if h.wrap.deleteTemplates != 1 || len(h.wrap.actors()) != 0 {
				bt.Fatalf("deletes=%d actors=%d, want 1/0 while marked", h.wrap.deleteTemplates, len(h.wrap.actors()))
			}
			h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatal(err)
			}
			if h.wrap.deleteTemplates != 1 || len(h.wrap.actors()) != 1 {
				bt.Fatalf("deletes=%d actors=%d, want 1/1", h.wrap.deleteTemplates, len(h.wrap.actors()))
			}
		})
	})

	t.Run("recreate_wait_true_uses_wait_uid", func(t *testing.T) {
		t.Run("transient_read_error_falls_back_to_informer_failed", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
				h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					markTG8Deleting(h.ctrl)
					return nil, status.Error(codes.FailedPrecondition, "golden crashed"), true
				}
				var mu sync.Mutex
				reads := 0
				h.maps.mu.Lock()
				h.maps.onList = func(_ context.Context, opts metav1.ListOptions) (*corev1.ConfigMapList, error, bool) {
					if opts.FieldSelector == "metadata.name="+tg4RecordName {
						mu.Lock()
						reads++
						n := reads
						mu.Unlock()
						if n == 2 {
							// checkInitialTemplateWaitRecord after wait=true.
							h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCFailed, time.Now(), 5))
							time.Sleep(time.Millisecond)
							return nil, errors.New("transient 503"), true
						}
					}
					return nil, nil, false
				}
				h.maps.mu.Unlock()
				start := time.Now()
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				assertTG4FailedErr(bt, err)
				if elapsed := time.Since(start); elapsed >= templateRecreatePoll {
					bt.Errorf("elapsed = %s, want immediate FailedPrecondition without sleeping", elapsed)
				}
			})
		})

		t.Run("removed_during_wait_recreates", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
				h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					markTG8Deleting(h.ctrl)
					return nil, status.Error(codes.FailedPrecondition, "golden crashed"), true
				}
				done := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", RootfsImage: tg8RootfsImage,
					})
					done <- err
				}()
				time.Sleep(time.Second)
				h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
				if err := <-done; err != nil {
					bt.Fatalf("CreateEnvironment: %v", err)
				}
				if len(h.wrap.actors()) != 1 || h.wrap.actors()[0].templateUID == "u1" {
					bt.Fatalf("actors = %+v, want 1 on new uid", h.wrap.actors())
				}
			})
		})
	})

	t.Run("recreate_finishing_past_deadline_ignores_old_uid_mark", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, time.Hour))
			h.wrap.onDeleteTmpl = func(context.Context, *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				time.Sleep(29*time.Second + 900*time.Millisecond)
				return nil, nil, false
			}
			h.wrap.onCreateTmpl = func(context.Context, *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, time.Now(), 0))
				time.Sleep(200 * time.Millisecond)
				return nil, nil, false
			}
			if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment = %v, want success on recreated template", err)
			}
			newUID := h.ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid()
			if newUID == "" || newUID == "u1" || h.maps.getRaw(tg4RecordName).Data["uid"] != newUID {
				bt.Fatalf("newUID=%q rec=%+v", newUID, h.maps.getRaw(tg4RecordName))
			}
		})
	})

	t.Run("direct_name_lock_contention_recheck_and_postlock_wait", func(t *testing.T) {
		t.Run("lock_contention_breaks_on_mark", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.Lock()
				defer lock.mu.Unlock()
				done := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
					})
					done <- err
				}()
				time.Sleep(100 * time.Millisecond)
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCFailed, time.Now(), 5))
				assertTG4FailedErr(bt, <-done)
			})
		})

		t.Run("recheck_on_uid_change", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, false)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				u2 := makeTG8Derived(bt, h.ctrl, "u2", tg8RootfsImage, false, 0)
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				h.wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call == 1 {
						tmpl, err := h.wrap.ControlClient.GetActorTemplate(ctx, req)
						h.ctrl.AddTemplate(u2)
						h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u2", now, "", time.Time{}, 0))
						time.Sleep(time.Millisecond)
						return tmpl, err, true
					}
					return nil, nil, false
				}
				if _, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
				}); err != nil {
					bt.Fatalf("CreateEnvironment: %v", err)
				}
				if actors := h.wrap.actors(); len(actors) != 1 || actors[0].templateUID != "u2" {
					bt.Fatalf("actors = %+v, want 1 on u2", actors)
				}
			})
		})

		t.Run("postlock_conflict_wait", func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				h := newTG4Harness(bt, true)
				now := time.Now()
				h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, false, 0))
				old := h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), "", time.Time{}, 0))
				h.events.Add(old)
				h.waitInformer(bt, tg8Atespace, tg8Derived, func(_ envstore.TemplateRecord, ok bool, _ error) bool { return ok })
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now.Add(-2*time.Hour), envstore.TemplateGCDeleting, now, 0))
				done := make(chan error, 1)
				go func() {
					_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
					})
					done <- err
				}()
				time.Sleep(time.Second)
				synctest.Wait()
				lock := h.srv.imageTemplates.get(tg8Atespace, tg8Derived)
				if !lock.mu.TryLock() {
					bt.Fatal("direct-name post-lock wait held imageTemplateLock")
				}
				lock.mu.Unlock()
				h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", time.Now(), "", time.Time{}, 0))
				if err := <-done; err != nil {
					bt.Fatalf("CreateEnvironment: %v", err)
				}
			})
		})
	})

	t.Run("initial_wait_record_invalid_and_deleting_removed", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, true)
			now := time.Now()
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "u1", tg8RootfsImage, true, 0))
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, envstore.TemplateGCDeleting, time.Time{}, 0))
			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-bad", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "invalid") {
				bt.Fatalf("err = %v, want Unavailable invalid record", err)
			}

			// Replace with valid unmarked record and remove deleting u1 during wait.
			h.maps.putRaw(makeTG4RecordCM(tg8Atespace, tg8Derived, "u1", now, "", time.Time{}, 0))
			done := make(chan error, 1)
			go func() {
				_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-ok", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			time.Sleep(time.Second)
			h.ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if len(h.wrap.actors()) != 1 || h.wrap.actors()[0].templateUID == "u1" {
				bt.Fatalf("actors = %+v, want 1 on recreated uid", h.wrap.actors())
			}
		})
	})
}
