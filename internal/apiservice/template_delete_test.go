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
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	tg8Atespace       = "ate-env"
	tg8Base           = "default-template"
	tg8GuestImage     = "example.com/ate-env-guest@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	tg8RootfsImage    = "docker.io/library/python@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	tg8CollidingImage = "example.com/other@sha256:0123456789abffffffffffffffffffffffffffffffffffffffffffffffffffff"
	tg8Derived        = "default-template-0123456789ab"
	tg8WantMsg        = `derived template "default-template-0123456789ab" is being deleted; try again`
)

type actorCreateSnapshot struct {
	templateUID string
	deleting    bool
	missing     bool
}

type tg8ControlWrapper struct {
	ateapipb.ControlClient
	ctrl *fakecontrol.Server

	mu               sync.Mutex
	getTemplateCalls int
	derivedGetCalls  int
	derivedGetTimes  []time.Time
	derivedDeadlines []time.Time
	createCalls      int
	deleteCalls      int
	deleteTimes      []time.Time
	actorCreates     []actorCreateSnapshot

	onGetTemplate    func(ctx context.Context, derivedCall int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onCreateTemplate func(ctx context.Context, call int, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onDeleteTemplate func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool)
	onListActors     func(ctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool)
}

func (w *tg8ControlWrapper) GetActorTemplate(ctx context.Context, req *ateapipb.GetActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	w.mu.Lock()
	w.getTemplateCalls++
	isDerived := req.GetActorTemplate().GetName() == tg8Derived
	var call int
	if isDerived {
		w.derivedGetCalls++
		call = w.derivedGetCalls
		w.derivedGetTimes = append(w.derivedGetTimes, time.Now())
		dl, _ := ctx.Deadline()
		w.derivedDeadlines = append(w.derivedDeadlines, dl)
	}
	fn := w.onGetTemplate
	w.mu.Unlock()
	if isDerived && fn != nil {
		if tmpl, err, handled := fn(ctx, call, req); handled {
			return tmpl, err
		}
	}
	return w.ControlClient.GetActorTemplate(ctx, req, opts...)
}

func (w *tg8ControlWrapper) CreateActorTemplate(ctx context.Context, req *ateapipb.CreateActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	w.mu.Lock()
	w.createCalls++
	call := w.createCalls
	fn := w.onCreateTemplate
	w.mu.Unlock()
	if fn != nil {
		if tmpl, err, handled := fn(ctx, call, req); handled {
			return tmpl, err
		}
	}
	return w.ControlClient.CreateActorTemplate(ctx, req, opts...)
}

func (w *tg8ControlWrapper) DeleteActorTemplate(ctx context.Context, req *ateapipb.DeleteActorTemplateRequest, opts ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	w.mu.Lock()
	w.deleteCalls++
	call := w.deleteCalls
	w.deleteTimes = append(w.deleteTimes, time.Now())
	fn := w.onDeleteTemplate
	w.mu.Unlock()
	if fn != nil {
		if tmpl, err, handled := fn(ctx, call, req); handled {
			return tmpl, err
		}
	}
	return w.ControlClient.DeleteActorTemplate(ctx, req, opts...)
}

func (w *tg8ControlWrapper) ListActors(ctx context.Context, req *ateapipb.ListActorsRequest, opts ...grpc.CallOption) (*ateapipb.ListActorsResponse, error) {
	w.mu.Lock()
	fn := w.onListActors
	w.mu.Unlock()
	if fn != nil {
		if resp, err, handled := fn(ctx, req); handled {
			return resp, err
		}
	}
	return w.ControlClient.ListActors(ctx, req, opts...)
}

func (w *tg8ControlWrapper) CreateActor(ctx context.Context, req *ateapipb.CreateActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	ref := req.GetActor().GetActorTemplate()
	space := ref.GetAtespace()
	if space == "" {
		space = req.GetActor().GetMetadata().GetAtespace()
	}
	tmpl := w.ctrl.Template(space, ref.GetName())
	snap := actorCreateSnapshot{
		templateUID: tmpl.GetMetadata().GetUid(),
		deleting:    tmpl.GetMetadata().GetDeleteTime() != nil,
		missing:     tmpl == nil,
	}
	w.mu.Lock()
	w.actorCreates = append(w.actorCreates, snap)
	w.mu.Unlock()
	return w.ControlClient.CreateActor(ctx, req, opts...)
}

func (w *tg8ControlWrapper) counts() (gets, creates, deletes int, actors []actorCreateSnapshot) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.getTemplateCalls, w.createCalls, w.deleteCalls, append([]actorCreateSnapshot(nil), w.actorCreates...)
}

type tg8WarmStream struct {
	grpc.ServerStream
	ctx      context.Context
	mu       sync.Mutex
	coverage *ateenvv1alpha.WarmImageCoverage
}

func (s *tg8WarmStream) Context() context.Context { return s.ctx }

func (s *tg8WarmStream) Send(ev *ateenvv1alpha.WarmImageEvent) error {
	if cov := ev.GetCoverage(); cov != nil {
		s.mu.Lock()
		s.coverage = cov
		s.mu.Unlock()
	}
	return nil
}

func newTG8Server(t *testing.T) (*Server, *fakecontrol.Server, *tg8ControlWrapper) {
	t.Helper()
	ctrl := fakecontrol.New()
	ctrl.RequireTemplate = true
	ctrl.AddTemplate(&ateapipb.ActorTemplate{
		Metadata:       &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: tg8Base},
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
	ctrl.AddWorker(fakecontrol.Worker(tg8Atespace, "pool", "node-1", map[string]string{"workload": "default-env"}, 4))
	wrap := &tg8ControlWrapper{ControlClient: ctrl.Client(), ctrl: ctrl}
	srv := New(ate.NewControlClient(wrap), "127.0.0.1:1", "")
	return srv, ctrl, wrap
}

func makeTG8Derived(t *testing.T, ctrl *fakecontrol.Server, uid, image string, deleting bool, failedAgo time.Duration) *ateapipb.ActorTemplate {
	t.Helper()
	derived, err := DeriveImageTemplate(ctrl.Template(tg8Atespace, tg8Base), tg8Derived, image)
	if err != nil {
		t.Fatal(err)
	}
	derived.Metadata.Uid = uid
	if deleting {
		derived.Metadata.DeleteTime = timestamppb.New(time.Now())
	}
	if failedAgo != 0 {
		derived.Metadata.UpdateTime = timestamppb.New(time.Now().Add(-failedAgo))
		derived.Status = &ateapipb.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{ErrorMessage: "GoldenActorCrashed"},
		}
	} else {
		derived.Status = &ateapipb.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{
				GoldenTag: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: "golden-" + uid},
			},
		}
	}
	return derived
}

func markTG8Deleting(ctrl *fakecontrol.Server) {
	tmpl := ctrl.Template(tg8Atespace, tg8Derived)
	if tmpl == nil {
		return
	}
	// Match Substrate's MarkActorTemplateForDeletion: update_time advances to
	// now and delete_time copies it when first marked.
	if tmpl.Metadata.DeleteTime == nil {
		now := timestamppb.New(time.Now())
		tmpl.Metadata.UpdateTime = now
		tmpl.Metadata.DeleteTime = now
	}
	ctrl.AddTemplate(tmpl)
}

func assertTG8DeletingErr(t *testing.T, err error) {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unavailable || st.Message() != tg8WantMsg {
		t.Fatalf("err = %v, want Unavailable %q", err, tg8WantMsg)
	}
}

func assertTG8ActorsOn(t *testing.T, actors []actorCreateSnapshot, wantCount int, wantUID string) {
	t.Helper()
	if len(actors) != wantCount {
		t.Fatalf("CreateActor calls = %d (%+v), want %d", len(actors), actors, wantCount)
	}
	for i, a := range actors {
		if a.missing || a.deleting || a.templateUID != wantUID {
			t.Errorf("CreateActor[%d] = %+v, want live template uid %q", i, a, wantUID)
		}
	}
}

type tg8UseCase struct {
	name       string
	wantActors int
	call       func(ctx context.Context, srv *Server) error
}

func tg8Uses() []tg8UseCase {
	return []tg8UseCase{
		{
			name:       "CreateEnvironment",
			wantActors: 1,
			call: func(ctx context.Context, srv *Server) error {
				resp, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if err != nil {
					return err
				}
				if got := resp.GetEnvironment().GetTemplate().GetName(); got != tg8Derived {
					return fmt.Errorf("template = %q, want %q", got, tg8Derived)
				}
				return nil
			},
		},
		{
			name:       "EnsureImageTemplate",
			wantActors: 0,
			call: func(ctx context.Context, srv *Server) error {
				st, err := srv.EnsureImageTemplate(ctx, &ateenvv1alpha.EnsureImageTemplateRequest{
					RootfsImage: tg8RootfsImage,
				})
				if err != nil {
					return err
				}
				if !st.GetTemplateExists() || st.GetTemplate().GetName() != tg8Derived {
					return fmt.Errorf("status = %v, want existing %q", st, tg8Derived)
				}
				return nil
			},
		},
		{
			name:       "WarmImage",
			wantActors: 1,
			call: func(ctx context.Context, srv *Server) error {
				stream := &tg8WarmStream{ctx: ctx}
				err := srv.WarmImage(&ateenvv1alpha.WarmImageRequest{
					RootfsImage:   tg8RootfsImage,
					Nodes:         1,
					ProbesPerNode: 1,
					MaxRounds:     1,
				}, stream)
				if err != nil {
					return err
				}
				stream.mu.Lock()
				cov := stream.coverage
				stream.mu.Unlock()
				if !cov.GetComplete() {
					return fmt.Errorf("coverage = %v, want complete", cov)
				}
				return nil
			},
		},
	}
}

// TG-8: a use that finds a derived template with delete_time set waits until
// it disappears (or is replaced without delete_time) within 30 s, then creates
// or reuses the live template without creating any actor on the deleting one.
func TestTG8UseWaitsForTemplateBeingDeleted(t *testing.T) {
	for _, uc := range tg8Uses() {
		t.Run(uc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

				start := time.Now()
				done := make(chan error, 1)
				go func() { done <- uc.call(context.Background(), srv) }()

				time.Sleep(4 * time.Second)
				synctest.Wait()
				select {
				case err := <-done:
					bt.Fatalf("returned early while template was deleting: %v", err)
				default:
				}
				if _, creates, deletes, actors := wrap.counts(); creates != 0 || deletes != 0 || len(actors) != 0 {
					bt.Fatalf("while deleting: creates=%d deletes=%d actors=%d, want all 0", creates, deletes, len(actors))
				}

				time.Sleep(time.Second)
				ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
				if err := <-done; err != nil {
					bt.Fatalf("%s: %v", uc.name, err)
				}
				if elapsed := time.Since(start); elapsed < 5*time.Second || elapsed > 5*time.Second+templateDeletePollMax {
					bt.Errorf("elapsed = %s, want in [5s, %s]", elapsed, 5*time.Second+templateDeletePollMax)
				}
				tmpl := ctrl.Template(tg8Atespace, tg8Derived)
				if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" || tmpl.GetMetadata().GetDeleteTime() != nil {
					bt.Fatalf("template after wait = %v, want new live template", tmpl)
				}
				_, creates, deletes, actors := wrap.counts()
				if creates != 1 || deletes != 0 {
					bt.Errorf("creates=%d deletes=%d, want 1 and 0", creates, deletes)
				}
				assertTG8ActorsOn(bt, actors, uc.wantActors, tmpl.GetMetadata().GetUid())
			})
		})
	}

	t.Run("removed_near_deadline", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			// templatePollSleep schedules a final poll at 29.8s (one
			// templateRecreatePoll before the 30s deadline).
			time.Sleep(29*time.Second + 700*time.Millisecond)
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if elapsed := time.Since(start); elapsed != 29*time.Second+800*time.Millisecond {
				bt.Errorf("elapsed = %s, want 29.8s", elapsed)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("removed_during_final_poll_read", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 19 {
					select {
					case <-ctx.Done():
						return nil, status.FromContextError(ctx.Err()).Err(), true
					case <-time.After(150 * time.Millisecond):
						return nil, nil, false
					}
				}
				return nil, nil, false
			}

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			// The final poll starts at 29.8s and observes the 29.9s removal at
			// 29.95s, before the 30s deadline.
			time.Sleep(29*time.Second + 900*time.Millisecond)
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if elapsed := time.Since(start); elapsed != 29*time.Second+950*time.Millisecond {
				bt.Errorf("elapsed = %s, want 29.95s", elapsed)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("replaced_by_another_replica", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			time.Sleep(5 * time.Second)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u2", tg8RootfsImage, false, 0))
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 0 || deletes != 0 {
				bt.Errorf("creates=%d deletes=%d, want 0 and 0", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 1, "u2")
		})
	})

	t.Run("replaced_by_colliding_digest", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			time.Sleep(5 * time.Second)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u2", tg8CollidingImage, false, 0))
			if err := <-done; status.Code(err) != codes.FailedPrecondition {
				bt.Fatalf("err = %v, want FailedPrecondition (AE-1)", err)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("already_exists_winner_deleting", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			winner := makeTG8Derived(bt, ctrl, "winner", tg8RootfsImage, true, 0)
			wrap.onCreateTemplate = func(ctx context.Context, call int, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 1 {
					ctrl.AddTemplate(winner)
					return nil, status.Error(codes.AlreadyExists, "already exists"), true
				}
				return nil, nil, false
			}

			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			time.Sleep(3 * time.Second)
			synctest.Wait()
			if _, _, _, actors := wrap.counts(); len(actors) != 0 {
				bt.Fatalf("created actor on deleting AlreadyExists winner: %+v", actors)
			}
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl.GetMetadata().GetUid() == "winner" {
				bt.Fatal("reused deleting winner uid")
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("failed_template_already_deleting", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour))

			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			time.Sleep(5 * time.Second)
			synctest.Wait()
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 1 || deletes != 0 || ctrl.ListCalls() != 0 {
				bt.Errorf("creates=%d deletes=%d lists=%d, want 1, 0, 0", creates, deletes, ctrl.ListCalls())
			}
			assertTG8ActorsOn(bt, actors, 1, ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid())
		})
	})

	t.Run("transient_read_errors_during_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))
			transient := []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted}
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call >= 2 && call-2 < len(transient) {
					return nil, status.Error(transient[call-2], "transient"), true
				}
				if call == 2+len(transient) {
					ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
				}
				return nil, nil, false
			}

			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("new_uid_still_deleting", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u1", tg8RootfsImage, true, 0))

			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			time.Sleep(2 * time.Second)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u2", tg8RootfsImage, true, 0))
			time.Sleep(3 * time.Second)
			synctest.Wait()
			if _, _, _, actors := wrap.counts(); len(actors) != 0 {
				bt.Fatalf("created actor on deleting u2: %+v", actors)
			}
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if uid := tmpl.GetMetadata().GetUid(); uid == "u1" || uid == "u2" {
				bt.Fatalf("uid = %q, want fresh template", uid)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("hung_poll_read_retries_after_cap", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 2 {
					<-ctx.Done()
					return nil, status.Error(codes.DeadlineExceeded, "hung read"), true
				}
				return nil, nil, false
			}

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			time.Sleep(time.Second)
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			// First sleep (200ms) + read cap (5s) + second sleep (400ms).
			want := templateRecreatePoll + DefaultWakeStateReadCap + 2*templateRecreatePoll
			if elapsed := time.Since(start); elapsed != want {
				bt.Errorf("elapsed = %s, want %s", elapsed, want)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("concurrent_waiters_succeed_on_one_template", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

			const n = 4
			errs := make([]error, n)
			var wg sync.WaitGroup
			for i := range n {
				wg.Go(func() {
					_, errs[i] = srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: fmt.Sprintf("env-%d", i), RootfsImage: tg8RootfsImage,
					})
				})
			}

			time.Sleep(4*time.Second + 900*time.Millisecond)
			synctest.Wait()
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					bt.Errorf("env-%d: %v", i, err)
				}
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" || tmpl.GetMetadata().GetDeleteTime() != nil {
				bt.Fatalf("template = %v, want one new live template", tmpl)
			}
			_, _, deletes, actors := wrap.counts()
			if deletes != 0 {
				bt.Errorf("deletes = %d, want 0", deletes)
			}
			assertTG8ActorsOn(bt, actors, n, tmpl.GetMetadata().GetUid())
		})
	})
}

// TG-8: a use whose derived template stays marked with delete_time past 30 s
// returns Unavailable naming the template and creates no actor. Caller
// deadlines, cancellations, and non-transient read errors end the wait at once.
func TestTG8UseRefusesTemplateStillBeingDeleted(t *testing.T) {
	for _, uc := range tg8Uses() {
		t.Run(uc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

				start := time.Now()
				err := uc.call(context.Background(), srv)
				assertTG8DeletingErr(bt, err)
				if elapsed := time.Since(start); elapsed != 30*time.Second {
					bt.Errorf("elapsed = %s, want 30s", elapsed)
				}
				gets, creates, deletes, actors := wrap.counts()
				if creates != 0 || deletes != 0 {
					bt.Errorf("creates=%d deletes=%d, want 0 and 0", creates, deletes)
				}
				// Initial read plus 18 backed-off polls (200ms..2s, final at 29.8s).
				if gets != 19 {
					bt.Errorf("GetActorTemplate calls = %d, want 19", gets)
				}
				assertTG8ActorsOn(bt, actors, 0, "")
			})
		})
	}

	t.Run("removed_in_final_poll_window", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

			start := time.Now()
			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			// The final poll runs at 29.8s (one templateRecreatePoll before the
			// 30s deadline) and no read starts in the remaining 200ms or at 30s.
			time.Sleep(29*time.Second + 900*time.Millisecond)
			synctest.Wait()
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			assertTG8DeletingErr(bt, <-done)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			gets, creates, deletes, actors := wrap.counts()
			if gets != 19 || creates != 0 || deletes != 0 {
				bt.Errorf("gets=%d creates=%d deletes=%d, want 19, 0, 0", gets, creates, deletes)
			}
			wrap.mu.Lock()
			getTimes := append([]time.Time(nil), wrap.derivedGetTimes...)
			wrap.mu.Unlock()
			if want := start.Add(29*time.Second + 800*time.Millisecond); len(getTimes) == 0 || !getTimes[len(getTimes)-1].Equal(want) {
				bt.Errorf("last GetActorTemplate = %v, want %v", getTimes, want)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("failed_template_still_deleting", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour))

			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 0 || deletes != 0 {
				bt.Errorf("creates=%d deletes=%d, want 0 and 0", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("non_failed_old_deleting_template_never_deleted", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			old := makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0)
			ts := timestamppb.New(time.Now().Add(-time.Hour))
			old.Metadata.DeleteTime = ts
			old.Metadata.UpdateTime = ts
			ctrl.AddTemplate(old)

			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 0 || deletes != 0 {
				bt.Errorf("creates=%d deletes=%d, want 0 and 0", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{"caller_deadline_before_budget", 5 * time.Second},
		{"caller_deadline_at_budget", 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

				start := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), tc.timeout)
				defer cancel()
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if status.Code(err) != codes.DeadlineExceeded {
					bt.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				if elapsed := time.Since(start); elapsed != tc.timeout {
					bt.Errorf("elapsed = %s, want %s", elapsed, tc.timeout)
				}
				_, _, _, actors := wrap.counts()
				assertTG8ActorsOn(bt, actors, 0, "")
			})
		})
	}

	t.Run("caller_canceled", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

			start := time.Now()
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(2*time.Second, cancel)
			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Canceled {
				bt.Fatalf("err = %v, want Canceled", err)
			}
			if elapsed := time.Since(start); elapsed != 2*time.Second {
				bt.Errorf("elapsed = %s, want 2s", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("caller_canceled_during_poll_read", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))
			ctx, cancel := context.WithCancel(context.Background())
			wrap.onGetTemplate = func(rctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 2 {
					<-rctx.Done()
					return nil, status.Error(codes.Unavailable, "interrupted"), true
				}
				return nil, nil, false
			}

			start := time.Now()
			time.AfterFunc(time.Second, cancel)
			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Canceled {
				bt.Fatalf("err = %v, want Canceled", err)
			}
			if elapsed := time.Since(start); elapsed != time.Second {
				bt.Errorf("elapsed = %s, want 1s", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	for _, tc := range []struct {
		name string
		code codes.Code
	}{
		{"slow_read_deadline_exceeded", codes.DeadlineExceeded},
		{"slow_read_canceled_at_budget", codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))
				wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call >= 2 {
						<-ctx.Done()
						return nil, status.Error(tc.code, "cut by budget"), true
					}
					return nil, nil, false
				}

				start := time.Now()
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				assertTG8DeletingErr(bt, err)
				if elapsed := time.Since(start); elapsed != 30*time.Second {
					bt.Errorf("elapsed = %s, want 30s", elapsed)
				}
				wrap.mu.Lock()
				dls := append([]time.Time(nil), wrap.derivedDeadlines...)
				wrap.mu.Unlock()
				if len(dls) < 2 {
					bt.Fatalf("derivedDeadlines len = %d, want >= 2", len(dls))
				}
				if want := start.Add(templateRecreatePoll + DefaultWakeStateReadCap); !dls[1].Equal(want) {
					bt.Errorf("first poll deadline = %v, want %v", dls[1], want)
				}
				if want := start.Add(30 * time.Second); !dls[len(dls)-1].Equal(want) {
					bt.Errorf("last poll deadline = %v, want %v", dls[len(dls)-1], want)
				}
				_, _, _, actors := wrap.counts()
				assertTG8ActorsOn(bt, actors, 0, "")
			})
		})
	}

	for _, code := range []codes.Code{codes.PermissionDenied, codes.Canceled} {
		t.Run("non_transient_read_"+code.String(), func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))
				wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call == 2 {
						return nil, status.Error(code, "stop"), true
					}
					return nil, nil, false
				}

				start := time.Now()
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if status.Code(err) != code {
					bt.Fatalf("err = %v, want %v", err, code)
				}
				if elapsed := time.Since(start); elapsed != templateRecreatePoll {
					bt.Errorf("elapsed = %s, want %s", elapsed, templateRecreatePoll)
				}
				_, _, _, actors := wrap.counts()
				assertTG8ActorsOn(bt, actors, 0, "")
			})
		})
	}

	t.Run("repeated_deleting_templates_share_budget", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u1", tg8RootfsImage, true, 0))
			start := time.Now()
			swapped := false
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if !swapped && time.Since(start) >= 10*time.Second {
					// The poll sees u1 gone, and u2 is already deleting when
					// ensureImageTemplate re-reads under the read lock.
					swapped = true
					ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u2", tg8RootfsImage, true, 0))
					return nil, status.Error(codes.NotFound, "gone"), true
				}
				return nil, nil, false
			}

			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s shared budget", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("colliding_digest_with_delete_time", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8CollidingImage, true, 0))

			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.FailedPrecondition {
				bt.Fatalf("err = %v, want FailedPrecondition (AE-1)", err)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				bt.Errorf("elapsed = %s, want 0", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("direct_name_reads_no_template", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))

			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
			}); err != nil {
				bt.Fatalf("direct-name CreateEnvironment: %v", err)
			}
			if gets, _, _, _ := wrap.counts(); gets != 0 {
				bt.Errorf("GetActorTemplate calls = %d, want 0", gets)
			}
		})
	})

	t.Run("direct_name_with_store_refuses_deleting_derived", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			h := newTG4Harness(bt, false)
			h.srv.TemplateGCIdle = 0
			h.srv.TemplateStore = nil
			h.ctrl.AddTemplate(makeTG8Derived(bt, h.ctrl, "seeded", tg8RootfsImage, true, 0))

			_, err := h.srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", Template: &ateenvv1alpha.Template{Name: tg8Derived},
			})
			if status.Code(err) != codes.Unavailable || err.Error() == "" {
				bt.Fatalf("direct-name CreateEnvironment with Store on deleting derived template err = %v, want Unavailable", err)
			}
			if actors := h.wrap.actors(); len(actors) != 0 {
				bt.Fatalf("expected 0 actors created, got %+v", actors)
			}
		})
	})
}

// TG-8 and AE-5: when recreateFailedImageTemplate's DeleteActorTemplate sets
// delete_time and fails or leaves the template past 30 s, the call returns
// Unavailable naming the template instead of cold-booting on it.
func TestTG8RecreateDeleteTime(t *testing.T) {
	t.Run("delete_fails_after_marking_stays", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.FailedPrecondition, "golden actor refused delete"), true
			}

			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 0 || deletes != 1 {
				bt.Errorf("creates=%d deletes=%d, want 0 and 1", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("delete_fails_after_marking_then_gone", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.FailedPrecondition, "golden actor refused delete"), true
			}

			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()

			time.Sleep(5 * time.Second)
			ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
			if err := <-done; err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" || tmpl.GetMetadata().GetDeleteTime() != nil {
				bt.Fatalf("template = %v, want new live template", tmpl)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 1 || deletes != 1 {
				bt.Errorf("creates=%d deletes=%d, want 1 and 1", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("transient_delete_error_after_marking_retries", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			transient := []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted}
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call <= len(transient) {
					markTG8Deleting(ctrl)
					return nil, status.Error(transient[call-1], "transient"), true
				}
				return nil, nil, false
			}

			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" || tmpl.GetMetadata().GetDeleteTime() != nil {
				bt.Fatalf("template = %v, want new live template", tmpl)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 1 || deletes != len(transient)+1 {
				bt.Errorf("creates=%d deletes=%d, want 1 and %d", creates, deletes, len(transient)+1)
			}
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("aborted_then_failed_shares_budget", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			start := time.Now()
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				if time.Since(start) < 10*time.Second {
					return nil, status.Error(codes.Aborted, "lease held"), true
				}
				return nil, status.Error(codes.FailedPrecondition, "golden actor refused delete"), true
			}

			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s shared budget", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"deadline_exceeded", status.Error(codes.DeadlineExceeded, "cut by budget")},
		{"canceled", status.Error(codes.Canceled, "cut by budget")},
		{"raw_deadline_exceeded", context.DeadlineExceeded},
	} {
		t.Run("stalled_delete_retry_after_marking_"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
				start := time.Now()
				var (
					retryDL    time.Time
					retryHasDL bool
				)
				wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call == 1 {
						markTG8Deleting(ctrl)
						return nil, status.Error(codes.Unavailable, "transient"), true
					}
					retryDL, retryHasDL = ctx.Deadline()
					select {
					case <-ctx.Done():
						return nil, tc.err, true
					case <-time.After(45 * time.Second):
						return nil, status.Error(codes.Unavailable, "stalled"), true
					}
				}

				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				assertTG8DeletingErr(bt, err)
				if elapsed := time.Since(start); elapsed != 30*time.Second {
					bt.Errorf("elapsed = %s, want 30s", elapsed)
				}
				if want := start.Add(30 * time.Second); !retryHasDL || !retryDL.Equal(want) {
					bt.Errorf("retry deadline = (%v, %v), want (%v, true)", retryDL, retryHasDL, want)
				}
				// Initial read, entry read, and first read-back; no read starts at 30s.
				gets, creates, deletes, actors := wrap.counts()
				if gets != 3 || creates != 0 || deletes != 2 {
					bt.Errorf("gets=%d creates=%d deletes=%d, want 3, 0, 2", gets, creates, deletes)
				}
				assertTG8ActorsOn(bt, actors, 0, "")
				lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
				if !lock.mu.TryLock() {
					bt.Fatal("imageTemplateLock stayed held after stalled delete retry")
				}
				kept := lock.keptUID
				lock.mu.Unlock()
				if kept != "seeded" {
					bt.Errorf("keptUID = %q, want %q", kept, "seeded")
				}
			})
		})
	}

	for _, tc := range []struct {
		name     string
		after    time.Duration
		cancel   bool
		wantCode codes.Code
	}{
		{"caller_deadline_before_budget", 5 * time.Second, false, codes.DeadlineExceeded},
		{"caller_deadline_at_budget", 30 * time.Second, false, codes.DeadlineExceeded},
		{"caller_canceled", 2 * time.Second, true, codes.Canceled},
	} {
		t.Run("stalled_delete_retry_"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
				wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call == 1 {
						markTG8Deleting(ctrl)
						return nil, status.Error(codes.Unavailable, "transient"), true
					}
					select {
					case <-ctx.Done():
						return nil, status.FromContextError(ctx.Err()).Err(), true
					case <-time.After(45 * time.Second):
						return nil, status.Error(codes.Unavailable, "stalled"), true
					}
				}

				start := time.Now()
				var (
					ctx    context.Context
					cancel context.CancelFunc
				)
				if tc.cancel {
					ctx, cancel = context.WithCancel(context.Background())
					time.AfterFunc(tc.after, cancel)
				} else {
					ctx, cancel = context.WithTimeout(context.Background(), tc.after)
				}
				defer cancel()

				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if status.Code(err) != tc.wantCode {
					bt.Fatalf("err = %v, want %v", err, tc.wantCode)
				}
				if elapsed := time.Since(start); elapsed != tc.after {
					bt.Errorf("elapsed = %s, want %s", elapsed, tc.after)
				}
				_, creates, deletes, actors := wrap.counts()
				if creates != 0 || deletes != 2 {
					bt.Errorf("creates=%d deletes=%d, want 0 and 2", creates, deletes)
				}
				assertTG8ActorsOn(bt, actors, 0, "")
				lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.RLock()
				kept := lock.keptUID
				lock.mu.RUnlock()
				if kept != "" {
					bt.Errorf("keptUID = %q, want empty on caller %v", kept, tc.wantCode)
				}
			})
		})
	}

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"deadline_exceeded", status.Error(codes.DeadlineExceeded, "cut by budget")},
		{"canceled", status.Error(codes.Canceled, "cut by budget")},
		{"raw_deadline_exceeded", context.DeadlineExceeded},
		{"unavailable", status.Error(codes.Unavailable, "interrupted")},
	} {
		t.Run("stalled_reread_after_marking_"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
				// Use Aborted so the test also checks that delete_time is
				// tracked outside the non-Aborted delete-failure branch.
				wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					markTG8Deleting(ctrl)
					return nil, status.Error(codes.Aborted, "lease held"), true
				}
				wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call == 4 {
						select {
						case <-ctx.Done():
							return nil, tc.err, true
						case <-time.After(45 * time.Second):
							return nil, status.Error(codes.Unavailable, "stalled"), true
						}
					}
					return nil, nil, false
				}

				start := time.Now()
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				assertTG8DeletingErr(bt, err)
				if elapsed := time.Since(start); elapsed != 30*time.Second {
					bt.Errorf("elapsed = %s, want 30s", elapsed)
				}
				_, creates, deletes, actors := wrap.counts()
				if creates != 0 || deletes != 2 {
					bt.Errorf("creates=%d deletes=%d, want 0 and 2", creates, deletes)
				}
				assertTG8ActorsOn(bt, actors, 0, "")
				lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.RLock()
				kept := lock.keptUID
				lock.mu.RUnlock()
				if kept != "seeded" {
					bt.Errorf("keptUID = %q, want %q", kept, "seeded")
				}
			})
		})
	}

	for _, tc := range []struct {
		name     string
		after    time.Duration
		cancel   bool
		wantCode codes.Code
	}{
		{"caller_deadline_before_budget", 5 * time.Second, false, codes.DeadlineExceeded},
		{"caller_deadline_at_budget", 30 * time.Second, false, codes.DeadlineExceeded},
		{"caller_canceled", 2 * time.Second, true, codes.Canceled},
	} {
		t.Run("stalled_reread_"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
				wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					markTG8Deleting(ctrl)
					return nil, status.Error(codes.Unavailable, "transient"), true
				}
				wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call == 4 {
						select {
						case <-ctx.Done():
							return nil, status.FromContextError(ctx.Err()).Err(), true
						case <-time.After(45 * time.Second):
							return nil, status.Error(codes.Unavailable, "stalled"), true
						}
					}
					return nil, nil, false
				}

				start := time.Now()
				var (
					ctx    context.Context
					cancel context.CancelFunc
				)
				if tc.cancel {
					ctx, cancel = context.WithCancel(context.Background())
					time.AfterFunc(tc.after, cancel)
				} else {
					ctx, cancel = context.WithTimeout(context.Background(), tc.after)
				}
				defer cancel()

				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if status.Code(err) != tc.wantCode {
					bt.Fatalf("err = %v, want %v", err, tc.wantCode)
				}
				if elapsed := time.Since(start); elapsed != tc.after {
					bt.Errorf("elapsed = %s, want %s", elapsed, tc.after)
				}
				_, _, _, actors := wrap.counts()
				assertTG8ActorsOn(bt, actors, 0, "")
				lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.RLock()
				kept := lock.keptUID
				lock.mu.RUnlock()
				if kept != "" {
					bt.Errorf("keptUID = %q, want empty on caller %v", kept, tc.wantCode)
				}
			})
		})
	}

	t.Run("reread_non_transient_error_after_marking", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.Unavailable, "transient"), true
			}
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 4 {
					return nil, status.Error(codes.PermissionDenied, "denied"), true
				}
				return nil, nil, false
			}

			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.PermissionDenied {
				bt.Fatalf("err = %v, want PermissionDenied", err)
			}
			if elapsed := time.Since(start); elapsed != templateRecreatePoll {
				bt.Errorf("elapsed = %s, want %s", elapsed, templateRecreatePoll)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	for _, tc := range []struct {
		name        string
		wantDeletes int
		wantKept    string
		install     func(wrap *tg8ControlWrapper)
	}{
		{
			name: "entry_read",
			install: func(wrap *tg8ControlWrapper) {
				wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					if call == 2 {
						select {
						case <-ctx.Done():
							return nil, status.FromContextError(ctx.Err()).Err(), true
						case <-time.After(45 * time.Second):
							return nil, status.Error(codes.Unavailable, "stalled"), true
						}
					}
					return nil, nil, false
				}
			},
		},
		{
			name:     "list_actors",
			wantKept: "seeded",
			install: func(wrap *tg8ControlWrapper) {
				wrap.onListActors = func(ctx context.Context, req *ateapipb.ListActorsRequest) (*ateapipb.ListActorsResponse, error, bool) {
					select {
					case <-ctx.Done():
						return nil, status.FromContextError(ctx.Err()).Err(), true
					case <-time.After(45 * time.Second):
						return nil, status.Error(codes.Unavailable, "stalled"), true
					}
				}
			},
		},
		{
			name:        "delete",
			wantDeletes: 1,
			wantKept:    "seeded",
			install: func(wrap *tg8ControlWrapper) {
				wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					select {
					case <-ctx.Done():
						return nil, status.FromContextError(ctx.Err()).Err(), true
					case <-time.After(45 * time.Second):
						return nil, status.Error(codes.Unavailable, "stalled"), true
					}
				}
			},
		},
	} {
		t.Run("stalled_resume_of_stuck_deleting_"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				old := makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour)
				old.Metadata.DeleteTime = old.Metadata.UpdateTime
				ctrl.AddTemplate(old)
				tc.install(wrap)

				start := time.Now()
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				assertTG8DeletingErr(bt, err)
				if elapsed := time.Since(start); elapsed != 30*time.Second {
					bt.Errorf("elapsed = %s, want 30s", elapsed)
				}
				_, creates, deletes, actors := wrap.counts()
				if creates != 0 || deletes != tc.wantDeletes {
					bt.Errorf("creates=%d deletes=%d, want 0 and %d", creates, deletes, tc.wantDeletes)
				}
				assertTG8ActorsOn(bt, actors, 0, "")
				lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.RLock()
				kept := lock.keptUID
				lock.mu.RUnlock()
				if kept != tc.wantKept {
					bt.Errorf("keptUID = %q, want %q", kept, tc.wantKept)
				}
			})
		})
	}

	for _, tc := range []struct {
		name        string
		budget      time.Duration
		makeCtx     func() (context.Context, context.CancelFunc)
		wantCode    codes.Code
		wantElapsed time.Duration
		wantGets    int
		wantLastGet time.Duration
	}{
		{
			name: "caller_deadline_before_budget",
			makeCtx: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 250*time.Millisecond)
			},
			wantCode:    codes.DeadlineExceeded,
			wantElapsed: 250 * time.Millisecond,
			wantGets:    2,
		},
		{
			name: "caller_deadline_at_budget",
			makeCtx: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 30*time.Second)
			},
			wantCode:    codes.DeadlineExceeded,
			wantElapsed: 30 * time.Second,
			wantGets:    19,
			wantLastGet: 29*time.Second + 800*time.Millisecond,
		},
		{
			name: "caller_canceled",
			makeCtx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(155*time.Millisecond, cancel)
				return ctx, cancel
			},
			wantCode:    codes.Canceled,
			wantElapsed: 155 * time.Millisecond,
			wantGets:    1,
		},
		{
			name: "delete_budget",
			makeCtx: func() (context.Context, context.CancelFunc) {
				return context.Background(), func() {}
			},
			wantCode:    codes.Unavailable,
			wantElapsed: 30 * time.Second,
			wantGets:    19,
			wantLastGet: 29*time.Second + 800*time.Millisecond,
		},
		{
			name:   "delete_budget_unaligned",
			budget: 155 * time.Millisecond,
			makeCtx: func() (context.Context, context.CancelFunc) {
				return context.Background(), func() {}
			},
			wantCode:    codes.Unavailable,
			wantElapsed: 155 * time.Millisecond,
			wantGets:    1,
		},
	} {
		t.Run("write_lock_held_by_reader_"+tc.name, func(t *testing.T) {
			if tc.budget != 0 {
				SetTemplateRecreateTimeout(t, tc.budget)
			}
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				old := makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour)
				old.Metadata.DeleteTime = old.Metadata.UpdateTime
				ctrl.AddTemplate(old)

				lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
				lock.mu.RLock()
				released := false
				defer func() {
					if !released {
						lock.mu.RUnlock()
					}
				}()

				start := time.Now()
				ctx, cancel := tc.makeCtx()
				defer cancel()
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				if lock.mu.TryLock() {
					lock.mu.Unlock()
					bt.Fatal("reader lock was not still held when CreateEnvironment returned")
				}
				if tc.wantCode == codes.Unavailable {
					assertTG8DeletingErr(bt, err)
				} else if status.Code(err) != tc.wantCode {
					bt.Fatalf("err = %v, want %s", err, tc.wantCode)
				}
				if elapsed := time.Since(start); elapsed != tc.wantElapsed {
					bt.Errorf("elapsed = %s, want %s", elapsed, tc.wantElapsed)
				}
				gets, creates, deletes, actors := wrap.counts()
				if gets != tc.wantGets || creates != 0 || deletes != 0 {
					bt.Errorf("gets=%d creates=%d deletes=%d, want %d, 0, 0", gets, creates, deletes, tc.wantGets)
				}
				if tc.wantLastGet != 0 {
					wrap.mu.Lock()
					lastGet := wrap.derivedGetTimes[len(wrap.derivedGetTimes)-1].Sub(start)
					wrap.mu.Unlock()
					if lastGet != tc.wantLastGet {
						bt.Errorf("last derived get at %s, want %s", lastGet, tc.wantLastGet)
					}
				}
				assertTG8ActorsOn(bt, actors, 0, "")
				if lock.keptUID != "" {
					bt.Errorf("keptUID = %q, want empty", lock.keptUID)
				}

				lock.mu.RUnlock()
				released = true
				if !lock.mu.TryLock() {
					bt.Fatal("imageTemplateLock stayed held after releasing reader")
				}
				lock.mu.Unlock()
			})
		})
	}

	t.Run("write_lock_held_by_reader_released_resumes_delete", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			old := makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour)
			old.Metadata.DeleteTime = old.Metadata.UpdateTime
			ctrl.AddTemplate(old)

			lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			go func() {
				time.Sleep(50 * time.Millisecond)
				lock.mu.RUnlock()
			}()

			start := time.Now()
			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if elapsed := time.Since(start); elapsed < 50*time.Millisecond || elapsed > 50*time.Millisecond+lockPoll {
				bt.Errorf("elapsed = %s, want in [50ms, %s]", elapsed, 50*time.Millisecond+lockPoll)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" || tmpl.GetMetadata().GetDeleteTime() != nil {
				bt.Fatalf("template = %v, want recreated live template", tmpl)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 1 || deletes != 1 {
				bt.Errorf("creates=%d deletes=%d, want 1 and 1", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
			if !lock.mu.TryLock() {
				bt.Fatal("imageTemplateLock stayed held after recreate")
			}
			lock.mu.Unlock()
		})
	})

	t.Run("write_lock_held_by_reader_shares_budget", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			old := makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour)
			old.Metadata.DeleteTime = old.Metadata.UpdateTime
			ctrl.AddTemplate(old)
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				select {
				case <-ctx.Done():
					return nil, status.FromContextError(ctx.Err()).Err(), true
				case <-time.After(45 * time.Second):
					return nil, status.Error(codes.Unavailable, "stalled"), true
				}
			}

			lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			go func() {
				time.Sleep(5 * time.Second)
				lock.mu.RUnlock()
			}()

			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s shared budget", elapsed)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 0 || deletes != 1 {
				bt.Errorf("creates=%d deletes=%d, want 0 and 1", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
			if !lock.mu.TryLock() {
				bt.Fatal("imageTemplateLock stayed held after stalled delete")
			}
			kept := lock.keptUID
			lock.mu.Unlock()
			if kept != "seeded" {
				bt.Errorf("keptUID = %q, want seeded", kept)
			}
		})
	})

	t.Run("write_lock_held_by_reader_removed_externally", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			old := makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour)
			old.Metadata.DeleteTime = old.Metadata.UpdateTime
			ctrl.AddTemplate(old)

			lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			released := false
			defer func() {
				if !released {
					lock.mu.RUnlock()
				}
			}()
			time.AfterFunc(time.Second, func() { ctrl.RemoveTemplate(tg8Atespace, tg8Derived) })

			start := time.Now()
			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if lock.mu.TryLock() {
				lock.mu.Unlock()
				bt.Fatal("reader lock was not still held when CreateEnvironment returned")
			}
			if elapsed := time.Since(start); elapsed != 1400*time.Millisecond {
				bt.Errorf("elapsed = %s, want 1.4s", elapsed)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" || tmpl.GetMetadata().GetDeleteTime() != nil {
				bt.Fatalf("template = %v, want recreated live template", tmpl)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 1 || deletes != 0 {
				bt.Errorf("creates=%d deletes=%d, want 1 and 0", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())

			lock.mu.RUnlock()
			released = true
			if !lock.mu.TryLock() {
				bt.Fatal("imageTemplateLock stayed held after releasing reader")
			}
			lock.mu.Unlock()
		})
	})

	t.Run("write_lock_held_by_writer_caller_deadline", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			old := makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour)
			old.Metadata.DeleteTime = old.Metadata.UpdateTime
			ctrl.AddTemplate(old)

			lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
			lock.mu.RLock()
			held := "r"
			defer func() {
				switch held {
				case "r":
					lock.mu.RUnlock()
				case "w":
					lock.mu.Unlock()
				}
			}()

			start := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				done <- err
			}()
			// Let CreateEnvironment finish its initial read and park in wlock,
			// then replace the reader with a writer before the next lockPoll.
			synctest.Wait()
			lock.mu.RUnlock()
			lock.mu.Lock()
			held = "w"

			err := <-done
			if status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("err = %v, want DeadlineExceeded", err)
			}
			if elapsed := time.Since(start); elapsed != 250*time.Millisecond {
				bt.Errorf("elapsed = %s, want 250ms", elapsed)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 0 || deletes != 0 {
				bt.Errorf("creates=%d deletes=%d, want 0 and 0", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
			if lock.keptUID != "" {
				bt.Errorf("keptUID = %q, want empty", lock.keptUID)
			}

			lock.mu.Unlock()
			held = ""
			if !lock.mu.TryLock() {
				bt.Fatal("imageTemplateLock stayed held after releasing writer")
			}
			lock.mu.Unlock()
		})
	})

	t.Run("replacement_create_keeps_caller_ctx_after_not_found", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			start := time.Now()
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if time.Since(start) < 29*time.Second+800*time.Millisecond {
					markTG8Deleting(ctrl)
					return nil, status.Error(codes.Unavailable, "transient"), true
				}
				return nil, nil, false
			}
			var createHasDL bool
			wrap.onCreateTemplate = func(ctx context.Context, call int, req *ateapipb.CreateActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				_, createHasDL = ctx.Deadline()
				select {
				case <-ctx.Done():
					return nil, status.FromContextError(ctx.Err()).Err(), true
				case <-time.After(500 * time.Millisecond):
					return nil, nil, false
				}
			}

			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			if createHasDL {
				bt.Error("replacement CreateActorTemplate inherited delete-wait deadline")
			}
			if elapsed := time.Since(start); elapsed != 30*time.Second+300*time.Millisecond {
				bt.Errorf("elapsed = %s, want 30.3s", elapsed)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			_, creates, _, actors := wrap.counts()
			if creates != 1 {
				bt.Errorf("creates = %d, want 1", creates)
			}
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"aborted_past_budget_with_delete_time", status.Error(codes.Aborted, "lease held")},
		{"delete_returns_nil_leaving_delete_time", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
				wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					markTG8Deleting(ctrl)
					if tc.err != nil {
						return nil, tc.err, true
					}
					return ctrl.Template(tg8Atespace, tg8Derived), nil, true
				}

				start := time.Now()
				_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-1", RootfsImage: tg8RootfsImage,
				})
				assertTG8DeletingErr(bt, err)
				if elapsed := time.Since(start); elapsed != 30*time.Second {
					bt.Errorf("elapsed = %s, want 30s", elapsed)
				}
				_, creates, _, actors := wrap.counts()
				if creates != 0 {
					bt.Errorf("creates = %d, want 0", creates)
				}
				wrap.mu.Lock()
				dts := append([]time.Time(nil), wrap.deleteTimes...)
				wrap.mu.Unlock()
				if len(dts) == 0 || !dts[len(dts)-1].Before(start.Add(30*time.Second)) {
					bt.Errorf("deleteTimes = %v, want last call strictly before %v", dts, start.Add(30*time.Second))
				}
				assertTG8ActorsOn(bt, actors, 0, "")
			})
		})
	}

	t.Run("aborted_with_delete_time_then_succeeds", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			start := time.Now()
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if time.Since(start) < 5*time.Second {
					markTG8Deleting(ctrl)
					return nil, status.Error(codes.Aborted, "golden actor lease held"), true
				}
				return nil, nil, false
			}

			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" || tmpl.GetMetadata().GetDeleteTime() != nil {
				bt.Fatalf("template = %v, want new live template", tmpl)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 1 || deletes < 2 {
				bt.Errorf("creates=%d deletes=%d, want 1 and >=2", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("delete_fails_and_reread_fails", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.Internal, "db down"), true
			}
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 3 {
					return nil, status.Error(codes.Unavailable, "read failed"), true
				}
				return nil, nil, false
			}

			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("err = %v, want Unavailable", err)
			}
			_, _, deletes, actors := wrap.counts()
			if deletes != 1 {
				bt.Errorf("deletes = %d, want 1", deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")

			// Once reads recover with no delete_time, keptUID backs off the retry.
			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-2", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("second CreateEnvironment: %v", err)
			}
			_, _, deletes, actors = wrap.counts()
			if deletes != 1 {
				bt.Errorf("deletes after second create = %d, want 1", deletes)
			}
			assertTG8ActorsOn(bt, actors, 1, "seeded")
		})
	})

	t.Run("delete_fails_after_removing_row", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
				return nil, status.Error(codes.Internal, "lost reply"), true
			}

			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("CreateEnvironment: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" {
				bt.Fatalf("template = %v, want new template", tmpl)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 1 || deletes != 1 {
				bt.Errorf("creates=%d deletes=%d, want 1 and 1", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("marked_between_rlock_and_lock", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 2 {
					markTG8Deleting(ctrl)
				}
				return nil, nil, false
			}

			// Use another repository so only the fresh delete_time blocks
			// recreateDue (even though update_time also resets to now).
			mirror := "mirror.example.com/library/python@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: mirror,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			_, _, deletes, actors := wrap.counts()
			if deletes != 0 || ctrl.ListCalls() != 0 {
				bt.Errorf("deletes=%d lists=%d, want 0 and 0", deletes, ctrl.ListCalls())
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("colliding_digest_between_rlock_and_lock", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 2 {
					ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u2", tg8CollidingImage, true, time.Hour))
				}
				return nil, nil, false
			}

			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.FailedPrecondition {
				bt.Fatalf("err = %v, want FailedPrecondition", err)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				bt.Errorf("elapsed = %s, want 0", elapsed)
			}
			_, _, deletes, actors := wrap.counts()
			if deletes != 0 {
				bt.Errorf("deletes = %d, want 0", deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("replaced_by_deleting_uid_during_recreate", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			start := time.Now()
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if time.Since(start) >= 5*time.Second {
					ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u2", tg8RootfsImage, true, 0))
				}
				return nil, status.Error(codes.Aborted, "conflict"), true
			}

			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s shared budget", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("concurrent_creates_delete_fails_after_marking", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.FailedPrecondition, "golden actor refused delete"), true
			}

			const n = 4
			start := time.Now()
			errs := make([]error, n)
			var wg sync.WaitGroup
			for i := range n {
				wg.Go(func() {
					_, errs[i] = srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: fmt.Sprintf("env-%d", i), RootfsImage: tg8RootfsImage,
					})
				})
			}
			wg.Wait()
			for i, err := range errs {
				if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != tg8WantMsg {
					bt.Errorf("env-%d: err = %v, want Unavailable %q", i, err, tg8WantMsg)
				}
			}
			// A caller whose initial TryRLock hits the recreate's write lock
			// waits one lockPoll before reading delete_time and starting its
			// 30 s wait.
			if elapsed := time.Since(start); elapsed < 30*time.Second || elapsed > 30*time.Second+lockPoll {
				bt.Errorf("elapsed = %s, want in [30s, %s]", elapsed, 30*time.Second+lockPoll)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 0 || deletes != 1 {
				bt.Errorf("creates=%d deletes=%d, want 0 and 1", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("caller_deadline_during_recreate_wait", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.FailedPrecondition, "golden actor refused delete"), true
			}

			start := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("err = %v, want DeadlineExceeded", err)
			}
			if elapsed := time.Since(start); elapsed != 5*time.Second {
				bt.Errorf("elapsed = %s, want 5s", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("caller_deadline_at_recreate_aborted_budget", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.Aborted, "lease held"), true
			}

			start := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.DeadlineExceeded {
				bt.Fatalf("err = %v, want DeadlineExceeded", err)
			}
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("caller_canceled_during_delete", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			ctx, cancel := context.WithCancel(context.Background())
			wrap.onDeleteTemplate = func(_ context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 1 {
					cancel()
					return nil, status.Error(codes.Canceled, "canceled"), true
				}
				return nil, nil, false
			}

			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Canceled {
				bt.Fatalf("err = %v, want Canceled", err)
			}
			// Caller cancel must leave keptUID unset so the next call recreates.
			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-2", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("second CreateEnvironment: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl.GetMetadata().GetUid() == "seeded" {
				bt.Fatal("second create kept seeded template after caller cancel")
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("cancel_after_marking_resumes_after_backoff", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			ctx, cancel := context.WithCancel(context.Background())
			wrap.onDeleteTemplate = func(_ context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 1 {
					markTG8Deleting(ctrl)
					cancel()
					return nil, status.Error(codes.Canceled, "canceled"), true
				}
				return nil, nil, false
			}

			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Canceled {
				bt.Fatalf("first err = %v, want Canceled", err)
			}

			// Inside failedTemplateRecreateAfter, a fresh delete_time is left alone.
			time.Sleep(time.Minute)
			_, err = srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-2", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if _, _, deletes, actors := wrap.counts(); deletes != 1 || len(actors) != 0 {
				bt.Fatalf("inside backoff: deletes=%d actors=%d, want 1 and 0", deletes, len(actors))
			}

			// Once delete_time ages past failedTemplateRecreateAfter, AE-5 resumes it.
			time.Sleep(failedTemplateRecreateAfter)
			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-3", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("after backoff: %v", err)
			}
			tmpl := ctrl.Template(tg8Atespace, tg8Derived)
			if tmpl == nil || tmpl.GetMetadata().GetUid() == "seeded" || tmpl.GetMetadata().GetDeleteTime() != nil {
				bt.Fatalf("template = %v, want recreated live template", tmpl)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 1 || deletes != 2 {
				bt.Errorf("creates=%d deletes=%d, want 1 and 2", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 1, tmpl.GetMetadata().GetUid())
		})
	})

	t.Run("stuck_failed_template_with_users_refuses", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			old := makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, time.Hour)
			old.Metadata.DeleteTime = old.Metadata.UpdateTime
			ctrl.AddTemplate(old)
			if _, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
				Actor: &ateapipb.Actor{
					Metadata:      &ateapipb.ResourceMetadata{Atespace: tg8Atespace, Name: "existing"},
					ActorTemplate: &ateapipb.ObjectRef{Atespace: tg8Atespace, Name: tg8Derived},
				},
			}); err != nil {
				bt.Fatal(err)
			}

			start := time.Now()
			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			_, creates, deletes, actors := wrap.counts()
			if creates != 0 || deletes != 0 {
				bt.Errorf("creates=%d deletes=%d, want 0 and 0", creates, deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("delete_fails_and_reread_fails_after_marking", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.Internal, "db down"), true
			}
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 3 {
					return nil, status.Error(codes.Unavailable, "read failed"), true
				}
				return nil, nil, false
			}

			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Unavailable {
				bt.Fatalf("first err = %v, want Unavailable", err)
			}

			start := time.Now()
			_, err = srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-2", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			_, _, deletes, actors := wrap.counts()
			if deletes != 1 {
				bt.Errorf("deletes = %d, want 1", deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("prior_delete_wait_shares_budget_with_recreate", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u1", tg8RootfsImage, true, 0))
			u2 := makeTG8Derived(bt, ctrl, "u2", tg8RootfsImage, false, time.Hour)
			start := time.Now()
			swapped := false
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if !swapped && time.Since(start) >= 10*time.Second {
					swapped = true
					ctrl.AddTemplate(u2)
				}
				return nil, nil, false
			}
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.FailedPrecondition, "refused"), true
			}

			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s shared budget", elapsed)
			}
			_, _, deletes, actors := wrap.counts()
			if deletes != 1 {
				bt.Errorf("deletes = %d, want 1", deletes)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("expired_delete_deadline_skips_recreate", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "u1", tg8RootfsImage, true, 0))
			u2 := makeTG8Derived(bt, ctrl, "u2", tg8RootfsImage, false, time.Hour)
			start := time.Now()
			step := 0
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if step == 0 && time.Since(start) >= 29*time.Second+800*time.Millisecond {
					step = 1
					ctrl.AddTemplate(u2)
				} else if step == 1 {
					step = 2
					time.Sleep(500 * time.Millisecond)
				}
				return nil, nil, false
			}

			if _, err := srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("first EnsureImageTemplate: %v", err)
			}
			if _, _, deletes, _ := wrap.counts(); deletes != 0 {
				bt.Fatalf("deletes with expired budget = %d, want 0", deletes)
			}
			// keptUID stayed unset, so the next call recreates u2.
			if _, err := srv.EnsureImageTemplate(context.Background(), &ateenvv1alpha.EnsureImageTemplateRequest{
				RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("second EnsureImageTemplate: %v", err)
			}
			if uid := ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid(); uid == "u2" {
				bt.Fatal("second call kept u2")
			}
		})
	})

	t.Run("aborted_then_marked_before_reread", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			start := time.Now()
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				return nil, status.Error(codes.Aborted, "lease held"), true
			}
			wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if time.Since(start) >= 30*time.Second {
					markTG8Deleting(ctrl)
				}
				return nil, nil, false
			}

			_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			assertTG8DeletingErr(bt, err)
			if elapsed := time.Since(start); elapsed != 30*time.Second {
				bt.Errorf("elapsed = %s, want 30s", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("concurrent_creates_aborted_with_delete_time", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.Aborted, "lease held"), true
			}

			const n = 4
			start := time.Now()
			errs := make([]error, n)
			var wg sync.WaitGroup
			// Let env-0 take the write lock and park in its first retry sleep
			// before starting env-1..3, so they wait durably in rlock (in
			// synctest, sync.RWMutex.Lock is not durably blocked; the next
			// subtest exercises two callers queued on the write lock).
			wg.Go(func() {
				_, errs[0] = srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: "env-0", RootfsImage: tg8RootfsImage,
				})
			})
			synctest.Wait()
			for i := 1; i < n; i++ {
				wg.Go(func() {
					_, errs[i] = srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: fmt.Sprintf("env-%d", i), RootfsImage: tg8RootfsImage,
					})
				})
			}
			wg.Wait()
			for i, err := range errs {
				if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != tg8WantMsg {
					bt.Errorf("env-%d: err = %v, want Unavailable %q", i, err, tg8WantMsg)
				}
			}
			if elapsed := time.Since(start); elapsed < 30*time.Second || elapsed > 30*time.Second+lockPoll {
				bt.Errorf("elapsed = %s, want in [30s, %s]", elapsed, 30*time.Second+lockPoll)
			}
			_, creates, _, actors := wrap.counts()
			if creates != 0 {
				bt.Errorf("creates = %d, want 0", creates)
			}
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})

	t.Run("concurrent_writers_aborted_with_delete_time", func(t *testing.T) {
		// Runs on the real clock because sync.RWMutex.Lock is not durably
		// blocked in testing/synctest.
		const budget = 500 * time.Millisecond
		SetTemplateRecreateTimeout(t, budget)
		srv, ctrl, wrap := newTG8Server(t)
		ctrl.AddTemplate(makeTG8Derived(t, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
		bothRead := make(chan struct{})
		wrap.onGetTemplate = func(ctx context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			if call == 1 {
				<-bothRead
			} else if call == 2 {
				close(bothRead)
			}
			return nil, nil, false
		}
		wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
			markTG8Deleting(ctrl)
			return nil, status.Error(codes.Aborted, "lease held"), true
		}

		start := time.Now()
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for i := range 2 {
			wg.Go(func() {
				_, errs[i] = srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
					Id: fmt.Sprintf("env-%d", i), RootfsImage: tg8RootfsImage,
				})
			})
		}
		wg.Wait()
		for i, err := range errs {
			if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != tg8WantMsg {
				t.Errorf("env-%d: err = %v, want Unavailable %q", i, err, tg8WantMsg)
			}
		}
		if elapsed := time.Since(start); elapsed < budget || elapsed >= 2*budget-100*time.Millisecond {
			t.Errorf("elapsed = %s, want one %s budget (under %s)", elapsed, budget, 2*budget-100*time.Millisecond)
		}
		_, creates, _, actors := wrap.counts()
		if creates != 0 {
			t.Errorf("creates = %d, want 0", creates)
		}
		assertTG8ActorsOn(t, actors, 0, "")
	})

	t.Run("caller_canceled_during_del_failed_reread", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			ctx, cancel := context.WithCancel(context.Background())
			wrap.onDeleteTemplate = func(_ context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 1 {
					return nil, status.Error(codes.Internal, "db down"), true
				}
				return nil, nil, false
			}
			wrap.onGetTemplate = func(_ context.Context, call int, req *ateapipb.GetActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				if call == 3 {
					cancel()
					return nil, status.Error(codes.Unavailable, "interrupted"), true
				}
				return nil, nil, false
			}

			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Canceled {
				bt.Fatalf("first err = %v, want Canceled", err)
			}
			if _, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-2", RootfsImage: tg8RootfsImage,
			}); err != nil {
				bt.Fatalf("second CreateEnvironment: %v", err)
			}
			if uid := ctrl.Template(tg8Atespace, tg8Derived).GetMetadata().GetUid(); uid == "seeded" {
				bt.Fatal("second create kept seeded template after caller cancel")
			}
		})
	})

	t.Run("caller_canceled_during_aborted_sleep", func(t *testing.T) {
		synctest.Test(t, func(bt *testing.T) {
			srv, ctrl, wrap := newTG8Server(bt)
			ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
			wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
				markTG8Deleting(ctrl)
				return nil, status.Error(codes.Aborted, "lease held"), true
			}

			start := time.Now()
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(2*time.Second, cancel)
			_, err := srv.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{
				Id: "env-1", RootfsImage: tg8RootfsImage,
			})
			if status.Code(err) != codes.Canceled {
				bt.Fatalf("err = %v, want Canceled", err)
			}
			if elapsed := time.Since(start); elapsed != 2*time.Second {
				bt.Errorf("elapsed = %s, want 2s", elapsed)
			}
			_, _, _, actors := wrap.counts()
			assertTG8ActorsOn(bt, actors, 0, "")
		})
	})
}

// TG-8: a use waiting for a template with delete_time set holds neither the
// read lock nor the write lock of imageTemplateLock.
func TestTG8WaitHoldsNoTemplateLock(t *testing.T) {
	cases := []struct {
		name  string
		setup func(bt *testing.T, ctrl *fakecontrol.Server, wrap *tg8ControlWrapper)
	}{
		{
			name: "initial_delete_time",
			setup: func(bt *testing.T, ctrl *fakecontrol.Server, _ *tg8ControlWrapper) {
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, true, 0))
			},
		},
		{
			name: "after_failed_recreate_delete",
			setup: func(bt *testing.T, ctrl *fakecontrol.Server, wrap *tg8ControlWrapper) {
				ctrl.AddTemplate(makeTG8Derived(bt, ctrl, "seeded", tg8RootfsImage, false, time.Hour))
				wrap.onDeleteTemplate = func(ctx context.Context, call int, req *ateapipb.DeleteActorTemplateRequest) (*ateapipb.ActorTemplate, error, bool) {
					markTG8Deleting(ctrl)
					return nil, status.Error(codes.FailedPrecondition, "golden actor refused delete"), true
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(bt *testing.T) {
				srv, ctrl, wrap := newTG8Server(bt)
				tc.setup(bt, ctrl, wrap)

				done := make(chan error, 1)
				go func() {
					_, err := srv.CreateEnvironment(context.Background(), &ateenvv1alpha.CreateEnvironmentRequest{
						Id: "env-1", RootfsImage: tg8RootfsImage,
					})
					done <- err
				}()

				time.Sleep(time.Second)
				synctest.Wait()
				lock := srv.imageTemplates.get(tg8Atespace, tg8Derived)
				if !lock.mu.TryLock() {
					bt.Fatal("waitForTemplateDelete held imageTemplateLock")
				}
				ctrl.RemoveTemplate(tg8Atespace, tg8Derived)
				lock.mu.Unlock()

				if err := <-done; err != nil {
					bt.Fatalf("CreateEnvironment: %v", err)
				}
			})
		})
	}
}
