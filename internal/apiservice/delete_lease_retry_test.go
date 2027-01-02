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

package apiservice_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gke-labs/env-rl/internal/apiservice"
	"github.com/gke-labs/env-rl/internal/ate"
	"github.com/gke-labs/env-rl/internal/envstore"
	"github.com/gke-labs/env-rl/internal/internaltest/fakecontrol"
	ateenvv1alpha "github.com/gke-labs/env-rl/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// realLeaseConflictMsg is the exact gRPC status message Substrate v1.1.0 sends
// on DeleteActor lease conflicts (after apierror.FromError strips WithCause).
const realLeaseConflictMsg = "another operation is in progress for this actor"

type deleteRetryHookClient struct {
	ateapipb.ControlClient
	mu            sync.Mutex
	onDeleteActor func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error)
	deleteCalls   int
	seenUIDs      []string
	callTimes     []time.Time
}

func (c *deleteRetryHookClient) reset() {
	c.mu.Lock()
	c.deleteCalls = 0
	c.seenUIDs = nil
	c.callTimes = nil
	c.mu.Unlock()
}

func (c *deleteRetryHookClient) DeleteActor(ctx context.Context, req *ateapipb.DeleteActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	c.mu.Lock()
	c.deleteCalls++
	call := c.deleteCalls
	c.seenUIDs = append(c.seenUIDs, req.GetOptions().GetUid())
	c.callTimes = append(c.callTimes, time.Now())
	fn := c.onDeleteActor
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, call, req)
	}
	return c.ControlClient.DeleteActor(ctx, req, opts...)
}

// unfiredDeadlineCtx simulates a context whose Deadline() has been reached
// before Go's context timer goroutine sets ctx.Err() or closes ctx.Done().
type unfiredDeadlineCtx struct {
	context.Context
	dl time.Time
}

func (u unfiredDeadlineCtx) Deadline() (time.Time, bool) { return u.dl, true }
func (u unfiredDeadlineCtx) Done() <-chan struct{}       { return nil }
func (u unfiredDeadlineCtx) Err() error                  { return nil }

func newDeleteRetryServer(t *testing.T, withStore bool) (*apiservice.Server, *fakecontrol.Server, *deleteRetryHookClient, *envstore.Store, *fake.Clientset, func()) {
	t.Helper()
	ctrl := fakecontrol.New()
	hook := &deleteRetryHookClient{ControlClient: ctrl.Client()}
	srv := apiservice.New(ate.NewControlClient(hook), "127.0.0.1:1", "")
	storeCtx, storeCancel := context.WithCancel(context.Background())
	var store *envstore.Store
	var kube *fake.Clientset
	if withStore {
		kube = fake.NewSimpleClientset()
		likeTheAPIServer(kube)
		store = envstore.New(kube.CoreV1().ConfigMaps(apiservice.DefaultAtespace), apiservice.DefaultAtespace)
		if err := store.Run(storeCtx, 5*time.Second); err != nil {
			storeCancel()
			srv.Close()
			t.Fatalf("envstore.Run: %v", err)
		}
		srv.Store = store
	}
	cleanup := func() {
		storeCancel()
		srv.Close()
	}
	return srv, ctrl, hook, store, kube, cleanup
}

func seedActorAndRecord(t *testing.T, ctrl *fakecontrol.Server, store *envstore.Store, id string, expire time.Time) string {
	t.Helper()
	actor, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
		Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: apiservice.DefaultAtespace, Name: id}},
	})
	if err != nil {
		t.Fatalf("CreateActor(%s): %v", id, err)
	}
	uid := actor.GetMetadata().GetUid()
	if store != nil {
		if err := store.Put(context.Background(), envstore.Record{
			Atespace:   apiservice.DefaultAtespace,
			ID:         id,
			UID:        uid,
			Labels:     map[string]string{"run": id},
			ExpireTime: expire,
		}); err != nil {
			t.Fatalf("store.Put(%s): %v", id, err)
		}
		waitForObject(t, store, id, func(r envstore.Record, ok bool) bool {
			return ok && r.UID == uid
		})
	}
	return uid
}

// TestAE52DeleteRetriesLeaseConflictWithUID checks AE-52: attempt 1 sends
// empty UID (preserving existing contract), retries pin DeleteWithUID to the
// pre-read stored UID on Substrate v1.1.0's real wire message (with and without
// DebugInfo attached), and both actor and ConfigMap are removed after retry.
func TestAE52DeleteRetriesLeaseConflictWithUID(t *testing.T) {
	for _, tc := range []struct {
		name      string
		debugInfo bool
	}{
		{name: "wire_message_only", debugInfo: false},
		{name: "wire_message_with_debug_info", debugInfo: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, ctrl, hook, store, _, cleanup := newDeleteRetryServer(t, true)
				defer cleanup()

				id := "env-retry-" + tc.name
				origUID := seedActorAndRecord(t, ctrl, store, id, time.Time{})
				conflictErr := status.Error(codes.Aborted, realLeaseConflictMsg)
				if tc.debugInfo {
					st, err := status.New(codes.Aborted, realLeaseConflictMsg).WithDetails(&errdetails.DebugInfo{
						Detail: "persistence: lease conflict",
					})
					if err != nil {
						t.Fatalf("WithDetails: %v", err)
					}
					conflictErr = st.Err()
				}
				hook.onDeleteActor = func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
					if call <= 2 {
						return nil, conflictErr
					}
					return ctrl.Client().DeleteActor(ctx, req)
				}

				start := time.Now()
				if _, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: id}); err != nil {
					t.Fatalf("DeleteEnvironment: %v", err)
				}
				elapsed := time.Since(start)
				if elapsed != 1500*time.Millisecond {
					t.Errorf("elapsed = %s, want 1.5s (500ms + 1s)", elapsed)
				}
				if hook.deleteCalls != 3 {
					t.Fatalf("deleteCalls = %d, want 3", hook.deleteCalls)
				}
				wantUIDs := []string{"", origUID, origUID}
				if !slices.Equal(hook.seenUIDs, wantUIDs) {
					t.Errorf("seenUIDs = %q, want %q", hook.seenUIDs, wantUIDs)
				}
				if d1 := hook.callTimes[1].Sub(hook.callTimes[0]); d1 != 500*time.Millisecond {
					t.Errorf("delay 1->2 = %s, want 500ms", d1)
				}
				if d2 := hook.callTimes[2].Sub(hook.callTimes[1]); d2 != 1*time.Second {
					t.Errorf("delay 2->3 = %s, want 1s", d2)
				}
				ref := &ateapipb.ObjectRef{Atespace: apiservice.DefaultAtespace, Name: id}
				if _, err := ctrl.GetActor(context.Background(), &ateapipb.GetActorRequest{Actor: ref}); status.Code(err) != codes.NotFound {
					t.Errorf("actor still present after retry delete: err=%v", err)
				}
				waitForObject(t, store, id, func(_ envstore.Record, ok bool) bool { return !ok })
			})
		})
	}
}

// TestAE52DeleteProtectsReplacementActorAfterConflict verifies that:
// (1) if an actor is replaced under the same name during lease-conflict backoff,
// the UID-pinned retry fails with Aborted (UID mismatch) and leaves the
// replacement intact;
// (2) when the informer holds a stale record (older UID than the live actor),
// attempt 1 still succeeds name-only when there is no conflict, and fails with
// Aborted (UID mismatch) on retry after a lease conflict without deleting the
// live actor.
func TestAE52DeleteProtectsReplacementActorAfterConflict(t *testing.T) {
	t.Run("replacement_during_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, ctrl, hook, store, _, cleanup := newDeleteRetryServer(t, true)
			defer cleanup()

			origUID := seedActorAndRecord(t, ctrl, store, "env-replace", time.Time{})
			ref := &ateapipb.ObjectRef{Atespace: apiservice.DefaultAtespace, Name: "env-replace"}

			var replUID string
			hook.onDeleteActor = func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
				if call == 1 {
					if _, err := ctrl.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{Actor: ref}); err != nil {
						t.Errorf("replace delete: %v", err)
					}
					repl, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
						Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: apiservice.DefaultAtespace, Name: "env-replace"}},
					})
					if err != nil {
						t.Errorf("replace create: %v", err)
					}
					replUID = repl.GetMetadata().GetUid()
					return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
				}
				return ctrl.Client().DeleteActor(ctx, req)
			}

			_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-replace"})
			if status.Code(err) != codes.Aborted {
				t.Fatalf("DeleteEnvironment err = %v, want Aborted (UID mismatch)", err)
			}
			if hook.deleteCalls != 2 {
				t.Fatalf("deleteCalls = %d, want 2 (stop immediately on UID mismatch)", hook.deleteCalls)
			}
			wantUIDs := []string{"", origUID}
			if !slices.Equal(hook.seenUIDs, wantUIDs) {
				t.Errorf("seenUIDs = %q, want %q", hook.seenUIDs, wantUIDs)
			}
			got, err := ctrl.GetActor(context.Background(), &ateapipb.GetActorRequest{Actor: ref})
			if err != nil {
				t.Fatalf("replacement actor was deleted: %v", err)
			}
			if got.GetMetadata().GetUid() != replUID {
				t.Errorf("surviving actor uid = %q, want replacement %q", got.GetMetadata().GetUid(), replUID)
			}
		})
	})

	t.Run("stale_record_attempt1_and_retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, ctrl, hook, store, _, cleanup := newDeleteRetryServer(t, true)
			defer cleanup()

			// (a) Stale record on attempt 1 with no conflict: name-only delete succeeds on 1 call.
			actor1, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
				Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: apiservice.DefaultAtespace, Name: "env-stale-ok"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(context.Background(), envstore.Record{
				Atespace: apiservice.DefaultAtespace, ID: "env-stale-ok", UID: "stale-uid-old", Labels: map[string]string{"k": "v"},
			}); err != nil {
				t.Fatal(err)
			}
			waitForObject(t, store, "env-stale-ok", func(r envstore.Record, ok bool) bool { return ok && r.UID == "stale-uid-old" })

			if _, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-stale-ok"}); err != nil {
				t.Fatalf("stale record attempt 1 should succeed name-only: %v (live uid=%s)", err, actor1.GetMetadata().GetUid())
			}
			if hook.deleteCalls != 1 || hook.seenUIDs[0] != "" {
				t.Fatalf("stale attempt 1: calls=%d seenUIDs=%q, want 1, [\"\"]", hook.deleteCalls, hook.seenUIDs)
			}

			// (b) Stale record on lease-conflict retry: attempt 2 sends stale UID and stops with Aborted at 500ms.
			hook.reset()
			actor2, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
				Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: apiservice.DefaultAtespace, Name: "env-stale-retry"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(context.Background(), envstore.Record{
				Atespace: apiservice.DefaultAtespace, ID: "env-stale-retry", UID: "stale-uid-old-2", Labels: map[string]string{"k": "v"},
			}); err != nil {
				t.Fatal(err)
			}
			waitForObject(t, store, "env-stale-retry", func(r envstore.Record, ok bool) bool { return ok && r.UID == "stale-uid-old-2" })

			hook.onDeleteActor = func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
				if call == 1 {
					return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
				}
				return ctrl.Client().DeleteActor(ctx, req)
			}
			start := time.Now()
			_, err = srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-stale-retry"})
			if status.Code(err) != codes.Aborted {
				t.Fatalf("stale retry err = %v, want Aborted", err)
			}
			if time.Since(start) != 500*time.Millisecond {
				t.Errorf("stale retry elapsed = %s, want 500ms", time.Since(start))
			}
			if hook.deleteCalls != 2 || !slices.Equal(hook.seenUIDs, []string{"", "stale-uid-old-2"}) {
				t.Fatalf("stale retry calls=%d seenUIDs=%q, want 2, [\"\", \"stale-uid-old-2\"]", hook.deleteCalls, hook.seenUIDs)
			}
			ref2 := &ateapipb.ObjectRef{Atespace: apiservice.DefaultAtespace, Name: "env-stale-retry"}
			got2, err := ctrl.GetActor(context.Background(), &ateapipb.GetActorRequest{Actor: ref2})
			if err != nil || got2.GetMetadata().GetUid() != actor2.GetMetadata().GetUid() {
				t.Fatalf("live actor under stale record was deleted or changed: got=%v err=%v", got2, err)
			}
		})
	})
}

// TestAE52DeleteNoStoredUIDFallsBackToSingleAttempt verifies that without a
// readable stored UID (Store == nil, Store != nil with no record per EM-3, or
// unreadable ConfigMap), DeleteEnvironment never retries by name alone.
func TestAE52DeleteNoStoredUIDFallsBackToSingleAttempt(t *testing.T) {
	t.Run("store_nil", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, _, hook, _, _, cleanup := newDeleteRetryServer(t, false)
			defer cleanup()

			hook.onDeleteActor = func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
				return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
			}

			start := time.Now()
			_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-no-store"})
			if status.Code(err) != codes.Aborted {
				t.Fatalf("err = %v, want Aborted", err)
			}
			if hook.deleteCalls != 1 {
				t.Fatalf("deleteCalls = %d, want 1 (no name-only retries)", hook.deleteCalls)
			}
			if hook.seenUIDs[0] != "" {
				t.Errorf("uid = %q, want empty", hook.seenUIDs[0])
			}
			if time.Since(start) != 0 {
				t.Errorf("elapsed = %s, want 0s", time.Since(start))
			}
		})
	})

	t.Run("store_enabled_no_record_em3", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, ctrl, hook, _, _, cleanup := newDeleteRetryServer(t, true)
			defer cleanup()

			// Actor exists without labels or TTL -> no envstore record (EM-3).
			if _, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
				Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: apiservice.DefaultAtespace, Name: "env-unlabeled"}},
			}); err != nil {
				t.Fatal(err)
			}
			hook.onDeleteActor = func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
				return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
			}

			start := time.Now()
			_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-unlabeled"})
			if status.Code(err) != codes.Aborted {
				t.Fatalf("err = %v, want Aborted", err)
			}
			if hook.deleteCalls != 1 {
				t.Fatalf("deleteCalls = %d, want 1 (Store != nil but no record)", hook.deleteCalls)
			}
			if hook.seenUIDs[0] != "" {
				t.Errorf("uid = %q, want empty", hook.seenUIDs[0])
			}
			if time.Since(start) != 0 {
				t.Errorf("elapsed = %s, want 0s", time.Since(start))
			}
		})
	})

	t.Run("store_enabled_unreadable_configmap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, ctrl, hook, store, kube, cleanup := newDeleteRetryServer(t, true)
			defer cleanup()

			if _, err := ctrl.CreateActor(context.Background(), &ateapipb.CreateActorRequest{
				Actor: &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: apiservice.DefaultAtespace, Name: "env-corrupt"}},
			}); err != nil {
				t.Fatal(err)
			}
			broken := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      envstore.ObjectName(apiservice.DefaultAtespace, "env-corrupt"),
					Namespace: apiservice.DefaultAtespace,
					Labels:    map[string]string{envstore.LabelAtespace: apiservice.DefaultAtespace},
				},
				Data: map[string]string{"uid": "uid-corrupt", "labels": "{"},
			}
			if _, err := kube.CoreV1().ConfigMaps(apiservice.DefaultAtespace).Create(context.Background(), broken, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			// Wait for the informer to observe the unreadable ConfigMap.
			deadline := time.Now().Add(5 * time.Second)
			for {
				_, _, err := store.Get(apiservice.DefaultAtespace, "env-corrupt")
				if err != nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("informer did not observe corrupt ConfigMap")
				}
				time.Sleep(5 * time.Millisecond)
			}

			hook.onDeleteActor = func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
				return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
			}

			start := time.Now()
			_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-corrupt"})
			if status.Code(err) != codes.Aborted {
				t.Fatalf("err = %v, want Aborted", err)
			}
			if hook.deleteCalls != 1 {
				t.Fatalf("deleteCalls = %d, want 1 (unreadable ConfigMap must not retry)", hook.deleteCalls)
			}
			if hook.seenUIDs[0] != "" {
				t.Errorf("uid = %q, want empty", hook.seenUIDs[0])
			}
			if time.Since(start) != 0 {
				t.Errorf("elapsed = %s, want 0s", time.Since(start))
			}
		})
	})
}

// TestAE52DeleteExhaustsLeaseConflictRetries verifies bounded exhaustion:
// 5 attempts with 500ms+1s+2s+4s = 7.5s cumulative sleep, all 5 seenUIDs
// pinned after attempt 1, and Aborted wrapped with "(after 5 attempts)".
func TestAE52DeleteExhaustsLeaseConflictRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl, hook, store, _, cleanup := newDeleteRetryServer(t, true)
		defer cleanup()

		origUID := seedActorAndRecord(t, ctrl, store, "env-exhaust", time.Time{})
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
		}

		start := time.Now()
		_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-exhaust"})
		elapsed := time.Since(start)
		if status.Code(err) != codes.Aborted {
			t.Fatalf("err = %v, want Aborted", err)
		}
		if !strings.Contains(err.Error(), "(after 5 attempts)") {
			t.Errorf("exhausted err = %q, want '(after 5 attempts)'", err.Error())
		}
		if hook.deleteCalls != 5 {
			t.Fatalf("deleteCalls = %d, want 5", hook.deleteCalls)
		}
		wantUIDs := []string{"", origUID, origUID, origUID, origUID}
		if !slices.Equal(hook.seenUIDs, wantUIDs) {
			t.Errorf("seenUIDs = %q, want %q", hook.seenUIDs, wantUIDs)
		}
		wantDelays := []time.Duration{
			500 * time.Millisecond,
			1 * time.Second,
			2 * time.Second,
			4 * time.Second,
		}
		for i, want := range wantDelays {
			if got := hook.callTimes[i+1].Sub(hook.callTimes[i]); got != want {
				t.Errorf("delay %d->%d = %s, want %s", i+1, i+2, got, want)
			}
		}
		if elapsed != 7500*time.Millisecond {
			t.Errorf("elapsed = %s, want 7.5s", elapsed)
		}
	})
}

// TestAE52DeleteNonLeaseConflictAndCancel verifies non-lease-conflict errors
// (including non-Aborted codes carrying lease-conflict text, Aborted UID
// mismatch, concurrent update conflict, wrapped UID mismatch, and legacy
// "lease conflict" text) are never retried, conflict->NotFound stops
// immediately, and cancellation, deadline expiry, 500ms exact timeout, and
// unfired-deadline contexts return Canceled / DeadlineExceeded immediately.
func TestAE52DeleteNonLeaseConflictAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl, hook, store, _, cleanup := newDeleteRetryServer(t, true)
		defer cleanup()

		seedActorAndRecord(t, ctrl, store, "env-nonretry", time.Time{})

		for _, errCase := range []error{
			status.Error(codes.InvalidArgument, "bad id"),
			status.Error(codes.FailedPrecondition, "wrong state"),
			status.Error(codes.Unavailable, realLeaseConflictMsg),
			status.Error(codes.Internal, realLeaseConflictMsg),
			status.Error(codes.Aborted, "uid mismatch"),
			status.Error(codes.Aborted, "concurrent update conflict, please retry"),
			status.Error(codes.Aborted, "persistence: lease conflict"),
			fmt.Errorf("outer wrapper %s / lease conflict: %w", realLeaseConflictMsg, status.Error(codes.Aborted, "uid mismatch")),
			status.Error(codes.NotFound, "already deleted"),
		} {
			hook.reset()
			hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
				return nil, errCase
			}
			start := time.Now()
			_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-nonretry"})
			if status.Code(err) != status.Code(errCase) {
				t.Errorf("errCase=%v: code = %v, want %v", errCase, status.Code(err), status.Code(errCase))
			}
			if hook.deleteCalls != 1 {
				t.Errorf("errCase=%v: deleteCalls = %d, want 1", errCase, hook.deleteCalls)
			}
			if time.Since(start) != 0 {
				t.Errorf("errCase=%v: elapsed = %s, want 0s", errCase, time.Since(start))
			}
		}

		// Aborted lease conflict on attempt 1 followed by NotFound on attempt 2 stops immediately.
		hook.reset()
		hook.onDeleteActor = func(_ context.Context, call int, _ *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			if call == 1 {
				return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
			}
			return nil, status.Error(codes.NotFound, "already gone")
		}
		_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-nonretry"})
		if status.Code(err) != codes.NotFound {
			t.Errorf("conflict->NotFound code = %v, want NotFound", status.Code(err))
		}
		if hook.deleteCalls != 2 {
			t.Errorf("conflict->NotFound deleteCalls = %d, want 2", hook.deleteCalls)
		}

		// Cancellation during attempt 1 returns codes.Canceled with 0s backoff.
		hook.reset()
		c1Ctx, c1Cancel := context.WithCancel(context.Background())
		defer c1Cancel()
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			c1Cancel()
			return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
		}
		start := time.Now()
		_, err = srv.DeleteEnvironment(c1Ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-nonretry"})
		if status.Code(err) != codes.Canceled {
			t.Errorf("cancel-during-attempt1 code = %v, want Canceled", status.Code(err))
		}
		if hook.deleteCalls != 1 || time.Since(start) != 0 {
			t.Errorf("cancel-during-attempt1: calls=%d elapsed=%s, want 1, 0s", hook.deleteCalls, time.Since(start))
		}

		// Caller cancellation during backoff returns codes.Canceled immediately.
		hook.reset()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			go func() {
				time.Sleep(100 * time.Millisecond)
				cancel()
			}()
			return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
		}
		start = time.Now()
		_, err = srv.DeleteEnvironment(ctx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-nonretry"})
		if status.Code(err) != codes.Canceled {
			t.Errorf("cancel code = %v, want Canceled", status.Code(err))
		}
		if hook.deleteCalls != 1 {
			t.Errorf("deleteCalls after cancel = %d, want 1", hook.deleteCalls)
		}
		if time.Since(start) != 100*time.Millisecond {
			t.Errorf("elapsed = %s, want 100ms", time.Since(start))
		}

		// Caller deadline expiry during backoff returns codes.DeadlineExceeded immediately.
		hook.reset()
		dlCtx, dlCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer dlCancel()
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
		}
		start = time.Now()
		_, err = srv.DeleteEnvironment(dlCtx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-nonretry"})
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("deadline code = %v, want DeadlineExceeded", status.Code(err))
		}
		if hook.deleteCalls != 1 {
			t.Errorf("deleteCalls after deadline = %d, want 1", hook.deleteCalls)
		}
		if time.Since(start) != 200*time.Millisecond {
			t.Errorf("elapsed = %s, want 200ms", time.Since(start))
		}

		// Exact 500ms timeout (equal to first backoff) must NOT start attempt 2.
		hook.reset()
		exactCtx, exactCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer exactCancel()
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
		}
		start = time.Now()
		_, err = srv.DeleteEnvironment(exactCtx, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-nonretry"})
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("500ms timeout code = %v, want DeadlineExceeded", status.Code(err))
		}
		if hook.deleteCalls != 1 {
			t.Errorf("500ms timeout deleteCalls = %d, want 1 (must not start attempt 2)", hook.deleteCalls)
		}
		if time.Since(start) != 500*time.Millisecond {
			t.Errorf("500ms timeout elapsed = %s, want 500ms", time.Since(start))
		}

		// Unfired-deadline context at exact 500ms must still return DeadlineExceeded via callerContextErr.
		hook.reset()
		unfired := unfiredDeadlineCtx{Context: context.Background(), dl: time.Now().Add(500 * time.Millisecond)}
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
		}
		start = time.Now()
		_, err = srv.DeleteEnvironment(unfired, &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-nonretry"})
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("unfired 500ms deadline code = %v, want DeadlineExceeded", status.Code(err))
		}
		if hook.deleteCalls != 1 {
			t.Errorf("unfired 500ms deadline deleteCalls = %d, want 1", hook.deleteCalls)
		}
		if time.Since(start) != 500*time.Millisecond {
			t.Errorf("unfired 500ms deadline elapsed = %s, want 500ms", time.Since(start))
		}
	})
}

// TestAE52SweepDeadlinesSkipsLeaseRetry verifies that SweepDeadlines does not
// retry lease conflicts in place (1 call, 0s elapsed, 0 recorded failures).
func TestAE52SweepDeadlinesSkipsLeaseRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl, hook, store, _, cleanup := newDeleteRetryServer(t, true)
		defer cleanup()

		past := time.Now().Add(-time.Minute)
		origUID := seedActorAndRecord(t, ctrl, store, "env-sweep-conflict", past)
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Aborted, realLeaseConflictMsg)
		}

		start := time.Now()
		deleted, err := srv.SweepDeadlines(context.Background(), time.Now())
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("SweepDeadlines: %v", err)
		}
		if deleted != 0 {
			t.Errorf("deleted = %d, want 0", deleted)
		}
		if hook.deleteCalls != 1 {
			t.Fatalf("SweepDeadlines deleteCalls = %d, want 1 (sweeps must not retry lease conflicts in place)", hook.deleteCalls)
		}
		if hook.seenUIDs[0] != origUID {
			t.Errorf("SweepDeadlines uid = %q, want %q", hook.seenUIDs[0], origUID)
		}
		if elapsed != 0 {
			t.Errorf("SweepDeadlines elapsed = %s, want 0s", elapsed)
		}
		rec, ok, err := store.Get(apiservice.DefaultAtespace, "env-sweep-conflict")
		if err != nil || !ok {
			t.Fatalf("store.Get after sweep: ok=%v err=%v", ok, err)
		}
		if rec.DeleteFailures != 0 || rec.DeleteFailed {
			t.Errorf("sweep recorded failure on Aborted lease conflict: DeleteFailures=%d DeleteFailed=%v, want 0, false", rec.DeleteFailures, rec.DeleteFailed)
		}
	})
}
