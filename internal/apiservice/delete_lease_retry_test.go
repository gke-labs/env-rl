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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/kubernetes/fake"
)

type deleteRetryHookClient struct {
	ateapipb.ControlClient
	mu            sync.Mutex
	onDeleteActor func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error)
	deleteCalls   int
	seenUIDs      []string
}

func (c *deleteRetryHookClient) DeleteActor(ctx context.Context, req *ateapipb.DeleteActorRequest, opts ...grpc.CallOption) (*ateapipb.Actor, error) {
	c.mu.Lock()
	c.deleteCalls++
	call := c.deleteCalls
	c.seenUIDs = append(c.seenUIDs, req.GetOptions().GetUid())
	fn := c.onDeleteActor
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, call, req)
	}
	return c.ControlClient.DeleteActor(ctx, req, opts...)
}

func newDeleteRetryServer(t *testing.T, withStore bool) (*apiservice.Server, *fakecontrol.Server, *deleteRetryHookClient, *envstore.Store, func()) {
	t.Helper()
	ctrl := fakecontrol.New()
	hook := &deleteRetryHookClient{ControlClient: ctrl.Client()}
	srv := apiservice.New(ate.NewControlClient(hook), "127.0.0.1:1", "")
	storeCtx, storeCancel := context.WithCancel(context.Background())
	var store *envstore.Store
	if withStore {
		kube := fake.NewSimpleClientset()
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
	return srv, ctrl, hook, store, cleanup
}

func seedActorAndRecord(t *testing.T, ctrl *fakecontrol.Server, store *envstore.Store, id string) string {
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
			Atespace: apiservice.DefaultAtespace,
			ID:       id,
			UID:      uid,
			Labels:   map[string]string{"run": id},
		}); err != nil {
			t.Fatalf("store.Put(%s): %v", id, err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			r, ok, err := store.Get(apiservice.DefaultAtespace, id)
			if err != nil {
				t.Fatalf("store.Get(%s): %v", id, err)
			}
			if ok && r.UID == uid {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("store informer did not observe %s uid=%q", id, uid)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	return uid
}

// TestAE47DeleteRetriesLeaseConflictWithUID checks AE-47: attempt 1 sends
// empty UID (preserving existing contract), and retries 2..3 pin DeleteWithUID
// to the pre-read stored UID with 500ms + 1s exponential backoff.
func TestAE47DeleteRetriesLeaseConflictWithUID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl, hook, store, cleanup := newDeleteRetryServer(t, true)
		defer cleanup()

		origUID := seedActorAndRecord(t, ctrl, store, "env-retry")
		hook.onDeleteActor = func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			if call <= 2 {
				return nil, status.Error(codes.Aborted, "another operation is in progress for this actor: persistence: lease conflict")
			}
			return ctrl.Client().DeleteActor(ctx, req)
		}

		start := time.Now()
		if _, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-retry"}); err != nil {
			t.Fatalf("DeleteEnvironment: %v", err)
		}
		elapsed := time.Since(start)
		if elapsed != 1500*time.Millisecond {
			t.Errorf("elapsed = %s, want 1.5s (500ms + 1s)", elapsed)
		}
		if hook.deleteCalls != 3 {
			t.Errorf("deleteCalls = %d, want 3", hook.deleteCalls)
		}
		if hook.seenUIDs[0] != "" {
			t.Errorf("attempt 1 uid = %q, want empty (preserve name-only first attempt)", hook.seenUIDs[0])
		}
		for i := 1; i < len(hook.seenUIDs); i++ {
			if hook.seenUIDs[i] != origUID {
				t.Errorf("retry %d uid = %q, want %q", i+1, hook.seenUIDs[i], origUID)
			}
		}
	})
}

// TestAE47DeleteProtectsReplacementActorAfterConflict verifies that if an
// actor is replaced under the same name during lease-conflict backoff, the
// UID-pinned retry fails with UID mismatch and NEVER deletes the replacement.
func TestAE47DeleteProtectsReplacementActorAfterConflict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl, hook, store, cleanup := newDeleteRetryServer(t, true)
		defer cleanup()

		seedActorAndRecord(t, ctrl, store, "env-replace")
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
				return nil, status.Error(codes.Aborted, "another operation is in progress for this actor: persistence: lease conflict")
			}
			return ctrl.Client().DeleteActor(ctx, req)
		}

		_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-replace"})
		if status.Code(err) != codes.Aborted {
			t.Fatalf("DeleteEnvironment err = %v, want Aborted (UID mismatch)", err)
		}
		if hook.deleteCalls != 2 {
			t.Errorf("deleteCalls = %d, want 2 (stop immediately on UID mismatch)", hook.deleteCalls)
		}
		got, err := ctrl.GetActor(context.Background(), &ateapipb.GetActorRequest{Actor: ref})
		if err != nil {
			t.Fatalf("replacement actor was deleted: %v", err)
		}
		if got.GetMetadata().GetUid() != replUID {
			t.Errorf("surviving actor uid = %q, want replacement %q", got.GetMetadata().GetUid(), replUID)
		}
	})
}

// TestAE47DeleteNoStoredUIDFallsBackToSingleAttempt verifies that without a
// stored UID (Store == nil), DeleteEnvironment never retries by name alone.
func TestAE47DeleteNoStoredUIDFallsBackToSingleAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, hook, _, cleanup := newDeleteRetryServer(t, false)
		defer cleanup()

		hook.onDeleteActor = func(ctx context.Context, call int, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Aborted, "persistence: lease conflict")
		}

		start := time.Now()
		_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-no-store"})
		if status.Code(err) != codes.Aborted {
			t.Fatalf("err = %v, want Aborted", err)
		}
		if hook.deleteCalls != 1 {
			t.Errorf("deleteCalls = %d, want 1 (no name-only retries)", hook.deleteCalls)
		}
		if hook.seenUIDs[0] != "" {
			t.Errorf("uid = %q, want empty", hook.seenUIDs[0])
		}
		if time.Since(start) != 0 {
			t.Errorf("elapsed = %s, want 0s", time.Since(start))
		}
	})
}

// TestAE47DeleteExhaustsLeaseConflictRetries verifies bounded exhaustion:
// 5 attempts with 500ms+1s+2s+4s = 7.5s cumulative sleep returns Aborted.
func TestAE47DeleteExhaustsLeaseConflictRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl, hook, store, cleanup := newDeleteRetryServer(t, true)
		defer cleanup()

		seedActorAndRecord(t, ctrl, store, "env-exhaust")
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Aborted, "another operation is in progress for this actor: persistence: lease conflict")
		}

		start := time.Now()
		_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-exhaust"})
		elapsed := time.Since(start)
		if status.Code(err) != codes.Aborted {
			t.Fatalf("err = %v, want Aborted", err)
		}
		if hook.deleteCalls != 5 {
			t.Errorf("deleteCalls = %d, want 5", hook.deleteCalls)
		}
		if elapsed != 7500*time.Millisecond {
			t.Errorf("elapsed = %s, want 7.5s", elapsed)
		}
	})
}

// TestAE47DeleteNonLeaseConflictAndCancel verifies non-lease-conflict errors
// are never retried, conflict->NotFound stops immediately, and cancellation /
// deadline expiry during backoff return Canceled / DeadlineExceeded.
func TestAE47DeleteNonLeaseConflictAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, ctrl, hook, store, cleanup := newDeleteRetryServer(t, true)
		defer cleanup()

		seedActorAndRecord(t, ctrl, store, "env-nonretry")

		for _, errCase := range []error{
			status.Error(codes.InvalidArgument, "bad id"),
			status.Error(codes.FailedPrecondition, "wrong state"),
			status.Error(codes.Unavailable, "actor is still resuming, retry"),
			status.Error(codes.Aborted, "uid mismatch"),
			status.Error(codes.NotFound, "already deleted"),
		} {
			hook.deleteCalls = 0
			hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
				return nil, errCase
			}
			_, err := srv.DeleteEnvironment(context.Background(), &ateenvv1alpha.DeleteEnvironmentRequest{Id: "env-nonretry"})
			if status.Code(err) != status.Code(errCase) {
				t.Errorf("code = %v, want %v", status.Code(err), status.Code(errCase))
			}
			if hook.deleteCalls != 1 {
				t.Errorf("errCase=%v: deleteCalls = %d, want 1", errCase, hook.deleteCalls)
			}
		}

		// Aborted lease conflict on attempt 1 followed by NotFound on attempt 2 stops immediately.
		hook.deleteCalls = 0
		hook.onDeleteActor = func(_ context.Context, call int, _ *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			if call == 1 {
				return nil, status.Error(codes.Aborted, "persistence: lease conflict")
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

		// Caller cancellation during backoff returns codes.Canceled immediately.
		hook.deleteCalls = 0
		ctx, cancel := context.WithCancel(context.Background())
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			go func() {
				time.Sleep(100 * time.Millisecond)
				cancel()
			}()
			return nil, status.Error(codes.Aborted, "persistence: lease conflict")
		}
		start := time.Now()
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
		hook.deleteCalls = 0
		dlCtx, dlCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer dlCancel()
		hook.onDeleteActor = func(context.Context, int, *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
			return nil, status.Error(codes.Aborted, "persistence: lease conflict")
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
	})
}
