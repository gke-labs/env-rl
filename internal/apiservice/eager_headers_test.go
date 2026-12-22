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
	"testing"
	"time"

	"github.com/agent-substrate/env/guest/process"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// silentGuest creates environment envID, serves a guest for it whose process
// service wrap returns, and starts a process there that prints nothing. It
// returns the outgoing context for the environment and the process ID.
func silentGuest(t *testing.T, te *testEnv, envID string, wrap func(ateenvv1alpha.ProcessServiceServer) ateenvv1alpha.ProcessServiceServer) (context.Context, string) {
	t.Helper()
	ctx := context.Background()
	if _, err := te.envClient.CreateEnvironment(ctx, &ateenvv1alpha.CreateEnvironmentRequest{Id: envID}); err != nil {
		t.Fatalf("CreateEnvironment(%s): %v", envID, err)
	}
	tracker, err := process.NewTracker(process.TrackerConfig{Workspace: t.TempDir()})
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}
	t.Cleanup(func() { tracker.Close() })
	state, err := tracker.Start(process.StartOptions{Command: []string{"sleep", "60"}})
	if err != nil {
		t.Fatalf("tracker.Start: %v", err)
	}
	grpcSrv := grpc.NewServer()
	ateenvv1alpha.RegisterProcessServiceServer(grpcSrv, wrap(process.NewService(tracker)))
	t.Cleanup(grpcSrv.Stop)
	te.router.Register(envID, grpcSrv)
	return metadata.AppendToOutgoingContext(ctx, "x-env-id", envID, "x-env-atespace", "ate-env"), state.ProcessID
}

// openFollow opens a follow stream of procID from offset 0 and reads its
// response headers in the background. Header returns nil metadata and no
// error for a call that ends with a status before any headers. The test's
// end cancels the stream.
func openFollow(t *testing.T, te *testEnv, envCtx context.Context, procID string) (grpc.ServerStreamingClient[ateenvv1alpha.ProcessOutput], <-chan metadata.MD) {
	t.Helper()
	ctx, cancel := context.WithCancel(envCtx)
	t.Cleanup(cancel)
	stream, err := te.procClient.StreamProcessOutput(ctx, &ateenvv1alpha.StreamProcessOutputRequest{ProcessId: procID, Follow: true})
	if err != nil {
		t.Fatalf("StreamProcessOutput: %v", err)
	}
	done := make(chan metadata.MD, 1)
	go func() {
		md, err := stream.Header()
		if err != nil {
			t.Errorf("Header() = %v, want no error", err)
		}
		done <- md
	}()
	return stream, done
}

func waitHeader(t *testing.T, done <-chan metadata.MD) metadata.MD {
	t.Helper()
	select {
	case md := <-done:
		return md
	case <-time.After(10 * time.Second):
		t.Fatal("no response headers or status within 10s for a stream of a silent command")
		return nil
	}
}

// TestStreamProcessOutputSendsHeadersAfterOpen checks RS-37: a follow stream
// of a command that prints nothing gets its response headers once the guest
// stream opens, before any output message. Under -reactive-wake the first
// stream takes the cold path and the second the cached fast path.
func TestStreamProcessOutputSendsHeadersAfterOpen(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reactive bool
		streams  int
	}{
		{name: "ensureAwake", streams: 1},
		{name: "reactiveWake", reactive: true, streams: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := newFullTestEnv(t)
			if tc.reactive {
				te.srv.RouterPoolSize = 2
				te.srv.ReactiveWake = true
			}
			envCtx, procID := silentGuest(t, te, "eager-headers", func(s ateenvv1alpha.ProcessServiceServer) ateenvv1alpha.ProcessServiceServer { return s })
			for i := range tc.streams {
				if _, done := openFollow(t, te, envCtx, procID); waitHeader(t, done) == nil {
					t.Fatalf("stream %d ended before its headers, want the headers of a silent stream", i)
				}
			}
			if tc.reactive && !te.srv.IsAwakeCached("ate-env/eager-headers") {
				t.Fatal("eager-headers is not cached awake, so the second stream did not take the fast path")
			}
		})
	}
}

// TestStreamProcessOutputNoHeadersBeforeWake checks RS-37: the response
// headers wait for the wake in ensureAwake, and a call whose guestSession
// fails ends with its status and no headers.
func TestStreamProcessOutputNoHeadersBeforeWake(t *testing.T) {
	t.Run("wake wait", func(t *testing.T) {
		te := newFullTestEnv(t)
		blocking := &probeBlockingProcessService{
			probeEntered: make(chan struct{}),
			releaseProbe: make(chan struct{}),
		}
		blocking.blockNextProbe.Store(true)
		envCtx, procID := silentGuest(t, te, "eager-wake", func(s ateenvv1alpha.ProcessServiceServer) ateenvv1alpha.ProcessServiceServer {
			blocking.ProcessServiceServer = s
			return blocking
		})
		_, done := openFollow(t, te, envCtx, procID)
		select {
		case <-blocking.probeEntered:
		case <-time.After(10 * time.Second):
			t.Fatal("ensureAwake sent no wake probe within 10s")
		}
		select {
		case md := <-done:
			t.Fatalf("Header() returned %v while ensureAwake waited for the wake probe", md)
		case <-time.After(200 * time.Millisecond):
		}
		close(blocking.releaseProbe)
		if waitHeader(t, done) == nil {
			t.Fatal("stream ended before its headers after the wake, want the headers")
		}
	})

	t.Run("guestSession fails", func(t *testing.T) {
		te := newFullTestEnv(t)
		envCtx, procID := silentGuest(t, te, "eager-crashed", func(s ateenvv1alpha.ProcessServiceServer) ateenvv1alpha.ProcessServiceServer { return s })
		te.control.MutateActor("eager-crashed", func(a *ateapipb.Actor) {
			a.Status.State = ateapipb.ActorState_ACTOR_STATE_CRASHED
			a.Status.Crash = &ateapipb.ActorCrash{Message: "container exited"}
		})
		stream, done := openFollow(t, te, envCtx, procID)
		if md := waitHeader(t, done); md != nil {
			t.Fatalf("Header() = %v, want no headers before the status of a failed wake", md)
		}
		if _, err := stream.Recv(); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("Recv() = %v, want FailedPrecondition from the crashed wake", err)
		}
	})
}
