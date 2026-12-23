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
	"testing"

	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestForkPrepOrphanTagCleanup deterministically exercises both orphan-tag
// cleanup paths in fork coalescing (AE-45):
//  1. runForkPrep creates a tag when copyHolders has already reached 0.
//  2. waitForForkPrep takes the ctx.Done() branch after prepDone is already true
//     and copyHolders drops to 0.
func TestForkPrepOrphanTagCleanup(t *testing.T) {
	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stopControl)

	client, err := ate.New(ate.Options{
		ControlAddr: controlAddr,
		SkipVerify:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	if _, err := client.CreateActor(t.Context(), ate.CreateOptions{
		ID:       "src",
		Template: "tmpl",
		Atespace: DefaultAtespace,
	}); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}

	s := &Server{client: client}

	// Path 1: runForkPrep finishes CreateTag with copyHolders == 0.
	prepCtx, cancelPrep := context.WithCancel(t.Context())
	prep1 := &forkPrep{
		key:         forkSourceKey{atespace: DefaultAtespace, id: "src"},
		done:        make(chan struct{}),
		cancelPrep:  cancelPrep,
		prepWaiters: 0,
		copyHolders: 0,
	}
	s.runForkPrep(prepCtx, prep1)
	if got := control.TagNames(); len(got) != 0 || control.TagDeletes() != 1 {
		t.Fatalf("runForkPrep orphan cleanup: tags=%v deletes=%d, want 0 tags and 1 delete", got, control.TagDeletes())
	}

	// Path 2: waitForForkPrep sees ctx.Done() after prepDone == true and drops
	// the last copyHolder.
	if _, err := client.CreateTag(t.Context(), DefaultAtespace, "src", "orphan-tag-2"); err != nil {
		t.Fatalf("CreateTag: %v", err)
	}
	cancelledCtx, cancelWaiter := context.WithCancel(t.Context())
	cancelWaiter()
	prep2 := &forkPrep{
		key:         forkSourceKey{atespace: DefaultAtespace, id: "src"},
		done:        make(chan struct{}),
		cancelPrep:  func() {},
		tagName:     "orphan-tag-2",
		prepWaiters: 1,
		copyHolders: 1,
		prepDone:    true,
	}
	_, err = s.waitForForkPrep(cancelledCtx, prep2)
	if status.Code(err) != codes.Canceled {
		t.Fatalf("waitForForkPrep err = %v, want Canceled", err)
	}
	if got := control.TagNames(); len(got) != 0 || control.TagDeletes() != 2 {
		t.Fatalf("waitForForkPrep orphan cleanup: tags=%v deletes=%d, want 0 tags and 2 deletes", got, control.TagDeletes())
	}
}

// TestForkPrepLastWaiterCancelEvictsInFlightAtomically checks AE-45: when the
// last waiter cancels while prep is still running (done not closed),
// waitForForkPrep removes the prep from forkOps.inFlight atomically before
// cancelling prepCtx, so a subsequent live caller cannot join the cancelled
// prep while runForkPrep is still unwinding.
func TestForkPrepLastWaiterCancelEvictsInFlightAtomically(t *testing.T) {
	s := &Server{}
	key := forkSourceKey{atespace: DefaultAtespace, id: "src"}
	prepCancelled := false
	prep := &forkPrep{
		key:         key,
		done:        make(chan struct{}),
		cancelPrep:  func() { prepCancelled = true },
		prepWaiters: 1,
		copyHolders: 1,
	}
	s.forkOps.inFlight = map[forkSourceKey]*forkPrep{key: prep}

	waiterCtx, cancelWaiter := context.WithCancel(t.Context())
	cancelWaiter()
	_, err := s.waitForForkPrep(waiterCtx, prep)
	if status.Code(err) != codes.Canceled {
		t.Fatalf("waitForForkPrep err = %v, want Canceled", err)
	}
	if !prepCancelled {
		t.Fatal("cancelPrep was not invoked when the last waiter cancelled")
	}
	s.forkOps.mu.Lock()
	_, stillPresent := s.forkOps.inFlight[key]
	s.forkOps.mu.Unlock()
	if stillPresent {
		t.Fatal("cancelled prep remained in forkOps.inFlight after last waiter left")
	}
}
