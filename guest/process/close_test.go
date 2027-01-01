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

package process

import (
	"runtime"
	"sync"
	"testing"
)

// wf35Close calls tr.Close and returns what it panicked with, if anything.
func wf35Close(tr *Tracker) (p any) {
	defer func() { p = recover() }()
	tr.Close()
	return nil
}

// TestWF35CloseTwice checks WF-35 on the smallest case: a second Close.
func TestWF35CloseTwice(t *testing.T) {
	tr, err := NewTracker(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	tr.Close()
	if p := wf35Close(tr); p != nil {
		t.Fatalf("second Close panicked: %v", p)
	}
}

// TestWF35ConcurrentFirstClose checks WF-35 under contention: 16 goroutines
// call Close at once on a new tracker. It catches a check-then-close guard
// without the race detector.
func TestWF35ConcurrentFirstClose(t *testing.T) {
	for i := range 500 {
		tr, err := NewTracker(DefaultConfig(t.TempDir()))
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				<-start
				runtime.Gosched()
				if p := wf35Close(tr); p != nil {
					t.Errorf("tracker %d: concurrent Close panicked: %v", i, p)
				}
			})
		}
		close(start)
		wg.Wait()
		if t.Failed() {
			return
		}
	}
}
