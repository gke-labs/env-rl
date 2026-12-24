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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	env "github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
)

type cliPinSandbox struct {
	id      string
	backend *cliPinBackend
}

func (s *cliPinSandbox) Run(context.Context, string, time.Duration) (swebench.Result, error) {
	return swebench.Result{}, nil
}
func (s *cliPinSandbox) WriteFile(context.Context, string, []byte, fs.FileMode) error { return nil }
func (s *cliPinSandbox) Suspend(context.Context) error                                { return nil }
func (s *cliPinSandbox) SuspendAsync(context.Context) error {
	s.backend.mu.Lock()
	s.backend.pinned[s.id] = true
	s.backend.mu.Unlock()
	return nil
}
func (s *cliPinSandbox) Delete(ctx context.Context) error { return s.backend.Delete(ctx, s.id) }

type cliPinBackend struct {
	mu      sync.Mutex
	nodes   []string
	next    int
	pinned  map[string]bool
	deleted map[string]bool
}

func (b *cliPinBackend) EnsureImageTemplate(_ context.Context, img string) (swebench.ImageState, error) {
	return swebench.ImageState{Template: "t-" + img, Exists: true, Golden: swebench.GoldenReady, Tag: "v1"}, nil
}
func (b *cliPinBackend) ImageStatus(_ context.Context, img string) (swebench.ImageState, error) {
	return swebench.ImageState{Template: "t-" + img, Exists: true, Golden: swebench.GoldenReady, Tag: "v1"}, nil
}
func (b *cliPinBackend) WarmImage(context.Context, string, swebench.WarmOptions, func(swebench.WarmProbe)) (swebench.WarmCoverage, error) {
	return swebench.WarmCoverage{}, nil
}
func (b *cliPinBackend) CheckSuspendLocal(context.Context) error { return nil }
func (b *cliPinBackend) CreateProbe(_ context.Context, id, _ string, _ swebench.CreateOptions) (string, swebench.Sandbox, error) {
	b.mu.Lock()
	node := b.nodes[b.next%len(b.nodes)]
	b.next++
	b.mu.Unlock()
	return node, &cliPinSandbox{id: id, backend: b}, nil
}
func (b *cliPinBackend) Delete(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.deleted[id] {
		return env.ErrNotFound
	}
	b.deleted[id] = true
	return nil
}

func TestPreflightPinLocalAndReapCLI(t *testing.T) {
	dir := t.TempDir()
	planPath := filepath.Join(dir, "image-placement.json")
	plan := schema.ImagePlacement{
		SchemaVersion: schema.SchemaVersion,
		UnpackFactor:  1.0,
		Replication:   1,
		Domains: []schema.PlacementDomain{
			{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: 2, NodeSlots: 8},
		},
		Images: []schema.ImagePlacementEntry{
			{Image: "img-a", Domains: []string{"pool-a"}},
		},
	}
	raw, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(planPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	b := &cliPinBackend{
		nodes:   []string{"node-1", "node-2"},
		pinned:  make(map[string]bool),
		deleted: make(map[string]bool),
	}
	oldBackend := testPreflightBackend
	oldDeleter := testPreflightReapDeleter
	testPreflightBackend = b
	testPreflightReapDeleter = b.Delete
	t.Cleanup(func() {
		testPreflightBackend = oldBackend
		testPreflightReapDeleter = oldDeleter
	})

	eventsDir := filepath.Join(dir, "events")
	var stdout, stderr bytes.Buffer
	code := runMain([]string{
		"preflight",
		"-plan", planPath,
		"-events-dir", eventsDir,
		"-run-id", "clipin",
		"-probes-per-node", "1",
		"-pin-local",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("preflight -pin-local failed (code=%d): %s", code, stderr.String())
	}

	covPath := filepath.Join(dir, "preflight-coverage.json")
	cov, err := swebench.ReadPreflightCoverage(covPath)
	if err != nil {
		t.Fatalf("ReadPreflightCoverage: %v", err)
	}
	pinned := swebench.PinnedProbes(cov)
	if len(pinned) != 2 {
		t.Fatalf("pinned probes = %v, want 2", pinned)
	}

	// Now reap all pinned probes via CLI.
	stdout.Reset()
	stderr.Reset()
	code = runMain([]string{"preflight-reap", "-coverage", covPath}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("preflight-reap failed (code=%d): %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "total=2 deleted=2 already_gone=0 failed=0") {
		t.Errorf("preflight-reap stdout = %q, want total=2 deleted=2", stdout.String())
	}

	// Re-running preflight-reap is idempotent (NotFound -> already_gone).
	stdout.Reset()
	stderr.Reset()
	code = runMain([]string{"preflight-reap", "-coverage", covPath}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("second preflight-reap failed (code=%d): %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "total=2 deleted=0 already_gone=2 failed=0") {
		t.Errorf("second preflight-reap stdout = %q, want already_gone=2", stdout.String())
	}

	// Missing -coverage must fail cleanly.
	stdout.Reset()
	stderr.Reset()
	if code := runMain([]string{"preflight-reap"}, &stdout, &stderr); code == 0 {
		t.Fatal("expected non-zero exit when -coverage is missing")
	}
}
