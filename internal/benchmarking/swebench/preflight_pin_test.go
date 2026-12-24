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

package swebench

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"sync"
	"testing"
	"time"

	env "github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakePinnedSandbox struct {
	id      string
	backend *fakePinBackend
}

func (s *fakePinnedSandbox) Run(context.Context, string, time.Duration) (Result, error) {
	return Result{}, nil
}
func (s *fakePinnedSandbox) WriteFile(context.Context, string, []byte, fs.FileMode) error {
	return nil
}
func (s *fakePinnedSandbox) Suspend(context.Context) error {
	return errors.New("unexpected durable Suspend; want SuspendAsync (SUSPEND_MODE_LOCAL)")
}
func (s *fakePinnedSandbox) SuspendAsync(ctx context.Context) error {
	return s.backend.suspendLocal(ctx, s.id)
}
func (s *fakePinnedSandbox) Delete(ctx context.Context) error {
	return s.backend.Delete(ctx, s.id)
}

type fakePinBackend struct {
	mu               sync.Mutex
	nodes            []string
	nextNode         int
	checkErr         error
	failFirstSuspend map[string]bool // node -> fail first local suspend once
	failedOnce       map[string]bool
	created          map[string]string // id -> node
	suspendedLocal   map[string]bool
	deleted          map[string]bool
	warmCalled       int
}

func newFakePinBackend(nodes ...string) *fakePinBackend {
	return &fakePinBackend{
		nodes:            nodes,
		failFirstSuspend: make(map[string]bool),
		failedOnce:       make(map[string]bool),
		created:          make(map[string]string),
		suspendedLocal:   make(map[string]bool),
		deleted:          make(map[string]bool),
	}
}

func (b *fakePinBackend) EnsureImageTemplate(_ context.Context, image string) (ImageState, error) {
	return ImageState{Template: "tmpl-" + image, Exists: true, Golden: GoldenReady, Tag: "v1"}, nil
}

func (b *fakePinBackend) ImageStatus(_ context.Context, image string) (ImageState, error) {
	return ImageState{Template: "tmpl-" + image, Exists: true, Golden: GoldenReady, Tag: "v1"}, nil
}

func (b *fakePinBackend) WarmImage(context.Context, string, WarmOptions, func(WarmProbe)) (WarmCoverage, error) {
	b.mu.Lock()
	b.warmCalled++
	b.mu.Unlock()
	return WarmCoverage{}, errors.New("WarmImage should not be called when PinLocal is true")
}

func (b *fakePinBackend) CheckSuspendLocal(context.Context) error {
	return b.checkErr
}

func (b *fakePinBackend) CreateProbe(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	node := b.nodes[b.nextNode%len(b.nodes)]
	b.nextNode++
	b.created[id] = node
	return node, &fakePinnedSandbox{id: id, backend: b}, nil
}

func (b *fakePinBackend) suspendLocal(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	node := b.created[id]
	if b.failFirstSuspend[node] && !b.failedOnce[node] {
		b.failedOnce[node] = true
		return errors.New("transient local suspend failure")
	}
	b.suspendedLocal[id] = true
	return nil
}

func (b *fakePinBackend) Delete(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.created[id]; !ok || b.deleted[id] {
		return status.Error(codes.NotFound, "not found")
	}
	b.deleted[id] = true
	return nil
}

func samplePinPlan() *schema.ImagePlacement {
	return &schema.ImagePlacement{
		SchemaVersion: schema.SchemaVersion,
		UnpackFactor:  1.0,
		Replication:   1,
		Domains: []schema.PlacementDomain{
			{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: 2, NodeSlots: 8},
		},
		Images: []schema.ImagePlacementEntry{
			{Image: "img-1", Domains: []string{"pool-a"}},
			{Image: "img-2", Domains: []string{"pool-a"}},
		},
	}
}

func TestPreflightPinLocalCoversAndSuspendsOnePerNode(t *testing.T) {
	backend := newFakePinBackend("node-a", "node-b")
	warmer, err := NewPreflightWarmer(PreflightOptions{
		Plan:             samplePinPlan(),
		Backend:          backend,
		RunID:            "pin-1",
		ProbesPerNode:    2,
		MaxRounds:        3,
		ImageConcurrency: 2,
		PinLocal:         true,
	})
	if err != nil {
		t.Fatalf("NewPreflightWarmer: %v", err)
	}
	cov, err := warmer.Run(t.Context())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !cov.Complete {
		t.Fatalf("expected Complete=true, got %+v", cov)
	}
	if backend.warmCalled != 0 {
		t.Errorf("WarmImage called %d times, want 0", backend.warmCalled)
	}

	pinned := PinnedProbes(cov)
	// 2 images x 2 nodes = 4 pinned probes total.
	if len(pinned) != 4 {
		t.Fatalf("PinnedProbes = %v (len %d), want 4", pinned, len(pinned))
	}
	for _, id := range pinned {
		if !backend.suspendedLocal[id] {
			t.Errorf("pinned probe %s was not suspended with SuspendAsync", id)
		}
		if backend.deleted[id] {
			t.Errorf("pinned probe %s was deleted", id)
		}
	}
	// Every non-pinned created probe (duplicates) must have been deleted.
	pinnedSet := map[string]bool{}
	for _, id := range pinned {
		pinnedSet[id] = true
	}
	for id := range backend.created {
		if !pinnedSet[id] && !backend.deleted[id] {
			t.Errorf("duplicate probe %s was neither pinned nor deleted", id)
		}
	}

	// Coverage JSON round-trips cleanly through WritePreflightCoverage / ReadPreflightCoverage.
	path := filepath.Join(t.TempDir(), "preflight-coverage.json")
	if err := WritePreflightCoverage(path, cov); err != nil {
		t.Fatalf("WritePreflightCoverage: %v", err)
	}
	readBack, err := ReadPreflightCoverage(path)
	if err != nil {
		t.Fatalf("ReadPreflightCoverage: %v", err)
	}
	if got := PinnedProbes(readBack); len(got) != 4 {
		t.Fatalf("ReadPreflightCoverage pinned = %v, want 4", got)
	}
}

func TestPreflightPinLocalFailsFastWithoutSuspendMode(t *testing.T) {
	backend := newFakePinBackend("node-a", "node-b")
	backend.checkErr = errors.New("suspend_mode unsupported")
	warmer, err := NewPreflightWarmer(PreflightOptions{
		Plan:     samplePinPlan(),
		Backend:  backend,
		RunID:    "pin-fail",
		PinLocal: true,
	})
	if err != nil {
		t.Fatalf("NewPreflightWarmer: %v", err)
	}
	_, err = warmer.Run(t.Context())
	if err == nil {
		t.Fatal("expected CheckSuspendLocal error, got nil")
	}
	if len(backend.created) != 0 {
		t.Errorf("created %d probes despite CheckSuspendLocal failure, want 0", len(backend.created))
	}
}

func TestPreflightPinLocalSuspendFailureDeletesAndRetries(t *testing.T) {
	backend := newFakePinBackend("node-a", "node-b")
	backend.failFirstSuspend["node-b"] = true
	plan := &schema.ImagePlacement{
		SchemaVersion: schema.SchemaVersion,
		UnpackFactor:  1.0,
		Replication:   1,
		Domains: []schema.PlacementDomain{
			{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: 2, NodeSlots: 8},
		},
		Images: []schema.ImagePlacementEntry{
			{Image: "img-1", Domains: []string{"pool-a"}},
		},
	}
	warmer, err := NewPreflightWarmer(PreflightOptions{
		Plan:          plan,
		Backend:       backend,
		RunID:         "pin-retry",
		ProbesPerNode: 1,
		MaxRounds:     3,
		PinLocal:      true,
	})
	if err != nil {
		t.Fatalf("NewPreflightWarmer: %v", err)
	}
	cov, err := warmer.Run(t.Context())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	ic := cov.Domains[0].Images[0]
	if !ic.Complete || len(ic.PinnedProbes) != 2 || ic.Rounds < 2 {
		t.Fatalf("ImageCoverage = %+v, want Complete=true len(PinnedProbes)=2 Rounds>=2", ic)
	}
	if len(ic.UndeletedProbes) != 0 {
		t.Errorf("UndeletedProbes = %v, want empty", ic.UndeletedProbes)
	}
}

func TestReapPinnedProbesIdempotentAndReportsFailures(t *testing.T) {
	cov := &schema.PreflightCoverage{
		SchemaVersion: schema.SchemaVersion,
		RunID:         "pin-reap",
		StartedAt:     time.Now().Add(-time.Minute),
		FinishedAt:    time.Now(),
		Domains: []schema.DomainCoverage{
			{
				Name:      "pool-a",
				Nodes:     2,
				NodesSeen: []string{"node-a", "node-b"},
				Complete:  true,
				Images: []schema.ImageCoverage{
					{
						Image:        "img-1",
						Nodes:        []string{"node-a", "node-b"},
						Wanted:       2,
						Complete:     true,
						PinnedProbes: map[string]string{"node-a": "p-1", "node-b": "p-2"},
					},
					{
						Image:        "img-2",
						Nodes:        []string{"node-a"},
						Wanted:       1,
						Complete:     true,
						PinnedProbes: map[string]string{"node-a": "p-3"},
					},
				},
			},
		},
	}

	res, err := ReapPinnedProbes(t.Context(), cov, func(_ context.Context, id string) error {
		switch id {
		case "p-1":
			return nil
		case "p-2":
			return env.ErrNotFound
		case "p-3":
			return status.Error(codes.NotFound, "gone")
		default:
			return errors.New("unexpected")
		}
	}, 4)
	if err != nil {
		t.Fatalf("ReapPinnedProbes: %v", err)
	}
	if res.Total != 3 || res.Deleted != 1 || res.AlreadyGone != 2 || len(res.Failed) != 0 {
		t.Fatalf("ReapResult = %+v, want total=3 deleted=1 already_gone=2 failed=0", res)
	}

	// Partial failure must return error and populate Failed map.
	res2, err := ReapPinnedProbes(t.Context(), cov, func(_ context.Context, id string) error {
		if id == "p-2" {
			return errors.New("permission denied")
		}
		return nil
	}, 2)
	if err == nil {
		t.Fatal("expected error on partial failure")
	}
	if res2.Deleted != 2 || len(res2.Failed) != 1 || res2.Failed["p-2"] == "" {
		t.Fatalf("ReapResult = %+v, want deleted=2 failed={p-2:...}", res2)
	}
}

func TestPreflightCoveragePinnedProbesValidation(t *testing.T) {
	now := time.Now()
	bad := schema.PreflightCoverage{
		SchemaVersion: schema.SchemaVersion,
		RunID:         "r1",
		StartedAt:     now,
		FinishedAt:    now,
		Domains: []schema.DomainCoverage{
			{
				Name:      "pool-a",
				Nodes:     1,
				NodesSeen: []string{"n1"},
				Complete:  true,
				Images: []schema.ImageCoverage{
					{
						Image:        "img-1",
						Nodes:        []string{"n1"},
						Wanted:       1,
						Complete:     true,
						PinnedProbes: map[string]string{"n1": ""},
					},
				},
			},
		},
	}
	if err := bad.Validate(); err == nil {
		t.Fatal("expected Validate error for empty pinned probe id")
	}
}
