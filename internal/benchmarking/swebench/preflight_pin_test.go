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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	env "github.com/gke-labs/env-rl/clients/go"
	"github.com/gke-labs/env-rl/internal/benchmarking/schema"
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

// nonAsyncSandbox implements Sandbox without AsyncSuspender or ModeSuspender.
type nonAsyncSandbox struct {
	id      string
	backend *fakePinBackend
}

func (s *nonAsyncSandbox) Run(context.Context, string, time.Duration) (Result, error) {
	return Result{}, nil
}
func (s *nonAsyncSandbox) WriteFile(context.Context, string, []byte, fs.FileMode) error { return nil }
func (s *nonAsyncSandbox) Suspend(context.Context) error                                { return nil }
func (s *nonAsyncSandbox) Delete(ctx context.Context) error {
	return s.backend.Delete(ctx, s.id)
}

type fakePinBackend struct {
	mu               sync.Mutex
	nodes            []string
	nextNode         int
	checkErr         error
	failFirstSuspend map[string]bool // node -> fail first local suspend once
	failedOnce       map[string]bool
	suspendErr       error
	noAsyncSandbox   bool
	createFn         func(ctx context.Context, id, image string, opts CreateOptions) (string, Sandbox, error)
	deleteFn         func(ctx context.Context, id string) error
	created          map[string]string // id -> node
	suspendedLocal   map[string]bool
	deleted          map[string]bool
	deleteAttempts   map[string]int
	inflight         int
	peakInflight     int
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
		deleteAttempts:   make(map[string]int),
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

func (b *fakePinBackend) CreateProbe(ctx context.Context, id, image string, opts CreateOptions) (string, Sandbox, error) {
	if b.createFn != nil {
		return b.createFn(ctx, id, image, opts)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	node := b.nodes[b.nextNode%len(b.nodes)]
	b.nextNode++
	b.created[id] = node
	b.inflight++
	if b.inflight > b.peakInflight {
		b.peakInflight = b.inflight
	}
	if b.noAsyncSandbox {
		return node, &nonAsyncSandbox{id: id, backend: b}, nil
	}
	return node, &fakePinnedSandbox{id: id, backend: b}, nil
}

func (b *fakePinBackend) suspendLocal(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.suspendErr != nil {
		return b.suspendErr
	}
	node := b.created[id]
	if b.failFirstSuspend[node] && !b.failedOnce[node] {
		b.failedOnce[node] = true
		return errors.New("transient local suspend failure")
	}
	b.suspendedLocal[id] = true
	if b.inflight > 0 {
		b.inflight--
	}
	return nil
}

func (b *fakePinBackend) Delete(ctx context.Context, id string) error {
	b.mu.Lock()
	b.deleteAttempts[id]++
	fn := b.deleteFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, id)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.created[id]; !ok || b.deleted[id] {
		return status.Error(codes.NotFound, "not found")
	}
	b.deleted[id] = true
	if b.inflight > 0 {
		b.inflight--
	}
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

func decodeEventsJSONL(t *testing.T, raw string) []Event {
	t.Helper()
	var events []Event
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		if err := schema.ValidateAgainstJSONSchema("event.schema.json", []byte(line)); err != nil {
			t.Fatalf("event schema %q: %v", line, err)
		}
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("unmarshal event %q: %v", line, err)
		}
		events = append(events, ev)
	}
	return events
}

// PW-56: covers nodes, retains one probe per (image, node) via SuspendAsync,
// deletes duplicates, records retained vs non-retained probe events, and writes
// v1 JSON Schema-valid preflight-coverage.json.
func TestPreflightPinLocalCoversAndSuspendsOnePerNode(t *testing.T) {
	backend := newFakePinBackend("node-a", "node-b")
	var evBuf bytes.Buffer
	rec := NewRecorder(&evBuf)
	warmer, err := NewPreflightWarmer(PreflightOptions{
		Plan:             samplePinPlan(),
		Backend:          backend,
		Recorder:         rec,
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
	if err := rec.Close(); err != nil {
		t.Fatalf("rec.Close: %v", err)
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
	pinnedSet := map[string]bool{}
	for _, id := range pinned {
		pinnedSet[id] = true
		if !backend.suspendedLocal[id] {
			t.Errorf("pinned probe %s was not suspended with SuspendAsync", id)
		}
		if backend.deleted[id] {
			t.Errorf("pinned probe %s was deleted", id)
		}
	}
	// Every non-pinned created probe (duplicates) must have been deleted.
	for id := range backend.created {
		if !pinnedSet[id] && !backend.deleted[id] {
			t.Errorf("duplicate probe %s was neither pinned nor deleted", id)
		}
	}

	// Verify events distinguish retained vs deleted duplicate probes and match event.schema.json.
	events := decodeEventsJSONL(t, evBuf.String())
	retainedEvents, duplicateEvents := 0, 0
	for _, ev := range events {
		if ev.Event != EventPreflightProbe {
			continue
		}
		switch ev.Labels["retained"] {
		case "true":
			retainedEvents++
			if !pinnedSet[ev.Env] {
				t.Errorf("event marked retained=true for non-pinned probe %s", ev.Env)
			}
		case "false":
			duplicateEvents++
			if pinnedSet[ev.Env] {
				t.Errorf("event marked retained=false for pinned probe %s", ev.Env)
			}
		default:
			t.Errorf("probe event %s missing retained label: %v", ev.Env, ev.Labels)
		}
	}
	if retainedEvents != 4 || duplicateEvents == 0 {
		t.Errorf("retainedEvents=%d duplicateEvents=%d, want 4 and >0", retainedEvents, duplicateEvents)
	}

	// Coverage JSON round-trips cleanly and validates against v1 preflight_coverage.schema.json.
	path := filepath.Join(t.TempDir(), "preflight-coverage.json")
	if err := WritePreflightCoverage(path, cov); err != nil {
		t.Fatalf("WritePreflightCoverage: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if err := schema.ValidateAgainstJSONSchema("preflight_coverage.schema.json", raw); err != nil {
		t.Fatalf("ValidateAgainstJSONSchema(preflight_coverage.schema.json): %v", err)
	}
	readBack, err := ReadPreflightCoverage(path)
	if err != nil {
		t.Fatalf("ReadPreflightCoverage: %v", err)
	}
	if got := PinnedProbes(readBack); len(got) != 4 {
		t.Fatalf("ReadPreflightCoverage pinned = %v, want 4", got)
	}
}

// PW-56: CheckSuspendLocal failure returns nil report and error before any probes start.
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
	cov, err := warmer.Run(t.Context())
	if err == nil {
		t.Fatal("expected CheckSuspendLocal error, got nil")
	}
	if cov != nil {
		t.Errorf("expected nil report on CheckSuspendLocal failure, got %+v", cov)
	}
	if len(backend.created) != 0 {
		t.Errorf("created %d probes despite CheckSuspendLocal failure, want 0", len(backend.created))
	}
}

// PW-56: a probe whose local suspend fails is deleted and retried in the next round.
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
	// The round-1 node-b probe whose local suspend failed must have been deleted.
	deletedFailed := 0
	for id, node := range backend.created {
		if node == "node-b" && id != ic.PinnedProbes["node-b"] {
			if !backend.deleted[id] {
				t.Errorf("failed-suspend probe %s on node-b was not deleted", id)
			} else {
				deletedFailed++
			}
		}
	}
	if deletedFailed == 0 {
		t.Fatalf("expected at least 1 deleted failed-suspend probe on node-b; created=%v deleted=%v", backend.created, backend.deleted)
	}
}

// PW-56: when every chosen pin in a round fails local suspend (PermissionDenied
// or missing AsyncSuspender), emit ok=false events, delete the probes, and stop
// early instead of looping through MaxRounds.
func TestPW56PreflightPinLocalSuspendFailureEventsAndEarlyStop(t *testing.T) {
	singleNodePlan := func() *schema.ImagePlacement {
		return &schema.ImagePlacement{
			SchemaVersion: schema.SchemaVersion,
			UnpackFactor:  1.0,
			Replication:   1,
			Domains: []schema.PlacementDomain{
				{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: 1, NodeSlots: 8},
			},
			Images: []schema.ImagePlacementEntry{
				{Image: "img-1", Domains: []string{"pool-a"}},
			},
		}
	}

	for _, tc := range []struct {
		name           string
		ppn            int
		suspendErr     error
		noAsyncSandbox bool
	}{
		{"PermissionDenied ppn=1", 1, status.Error(codes.PermissionDenied, "denied"), false},
		{"PermissionDenied ppn=2", 2, status.Error(codes.PermissionDenied, "denied"), false},
		{"no AsyncSuspender ppn=1", 1, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := newFakePinBackend("node-a")
			backend.suspendErr = tc.suspendErr
			backend.noAsyncSandbox = tc.noAsyncSandbox
			var evBuf bytes.Buffer
			rec := NewRecorder(&evBuf)
			warmer, err := NewPreflightWarmer(PreflightOptions{
				Plan:          singleNodePlan(),
				Backend:       backend,
				Recorder:      rec,
				RunID:         "pin-stop",
				ProbesPerNode: tc.ppn,
				MaxRounds:     5,
				PinLocal:      true,
			})
			if err != nil {
				t.Fatalf("NewPreflightWarmer: %v", err)
			}
			cov, runErr := warmer.Run(t.Context())
			if err := rec.Close(); err != nil {
				t.Fatal(err)
			}
			if runErr == nil || cov.Complete {
				t.Fatalf("expected incomplete error, got cov.Complete=%v err=%v", cov.Complete, runErr)
			}
			ic := cov.Domains[0].Images[0]
			if ic.Rounds != 1 {
				t.Errorf("Rounds = %d, want 1 (early stop)", ic.Rounds)
			}
			if ic.Failed != 1 {
				t.Errorf("Failed = %d, want 1", ic.Failed)
			}
			for id := range backend.created {
				if !backend.deleted[id] {
					t.Errorf("probe %s was not deleted after local suspend failure", id)
				}
			}
			events := decodeEventsJSONL(t, evBuf.String())
			failEvents := 0
			for _, ev := range events {
				if ev.Event == EventPreflightProbe && !ev.OK {
					failEvents++
					if ev.Err == "" {
						t.Errorf("ok=false probe event missing Err: %+v", ev)
					}
					if ev.Labels["retained"] != "false" {
						t.Errorf("failed probe event retained=%q, want false", ev.Labels["retained"])
					}
				}
			}
			if failEvents != 1 {
				t.Errorf("ok=false probe events = %d, want 1", failEvents)
			}
		})
	}
}

// PW-56 / PW-25 / PW-12 (single settle re-check; no post-round List sweep):
// cut-off CreateProbe errors trigger cleanup (including late-landing settle
// and undeleted_probes reporting), sb != nil wake failures delete the probe,
// and create refusals (AlreadyExists, InvalidArgument, FailedPrecondition,
// PermissionDenied, NotFound) do not delete.
func TestPW56PreflightPinLocalCutOffCreatesAndRefusals(t *testing.T) {
	singlePlan := func() *schema.ImagePlacement {
		return &schema.ImagePlacement{
			SchemaVersion: schema.SchemaVersion,
			UnpackFactor:  1.0,
			Replication:   1,
			Domains: []schema.PlacementDomain{
				{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: 1, NodeSlots: 8},
			},
			Images: []schema.ImagePlacementEntry{
				{Image: "img-1", Domains: []string{"pool-a"}},
			},
		}
	}

	for _, code := range []codes.Code{
		codes.DeadlineExceeded,
		codes.Canceled,
		codes.Unavailable,
		codes.Unknown,
		codes.Internal,
		codes.Aborted,
	} {
		t.Run("cutoff-"+code.String(), func(t *testing.T) {
			backend := newFakePinBackend("node-a")
			backend.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
				backend.mu.Lock()
				backend.created[id] = "node-a"
				backend.mu.Unlock()
				return "", nil, status.Error(code, "cut off after commit")
			}
			warmer, err := NewPreflightWarmer(PreflightOptions{
				Plan:          singlePlan(),
				Backend:       backend,
				RunID:         "pin-cut",
				ProbesPerNode: 1,
				MaxRounds:     2,
				PinLocal:      true,
				wakeBackoff:   time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			cov, _ := warmer.Run(t.Context())
			if len(backend.created) == 0 {
				t.Fatal("expected at least one created probe")
			}
			for id := range backend.created {
				if !backend.deleted[id] {
					t.Errorf("cut-off create (%s) leaked probe %s (not deleted)", code, id)
				}
			}
			if len(cov.Domains[0].Images[0].UndeletedProbes) != 0 {
				t.Errorf("UndeletedProbes = %v, want empty", cov.Domains[0].Images[0].UndeletedProbes)
			}
		})
	}

	t.Run("cutoff-late-landing-settle", func(t *testing.T) {
		backend := newFakePinBackend("node-a")
		var createdID string
		backend.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			createdID = id
			// Probe does not exist on the first delete attempt; it lands before the settle re-delete.
			return "", nil, status.Error(codes.DeadlineExceeded, "cut off before commit visible")
		}
		backend.deleteFn = func(_ context.Context, id string) error {
			backend.mu.Lock()
			defer backend.mu.Unlock()
			if backend.deleteAttempts[id] == 1 {
				return status.Error(codes.NotFound, "not landed yet")
			}
			backend.deleted[id] = true
			return nil
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan(),
			Backend:       backend,
			RunID:         "pin-late",
			ProbesPerNode: 1,
			MaxRounds:     1,
			PinLocal:      true,
			wakeBackoff:   5 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = warmer.Run(t.Context())
		if !backend.deleted[createdID] || backend.deleteAttempts[createdID] < 2 {
			t.Fatalf("late-landing probe %s: deleted=%v attempts=%d, want deleted=true attempts>=2",
				createdID, backend.deleted[createdID], backend.deleteAttempts[createdID])
		}
	})

	t.Run("cutoff-failed-delete-recorded-in-undeleted", func(t *testing.T) {
		backend := newFakePinBackend("node-a")
		var createdID string
		backend.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			createdID = id
			return "", nil, status.Error(codes.DeadlineExceeded, "cut off")
		}
		backend.deleteFn = func(_ context.Context, id string) error {
			return status.Error(codes.Internal, "DeleteVolumes prerequisite not met")
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan(),
			Backend:       backend,
			RunID:         "pin-undel",
			ProbesPerNode: 1,
			MaxRounds:     1,
			PinLocal:      true,
			wakeBackoff:   time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		cov, _ := warmer.Run(t.Context())
		if got := cov.Domains[0].Images[0].UndeletedProbes; len(got) != 1 || got[0] != createdID {
			t.Fatalf("UndeletedProbes = %v, want [%s]", got, createdID)
		}
	})

	t.Run("wake-failure-with-sb-deletes-probe", func(t *testing.T) {
		backend := newFakePinBackend("node-a")
		var createdID string
		backend.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			backend.mu.Lock()
			backend.created[id] = "node-a"
			createdID = id
			backend.mu.Unlock()
			return "", &fakePinnedSandbox{id: id, backend: backend}, status.Error(codes.FailedPrecondition, "crashed during wake")
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan(),
			Backend:       backend,
			RunID:         "pin-wakef",
			ProbesPerNode: 1,
			MaxRounds:     1,
			PinLocal:      true,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = warmer.Run(t.Context())
		if !backend.deleted[createdID] {
			t.Fatalf("wake-failed probe %s with sb != nil was not deleted", createdID)
		}
	})

	for _, code := range []codes.Code{
		codes.AlreadyExists,
		codes.InvalidArgument,
		codes.FailedPrecondition,
		codes.PermissionDenied,
		codes.NotFound,
	} {
		t.Run("refusal-"+code.String(), func(t *testing.T) {
			backend := newFakePinBackend("node-a")
			var probedID string
			backend.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
				probedID = id
				return "", nil, status.Error(code, "refused")
			}
			warmer, err := NewPreflightWarmer(PreflightOptions{
				Plan:          singlePlan(),
				Backend:       backend,
				RunID:         "pin-ref",
				ProbesPerNode: 1,
				MaxRounds:     1,
				PinLocal:      true,
			})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = warmer.Run(t.Context())
			if backend.deleteAttempts[probedID] != 0 {
				t.Errorf("refusal (%s) triggered %d Delete calls for %s, want 0 (PW-25)", code, backend.deleteAttempts[probedID], probedID)
			}
		})
	}

	t.Run("refusal-AlreadyExists-joined-Canceled", func(t *testing.T) {
		joined := errors.Join(status.Error(codes.AlreadyExists, "exists"), context.Canceled)
		if probeCreateOutcomeUnknown(joined) {
			t.Fatalf("probeCreateOutcomeUnknown(%v) = true, want false", joined)
		}
		backend := newFakePinBackend("node-a")
		var probedID string
		backend.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			probedID = id
			return "", nil, joined
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan(),
			Backend:       backend,
			RunID:         "pin-ref-join",
			ProbesPerNode: 1,
			MaxRounds:     1,
			PinLocal:      true,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = warmer.Run(t.Context())
		if backend.deleteAttempts[probedID] != 0 {
			t.Errorf("joined AlreadyExists+Canceled triggered %d Delete calls for %s, want 0 (PW-25)", backend.deleteAttempts[probedID], probedID)
		}
	})
}

// PW-56: NewPreflightWarmer rejects rounds exceeding MaxWarmProbes (256)
// without integer overflow, and PinLocal enforces a per-selector in-flight cap
// even when NodeSlots is 0 and ImageConcurrency is 4.
func TestPW56PreflightPinLocalBoundsAndConcurrencyCap(t *testing.T) {
	backend := newFakePinBackend("node-a")

	for _, tc := range []struct {
		name  string
		nodes int
		ppn   int
	}{
		{"200x2 exceeds 256", 200, 2},
		{"MaxInt/2+1 overflow guard", math.MaxInt/2 + 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &schema.ImagePlacement{
				SchemaVersion: schema.SchemaVersion,
				UnpackFactor:  1.0,
				Replication:   1,
				Domains: []schema.PlacementDomain{
					{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: tc.nodes},
				},
				Images: []schema.ImagePlacementEntry{
					{Image: "img-1", Domains: []string{"pool-a"}},
				},
			}
			_, err := NewPreflightWarmer(PreflightOptions{
				Plan:          plan,
				Backend:       backend,
				RunID:         "pin-cap",
				ProbesPerNode: tc.ppn,
				PinLocal:      true,
			})
			if err == nil || !strings.Contains(err.Error(), "256") {
				t.Fatalf("NewPreflightWarmer(nodes=%d, ppn=%d) = %v, want error naming 256 probe cap", tc.nodes, tc.ppn, err)
			}
		})
	}

	t.Run("default flags enforce per-node cap with node_slots=0", func(t *testing.T) {
		b := newFakePinBackend("node-a")
		b.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			b.mu.Lock()
			b.created[id] = "node-a"
			b.inflight++
			if b.inflight > b.peakInflight {
				b.peakInflight = b.inflight
			}
			b.mu.Unlock()
			time.Sleep(5 * time.Millisecond)
			return "node-a", &fakePinnedSandbox{id: id, backend: b}, nil
		}
		plan := &schema.ImagePlacement{
			SchemaVersion: schema.SchemaVersion,
			UnpackFactor:  1.0,
			Replication:   1,
			Domains: []schema.PlacementDomain{
				{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: 1, NodeSlots: 0},
			},
			Images: []schema.ImagePlacementEntry{
				{Image: "img-1", Domains: []string{"pool-a"}},
				{Image: "img-2", Domains: []string{"pool-a"}},
				{Image: "img-3", Domains: []string{"pool-a"}},
				{Image: "img-4", Domains: []string{"pool-a"}},
			},
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:             plan,
			Backend:          b,
			RunID:            "pin-slot",
			ProbesPerNode:    DefaultPreflightProbesPerNode,
			ImageConcurrency: 4,
			MaxRounds:        1,
			PinLocal:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		cov, err := warmer.Run(t.Context())
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if !cov.Complete {
			t.Fatalf("expected Complete=true, got %+v", cov)
		}
		if b.peakInflight > DefaultPreflightProbesPerNode {
			t.Errorf("peakInflight = %d, want <= %d", b.peakInflight, DefaultPreflightProbesPerNode)
		}
	})

	t.Run("node_slots=8 with ppn=2 caps peak at max(2, ppn)", func(t *testing.T) {
		b := newFakePinBackend("node-a")
		b.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			b.mu.Lock()
			b.created[id] = "node-a"
			b.inflight++
			if b.inflight > b.peakInflight {
				b.peakInflight = b.inflight
			}
			b.mu.Unlock()
			time.Sleep(5 * time.Millisecond)
			return "node-a", &fakePinnedSandbox{id: id, backend: b}, nil
		}
		plan := &schema.ImagePlacement{
			SchemaVersion: schema.SchemaVersion,
			UnpackFactor:  1.0,
			Replication:   1,
			Domains: []schema.PlacementDomain{
				{Name: "pool-a", Selector: map[string]string{"pool": "shared"}, Nodes: 1, NodeSlots: 8},
				{Name: "pool-b", Selector: map[string]string{"pool": "shared"}, Nodes: 1, NodeSlots: 8},
			},
			Images: []schema.ImagePlacementEntry{
				{Image: "img-1", Domains: []string{"pool-a", "pool-b"}},
				{Image: "img-2", Domains: []string{"pool-a", "pool-b"}},
			},
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:             plan,
			Backend:          b,
			RunID:            "pin-ns8",
			ProbesPerNode:    2,
			ImageConcurrency: 4,
			MaxRounds:        1,
			PinLocal:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		cov, err := warmer.Run(t.Context())
		if err != nil || !cov.Complete {
			t.Fatalf("Run = (complete=%v, err=%v), want (true, nil)", cov != nil && cov.Complete, err)
		}
		// Shared selector pool caps both domains combined at nodes * max(2, ppn) = 2.
		if b.peakInflight > 2 {
			t.Errorf("peakInflight = %d, want <= 2 for shared selector cap", b.peakInflight)
		}
	})

	t.Run("shared selector with asymmetric nodes uses max over active domains and skips empty filtered domains", func(t *testing.T) {
		plan := &schema.ImagePlacement{
			SchemaVersion: schema.SchemaVersion,
			UnpackFactor:  1.0,
			Replication:   1,
			Domains: []schema.PlacementDomain{
				{Name: "pool-small", Selector: map[string]string{"pool": "shared"}, Nodes: 1, NodeSlots: 8},
				{Name: "pool-large", Selector: map[string]string{"pool": "shared"}, Nodes: 4, NodeSlots: 8},
			},
			Images: []schema.ImagePlacementEntry{
				{Image: "img-small-1", Domains: []string{"pool-small"}},
				{Image: "img-small-2", Domains: []string{"pool-small"}},
				{Image: "img-large-1", Domains: []string{"pool-large"}},
			},
		}

		// Both domains active: shared pool must take max(1*2, 4*2) = 8 so pool-large's
		// 4*2=8 probe round fits without deadlocking.
		bAll := newFakePinBackend("node-a", "node-b", "node-c", "node-d")
		wAll, err := NewPreflightWarmer(PreflightOptions{
			Plan:             plan,
			Backend:          bAll,
			RunID:            "pin-asym-all",
			ProbesPerNode:    2,
			ImageConcurrency: 4,
			MaxRounds:        1,
			PinLocal:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		allCtx, allCancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer allCancel()
		if _, err := wAll.Run(allCtx); err != nil && errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("asymmetric shared selector deadlocked (cap < cur): %v", err)
		}

		// Images filter leaves pool-large with 0 selected images: pool-small must stay
		// capped at 1*2 = 2 (not inflated to 4*2 = 8 by the empty 4-node domain).
		bFilt := newFakePinBackend("node-a")
		bFilt.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			bFilt.mu.Lock()
			bFilt.created[id] = "node-a"
			bFilt.inflight++
			if bFilt.inflight > bFilt.peakInflight {
				bFilt.peakInflight = bFilt.inflight
			}
			bFilt.mu.Unlock()
			time.Sleep(5 * time.Millisecond)
			return "node-a", &fakePinnedSandbox{id: id, backend: bFilt}, nil
		}
		wFilt, err := NewPreflightWarmer(PreflightOptions{
			Plan:             plan,
			Backend:          bFilt,
			RunID:            "pin-asym-filt",
			ProbesPerNode:    2,
			ImageConcurrency: 4,
			MaxRounds:        1,
			Images:           []string{"img-small-1", "img-small-2"},
			PinLocal:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		cov, err := wFilt.Run(t.Context())
		if err != nil || !cov.Complete {
			t.Fatalf("filtered Run = (complete=%v, err=%v), want (true, nil)", cov != nil && cov.Complete, err)
		}
		if bFilt.peakInflight > 2 {
			t.Errorf("filtered peakInflight = %d, want <= 2 (empty 4-node domain must not raise cap)", bFilt.peakInflight)
		}
		if selectorKey(map[string]string{"a=b": "c"}) == selectorKey(map[string]string{"a": "b=c"}) {
			t.Error("selectorKey collided for {\"a=b\":\"c\"} and {\"a\":\"b=c\"}")
		}
	})
}

type cutOffTestSandbox struct {
	*fakePinnedSandbox
	cutOff bool
}

func (s *cutOffTestSandbox) wasCutOff() bool { return s.cutOff }

// PW-12: settle re-check runs on uncertain outcomes even when the first delete
// returns nil (e.g., Unavailable then NotFound inside deleteLimits.do), when a
// cut-off create is followed by ResourceExhausted, and when a cut-off create
// is followed by a confirmed duplicate.
func TestPW12SettleRecheckCutOffPaths(t *testing.T) {
	singlePlan := func() *schema.ImagePlacement {
		return &schema.ImagePlacement{
			SchemaVersion: schema.SchemaVersion,
			UnpackFactor:  1.0,
			Replication:   1,
			Domains: []schema.PlacementDomain{
				{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: 1, NodeSlots: 8},
			},
			Images: []schema.ImagePlacementEntry{
				{Image: "img-1", Domains: []string{"pool-a"}},
			},
		}
	}

	t.Run("delete returns nil after retried NotFound still runs settle recheck", func(t *testing.T) {
		b := newFakePinBackend("node-a")
		var delCalls int
		b.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			return "", nil, status.Error(codes.Unavailable, "cut off")
		}
		b.deleteFn = func(_ context.Context, _ string) error {
			b.mu.Lock()
			delCalls++
			call := delCalls
			b.mu.Unlock()
			// Simulate deleteLimits.do returning nil after Unavailable -> NotFound.
			if call == 1 {
				return nil
			}
			return nil
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan(),
			Backend:       b,
			RunID:         "pin-late2",
			ProbesPerNode: 1,
			MaxRounds:     1,
			PinLocal:      true,
			wakeBackoff:   time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = warmer.Run(t.Context())
		if delCalls < 2 {
			t.Fatalf("delete calls = %d, want >= 2 (initial nil + settle re-check)", delCalls)
		}
	})

	t.Run("cut-off then ResourceExhausted runs settle recheck", func(t *testing.T) {
		b := newFakePinBackend("node-a")
		var delCalls int
		b.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			sb := &cutOffTestSandbox{fakePinnedSandbox: &fakePinnedSandbox{id: id, backend: b}, cutOff: true}
			return "", sb, cutOffCreateError{err: status.Error(codes.ResourceExhausted, "quota")}
		}
		b.deleteFn = func(_ context.Context, _ string) error {
			b.mu.Lock()
			delCalls++
			b.mu.Unlock()
			return env.ErrNotFound
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan(),
			Backend:       b,
			RunID:         "pin-late3",
			ProbesPerNode: 1,
			MaxRounds:     1,
			PinLocal:      true,
			wakeBackoff:   time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = warmer.Run(t.Context())
		if delCalls < 2 {
			t.Fatalf("delete calls = %d, want >= 2 (settle re-check for cut-off + ResourceExhausted)", delCalls)
		}
	})

	t.Run("cut-off then confirmed duplicate runs settle recheck", func(t *testing.T) {
		b := newFakePinBackend("node-a")
		var delCalls int
		b.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			b.mu.Lock()
			b.created[id] = "node-a"
			b.mu.Unlock()
			return "node-a", &cutOffTestSandbox{fakePinnedSandbox: &fakePinnedSandbox{id: id, backend: b}, cutOff: true}, nil
		}
		b.deleteFn = func(_ context.Context, _ string) error {
			b.mu.Lock()
			delCalls++
			b.mu.Unlock()
			return nil
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan(),
			Backend:       b,
			RunID:         "pin-late4",
			ProbesPerNode: 2,
			MaxRounds:     1,
			PinLocal:      true,
			wakeBackoff:   time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = warmer.Run(t.Context())
		// 1 of 2 probes is pinned, 1 is a cut-off duplicate -> must get initial delete + settle re-check.
		if delCalls < 2 {
			t.Fatalf("delete calls = %d, want >= 2 (settle re-check for cut-off duplicate)", delCalls)
		}
	})

	t.Run("cut-off winner whose local suspend fails runs settle recheck", func(t *testing.T) {
		b := newFakePinBackend("node-a")
		b.suspendErr = errors.New("suspend interrupted")
		var delCalls int
		b.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			b.mu.Lock()
			b.created[id] = "node-a"
			b.mu.Unlock()
			return "node-a", &cutOffTestSandbox{fakePinnedSandbox: &fakePinnedSandbox{id: id, backend: b}, cutOff: true}, nil
		}
		b.deleteFn = func(_ context.Context, _ string) error {
			b.mu.Lock()
			delCalls++
			b.mu.Unlock()
			return nil
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan(),
			Backend:       b,
			RunID:         "pin-late5",
			ProbesPerNode: 1,
			MaxRounds:     1,
			PinLocal:      true,
			wakeBackoff:   time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = warmer.Run(t.Context())
		if delCalls < 2 {
			t.Fatalf("delete calls = %d, want >= 2 (settle re-check for cut-off winner after failed suspend)", delCalls)
		}
	})
}

// PW-56: empty node return from ProbePinner fails and deletes the probe; a
// failed duplicate delete logs the error message and records undeleted_probes.
func TestPW56PreflightPinLocalEmptyNodeAndDeleteFailureLog(t *testing.T) {
	singlePlan := &schema.ImagePlacement{
		SchemaVersion: schema.SchemaVersion,
		UnpackFactor:  1.0,
		Replication:   1,
		Domains: []schema.PlacementDomain{
			{Name: "pool-a", Selector: map[string]string{"pool": "a"}, Nodes: 1, NodeSlots: 8},
		},
		Images: []schema.ImagePlacementEntry{
			{Image: "img-1", Domains: []string{"pool-a"}},
		},
	}

	t.Run("empty node fails and deletes probe", func(t *testing.T) {
		backend := newFakePinBackend("node-a")
		var createdID string
		backend.createFn = func(_ context.Context, id, _ string, _ CreateOptions) (string, Sandbox, error) {
			backend.mu.Lock()
			backend.created[id] = ""
			createdID = id
			backend.mu.Unlock()
			return "", &fakePinnedSandbox{id: id, backend: backend}, nil
		}
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan,
			Backend:       backend,
			RunID:         "pin-empty",
			ProbesPerNode: 1,
			MaxRounds:     1,
			PinLocal:      true,
		})
		if err != nil {
			t.Fatal(err)
		}
		cov, runErr := warmer.Run(t.Context())
		if runErr == nil || cov.Complete {
			t.Fatalf("expected incomplete error for empty node, got Complete=%v err=%v", cov.Complete, runErr)
		}
		if !backend.deleted[createdID] {
			t.Errorf("probe %s with empty node was not deleted", createdID)
		}
		if len(cov.Domains[0].Images[0].PinnedProbes) != 0 {
			t.Errorf("PinnedProbes = %v, want empty", cov.Domains[0].Images[0].PinnedProbes)
		}
		if err := cov.Validate(); err != nil {
			t.Errorf("coverage failed Validate(): %v", err)
		}
	})

	t.Run("failed duplicate delete logs error and records undeleted_probes", func(t *testing.T) {
		backend := newFakePinBackend("node-a")
		backend.deleteFn = func(_ context.Context, id string) error {
			return status.Error(codes.Internal, "DeleteVolumes prerequisite not met")
		}
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		warmer, err := NewPreflightWarmer(PreflightOptions{
			Plan:          singlePlan,
			Backend:       backend,
			Logger:        logger,
			RunID:         "pin-dlog",
			ProbesPerNode: 2,
			MaxRounds:     1,
			PinLocal:      true,
		})
		if err != nil {
			t.Fatal(err)
		}
		cov, runErr := warmer.Run(t.Context())
		if runErr == nil {
			t.Fatal("expected error for undeleted duplicate probe")
		}
		ic := cov.Domains[0].Images[0]
		if len(ic.UndeletedProbes) != 1 {
			t.Fatalf("UndeletedProbes = %v, want 1 duplicate", ic.UndeletedProbes)
		}
		if !strings.Contains(logBuf.String(), "DeleteVolumes prerequisite not met") || !strings.Contains(logBuf.String(), ic.UndeletedProbes[0]) {
			t.Errorf("logger output = %q, want delete error message and probe ID %s", logBuf.String(), ic.UndeletedProbes[0])
		}
	})
}

// PW-57: ReapPinnedProbes treats NotFound as already_gone, reports partial
// failures, bounds each deleter call with a deadline, and on mid-reap
// cancellation wraps ctx.Err() and reports Skipped.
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

	res, err := ReapPinnedProbes(t.Context(), cov, func(ctx context.Context, id string) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Errorf("deleter ctx for %s has no deadline", id)
		}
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
	if res.Total != 3 || res.Deleted != 1 || res.AlreadyGone != 2 || res.Skipped != 0 || len(res.Failed) != 0 {
		t.Fatalf("ReapResult = %+v, want total=3 deleted=1 already_gone=2 skipped=0 failed=0", res)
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
	if res2.Deleted != 2 || res2.Skipped != 0 || len(res2.Failed) != 1 || res2.Failed["p-2"] == "" {
		t.Fatalf("ReapResult = %+v, want deleted=2 skipped=0 failed={p-2:...}", res2)
	}
}

// PW-57: mid-reap cancellation wraps ctx.Err(), tracks Skipped, and sets a
// per-delete deadline on the context passed to deleter.
func TestPW57ReapPinnedProbesMidReapCancellationAndDeadline(t *testing.T) {
	cov := &schema.PreflightCoverage{
		SchemaVersion: schema.SchemaVersion,
		RunID:         "pin-cancel",
		StartedAt:     time.Now().Add(-time.Minute),
		FinishedAt:    time.Now(),
		Domains: []schema.DomainCoverage{
			{
				Name:      "pool-a",
				Nodes:     4,
				NodesSeen: []string{"n1", "n2", "n3", "n4"},
				Complete:  true,
				Images: []schema.ImageCoverage{
					{
						Image:    "img-1",
						Nodes:    []string{"n1", "n2", "n3", "n4"},
						Wanted:   4,
						Complete: true,
						PinnedProbes: map[string]string{
							"n1": "p-1",
							"n2": "p-2",
							"n3": "p-3",
							"n4": "p-4",
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sawDeadline := false
	res, err := ReapPinnedProbes(ctx, cov, func(dctx context.Context, _ string) error {
		_, sawDeadline = dctx.Deadline()
		cancel()
		return dctx.Err()
	}, 1)
	if !sawDeadline {
		t.Error("expected per-delete deadline on deleter context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ReapPinnedProbes err = %v, want errors.Is(_, context.Canceled)", err)
	}
	if res.Total != 4 || res.Skipped != 3 || len(res.Failed) != 1 {
		t.Fatalf("ReapResult = %+v, want Total=4 Skipped=3 Failed=1", res)
	}
}

// PW-57: pre-canceled ctx invokes deleter 0 times and reports Skipped == Total.
func TestPW57ReapPinnedProbesPreCanceledSkipsAll(t *testing.T) {
	cov := &schema.PreflightCoverage{
		Domains: []schema.DomainCoverage{
			{
				Name: "pool-a",
				Images: []schema.ImageCoverage{
					{
						Image: "img-1",
						PinnedProbes: map[string]string{
							"n1": "p-1",
							"n2": "p-2",
							"n3": "p-3",
							"n4": "p-4",
						},
					},
				},
			},
		},
	}
	for _, conc := range []int{1, 4} {
		for iter := range 20 {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			var calls atomic.Int32
			res, err := ReapPinnedProbes(ctx, cov, func(context.Context, string) error {
				calls.Add(1)
				return nil
			}, conc)
			if calls.Load() != 0 {
				t.Fatalf("conc=%d iter=%d: deleter called %d times on pre-canceled ctx, want 0", conc, iter, calls.Load())
			}
			if res.Skipped != res.Total || len(res.Failed) != 0 {
				t.Fatalf("conc=%d iter=%d: res=%+v, want Skipped==Total and 0 Failed", conc, iter, res)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("conc=%d iter=%d: err=%v, want context.Canceled", conc, iter, err)
			}
		}
	}
}

// PW-57: ReapPinnedProbes lists all failed IDs even when more than 5 fail.
func TestPW57ReapPinnedProbesListsAllFailedIDs(t *testing.T) {
	pins := map[string]string{}
	for i := 1; i <= 7; i++ {
		pins[fmt.Sprintf("n%d", i)] = fmt.Sprintf("probe-fail-%d", i)
	}
	cov := &schema.PreflightCoverage{
		Domains: []schema.DomainCoverage{
			{Name: "pool-a", Images: []schema.ImageCoverage{{Image: "img-1", PinnedProbes: pins}}},
		},
	}
	res, err := ReapPinnedProbes(t.Context(), cov, func(_ context.Context, id string) error {
		return fmt.Errorf("boom-%s", id)
	}, 4)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if len(res.Failed) != 7 {
		t.Fatalf("len(res.Failed) = %d, want 7", len(res.Failed))
	}
	for i := 1; i <= 7; i++ {
		want := fmt.Sprintf("probe-fail-%d", i)
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err %q missing failed probe ID %q", err.Error(), want)
		}
	}
}

// PW-56: PreflightCoverage.Validate rejects empty node keys, empty probe IDs,
// and pinned_probes node keys absent from ImageCoverage.Nodes.
func TestPreflightCoveragePinnedProbesValidation(t *testing.T) {
	now := time.Now()
	makeCov := func(pins map[string]string) schema.PreflightCoverage {
		return schema.PreflightCoverage{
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
							PinnedProbes: pins,
						},
					},
				},
			},
		}
	}

	for _, tc := range []struct {
		name    string
		pins    map[string]string
		wantErr bool
	}{
		{"valid entry", map[string]string{"n1": "p1"}, false},
		{"empty probe id", map[string]string{"n1": ""}, true},
		{"empty node key", map[string]string{"": "p1"}, true},
		{"node absent from img.Nodes", map[string]string{"n-other": "p1"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := makeCov(tc.pins).Validate()
			if tc.wantErr && err == nil {
				t.Fatalf("Validate(%v) = nil, want error", tc.pins)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("Validate(%v) = %v, want nil", tc.pins, err)
			}
		})
	}
}
