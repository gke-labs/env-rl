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
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	env "github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"google.golang.org/grpc"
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
	mu         sync.Mutex
	nodes      []string
	next       int
	checkErr   error
	checkFn    func(call int) error
	checkCalls int
	pinned     map[string]bool
	deleted    map[string]bool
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
func (b *cliPinBackend) CheckSuspendLocal(context.Context) error {
	b.mu.Lock()
	b.checkCalls++
	call := b.checkCalls
	fn := b.checkFn
	err := b.checkErr
	b.mu.Unlock()
	if fn != nil {
		return fn(call)
	}
	return err
}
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

func writeSamplePinPlan(t *testing.T, dir string) string {
	t.Helper()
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
	return planPath
}

// PW-56 / PW-57: end-to-end CLI flow for preflight -pin-local and preflight-reap
// (via preflightReapCmdWithDeleter, without package globals).
func TestPreflightPinLocalAndReapCLI(t *testing.T) {
	dir := t.TempDir()
	planPath := writeSamplePinPlan(t, dir)

	b := &cliPinBackend{
		nodes:   []string{"node-1", "node-2"},
		pinned:  make(map[string]bool),
		deleted: make(map[string]bool),
	}
	oldBackend := testPreflightBackend
	testPreflightBackend = b
	t.Cleanup(func() { testPreflightBackend = oldBackend })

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
	for _, id := range pinned {
		if !strings.Contains(stderr.String(), id) {
			t.Errorf("preflight stderr did not list retained probe %s:\n%s", id, stderr.String())
		}
	}

	// Reap all pinned probes via preflightReapCmdWithDeleter.
	stdout.Reset()
	stderr.Reset()
	if err := preflightReapCmdWithDeleter([]string{"-coverage", covPath}, &stdout, &stderr, b.Delete); err != nil {
		t.Fatalf("preflight-reap failed: %v (stderr: %s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "total=2 deleted=2 already_gone=0 failed=0 skipped=0") {
		t.Errorf("preflight-reap stdout = %q, want total=2 deleted=2 already_gone=0 failed=0 skipped=0", stdout.String())
	}

	// Re-running preflight-reap is idempotent (NotFound -> already_gone).
	stdout.Reset()
	stderr.Reset()
	if err := preflightReapCmdWithDeleter([]string{"-coverage", covPath}, &stdout, &stderr, b.Delete); err != nil {
		t.Fatalf("second preflight-reap failed: %v (stderr: %s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "total=2 deleted=0 already_gone=2 failed=0 skipped=0") {
		t.Errorf("second preflight-reap stdout = %q, want already_gone=2 skipped=0", stdout.String())
	}

	// Missing -coverage must fail cleanly via runMain.
	stdout.Reset()
	stderr.Reset()
	if code := runMain([]string{"preflight-reap"}, &stdout, &stderr); code == 0 {
		t.Fatal("expected non-zero exit when -coverage is missing")
	}
}

// PW-56: a failed CheckSuspendLocal preserves existing preflight-coverage.json
// and preflight-events.jsonl instead of truncating or overwriting them.
func TestPW56PreflightPinLocalCheckFailurePreservesPriorFiles(t *testing.T) {
	dir := t.TempDir()
	planPath := writeSamplePinPlan(t, dir)

	covPath := filepath.Join(dir, "preflight-coverage.json")
	eventsPath := filepath.Join(dir, "preflight-events.jsonl")
	priorCov := []byte(`{"sentinel":"keep-coverage"}` + "\n")
	priorEvents := []byte(`{"sentinel":"keep-events"}` + "\n")
	if err := os.WriteFile(covPath, priorCov, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(eventsPath, priorEvents, 0o644); err != nil {
		t.Fatal(err)
	}

	b := &cliPinBackend{
		nodes:    []string{"node-1", "node-2"},
		checkErr: errors.New("server does not serve suspend_mode"),
		pinned:   make(map[string]bool),
		deleted:  make(map[string]bool),
	}
	oldBackend := testPreflightBackend
	testPreflightBackend = b
	t.Cleanup(func() { testPreflightBackend = oldBackend })

	var stdout, stderr bytes.Buffer
	code := runMain([]string{
		"preflight",
		"-plan", planPath,
		"-events-dir", filepath.Join(dir, "events"),
		"-run-id", "clipin2",
		"-probes-per-node", "1",
		"-pin-local",
	}, &stdout, &stderr)
	if code == 0 {
		t.Fatal("expected non-zero exit when CheckSuspendLocal fails")
	}
	gotCov, err := os.ReadFile(covPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotCov, priorCov) {
		t.Errorf("preflight-coverage.json was modified: got %q, want %q", gotCov, priorCov)
	}
	gotEvents, err := os.ReadFile(eventsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotEvents, priorEvents) {
		t.Errorf("preflight-events.jsonl was modified: got %q, want %q", gotEvents, priorEvents)
	}
	if b.checkCalls != 1 {
		t.Errorf("CheckSuspendLocal calls = %d, want 1", b.checkCalls)
	}
}

// PW-56: runPreflightPass must check suspend_mode support only once before
// creating preflight-events.jsonl; a second CheckSuspendLocal inside Run
// could fail transiently after the prior events file was already truncated.
func TestPW56PreflightPinLocalChecksServerOnce(t *testing.T) {
	dir := t.TempDir()
	planPath := writeSamplePinPlan(t, dir)

	b := &cliPinBackend{
		nodes: []string{"node-1", "node-2"},
		checkFn: func(call int) error {
			if call > 1 {
				return errors.New("unexpected second CheckSuspendLocal call")
			}
			return nil
		},
		pinned:  make(map[string]bool),
		deleted: make(map[string]bool),
	}
	oldBackend := testPreflightBackend
	testPreflightBackend = b
	t.Cleanup(func() { testPreflightBackend = oldBackend })

	var stdout, stderr bytes.Buffer
	code := runMain([]string{
		"preflight",
		"-plan", planPath,
		"-events-dir", filepath.Join(dir, "events"),
		"-run-id", "clipin-once",
		"-probes-per-node", "1",
		"-pin-local",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("preflight -pin-local failed (code=%d): %s", code, stderr.String())
	}
	if b.checkCalls != 1 {
		t.Fatalf("CheckSuspendLocal calls = %d, want 1", b.checkCalls)
	}
	cov, err := swebench.ReadPreflightCoverage(filepath.Join(dir, "preflight-coverage.json"))
	if err != nil {
		t.Fatalf("ReadPreflightCoverage: %v", err)
	}
	if got := len(swebench.PinnedProbes(cov)); got != 2 {
		t.Fatalf("pinned probes = %d, want 2", got)
	}
}

// PW-56: when writing -coverage-out fails, stderr still lists every retained
// probe ID and the ate-env delete hint so the operator can clean them up.
func TestPW56PreflightPinLocalUnwritableCoveragePrintsRetainedIDs(t *testing.T) {
	dir := t.TempDir()
	planPath := writeSamplePinPlan(t, dir)
	unwritableCovPath := filepath.Join(dir, "cov-is-a-dir")
	if err := os.Mkdir(unwritableCovPath, 0o755); err != nil {
		t.Fatal(err)
	}

	b := &cliPinBackend{
		nodes:   []string{"node-1", "node-2"},
		pinned:  make(map[string]bool),
		deleted: make(map[string]bool),
	}
	oldBackend := testPreflightBackend
	testPreflightBackend = b
	t.Cleanup(func() { testPreflightBackend = oldBackend })

	var stdout, stderr bytes.Buffer
	code := runMain([]string{
		"preflight",
		"-plan", planPath,
		"-events-dir", filepath.Join(dir, "events"),
		"-coverage-out", unwritableCovPath,
		"-run-id", "clipin3",
		"-probes-per-node", "2",
		"-pin-local",
	}, &stdout, &stderr)
	if code == 0 {
		t.Fatal("expected non-zero exit when -coverage-out is unwritable")
	}
	if len(b.pinned) != 2 {
		t.Fatalf("expected 2 pinned probes, got %v", b.pinned)
	}
	out := stderr.String()
	if !strings.Contains(out, "ate-env delete") {
		t.Errorf("stderr missing ate-env delete hint:\n%s", out)
	}
	for id := range b.pinned {
		if !strings.Contains(out, id) {
			t.Errorf("stderr missing retained probe ID %s:\n%s", id, out)
		}
	}
}

// PW-57: preflight-reap validates -delete-rate before opening files or dialing.
func TestPW57PreflightReapDeleteRateValidation(t *testing.T) {
	dir := t.TempDir()
	covPath := filepath.Join(dir, "preflight-coverage.json")
	now := time.Now().UTC()
	cov := &schema.PreflightCoverage{
		SchemaVersion: schema.SchemaVersion,
		RunID:         "reap-rate",
		StartedAt:     now.Add(-time.Second),
		FinishedAt:    now,
		Domains: []schema.DomainCoverage{
			{
				Name:      "pool-a",
				Nodes:     1,
				NodesSeen: []string{"node-1"},
				Complete:  true,
				Images: []schema.ImageCoverage{
					{
						Image:        "img-a",
						Nodes:        []string{"node-1"},
						Wanted:       1,
						Complete:     true,
						PinnedProbes: map[string]string{"node-1": "p-1"},
					},
				},
			},
		},
	}
	if err := swebench.WritePreflightCoverage(covPath, cov); err != nil {
		t.Fatal(err)
	}

	for _, bad := range []string{"-1", "NaN", "Inf"} {
		var stdout, stderr bytes.Buffer
		err := preflightReapCmdWithDeleter([]string{"-coverage", covPath, "-delete-rate", bad}, &stdout, &stderr, func(context.Context, string) error {
			t.Fatalf("deleter should not run for -delete-rate %s", bad)
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "-delete-rate") {
			t.Errorf("-delete-rate %s: err = %v, want error naming -delete-rate", bad, err)
		}
	}

	for _, good := range []string{"0", "50"} {
		var stdout, stderr bytes.Buffer
		called := 0
		err := preflightReapCmdWithDeleter([]string{"-coverage", covPath, "-delete-rate", good}, &stdout, &stderr, func(context.Context, string) error {
			called++
			return nil
		})
		if err != nil {
			t.Errorf("-delete-rate %s: unexpected err = %v", good, err)
		}
		if called != 1 {
			t.Errorf("-delete-rate %s: deleter called %d times, want 1", good, called)
		}
	}
}

// PW-57: preflight-reap wires -delete-rate into NewEnvBackend (WithDeleteRate)
// when talking to a real gRPC server.
func TestPW57PreflightReapDeleteRatePacing(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var nDel atomic.Int32
	srv := grpc.NewServer()
	ateenvv1alpha.RegisterEnvironmentServiceServer(srv, countingCreates{n: &nDel})
	go srv.Serve(lis)
	defer srv.Stop()

	covPath := filepath.Join(t.TempDir(), "cov.json")
	raw, err := json.Marshal(schema.PreflightCoverage{
		SchemaVersion: schema.SchemaVersion,
		RunID:         "rate-test",
		StartedAt:     time.Now().UTC(),
		FinishedAt:    time.Now().UTC(),
		Domains: []schema.DomainCoverage{
			{
				Name:      "pool-a",
				Nodes:     3,
				NodesSeen: []string{"n1", "n2", "n3"},
				Complete:  true,
				Images: []schema.ImageCoverage{
					{
						Image:    "img-1",
						Nodes:    []string{"n1", "n2", "n3"},
						Wanted:   3,
						Complete: true,
						PinnedProbes: map[string]string{
							"n1": "p-1",
							"n2": "p-2",
							"n3": "p-3",
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(covPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	start := time.Now()
	if err := preflightReapCmd([]string{
		"-coverage", covPath,
		"-endpoint", lis.Addr().String(),
		"-delete-rate", "1.9",
		"-concurrency", "3",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("preflightReapCmd: %v (stderr: %s)", err, stderr.String())
	}
	elapsed := time.Since(start)
	if nDel.Load() != 3 {
		t.Fatalf("deletes = %d, want 3", nDel.Load())
	}
	// At 1.9/s (burst 1), 3 deletes require 2 token intervals (~1.05s).
	if elapsed < 700*time.Millisecond {
		t.Fatalf("3 deletes at -delete-rate 1.9 completed in %v, expected >= 700ms pacing", elapsed)
	}
}
