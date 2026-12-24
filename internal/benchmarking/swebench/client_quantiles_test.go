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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
)

func TestDDSketchAccuracyAndMerge(t *testing.T) {
	// Observations all sit inside the (0.5, 1.0] Prometheus bucket at 0.52s and 0.96s.
	// Linear bucket interpolation would report ~0.75s for p50, whereas DDSketch
	// preserves the true bimodal distribution within 1% relative error.
	w1 := &DDSketch{}
	w2 := &DDSketch{}
	for i := 0; i < 60; i++ {
		w1.Add(0.52, 1)
	}
	for i := 0; i < 40; i++ {
		w2.Add(0.96, 1)
	}
	merged := &DDSketch{}
	merged.Merge(w1)
	merged.Merge(w2)

	if merged.Count() != 100 {
		t.Fatalf("Count = %d, want 100", merged.Count())
	}
	minV, maxV := 0.52, 0.96
	p50, ok := merged.Quantile(0.50, &minV, &maxV)
	if !ok {
		t.Fatal("Quantile(0.50) returned !ok")
	}
	if math.Abs(p50-0.52)/0.52 > 0.01 {
		t.Errorf("p50 = %.4f, want within 1%% of 0.52", p50)
	}
	p95, ok := merged.Quantile(0.95, &minV, &maxV)
	if !ok {
		t.Fatal("Quantile(0.95) returned !ok")
	}
	if math.Abs(p95-0.96)/0.96 > 0.01 {
		t.Errorf("p95 = %.4f, want within 1%% of 0.96", p95)
	}
}

func TestDDSketchMergeDifferentAlpha(t *testing.T) {
	a := &DDSketch{Alpha: 0.01, MinValue: 1e-9}
	b := &DDSketch{Alpha: 0.02, MinValue: 1e-9}
	for i := 0; i < 50; i++ {
		a.Add(0.10, 1)
		b.Add(0.50, 1)
	}
	a.Merge(b)
	if a.Count() != 100 {
		t.Fatalf("Count = %d, want 100", a.Count())
	}
	p90, ok := a.Quantile(0.90, nil, nil)
	if !ok {
		t.Fatal("Quantile(0.90) failed")
	}
	if math.Abs(p90-0.50)/0.50 > 0.03 {
		t.Errorf("p90 = %.4f, want near 0.50", p90)
	}
}

func TestLoadAndApplyClientMetricsSummaries(t *testing.T) {
	dir := t.TempDir()

	// Worker 1 records 60 fast execs (0.52s) and 10 cold creates (0.62s) + 10 ttfi.
	// Worker 2 records 40 slower execs (0.96s) and 10 warm ttfi (0.12s).
	exec1 := &DDSketch{}
	for i := 0; i < 60; i++ {
		exec1.Add(0.52, 1)
	}
	cold1 := &DDSketch{}
	ttfi1 := &DDSketch{}
	for i := 0; i < 10; i++ {
		cold1.Add(0.62, 1)
		ttfi1.Add(0.65, 1)
	}
	minExec1, minCold1, minTTFI1 := 0.52, 0.62, 0.65
	w1 := ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "run-q",
		WorkerID:      "worker-0",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 60, OK: 59, Error: 1, SumS: 60 * 0.52, MinS: &minExec1, MaxS: 0.52, Sketch: exec1},
		},
		Subphases: map[string]ClientSubphaseSummary{
			"wire_claim:cold_create": {Phase: "wire_claim", Source: "cold_create", Count: 10, OK: 10, SumS: 6.2, MinS: &minCold1, MaxS: 0.62, Sketch: cold1},
			"ttfi:cold_create":       {Phase: "ttfi", Source: "cold_create", Count: 10, OK: 10, SumS: 6.5, MinS: &minTTFI1, MaxS: 0.65, Sketch: ttfi1},
		},
	}

	exec2 := &DDSketch{}
	for i := 0; i < 40; i++ {
		exec2.Add(0.96, 1)
	}
	ttfi2 := &DDSketch{}
	for i := 0; i < 10; i++ {
		ttfi2.Add(0.12, 1)
	}
	minExec2, minTTFI2 := 0.96, 0.12
	w2 := ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "run-q",
		WorkerID:      "worker-1",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 40, OK: 40, Error: 0, SumS: 40 * 0.96, MinS: &minExec2, MaxS: 0.96, Sketch: exec2},
		},
		Subphases: map[string]ClientSubphaseSummary{
			"ttfi:warm_pool": {Phase: "ttfi", Source: "warm_pool", Count: 10, OK: 10, SumS: 1.2, MinS: &minTTFI2, MaxS: 0.12, Sketch: ttfi2},
		},
	}

	raw1, err := json.Marshal(w1)
	if err != nil {
		t.Fatal(err)
	}
	raw2, err := json.Marshal(w2)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "metrics-summary-worker0.json"), raw1, 0o644); err != nil {
		t.Fatal(err)
	}
	subDir := filepath.Join(dir, "metrics_summaries")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "worker1.json"), raw2, 0o644); err != nil {
		t.Fatal(err)
	}

	loaded, err := LoadClientMetricsSummaries(dir)
	if err != nil {
		t.Fatalf("LoadClientMetricsSummaries: %v", err)
	}
	if loaded == nil {
		t.Fatal("expected non-nil merged ClientMetricsSummary")
	}

	// Start from a report with coarse bucket-interpolated Prometheus stats
	// and verify ApplyClientMetricsSummary replaces them with sketch quantiles.
	rep := &Report{
		RunID: "run-q",
		Stats: []Stat{
			{Event: EventPhase, Name: "agent_exec", Source: "prom", Count: 100, P50MS: 750, P90MS: 900, P95MS: 950, MaxMS: 960},
		},
	}
	rep.ApplyClientMetricsSummary(loaded)

	execSt, ok := rep.StatFor(EventPhase, "agent_exec")
	if !ok {
		t.Fatal("missing agent_exec stat")
	}
	if execSt.Source != "client_sketch" || execSt.Count != 100 || execSt.Failed != 1 {
		t.Fatalf("agent_exec = %+v, want source=client_sketch count=100 failed=1", execSt)
	}
	if math.Abs(execSt.P50MS-520) > 6 {
		t.Errorf("agent_exec P50MS = %.2f, want ~520 (not bucket-interpolated 750)", execSt.P50MS)
	}
	if math.Abs(execSt.P95MS-960) > 10 {
		t.Errorf("agent_exec P95MS = %.2f, want ~960", execSt.P95MS)
	}
	if execSt.MaxMS != 960 {
		t.Errorf("agent_exec MaxMS = %.2f, want 960", execSt.MaxMS)
	}

	createSt, ok := rep.StatFor(EventCreate, "")
	if !ok || createSt.Source != "client_sketch" || createSt.Count != 10 {
		t.Fatalf("create stat = %+v ok=%v, want client_sketch count=10", createSt, ok)
	}
	if math.Abs(createSt.P50MS-620) > 7 {
		t.Errorf("create P50MS = %.2f, want ~620", createSt.P50MS)
	}

	ttfiSt, ok := rep.StatFor(EventTTFI, "")
	if !ok || ttfiSt.Source != "client_sketch" || ttfiSt.Count != 20 {
		t.Fatalf("ttfi stat = %+v ok=%v, want client_sketch count=20", ttfiSt, ok)
	}
	if ttfiSt.MaxMS != 650 {
		t.Errorf("ttfi MaxMS = %.2f, want 650", ttfiSt.MaxMS)
	}
	// Subphase custom metric wire_claim_to_ready_ms should also be populated.
	wc, ok := rep.CustomMetrics["wire_claim_to_ready_ms"]
	if !ok || wc.Count != 10 || wc.Min != 620 || wc.Max != 620 {
		t.Errorf("wire_claim_to_ready_ms = %+v ok=%v, want count=10 min=620 max=620", wc, ok)
	}
	// Absent directory/files returns nil, nil cleanly.
	empty, err := LoadClientMetricsSummaries(t.TempDir())
	if err != nil || empty != nil {
		t.Errorf("LoadClientMetricsSummaries(empty) = (%v, %v), want (nil, nil)", empty, err)
	}
	_ = schema.SchemaVersion
}
