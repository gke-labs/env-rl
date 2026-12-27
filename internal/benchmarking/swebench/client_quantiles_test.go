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
	"strings"
	"testing"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
)

func f64ptr(v float64) *float64 { return &v }

// TestAC28DDSketchAccuracyAndMerge verifies AC-28.1 and AC-28.4: DDSketch
// preserves bimodal distributions within 1% relative error across worker merges
// and populates default Alpha/MinValue in Add() so marshaled JSON is valid.
func TestAC28DDSketchAccuracyAndMerge(t *testing.T) {
	w1 := &DDSketch{}
	w2 := &DDSketch{}
	for i := 0; i < 60; i++ {
		w1.Add(0.52, 1)
	}
	for i := 0; i < 40; i++ {
		w2.Add(0.96, 1)
	}
	if w1.Alpha != defaultDDSketchAlpha || w1.MinValue != defaultDDSketchMinValue {
		t.Fatalf("Add did not populate default params: alpha=%v min=%v", w1.Alpha, w1.MinValue)
	}
	if err := w1.Validate(); err != nil {
		t.Fatalf("w1.Validate() failed: %v", err)
	}

	merged := &DDSketch{}
	if err := merged.Merge(w1); err != nil {
		t.Fatalf("Merge(w1): %v", err)
	}
	if err := merged.Merge(w2); err != nil {
		t.Fatalf("Merge(w2): %v", err)
	}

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

// TestAC28DDSketchRejectsMismatchedParamsMerge verifies AC-28.4: merging
// sketches with different alpha or min_value (including tiny relative
// differences like 1e-13 vs 2e-13) fails loudly.
func TestAC28DDSketchRejectsMismatchedParamsMerge(t *testing.T) {
	a := &DDSketch{Alpha: 0.01, MinValue: 1e-9}
	b := &DDSketch{Alpha: 0.02, MinValue: 1e-9}
	a.Add(0.10, 5)
	b.Add(0.50, 5)
	if err := a.Merge(b); err == nil {
		t.Fatal("expected error merging different alpha, got nil")
	}

	c := &DDSketch{Alpha: 0.01, MinValue: 1e-13}
	d := &DDSketch{Alpha: 0.01, MinValue: 2e-13}
	c.Add(10.0, 1)
	d.Add(10.0, 1)
	if err := c.Merge(d); err == nil {
		t.Fatal("expected error merging 1e-13 vs 2e-13 min_value, got nil")
	}
}

// TestAC28DDSketchValidationAndEdgeCases verifies AC-28.3: malformed bin keys,
// negative counts, int64 overflow, invalid alpha/min_value, NaN quantiles,
// total=(1<<53)+1 at q=1.0, duplicate keys, omitted max_s, and huge max_s.
func TestAC28DDSketchValidationAndEdgeCases(t *testing.T) {
	// Non-integer bin keys: Validate fails, Count ignores bad key, Quantile returns !ok.
	badKey := &DDSketch{
		Alpha:    0.01,
		MinValue: 1e-9,
		Bins:     map[string]int64{"abc": 100, "100": 10},
	}
	if err := badKey.Validate(); err == nil {
		t.Error("expected Validate error for non-integer bin key")
	}
	if badKey.Count() != 10 {
		t.Errorf("Count() = %d, want 10 (ignoring non-integer key)", badKey.Count())
	}
	if _, ok := badKey.Quantile(0.99, nil, nil); ok {
		t.Error("expected Quantile to fail on malformed sketch")
	}

	// Negative zero_count and negative bin count.
	negZero := &DDSketch{Alpha: 0.01, MinValue: 1e-9, ZeroCount: -1}
	if err := negZero.Validate(); err == nil {
		t.Error("expected Validate error for negative zero_count")
	}
	negBin := &DDSketch{Alpha: 0.01, MinValue: 1e-9, Bins: map[string]int64{"1": -2}}
	if err := negBin.Validate(); err == nil {
		t.Error("expected Validate error for negative bin count")
	}

	// Overflowing int64 total.
	overflow := &DDSketch{
		Alpha:     0.01,
		MinValue:  1e-9,
		ZeroCount: math.MaxInt64,
		Bins:      map[string]int64{"1": 1},
	}
	if err := overflow.Validate(); err == nil {
		t.Error("expected Validate error on int64 overflow")
	}

	// Invalid alpha (including 1e-17 where logGamma == 0) and invalid min_value.
	for _, tc := range []struct {
		name   string
		alpha  float64
		minVal float64
	}{
		{"alpha_zero", 0, 1e-9},
		{"alpha_one", 1, 1e-9},
		{"alpha_tiny", 1e-17, 1e-9},
		{"alpha_nan", math.NaN(), 1e-9},
		{"min_zero", 0.01, 0},
		{"min_nan", 0.01, math.NaN()},
		{"min_inf", 0.01, math.Inf(1)},
	} {
		sk := &DDSketch{Alpha: tc.alpha, MinValue: tc.minVal}
		if err := sk.Validate(); err == nil {
			t.Errorf("%s: expected Validate error, got nil", tc.name)
		}
	}

	// NaN quantile rejected; (1<<53)+1 at q=1.0 returns last bin (not 0); duplicate keys sum.
	big := &DDSketch{Alpha: 0.01, MinValue: 1e-9, Bins: map[string]int64{"1": (1 << 53), "01": 1}}
	if _, ok := big.Quantile(math.NaN(), nil, nil); ok {
		t.Error("expected Quantile(NaN) to return !ok")
	}
	q1, ok := big.Quantile(1.0, nil, nil)
	if !ok || q1 <= 0 {
		t.Errorf("Quantile(1.0) on (1<<53)+1 = (%v, %v), want positive value", q1, ok)
	}

	// Extreme finite value stays finite without overflow.
	extreme := &DDSketch{}
	extreme.Add(math.MaxFloat64, 1)
	qv, ok := extreme.Quantile(0.5, nil, nil)
	if !ok || math.IsInf(qv, 0) || math.IsNaN(qv) {
		t.Errorf("Quantile after MaxFloat64 = (%v, %v), want finite", qv, ok)
	}

	// Omitted max_s when count > 0 and max_s=1e306 fail on load.
	dir := t.TempDir()
	missingMax := `{"schema_version":"v1","ops":{"exec":{"count":1,"ok":1,"error":0,"sum_s":0.5,"sketch":{"alpha":0.01,"min_value":1e-9,"zero_count":0,"bins":{"-35":1}}}}}`
	if err := os.WriteFile(filepath.Join(dir, "metrics-summary.json"), []byte(missingMax), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadClientMetricsSummaries(dir); err == nil {
		t.Error("expected error when max_s is omitted for count > 0")
	}

	hugeMax := `{"schema_version":"v1","ops":{"exec":{"count":1,"ok":1,"error":0,"sum_s":0.5,"max_s":1e306,"sketch":{"alpha":0.01,"min_value":1e-9,"zero_count":0,"bins":{"-35":1}}}}}`
	if err := os.WriteFile(filepath.Join(dir, "metrics-summary.json"), []byte(hugeMax), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadClientMetricsSummaries(dir); err == nil {
		t.Error("expected error when max_s*1000 overflows float64")
	}
}

// TestAC28LoadAndApplyClientMetricsSummaries verifies AC-28.3, AC-28.4, and AC-28.5:
// loads multi-worker summaries (including an authentic Python fixture), populates
// P50S..P99S on merge, sets Stat.P99MS and rep.Headline p50/p95/p99, and combines
// disjoint ops + subphases for read_file/write_file.
func TestAC28LoadAndApplyClientMetricsSummaries(t *testing.T) {
	dir := t.TempDir()

	// Worker 0: authentic JSON produced by Python write_metrics_summary (exec + ttfi).
	pyFixture := `{
  "generated_at": "2026-12-25T23:04:36.902730Z",
  "ops": {
    "exec": {
      "cancelled": 0,
      "count": 100,
      "error": 0,
      "max_s": 4.5,
      "min_s": 0.52,
      "ok": 100,
      "p50_s": 0.522008362837193,
      "p90_s": 0.9511802764434862,
      "p95_s": 0.9511802764434862,
      "p99_s": 4.5,
      "sketch": {
        "alpha": 0.01,
        "bins": {
          "-2": 38,
          "-32": 60,
          "76": 2
        },
        "min_value": 1e-09,
        "zero_count": 0
      },
      "sum_s": 76.68
    },
    "read_file": {
      "cancelled": 0,
      "count": 5,
      "error": 0,
      "max_s": 0.05,
      "min_s": 0.05,
      "ok": 5,
      "sketch": {
        "alpha": 0.01,
        "bins": {"-149": 5},
        "min_value": 1e-09,
        "zero_count": 0
      },
      "sum_s": 0.25
    }
  },
  "run_id": "run-q",
  "schema_version": "v1",
  "subphases": {
    "ttfi:cold_create": {
      "count": 10,
      "error": 0,
      "max_s": 0.96,
      "min_s": 0.52,
      "ok": 10,
      "phase": "ttfi",
      "sketch": {
        "alpha": 0.01,
        "bins": {
          "-2": 4,
          "-32": 6
        },
        "min_value": 1e-09,
        "zero_count": 0
      },
      "source": "cold_create",
      "sum_s": 6.96
    },
    "read_file:cold_create": {
      "count": 10,
      "error": 0,
      "max_s": 0.12,
      "min_s": 0.12,
      "ok": 10,
      "phase": "read_file",
      "sketch": {
        "alpha": 0.01,
        "bins": {"-105": 10},
        "min_value": 1e-09,
        "zero_count": 0
      },
      "source": "cold_create",
      "sum_s": 1.2
    }
  },
  "worker_id": "worker-0"
}`

	// Worker 1 in metrics_summaries/ with wire_claim:cold_create and ttfi:warm_pool.
	cold1 := &DDSketch{}
	ttfi2 := &DDSketch{}
	for i := 0; i < 10; i++ {
		cold1.Add(0.62, 1)
		ttfi2.Add(0.12, 1)
	}
	w2 := ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "run-q",
		WorkerID:      "worker-1",
		Subphases: map[string]ClientSubphaseSummary{
			"wire_claim:cold_create": {Phase: "wire_claim", Source: "cold_create", Count: 10, OK: 10, SumS: 6.2, MinS: f64ptr(0.62), MaxS: f64ptr(0.62), Sketch: cold1},
			"ttfi:warm_pool":         {Phase: "ttfi", Source: "warm_pool", Count: 10, OK: 10, SumS: 1.2, MinS: f64ptr(0.12), MaxS: f64ptr(0.12), Sketch: ttfi2},
		},
	}
	raw2, err := json.Marshal(w2)
	if err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(dir, "metrics-summary-worker0.json"), []byte(pyFixture), 0o644); err != nil {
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
	// MergeClientMetricsSummaries must populate P50S..P99S (matching Python).
	execMerged := loaded.Ops["exec"]
	if execMerged.P50S == nil || execMerged.P90S == nil || execMerged.P95S == nil || execMerged.P99S == nil {
		t.Fatalf("expected merged P50S..P99S to be populated, got %+v", execMerged)
	}
	if math.Abs(*execMerged.P99S-4.5) > 0.05 {
		t.Errorf("merged exec P99S = %.4f, want ~4.5", *execMerged.P99S)
	}

	rep := &Report{
		RunID: "run-q",
		Stats: []Stat{
			{Event: EventPhase, Name: "agent_exec", Source: "prom", Count: 100, P50MS: 750, P90MS: 900, P95MS: 950, P99MS: 1000, MaxMS: 4500},
		},
	}
	if err := rep.ApplyClientMetricsSummary(loaded); err != nil {
		t.Fatalf("ApplyClientMetricsSummary: %v", err)
	}

	execSt, ok := rep.StatFor(EventPhase, "agent_exec")
	if !ok {
		t.Fatal("missing agent_exec stat")
	}
	if execSt.Source != "client_sketch" || execSt.Count != 100 {
		t.Fatalf("agent_exec = %+v, want source=client_sketch count=100", execSt)
	}
	if math.Abs(execSt.P50MS-520) > 6 {
		t.Errorf("agent_exec P50MS = %.2f, want ~520", execSt.P50MS)
	}
	if math.Abs(execSt.P95MS-960) > 10 {
		t.Errorf("agent_exec P95MS = %.2f, want ~960", execSt.P95MS)
	}
	if math.Abs(execSt.P99MS-4500) > 50 {
		t.Errorf("agent_exec P99MS = %.2f, want ~4500", execSt.P99MS)
	}

	// Headline p50/p95/p99 fields must be populated from the sketch stats.
	if rep.Headline == nil {
		t.Fatal("expected rep.Headline to be populated")
	}
	if math.Abs(rep.Headline.ExecP50MS-execSt.P50MS) > 0.01 ||
		math.Abs(rep.Headline.ExecP95MS-execSt.P95MS) > 0.01 ||
		math.Abs(rep.Headline.ExecP99MS-execSt.P99MS) > 0.01 ||
		rep.Headline.ExecP99MS < 4400 {
		t.Errorf("Headline exec = (%.2f, %.2f, %.2f), want (%.2f, %.2f, %.2f)",
			rep.Headline.ExecP50MS, rep.Headline.ExecP95MS, rep.Headline.ExecP99MS,
			execSt.P50MS, execSt.P95MS, execSt.P99MS)
	}

	createSt, ok := rep.StatFor(EventCreate, "")
	if !ok || createSt.Source != "client_sketch" || createSt.Count != 10 || createSt.P99MS == 0 {
		t.Fatalf("create stat = %+v ok=%v, want client_sketch count=10 non-zero P99MS", createSt, ok)
	}
	if rep.Headline.CreateP99MS != createSt.P99MS {
		t.Errorf("Headline.CreateP99MS = %.2f, want %.2f", rep.Headline.CreateP99MS, createSt.P99MS)
	}

	ttfiSt, ok := rep.StatFor(EventTTFI, "")
	if !ok || ttfiSt.Source != "client_sketch" || ttfiSt.Count != 20 || ttfiSt.P99MS == 0 {
		t.Fatalf("ttfi stat = %+v ok=%v, want client_sketch count=20 non-zero P99MS", ttfiSt, ok)
	}
	if rep.Headline.TTFIP50MS != ttfiSt.P50MS || rep.Headline.TTFIP95MS != ttfiSt.P95MS || rep.Headline.TTFIP99MS != ttfiSt.P99MS {
		t.Errorf("Headline TTFI = (%.2f, %.2f, %.2f), want (%.2f, %.2f, %.2f)",
			rep.Headline.TTFIP50MS, rep.Headline.TTFIP95MS, rep.Headline.TTFIP99MS,
			ttfiSt.P50MS, ttfiSt.P95MS, ttfiSt.P99MS)
	}

	// read_file combines disjoint ops (5) + subphases (10) = 15.
	rfSt, ok := rep.StatFor(EventPhase, "read_file")
	if !ok || rfSt.Count != 15 {
		t.Fatalf("read_file stat = %+v ok=%v, want count=15 (5 ops + 10 subphases)", rfSt, ok)
	}

	// Subphase custom metric wire_claim_to_ready_ms populated.
	wc, ok := rep.CustomMetrics["wire_claim_to_ready_ms"]
	if !ok || wc.Count != 10 || wc.Min != 620 || wc.Max != 620 {
		t.Errorf("wire_claim_to_ready_ms = %+v ok=%v, want count=10 min=620 max=620", wc, ok)
	}

	// Absent directory/files returns nil, nil cleanly.
	empty, err := LoadClientMetricsSummaries(t.TempDir())
	if err != nil || empty != nil {
		t.Errorf("LoadClientMetricsSummaries(empty) = (%v, %v), want (nil, nil)", empty, err)
	}
}

// TestAC28LoadMetadataAndConflictErrors verifies AC-28.3: rejects merged+worker
// coexistence, duplicate worker_id, mismatched run_id (across files and against
// report.RunID), unknown schema_version, and unknown JSON fields.
func TestAC28LoadMetadataAndConflictErrors(t *testing.T) {
	makeSummary := func(schemaVer, runID, workerID string) []byte {
		sk := &DDSketch{}
		sk.Add(0.5, 5)
		s := ClientMetricsSummary{
			SchemaVersion: schemaVer,
			RunID:         runID,
			WorkerID:      workerID,
			Ops: map[string]ClientOpSummary{
				"exec": {Count: 5, OK: 5, SumS: 2.5, MinS: f64ptr(0.5), MaxS: f64ptr(0.5), Sketch: sk},
			},
		}
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	// 1. Coexistence of metrics-summary.json and metrics-summary-*.json.
	d1 := t.TempDir()
	_ = os.WriteFile(filepath.Join(d1, "metrics-summary.json"), makeSummary("v1", "r1", ""), 0o644)
	_ = os.WriteFile(filepath.Join(d1, "metrics-summary-w0.json"), makeSummary("v1", "r1", "w0"), 0o644)
	if _, err := LoadClientMetricsSummaries(d1); err == nil || !strings.Contains(err.Error(), "coexists") {
		t.Errorf("expected coexistence error, got %v", err)
	}

	// 2. Duplicate worker_id across root and metrics_summaries/.
	d2 := t.TempDir()
	_ = os.WriteFile(filepath.Join(d2, "metrics-summary-py0.json"), makeSummary("v1", "r1", "py0"), 0o644)
	_ = os.MkdirAll(filepath.Join(d2, "metrics_summaries"), 0o755)
	_ = os.WriteFile(filepath.Join(d2, "metrics_summaries", "py0.json"), makeSummary("v1", "r1", "py0"), 0o644)
	if _, err := LoadClientMetricsSummaries(d2); err == nil || !strings.Contains(err.Error(), "duplicate worker_id") {
		t.Errorf("expected duplicate worker_id error, got %v", err)
	}

	// 3. Mismatched run_id across worker files.
	d3 := t.TempDir()
	_ = os.WriteFile(filepath.Join(d3, "metrics-summary-w0.json"), makeSummary("v1", "run-a", "w0"), 0o644)
	_ = os.WriteFile(filepath.Join(d3, "metrics-summary-w1.json"), makeSummary("v1", "run-b", "w1"), 0o644)
	if _, err := LoadClientMetricsSummaries(d3); err == nil || !strings.Contains(err.Error(), "mismatched run_id") {
		t.Errorf("expected mismatched run_id error, got %v", err)
	}

	// 4. Mismatched run_id against Report.RunID.
	d4 := t.TempDir()
	_ = os.WriteFile(filepath.Join(d4, "metrics-summary.json"), makeSummary("v1", "run-a", "w0"), 0o644)
	loaded, err := LoadClientMetricsSummaries(d4)
	if err != nil {
		t.Fatalf("unexpected load error: %v", err)
	}
	rep := &Report{RunID: "run-c"}
	if err := rep.ApplyClientMetricsSummary(loaded); err == nil || !strings.Contains(err.Error(), "does not match report run_id") {
		t.Errorf("expected report run_id mismatch error, got %v", err)
	}

	// 5. Unknown schema_version.
	d5 := t.TempDir()
	_ = os.WriteFile(filepath.Join(d5, "metrics-summary.json"), makeSummary("v99", "r1", "w0"), 0o644)
	if _, err := LoadClientMetricsSummaries(d5); err == nil || !strings.Contains(err.Error(), "schema_version") {
		t.Errorf("expected schema_version error, got %v", err)
	}

	// 6. Unknown JSON field rejected by strict decoder.
	d6 := t.TempDir()
	_ = os.WriteFile(filepath.Join(d6, "metrics-summary.json"), []byte(`{"schema_version":"v1","unexpected_field":123}`), 0o644)
	if _, err := LoadClientMetricsSummaries(d6); err == nil {
		t.Error("expected strict JSON decode error for unknown field")
	}
}

// TestAC28LoadDirectoryEdgeCasesAndIOErrors verifies AC-28.3: literal brackets
// in destDir (run[1], run[bad), skipping matching subdirectories, ELOOP, and
// unreadable metrics_summaries/.
func TestAC28LoadDirectoryEdgeCasesAndIOErrors(t *testing.T) {
	sk := &DDSketch{}
	sk.Add(0.4, 3)
	raw, err := json.Marshal(ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "r-bracket",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 3, OK: 3, SumS: 1.2, MinS: f64ptr(0.4), MaxS: f64ptr(0.4), Sketch: sk},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Paths containing glob metacharacters [ and unclosed [.
	for _, dirName := range []string{"run[1]", "run[bad"} {
		d := filepath.Join(t.TempDir(), dirName)
		if err := os.MkdirAll(filepath.Join(d, "metrics_summaries"), 0o755); err != nil {
			t.Fatal(err)
		}
		// Matching subdirectories must be skipped cleanly.
		if err := os.MkdirAll(filepath.Join(d, "metrics-summary-subdir.json"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(d, "metrics_summaries", "nested.json"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "metrics_summaries", "w0.json"), raw, 0o644); err != nil {
			t.Fatal(err)
		}
		loaded, err := LoadClientMetricsSummaries(d)
		if err != nil {
			t.Fatalf("LoadClientMetricsSummaries(%q) failed: %v", dirName, err)
		}
		if loaded == nil || loaded.Ops["exec"].Count != 3 {
			t.Fatalf("LoadClientMetricsSummaries(%q) = %+v, want exec count=3", dirName, loaded)
		}
	}

	// ELOOP on metrics-summary.json must return an error.
	dLoop := t.TempDir()
	loopPath := filepath.Join(dLoop, "metrics-summary.json")
	if err := os.Symlink(loopPath, loopPath); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadClientMetricsSummaries(dLoop); err == nil {
		t.Error("expected ELOOP error for self-referential symlink metrics-summary.json")
	}

	// Unreadable metrics_summaries/ must return an error (skip when running as root).
	if os.Geteuid() != 0 {
		dPerm := t.TempDir()
		sub := filepath.Join(dPerm, "metrics_summaries")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(sub, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(sub, 0o755) })
		if _, err := LoadClientMetricsSummaries(dPerm); err == nil {
			t.Error("expected permission error for unreadable metrics_summaries/")
		}
	}
}

// TestAC28PartialSketchesAndPromCountGuard verifies AC-28.4 and AC-28.5:
// partial sketches (missing sketch on one worker or subphase, or count mismatch)
// never skew quantiles, and a lower-count client summary never overwrites a
// larger Prometheus stat.
func TestAC28PartialSketchesAndPromCountGuard(t *testing.T) {
	// 1. Worker 0: 10 fast ops with sketch; Worker 1: 1000 slow ops without sketch.
	fast := &DDSketch{}
	fast.Add(0.10, 10)
	w0 := &ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "r-partial",
		WorkerID:      "w0",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 10, OK: 10, SumS: 1.0, MinS: f64ptr(0.10), MaxS: f64ptr(0.10), Sketch: fast},
		},
	}
	w1 := &ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "r-partial",
		WorkerID:      "w1",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 1000, OK: 1000, SumS: 5000.0, MinS: f64ptr(5.0), MaxS: f64ptr(5.0), Sketch: nil},
		},
	}
	merged, err := MergeClientMetricsSummaries(w0, w1)
	if err != nil {
		t.Fatalf("MergeClientMetricsSummaries: %v", err)
	}
	if merged.Ops["exec"].Count != 1010 {
		t.Fatalf("merged count = %d, want 1010", merged.Ops["exec"].Count)
	}
	if merged.Ops["exec"].Sketch != nil || merged.Ops["exec"].P95S != nil {
		t.Fatalf("expected nil sketch/quantiles on partial merge, got %+v", merged.Ops["exec"])
	}

	// 2. Partial subphases: cold_create has sketch, warm_pool lacks sketch -> skipped.
	coldSk := &DDSketch{}
	coldSk.Add(0.5, 10)
	partialSub := &ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "r-partial",
		Subphases: map[string]ClientSubphaseSummary{
			"ttfi:cold_create": {Phase: "ttfi", Source: "cold_create", Count: 10, OK: 10, SumS: 5.0, MinS: f64ptr(0.5), MaxS: f64ptr(0.5), Sketch: coldSk},
			"ttfi:warm_pool":   {Phase: "ttfi", Source: "warm_pool", Count: 10, OK: 10, SumS: 1.0, MinS: f64ptr(0.1), MaxS: f64ptr(0.1), Sketch: nil},
		},
	}
	if _, _, ok, present, err := partialSub.subphaseStat("ttfi", ""); err != nil || ok || !present {
		t.Errorf("expected subphaseStat to skip incomplete subphase (ok=false, present=true, err=nil), got ok=%v present=%v err=%v", ok, present, err)
	}

	// 3. Surviving single worker (25 ops, 0 failed) must not overwrite a 100-op, 10-failed prom stat.
	smallSk := &DDSketch{}
	smallSk.Add(0.2, 25)
	swSk := &DDSketch{}
	swSk.Add(0.05, 25)
	partialWorker := &ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "r-partial",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 25, OK: 25, Error: 0, SumS: 5.0, MinS: f64ptr(0.2), MaxS: f64ptr(0.2), Sketch: smallSk},
		},
		Subphases: map[string]ClientSubphaseSummary{
			"slot_wait:cold_create": {Phase: "slot_wait", Source: "cold_create", Count: 25, OK: 25, SumS: 1.25, MinS: f64ptr(0.05), MaxS: f64ptr(0.05), Sketch: swSk},
		},
	}
	rep := &Report{
		RunID: "r-partial",
		Stats: []Stat{
			{Event: EventPhase, Name: "agent_exec", Source: "prom", Count: 100, Failed: 10, P50MS: 400, P95MS: 900, MaxMS: 1200},
		},
		CustomMetrics: map[string]schema.MetricSummary{
			"sdk_slot_wait_ms": {Count: 100, P50: 150, P95: 300, P99: 400, Max: 500, Unit: "ms"},
		},
	}
	if err := rep.ApplyClientMetricsSummary(partialWorker); err != nil {
		t.Fatalf("ApplyClientMetricsSummary: %v", err)
	}
	st, ok := rep.StatFor(EventPhase, "agent_exec")
	if !ok || st.Source != "prom" || st.Count != 100 || st.Failed != 10 {
		t.Errorf("prom stat was overwritten by smaller worker summary: %+v", st)
	}
	if cm := rep.CustomMetrics["sdk_slot_wait_ms"]; cm.Count != 100 || cm.P50 != 150 {
		t.Errorf("CustomMetrics sdk_slot_wait_ms was overwritten by smaller worker summary: %+v", cm)
	}
}

// TestAC28SubphaseNormalizationParity verifies AC-28.4: Go subphase key
// resolution matches Python when Phase or Source is omitted independently.
func TestAC28SubphaseNormalizationParity(t *testing.T) {
	sk1 := &DDSketch{}
	sk1.Add(0.6, 5)
	sk2 := &DDSketch{}
	sk2.Add(0.2, 5)
	s := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Subphases: map[string]ClientSubphaseSummary{
			"ttfi:cold_create": {Phase: "ttfi", Source: "", Count: 5, OK: 5, SumS: 3.0, MinS: f64ptr(0.6), MaxS: f64ptr(0.6), Sketch: sk1},
			"ttfi:ignored_src": {Phase: "", Source: "warm_pool", Count: 5, OK: 5, SumS: 1.0, MinS: f64ptr(0.2), MaxS: f64ptr(0.2), Sketch: sk2},
		},
	}
	merged, err := MergeClientMetricsSummaries(s)
	if err != nil {
		t.Fatalf("MergeClientMetricsSummaries: %v", err)
	}
	if _, ok := merged.Subphases["ttfi:cold_create"]; !ok {
		t.Errorf("expected key ttfi:cold_create, got keys %v", merged.Subphases)
	}
	if _, ok := merged.Subphases["ttfi:warm_pool"]; !ok {
		t.Errorf("expected key ttfi:warm_pool, got keys %v", merged.Subphases)
	}
	if _, bad := merged.Subphases["ttfi:direct"]; bad {
		t.Errorf("unexpected ttfi:direct key in %v", merged.Subphases)
	}
	// subphaseStat must also resolve key when Phase is empty on unmerged summaries.
	st, _, ok, _, err := s.subphaseStat("ttfi", "")
	if err != nil || !ok || st.Count != 10 {
		t.Errorf("subphaseStat(ttfi) = (%+v, ok=%v, err=%v), want count=10", st, ok, err)
	}
}

// TestAC28SuspendCheckpointMBSAndPreservedSlotWaitHeadline verifies AC-28.5:
// upgrading EventSuspend recomputes CheckpointMBS (and populates SizeMBP50 from
// HardwareCost when suspend came only from the sketch), and refreshing Headline
// preserves event-only SDKSlotWait* when sdk_slot_wait_ms is absent.
func TestAC28SuspendCheckpointMBSAndPreservedSlotWaitHeadline(t *testing.T) {
	// 1. Existing EventSuspend p50=1000ms, SizeMBP50=500, CheckpointMBS=500 -> upgraded to p50=500ms => CheckpointMBS=1000.
	sk := &DDSketch{}
	for i := 0; i < 20; i++ {
		sk.Add(0.5, 1)
	}
	summary := &ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "r-susp",
		Ops: map[string]ClientOpSummary{
			"suspend": {Count: 20, OK: 20, SumS: 10.0, MinS: f64ptr(0.5), MaxS: f64ptr(0.5), Sketch: sk},
		},
	}
	rep := &Report{
		RunID: "r-susp",
		Stats: []Stat{
			{Event: EventSuspend, Source: "prom", Count: 20, P50MS: 1000, P95MS: 1200, MaxMS: 1500, SizeMBP50: 500, SizeMBP95: 600, SizeMBMax: 700, CheckpointMBS: 500},
		},
		Headline: &HeadlineBaseline{
			SDKSlotWaitP50MS: 42,
			SDKSlotWaitP95MS: 80,
			SDKSlotWaitP99MS: 99,
		},
	}
	if err := rep.ApplyClientMetricsSummary(summary); err != nil {
		t.Fatalf("ApplyClientMetricsSummary: %v", err)
	}
	susp, ok := rep.StatFor(EventSuspend, "")
	if !ok {
		t.Fatal("missing suspend stat")
	}
	if math.Abs(susp.CheckpointMBS-1000) > 15 {
		t.Errorf("CheckpointMBS = %.2f, want ~1000 MB/s (not stale 500)", susp.CheckpointMBS)
	}
	if rep.Headline == nil || rep.Headline.CheckpointMBS != susp.CheckpointMBS {
		t.Errorf("Headline.CheckpointMBS = %v, want %.2f", rep.Headline, susp.CheckpointMBS)
	}
	if rep.Headline.SDKSlotWaitP50MS != 42 || rep.Headline.SDKSlotWaitP95MS != 80 || rep.Headline.SDKSlotWaitP99MS != 99 {
		t.Errorf("event-only SDKSlotWait* cleared: got (%.1f, %.1f, %.1f), want (42, 80, 99)",
			rep.Headline.SDKSlotWaitP50MS, rep.Headline.SDKSlotWaitP95MS, rep.Headline.SDKSlotWaitP99MS)
	}

	// 2. EventSuspend coming only from sketch picks up SandboxPodWSSP50MiB from HardwareCost.
	rep2 := &Report{
		RunID: "r-susp",
		HardwareCost: &HardwareCostSummary{
			SandboxPodWSSP50MiB: 256,
			SandboxPodWSSMaxMiB: 320,
		},
	}
	if err := rep2.ApplyClientMetricsSummary(summary); err != nil {
		t.Fatalf("ApplyClientMetricsSummary(rep2): %v", err)
	}
	susp2, ok := rep2.StatFor(EventSuspend, "")
	if !ok || susp2.SizeMBP50 != 256 || math.Abs(susp2.CheckpointMBS-512) > 10 {
		t.Errorf("sketch-only suspend = %+v, want SizeMBP50=256 CheckpointMBS~512", susp2)
	}

	// 3. Sketch-only EventSuspend after AttachClusterTelemetry uses wss.P95 (not Max),
	// and upgraded EventSuspend with P50MS == 0 clears stale CheckpointMBS.
	rep3 := &Report{RunID: "r-susp"}
	meas := &schema.Measurements{
		SchemaVersion: schema.SchemaVersion,
		RunID:         "r-susp",
		ServerSummary: map[string]schema.MetricSummary{
			"sandbox_pod_wss_mib": {Count: 10, P50: 256, P95: 280, Max: 1000},
		},
	}
	rep3.AttachClusterTelemetry(nil, meas)
	if err := rep3.ApplyClientMetricsSummary(summary); err != nil {
		t.Fatalf("ApplyClientMetricsSummary(rep3): %v", err)
	}
	susp3, ok := rep3.StatFor(EventSuspend, "")
	if !ok || susp3.SizeMBP50 != 256 || susp3.SizeMBP95 != 280 || susp3.SizeMBMax != 1000 {
		t.Errorf("sketch-only suspend after AttachClusterTelemetry = %+v, want SizeMBP50=256 P95=280 Max=1000", susp3)
	}

	zeroSk := &DDSketch{}
	zeroSk.Add(0, 10)
	zeroSusp := &ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         "r-susp",
		Ops: map[string]ClientOpSummary{
			"suspend": {Count: 10, OK: 10, SumS: 0, MinS: f64ptr(0), MaxS: f64ptr(0), Sketch: zeroSk},
		},
	}
	rep4 := &Report{
		RunID: "r-susp",
		Stats: []Stat{
			{Event: EventSuspend, Source: "prom", Count: 10, P50MS: 1000, SizeMBP50: 500, CheckpointMBS: 500},
		},
	}
	if err := rep4.ApplyClientMetricsSummary(zeroSusp); err != nil {
		t.Fatalf("ApplyClientMetricsSummary(rep4): %v", err)
	}
	if s4, ok := rep4.StatFor(EventSuspend, ""); !ok || s4.CheckpointMBS != 0 {
		t.Errorf("expected P50MS=0 EventSuspend to clear stale CheckpointMBS, got %+v", s4)
	}
}

// TestAC28MultiRunAndNumericGuardEdgeCases verifies AC-28.3, AC-28.4, and AC-28.5
// numeric overflow, reversed-bound, count=0, cross-source alpha mismatch,
// incomplete subphase fallback, write_file, and metrics_summaries/ coexistence guards.
func TestAC28MultiRunAndNumericGuardEdgeCases(t *testing.T) {
	// 1. DDSketch.Merge must validate source BEFORE mutating zero-value receiver,
	// and Add must guard total-count overflow.
	var dstZero DDSketch
	if err := dstZero.Merge(&DDSketch{Alpha: -1, MinValue: 1e-9}); err == nil {
		t.Fatal("expected Merge of invalid source into zero receiver to fail")
	}
	if dstZero.Alpha != 0 || dstZero.MinValue != 0 {
		t.Fatalf("zero receiver mutated on invalid Merge: %+v", dstZero)
	}
	sat := &DDSketch{Alpha: 0.01, MinValue: 1e-9, ZeroCount: math.MaxInt64}
	sat.Add(0.5, 1)
	if err := sat.Validate(); err != nil {
		t.Fatalf("Add broke total-count overflow invariant: %v", err)
	}

	// 2. Validate() rejects >=1.8e303, error > count, and min_s > max_s directly.
	badOverflow := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 1, OK: 1, SumS: 1, MaxS: f64ptr(1.8e303)},
		},
	}
	if err := badOverflow.Validate(); err == nil {
		t.Error("expected Validate to reject max_s=1.8e303 (round2 overflow)")
	}
	badErrCnt := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 1, OK: 0, Error: 5, SumS: 1, MaxS: f64ptr(1)},
		},
	}
	if err := badErrCnt.Validate(); err == nil {
		t.Error("expected Validate to reject error > count")
	}
	badRev := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops: map[string]ClientOpSummary{
			"exec": {Count: 1, OK: 1, SumS: 1, MinS: f64ptr(5), MaxS: f64ptr(1)},
		},
	}
	if err := badRev.Validate(); err == nil {
		t.Error("expected Validate to reject min_s > max_s directly")
	}

	// 3. Merge rejects SumS overflow (2x 1e303) and int count overflow (MaxInt + 1),
	// ignores count=0 min_s/max_s, clears partial min_s, and rejects non-nil sketch count mismatch.
	sBig1 := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 1, OK: 1, SumS: 1e303, MaxS: f64ptr(1)}},
	}
	sBig2 := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 1, OK: 1, SumS: 1e303, MaxS: f64ptr(1)}},
	}
	if _, err := MergeClientMetricsSummaries(sBig1, sBig2); err == nil {
		t.Error("expected Merge to reject SumS overflow (2x 1e303)")
	}
	sMaxInt := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           map[string]ClientOpSummary{"exec": {Count: math.MaxInt, OK: math.MaxInt, SumS: 1, MaxS: f64ptr(1)}},
	}
	sOne := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 1, OK: 1, SumS: 1, MaxS: f64ptr(1)}},
	}
	if _, err := MergeClientMetricsSummaries(sMaxInt, sOne); err == nil {
		t.Error("expected Merge to reject int count overflow")
	}

	sk5 := &DDSketch{}
	sk5.Add(0.5, 5)
	sZero := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 0, SumS: 0, MinS: f64ptr(0), MaxS: f64ptr(999)}},
	}
	sFive := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 5, OK: 5, SumS: 2.5, MinS: f64ptr(0.5), MaxS: f64ptr(0.5), Sketch: sk5}},
	}
	mZero, err := MergeClientMetricsSummaries(sZero, sFive)
	if err != nil {
		t.Fatalf("Merge(count=0 + count=5): %v", err)
	}
	if mZero.Ops["exec"].MaxS == nil || *mZero.Ops["exec"].MaxS != 0.5 || mZero.Ops["exec"].MinS == nil || *mZero.Ops["exec"].MinS != 0.5 {
		t.Fatalf("count=0 bounds polluted merge: %+v", mZero.Ops["exec"])
	}

	// Partial min_s clearing
	sNoMin := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 5, OK: 5, SumS: 2.5, MaxS: f64ptr(0.5), Sketch: sk5}},
	}
	mPartMin, err := MergeClientMetricsSummaries(sFive, sNoMin)
	if err != nil {
		t.Fatalf("Merge(partial min_s): %v", err)
	}
	if mPartMin.Ops["exec"].MinS != nil {
		t.Fatalf("expected nil MinS when one contributor omits min_s, got %v", *mPartMin.Ops["exec"].MinS)
	}

	// Non-nil sketch with count mismatch dropped
	skWrong := &DDSketch{}
	skWrong.Add(0.5, 3)
	sMismatch := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 5, OK: 5, SumS: 2.5, MinS: f64ptr(0.5), MaxS: f64ptr(0.5), Sketch: skWrong}},
	}
	mMis, err := MergeClientMetricsSummaries(sMismatch)
	if err != nil {
		t.Fatalf("Merge(sketch count mismatch): %v", err)
	}
	if mMis.Ops["exec"].Sketch != nil || mMis.Ops["exec"].P95S != nil {
		t.Fatalf("expected nil sketch/quantiles when sketch.Count() != count, got %+v", mMis.Ops["exec"])
	}

	// 4. Cross-source alpha mismatch in subphaseStat / combinedSubphaseAndOpStat returns error from ApplyClientMetricsSummary,
	// incomplete ttfi/grade subphases do NOT fall back to ops, and write_file is upgraded.
	skA := &DDSketch{Alpha: 0.01, MinValue: 1e-9}
	skA.Add(0.4, 2)
	skB := &DDSketch{Alpha: 0.02, MinValue: 1e-9}
	skB.Add(0.4, 2)
	alphaMis := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Subphases: map[string]ClientSubphaseSummary{
			"ttfi:cold_create": {Phase: "ttfi", Source: "cold_create", Count: 2, OK: 2, SumS: 0.8, MinS: f64ptr(0.4), MaxS: f64ptr(0.4), Sketch: skA},
			"ttfi:warm_pool":   {Phase: "ttfi", Source: "warm_pool", Count: 2, OK: 2, SumS: 0.8, MinS: f64ptr(0.4), MaxS: f64ptr(0.4), Sketch: skB},
		},
	}
	if err := (&Report{}).ApplyClientMetricsSummary(alphaMis); err == nil {
		t.Error("expected ApplyClientMetricsSummary to fail loudly on cross-source alpha mismatch")
	}
	// Order-independence: incomplete entry BEFORE two mismatched complete sketches must STILL fail loudly!
	wNil := &ClientMetricsSummary{
		SchemaVersion: "v1",
		WorkerID:      "w-nil",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: nil}},
	}
	wA := &ClientMetricsSummary{
		SchemaVersion: "v1",
		WorkerID:      "w-a",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: skA}},
	}
	wB := &ClientMetricsSummary{
		SchemaVersion: "v1",
		WorkerID:      "w-b",
		Ops:           map[string]ClientOpSummary{"exec": {Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: skB}},
	}
	if _, err := MergeClientMetricsSummaries(wNil, wA, wB); err == nil {
		t.Error("expected [nil, alpha=0.01, alpha=0.02] merge to fail loudly (order-independent)")
	}
	alphaMisAfterNil := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Subphases: map[string]ClientSubphaseSummary{
			"ttfi:a_nil":      {Phase: "ttfi", Source: "a_nil", Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: nil},
			"ttfi:b_a01":      {Phase: "ttfi", Source: "b_a01", Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: skA},
			"ttfi:c_a02":      {Phase: "ttfi", Source: "c_a02", Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: skB},
			"read_file:a_nil": {Phase: "read_file", Source: "a_nil", Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: nil},
			"read_file:b_a01": {Phase: "read_file", Source: "b_a01", Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: skA},
		},
		Ops: map[string]ClientOpSummary{
			"read_file": {Count: 2, OK: 2, SumS: 0.8, MaxS: f64ptr(0.4), Sketch: skB},
		},
	}
	if _, _, _, _, err := alphaMisAfterNil.subphaseStat("ttfi", ""); err == nil {
		t.Error("expected subphaseStat [nil, 0.01, 0.02] to fail loudly")
	}
	if _, _, _, err := alphaMisAfterNil.combinedSubphaseAndOpStat("read_file"); err == nil {
		t.Error("expected combinedSubphaseAndOpStat [nil, 0.01, 0.02] to fail loudly")
	}

	sk2 := &DDSketch{}
	sk2.Add(0.1, 2)
	incompNoFallback := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops: map[string]ClientOpSummary{
			"ttfi":       {Count: 2, OK: 2, SumS: 0.2, MinS: f64ptr(0.1), MaxS: f64ptr(0.1), Sketch: sk2},
			"grade":      {Count: 2, OK: 2, SumS: 0.2, MinS: f64ptr(0.1), MaxS: f64ptr(0.1), Sketch: sk2},
			"write_file": {Count: 2, OK: 2, SumS: 0.2, MinS: f64ptr(0.1), MaxS: f64ptr(0.1), Sketch: sk2},
		},
		Subphases: map[string]ClientSubphaseSummary{
			"ttfi:cold_create":  {Phase: "ttfi", Source: "cold_create", Count: 100, OK: 100, SumS: 50, MaxS: f64ptr(1), Sketch: nil},
			"grade:direct":      {Phase: "grade", Source: "direct", Count: 100, OK: 100, SumS: 50, MaxS: f64ptr(1), Sketch: nil},
			"write_file:direct": {Phase: "write_file", Source: "direct", Count: 2, OK: 2, SumS: 0.2, MinS: f64ptr(0.1), MaxS: f64ptr(0.1), Sketch: sk2},
		},
	}
	repNF := &Report{}
	if err := repNF.ApplyClientMetricsSummary(incompNoFallback); err != nil {
		t.Fatalf("ApplyClientMetricsSummary(incompNoFallback): %v", err)
	}
	if _, ok := repNF.StatFor(EventTTFI, ""); ok {
		t.Error("incomplete ttfi subphase must NOT fall back to ops[ttfi]")
	}
	if _, ok := repNF.StatFor(EventPhase, "grade"); ok {
		t.Error("incomplete grade subphase must NOT fall back to ops[grade]")
	}
	if wf, ok := repNF.StatFor(EventPhase, "write_file"); !ok || wf.Source != "client_sketch" || wf.Count != 4 {
		t.Errorf("expected combined write_file count=4 client_sketch, got %+v ok=%v", wf, ok)
	}

	// 5. metrics_summaries/metrics-summary.json coexisting with worker files must fail loudly.
	dirCo := t.TempDir()
	subCo := filepath.Join(dirCo, "metrics_summaries")
	if err := os.MkdirAll(subCo, 0o755); err != nil {
		t.Fatal(err)
	}
	rawOK, _ := json.Marshal(sFive)
	_ = os.WriteFile(filepath.Join(subCo, "metrics-summary.json"), rawOK, 0o644)
	_ = os.WriteFile(filepath.Join(subCo, "metrics-summary-w0.json"), rawOK, 0o644)
	if _, err := LoadClientMetricsSummaries(dirCo); err == nil {
		t.Error("expected metrics_summaries/metrics-summary.json + worker file coexistence error")
	}
}
