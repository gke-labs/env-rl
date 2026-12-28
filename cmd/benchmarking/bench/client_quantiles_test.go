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
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
)

// TestAC28ReportPrefersClientMetricsSummaryQuantilesOverBuckets verifies AC-28.3
// and AC-28.5: bench report upgrades bucket-interpolated Prometheus stats using
// an authentic Python write_metrics_summary JSON fixture with bimodal/skewed
// latencies, populates Stat.P99MS and Headline p50/p95/p99, and writes non-zero
// p99 into report.md.
func TestAC28ReportPrefersClientMetricsSummaryQuantilesOverBuckets(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "events"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Seed a bucketed Prometheus snapshot where all 10 ttfi observations lie in (0.5, 1.0].
	// Linear bucket interpolation estimates p50 = 750 ms; the Python DDSketch fixture
	// holds 6 observations at 0.52s and 4 at 0.96s (plus 100 exec observations with p99=4.5s).
	meas := schema.Measurements{
		SchemaVersion: schema.SchemaVersion,
		RunID:         "exact-q",
		CollectedAt:   time.Date(2026, 11, 5, 16, 0, 0, 0, time.UTC),
	}
	raw, _ := json.MarshalIndent(meas, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "measurements.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 11, 5, 16, 0, 10, 0, time.UTC)
	snapshotWith(t, dir, t0, map[string]float64{"0.5": 0, "1": 0, "+Inf": 0})
	snapshotWith(t, dir, t0.Add(30*time.Second), map[string]float64{"0.5": 0, "1": 10, "+Inf": 10})

	// Authentic JSON produced by ate_env_rl.telemetry.metrics.write_metrics_summary.
	pythonFixture := `{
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
      "sum_s": 76.67999999999998
    }
  },
  "run_id": "exact-q",
  "schema_version": "v1",
  "subphases": {
    "ttfi:cold_create": {
      "count": 10,
      "error": 0,
      "max_s": 0.96,
      "min_s": 0.52,
      "ok": 10,
      "p50_s": 0.522008362837193,
      "p90_s": 0.9511802764434862,
      "p95_s": 0.9511802764434862,
      "p99_s": 0.9511802764434862,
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
    }
  },
  "worker_id": "py-w0"
}
`
	if err := os.WriteFile(filepath.Join(dir, "metrics-summary-py-w0.json"), []byte(pythonFixture), 0o644); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	if code := execute([]string{"report", "-dest", dir}, &out, &errBuf); code != 0 {
		t.Fatalf("bench report failed (code=%d): %s", code, errBuf.String())
	}
	rep, err := swebench.LoadOrSummarizeReport(filepath.Join(dir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	st, ok := rep.StatFor(swebench.EventTTFI, "")
	if !ok {
		t.Fatal("missing ttfi stat in report.json")
	}
	if st.Source != "client_sketch" || st.Count != 10 {
		t.Fatalf("ttfi stat = %+v, want source=client_sketch count=10", st)
	}
	if math.Abs(st.P50MS-520) > 6 {
		t.Errorf("ttfi P50MS = %.2f, want ~520 (not 750 bucket interpolation)", st.P50MS)
	}
	if math.Abs(st.P95MS-960) > 10 || math.Abs(st.P99MS-960) > 10 {
		t.Errorf("ttfi P95/P99 = (%.2f, %.2f), want ~960", st.P95MS, st.P99MS)
	}
	if st.MaxMS != 960 {
		t.Errorf("ttfi MaxMS = %.2f, want 960", st.MaxMS)
	}

	execSt, ok := rep.StatFor(swebench.EventPhase, "agent_exec")
	if !ok || execSt.Source != "client_sketch" || math.Abs(execSt.P99MS-4500) > 50 {
		t.Fatalf("agent_exec stat = %+v ok=%v, want client_sketch P99MS~4500", execSt, ok)
	}
	if rep.Headline == nil {
		t.Fatal("missing Headline in report.json")
	}
	if math.Abs(rep.Headline.TTFIP50MS-st.P50MS) > 0.01 ||
		math.Abs(rep.Headline.TTFIP95MS-st.P95MS) > 0.01 ||
		math.Abs(rep.Headline.TTFIP99MS-st.P99MS) > 0.01 {
		t.Errorf("Headline TTFI = (%.2f, %.2f, %.2f), want (%.2f, %.2f, %.2f)",
			rep.Headline.TTFIP50MS, rep.Headline.TTFIP95MS, rep.Headline.TTFIP99MS,
			st.P50MS, st.P95MS, st.P99MS)
	}
	if math.Abs(rep.Headline.ExecP50MS-execSt.P50MS) > 0.01 ||
		math.Abs(rep.Headline.ExecP95MS-execSt.P95MS) > 0.01 ||
		math.Abs(rep.Headline.ExecP99MS-execSt.P99MS) > 0.01 {
		t.Errorf("Headline Exec = (%.2f, %.2f, %.2f), want (%.2f, %.2f, %.2f)",
			rep.Headline.ExecP50MS, rep.Headline.ExecP95MS, rep.Headline.ExecP99MS,
			execSt.P50MS, execSt.P95MS, execSt.P99MS)
	}

	mdBytes, err := os.ReadFile(filepath.Join(dir, "report.md"))
	if err != nil {
		t.Fatalf("reading report.md: %v", err)
	}
	if !strings.Contains(string(mdBytes), "4500.0") {
		t.Errorf("expected report.md to include 4500.0 ms exec p99, got:\n%s", string(mdBytes))
	}
}

// TestAC28BenchRunAppliesClientMetricsSummaries verifies AC-28.5: bench run
// loads and applies metrics-summary*.json into report.json and report.md so
// bench run and bench report stay consistent.
func TestAC28BenchRunAppliesClientMetricsSummaries(t *testing.T) {
	outDir := t.TempDir()
	runID := "run-ac28"

	// Place a worker summary in outDir (as a trainer process writes during a run).
	sk := &swebench.DDSketch{}
	for i := 0; i < 60; i++ {
		sk.Add(0.52, 1)
	}
	for i := 0; i < 38; i++ {
		sk.Add(0.96, 1)
	}
	for i := 0; i < 2; i++ {
		sk.Add(4.50, 1)
	}
	minS, maxS := 0.52, 4.50
	summary := swebench.ClientMetricsSummary{
		SchemaVersion: "v1",
		RunID:         runID,
		WorkerID:      "worker-0",
		Ops: map[string]swebench.ClientOpSummary{
			"exec": {Count: 100, OK: 100, SumS: 76.68, MinS: &minS, MaxS: &maxS, Sketch: sk},
		},
	}
	b, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "metrics-summary-worker-0.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}

	scen := &schema.Scenario{
		SchemaVersion: schema.SchemaVersion,
		Name:          "ac28-run-test",
		Footing:       "cold",
		Seed:          1,
		SUT: schema.SUTSpec{
			Backend: "substrate",
			Access:  "ate-env-api",
			Substrate: &schema.SubstrateSUTSpec{
				Atespace:     "ate-env",
				BaseTemplate: "default-template",
			},
		},
		Jobs: []schema.JobSpec{
			{
				Name:        "sim",
				Mode:        schema.JobModeClosedLoop,
				Steps:       1,
				BatchSize:   1,
				Concurrency: 1,
				StepPauseMS: 1,
				ParkPolicy:  schema.ParkDelete,
				Instances:   1,
			},
		},
	}

	rep, err := executeScenarioRun(context.Background(), scen, nil, "", runID, "test-cluster", outDir)
	if err != nil {
		t.Fatalf("executeScenarioRun: %v", err)
	}
	execSt, ok := rep.StatFor(swebench.EventPhase, "agent_exec")
	if !ok || execSt.Source != "client_sketch" || execSt.Count != 100 {
		t.Fatalf("bench run report agent_exec = %+v ok=%v, want client_sketch count=100", execSt, ok)
	}
	if math.Abs(execSt.P99MS-4500) > 50 {
		t.Errorf("bench run report agent_exec P99MS = %.2f, want ~4500", execSt.P99MS)
	}
	// Verify persisted report.json matches.
	persisted, err := swebench.LoadOrSummarizeReport(filepath.Join(outDir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	pExec, ok := persisted.StatFor(swebench.EventPhase, "agent_exec")
	if !ok || pExec.Source != "client_sketch" || math.Abs(pExec.P99MS-4500) > 50 {
		t.Fatalf("persisted report.json agent_exec = %+v ok=%v, want client_sketch P99MS~4500", pExec, ok)
	}
	mdBytes, err := os.ReadFile(filepath.Join(outDir, "report.md"))
	if err != nil {
		t.Fatalf("reading bench run report.md: %v", err)
	}
	if !strings.Contains(string(mdBytes), "4500.0") {
		t.Errorf("expected bench run report.md to include 4500.0 ms exec p99, got:\n%s", string(mdBytes))
	}
}

func TestAC28BenchReportRejectsMeasurementsVsClientSummaryRunMismatch(t *testing.T) {
	// Valid measurements.json (no unknown fields) with run_id=run-a:
	// (1) Matching metrics-summary run_id=run-a MUST succeed (code == 0).
	// (2) Mismatched metrics-summary run_id=run-b MUST fail with explicit run_id mismatch error.
	measJSON := `{"schema_version":"v1","run_id":"run-a","collected_at":"2026-12-26T00:01:00Z","start_ts":"2026-12-26T00:00:00Z","end_ts":"2026-12-26T00:01:00Z"}`
	var sk swebench.DDSketch
	sk.Add(2.0, 1)

	makeDir := func(sumRunID string) string {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "events"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "measurements.json"), []byte(measJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		sumBytes, err := json.Marshal(map[string]any{
			"schema_version": "v1",
			"run_id":         sumRunID,
			"worker_id":      "w0",
			"ops": map[string]any{
				"exec": map[string]any{
					"count":  1,
					"ok":     1,
					"sum_s":  2.0,
					"min_s":  2.0,
					"max_s":  2.0,
					"sketch": &sk,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "metrics-summary-w0.json"), sumBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	okDir := makeDir("run-a")
	var outOK, errOK bytes.Buffer
	if code := execute([]string{"report", "-dest", okDir}, &outOK, &errOK); code != 0 {
		t.Fatalf("expected matching run-a fixture to pass, got code=%d stderr=%s", code, errOK.String())
	}
	repBytes, err := os.ReadFile(filepath.Join(okDir, "report.json"))
	if err != nil {
		t.Fatalf("reading report.json: %v", err)
	}
	var rep swebench.Report
	if err := json.Unmarshal(repBytes, &rep); err != nil {
		t.Fatalf("decoding report.json: %v", err)
	}
	if rep.RunID != "" {
		t.Errorf("expected empty-events bench report to keep rep.RunID == \"\", got %q", rep.RunID)
	}

	var outBad, errBad bytes.Buffer
	if code := execute([]string{"report", "-dest", makeDir("run-b")}, &outBad, &errBad); code == 0 {
		t.Fatalf("expected bench report to reject measurements.run_id=run-a vs metrics-summary.run_id=run-b, got code=0")
	}
	if !strings.Contains(errBad.String(), "run_id") {
		t.Fatalf("expected run_id mismatch error, got stderr=%q", errBad.String())
	}
}

func TestAC28BenchReportRunIDEdgeCases(t *testing.T) {
	var sk swebench.DDSketch
	sk.Add(1.5, 1)
	makeSummary := func(runID string) []byte {
		b, err := json.Marshal(map[string]any{
			"schema_version": "v1",
			"run_id":         runID,
			"worker_id":      "w0",
			"ops": map[string]any{
				"exec": map[string]any{
					"count":  1,
					"ok":     1,
					"sum_s":  1.5,
					"min_s":  1.5,
					"max_s":  1.5,
					"sketch": &sk,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	// (i) Task-only event files with run_ids a and b + a-only summary must be rejected.
	t.Run("task_only_multi_run_rejected", func(t *testing.T) {
		dir := t.TempDir()
		evDir := filepath.Join(dir, "events")
		if err := os.MkdirAll(evDir, 0o755); err != nil {
			t.Fatal(err)
		}
		evA := `{"event":"task","run":"run-a","instance":"inst-1","ok":true,"dur_ms":100}` + "\n"
		evB := `{"event":"task","run":"run-b","instance":"inst-2","ok":true,"dur_ms":100}` + "\n"
		if err := os.WriteFile(filepath.Join(evDir, "a.jsonl"), []byte(evA), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(evDir, "b.jsonl"), []byte(evB), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "metrics-summary-w0.json"), makeSummary("run-a"), 0o644); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		if code := execute([]string{"report", "-dest", dir}, &out, &errBuf); code == 0 {
			t.Fatalf("expected multi-run task-only events + run-a summary to be rejected, got code=0")
		}
		if !strings.Contains(errBuf.String(), "multi-run") {
			t.Fatalf("expected multi-run error, got stderr=%q", errBuf.String())
		}
	})

	// (ii) Two EventRun rows both carrying run-a + run-a summary must be accepted.
	t.Run("duplicate_same_run_events_accepted", func(t *testing.T) {
		dir := t.TempDir()
		evDir := filepath.Join(dir, "events")
		if err := os.MkdirAll(evDir, 0o755); err != nil {
			t.Fatal(err)
		}
		ev := `{"event":"run","run":"run-a","ok":true,"dur_ms":100}` + "\n" +
			`{"event":"run","run":"run-a","ok":true,"dur_ms":120}` + "\n"
		if err := os.WriteFile(filepath.Join(evDir, "a.jsonl"), []byte(ev), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "metrics-summary-w0.json"), makeSummary("run-a"), 0o644); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		if code := execute([]string{"report", "-dest", dir}, &out, &errBuf); code != 0 {
			t.Fatalf("expected duplicate same-run EventRun rows to be accepted, got code=%d stderr=%s", code, errBuf.String())
		}
	})

	// (iii) events=run-a + measurements=run-b + anonymous summary (run_id="") must be rejected.
	t.Run("events_vs_measurements_mismatch_with_anonymous_summary_rejected", func(t *testing.T) {
		dir := t.TempDir()
		evDir := filepath.Join(dir, "events")
		if err := os.MkdirAll(evDir, 0o755); err != nil {
			t.Fatal(err)
		}
		ev := `{"event":"task","run":"run-a","instance":"inst-1","ok":true,"dur_ms":100}` + "\n"
		if err := os.WriteFile(filepath.Join(evDir, "a.jsonl"), []byte(ev), 0o644); err != nil {
			t.Fatal(err)
		}
		measJSON := `{"schema_version":"v1","run_id":"run-b","collected_at":"2026-12-26T00:01:00Z","start_ts":"2026-12-26T00:00:00Z","end_ts":"2026-12-26T00:01:00Z"}`
		if err := os.WriteFile(filepath.Join(dir, "measurements.json"), []byte(measJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "metrics-summary-w0.json"), makeSummary(""), 0o644); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		if code := execute([]string{"report", "-dest", dir}, &out, &errBuf); code == 0 {
			t.Fatalf("expected events=run-a vs measurements=run-b with anonymous summary to be rejected, got code=0")
		}
		if !strings.Contains(errBuf.String(), "run_id") {
			t.Fatalf("expected run_id mismatch error, got stderr=%q", errBuf.String())
		}
	})
}

func TestAC28BenchRunIDEdgeCases(t *testing.T) {
	var sk swebench.DDSketch
	sk.Add(1.2, 1)
	writeSummary := func(dir, sumRunID string) {
		b, err := json.Marshal(map[string]any{
			"schema_version": "v1",
			"run_id":         sumRunID,
			"worker_id":      "w0",
			"ops": map[string]any{
				"exec": map[string]any{
					"count":  1,
					"ok":     1,
					"sum_s":  1.2,
					"min_s":  1.2,
					"max_s":  1.2,
					"sketch": &sk,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "metrics-summary-w0.json"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	baseScen := func() *schema.Scenario {
		return &schema.Scenario{
			SchemaVersion: schema.SchemaVersion,
			Name:          "ac28-run-id-edge",
			Footing:       "cold",
			Seed:          1,
			SUT: schema.SUTSpec{
				Backend: "substrate",
				Access:  "ate-env-api",
				Substrate: &schema.SubstrateSUTSpec{
					Atespace:     "ate-env",
					BaseTemplate: "default-template",
				},
			},
			Jobs: []schema.JobSpec{
				{
					Name:        "sim",
					Mode:        schema.JobModeClosedLoop,
					Steps:       1,
					BatchSize:   1,
					Concurrency: 1,
					StepPauseMS: 1,
					ParkPolicy:  schema.ParkDelete,
					Instances:   1,
				},
			},
		}
	}

	// (i) Existing measurements.json with different run_id must be rejected by bench run.
	t.Run("measurements_run_id_mismatch_rejected", func(t *testing.T) {
		outDir := t.TempDir()
		measJSON := `{"schema_version":"v1","run_id":"other-meas","collected_at":"2026-12-26T00:01:00Z","start_ts":"2026-12-26T00:00:00Z","end_ts":"2026-12-26T00:01:00Z","custom_metrics":{"x":{"count":1,"p50":1}}}`
		if err := os.WriteFile(filepath.Join(outDir, "measurements.json"), []byte(measJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		writeSummary(outDir, "run-real")
		if _, err := executeScenarioRun(context.Background(), baseScen(), nil, "", "run-real", "test-cluster", outDir); err == nil || !strings.Contains(err.Error(), "run_id") {
			t.Fatalf("expected bench run to reject measurements run_id mismatch, got err=%v", err)
		}
		if got, err := os.ReadFile(filepath.Join(outDir, "measurements.json")); err != nil || string(got) != measJSON {
			t.Fatalf("expected pre-job mismatch to preserve measurements.json bytes, got %q (err=%v)", string(got), err)
		}
	})

	// (ii) Zero-event real job (Mode=JobModeReal, TrainerCommand=["true"] writes 0 events so rep.RunID == "")
	// with mismatched summary run_id must be rejected by bench run.
	t.Run("zero_event_job_summary_mismatch_rejected", func(t *testing.T) {
		outDir := t.TempDir()
		writeSummary(outDir, "wrong-run")
		scen := baseScen()
		scen.Jobs[0].Mode = schema.JobModeReal
		scen.Jobs[0].TrainerCommand = []string{"true"}
		if _, err := executeScenarioRun(context.Background(), scen, nil, "", "run-real", "test-cluster", outDir); err == nil || !strings.Contains(err.Error(), "run_id") {
			t.Fatalf("expected zero-event bench run to reject summary run_id mismatch, got err=%v", err)
		}
	})

	// (iii) Metadata-only measurements.json with mismatched run_id and zero-event real job + anonymous summary must BOTH be rejected.
	t.Run("metadata_only_measurements_and_anonymous_summary_mismatch_rejected", func(t *testing.T) {
		outDir := t.TempDir()
		measJSON := `{"schema_version":"v1","run_id":"other-meas","collected_at":"2026-12-26T00:01:00Z","start_ts":"2026-12-26T00:00:00Z","end_ts":"2026-12-26T00:01:00Z"}`
		if err := os.WriteFile(filepath.Join(outDir, "measurements.json"), []byte(measJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		writeSummary(outDir, "")
		scen := baseScen()
		scen.Jobs[0].Mode = schema.JobModeReal
		scen.Jobs[0].TrainerCommand = []string{"true"}
		if _, err := executeScenarioRun(context.Background(), scen, nil, "", "run-real", "test-cluster", outDir); err == nil || !strings.Contains(err.Error(), "run_id") {
			t.Fatalf("expected metadata-only measurements.json mismatch to be rejected before overwrite, got err=%v", err)
		}
		if got, err := os.ReadFile(filepath.Join(outDir, "measurements.json")); err != nil || string(got) != measJSON {
			t.Fatalf("expected metadata-only pre-job mismatch to preserve measurements.json bytes, got %q (err=%v)", string(got), err)
		}
	})

	// (iv) Default bench spinup (-run-id rlb) measurements.json followed by default bench run (-run-id bench-run)
	// WITHOUT any client summary must succeed and preserve spin-up metrics.
	t.Run("default_rlb_spinup_then_bench_run_without_summary_succeeds", func(t *testing.T) {
		outDir := t.TempDir()
		spinupMeas := `{"schema_version":"v1","run_id":"rlb","collected_at":"2026-12-26T00:01:00Z","start_ts":"2026-12-26T00:00:00Z","end_ts":"2026-12-26T00:01:00Z","custom_metrics":{"spinup_ms":{"count":1,"p50":4200}}}`
		if err := os.WriteFile(filepath.Join(outDir, "measurements.json"), []byte(spinupMeas), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := executeScenarioRun(context.Background(), baseScen(), nil, "", "bench-run", "test-cluster", outDir); err != nil {
			t.Fatalf("expected default rlb spinup -> bench-run without summary to succeed, got err=%v", err)
		}
		rawMeas, err := os.ReadFile(filepath.Join(outDir, "measurements.json"))
		if err != nil {
			t.Fatalf("reading measurements.json: %v", err)
		}
		gotMeas, err := schema.DecodeJSONStrict[schema.Measurements](bytes.NewReader(rawMeas))
		if err != nil {
			t.Fatalf("decoding measurements.json: %v", err)
		}
		if gotMeas.RunID != "rlb" || gotMeas.CustomMetrics["spinup_ms"].P50 != 4200 {
			t.Fatalf("expected measurements.json to preserve run_id=rlb and spinup_ms p50=4200, got run_id=%q custom=%+v", gotMeas.RunID, gotMeas.CustomMetrics)
		}
	})

	// (v) Default rlb spin-up measurements.json followed by bench run where the job itself writes
	// a client summary must reject the measurements vs run_id mismatch cleanly.
	t.Run("default_rlb_spinup_then_bench_run_with_post_job_summary_rejected", func(t *testing.T) {
		outDir := t.TempDir()
		spinupMeas := `{"schema_version":"v1","run_id":"rlb","collected_at":"2026-12-26T00:01:00Z","start_ts":"2026-12-26T00:00:00Z","end_ts":"2026-12-26T00:01:00Z"}`
		if err := os.WriteFile(filepath.Join(outDir, "measurements.json"), []byte(spinupMeas), 0o644); err != nil {
			t.Fatal(err)
		}
		// Real job writes a client summary during execution (no pre-existing summary).
		sumPath := filepath.Join(outDir, "metrics-summary-w0.json")
		var sk swebench.DDSketch
		sk.Add(1.0, 1)
		sumBytes, err := json.Marshal(map[string]any{
			"schema_version": "v1",
			"run_id":         "bench-run",
			"worker_id":      "w0",
			"ops": map[string]any{
				"exec": map[string]any{
					"count": 1, "ok": 1, "sum_s": 1.0, "min_s": 1.0, "max_s": 1.0, "sketch": &sk,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		srcPath := filepath.Join(t.TempDir(), "post_summary.json")
		if err := os.WriteFile(srcPath, sumBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		scen := baseScen()
		scen.Jobs[0].Mode = schema.JobModeReal
		scen.Jobs[0].TrainerCommand = []string{"cp", srcPath, sumPath}
		if _, err := executeScenarioRun(context.Background(), scen, nil, "", "bench-run", "test-cluster", outDir); err == nil || !strings.Contains(err.Error(), "run_id") {
			t.Fatalf("expected post-job summary with mismatched spin-up measurements.json to fail with run_id error, got err=%v", err)
		}
		if got, err := os.ReadFile(filepath.Join(outDir, "measurements.json")); err != nil || string(got) != spinupMeas {
			t.Fatalf("expected post-job mismatch to preserve original measurements.json bytes, got %q (err=%v)", string(got), err)
		}
	})
}
