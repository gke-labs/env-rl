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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
)

func TestReportPrefersClientMetricsSummaryQuantilesOverBuckets(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "events"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Seed a bucketed Prometheus snapshot where all 10 ttfi observations lie in (0.5, 1.0].
	// Linear bucket interpolation estimates p50 = 750 ms; the client DDSketch knows all
	// 10 were actually 540 ms.
	meas := schema.Measurements{SchemaVersion: schema.SchemaVersion, RunID: "exact-q", CollectedAt: time.Date(2026, 11, 5, 16, 0, 0, 0, time.UTC)}
	raw, _ := json.MarshalIndent(meas, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "measurements.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 11, 5, 16, 0, 10, 0, time.UTC)
	snapshotWith(t, dir, t0, map[string]float64{"0.5": 0, "1": 0, "+Inf": 0})
	snapshotWith(t, dir, t0.Add(30*time.Second), map[string]float64{"0.5": 0, "1": 10, "+Inf": 10})

	// Write two worker metrics-summary files (5 observations each at 0.54s).
	for _, w := range []string{"w0", "w1"} {
		sk := &swebench.DDSketch{}
		for i := 0; i < 5; i++ {
			sk.Add(0.54, 1)
		}
		minS := 0.54
		summary := swebench.ClientMetricsSummary{
			SchemaVersion: "v1",
			RunID:         "exact-q",
			WorkerID:      w,
			Subphases: map[string]swebench.ClientSubphaseSummary{
				"ttfi:cold_create": {
					Phase:  "ttfi",
					Source: "cold_create",
					Count:  5,
					OK:     5,
					SumS:   5 * 0.54,
					MinS:   &minS,
					MaxS:   0.54,
					Sketch: sk,
				},
			},
		}
		b, err := json.Marshal(summary)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "metrics-summary-"+w+".json"), b, 0o644); err != nil {
			t.Fatal(err)
		}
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
	if math.Abs(st.P50MS-540) > 6 {
		t.Errorf("ttfi P50MS = %.2f, want ~540 (not 750 bucket interpolation)", st.P50MS)
	}
	if st.MaxMS != 540 {
		t.Errorf("ttfi MaxMS = %.2f, want 540", st.MaxMS)
	}
}
