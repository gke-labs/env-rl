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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
)

// windowPromServer answers `up` with one sample and the ttfi bucket range
// query with points at the window's start and end; it records the window of
// every query_range call.
type windowPromServer struct {
	*httptest.Server
	mu     sync.Mutex
	starts []string
	ends   []string
}

func newWindowPromServer(t *testing.T) *windowPromServer {
	t.Helper()
	s := &windowPromServer{}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/query", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("query") == "up" {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"ate-env-api"},"value":[1700000000,"1"]}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
	})
	mux.HandleFunc("/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		s.mu.Lock()
		s.starts = append(s.starts, q.Get("start"))
		s.ends = append(s.ends, q.Get("end"))
		s.mu.Unlock()
		if q.Get("query") != "ate_env_client_ttfi_seconds_bucket" {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
			return
		}
		start, _ := strconv.ParseFloat(q.Get("start"), 64)
		end, _ := strconv.ParseFloat(q.Get("end"), 64)
		var res []string
		for _, b := range []struct {
			le          string
			first, last int
		}{{"0.5", 10, 13}, {"1", 12, 16}, {"+Inf", 12, 16}} {
			res = append(res, fmt.Sprintf(`{"metric":{"__name__":"ate_env_client_ttfi_seconds_bucket","le":%q,"status":"ok","source":"cold_create"},"values":[[%g,"%d"],[%g,"%d"]]}`, b.le, start, b.first, end, b.last))
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` + strings.Join(res, ",") + `]}}`))
	})
	s.Server = httptest.NewServer(mux)
	t.Cleanup(s.Close)
	return s
}

func (s *windowPromServer) window(t *testing.T) (string, string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.starts) == 0 {
		t.Fatal("bench measure issued no query_range")
	}
	for i := range s.starts {
		if s.starts[i] != s.starts[0] || s.ends[i] != s.ends[0] {
			t.Fatalf("query_range windows differ: starts=%v ends=%v", s.starts, s.ends)
		}
	}
	return s.starts[0], s.ends[0]
}

func writeRunWindow(t *testing.T, dir, start, end string) {
	t.Helper()
	if err := swebench.WriteRunWindow(filepath.Join(dir, "run_window.json"), schema.RunWindow{
		SchemaVersion: schema.SchemaVersion, RunID: "win", StartTS: start, EndTS: end,
	}); err != nil {
		t.Fatal(err)
	}
}

func unixParam(s string) string {
	return strconv.FormatInt(mustTime(s).Unix(), 10)
}

// AC-22: with -dest holding run_window.json, one bench measure reads the
// range queries over the run's window, and bench report takes the ttfi stat
// from Prometheus instead of the trace.
func TestMeasureWindowDefaultsFromRunWindowAndFeedsTheReport(t *testing.T) {
	prom := newWindowPromServer(t)
	dir := t.TempDir()
	writeRunWindow(t, dir, "2026-11-07T10:00:00Z", "2026-11-07T10:30:00Z")
	if err := os.MkdirAll(filepath.Join(dir, "events"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "events", "run.jsonl"), []byte(`{"ts":"2026-11-07T10:01:00Z","run":"win","task":0,"env":"e1","event":"ttfi","dur_ms":900,"ok":true}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	if code := execute([]string{"measure", "-run-id", "win", "-prom-url", prom.URL, "-dest", dir}, &out, &errBuf); code != 0 {
		t.Fatalf("bench measure failed (code=%d): %s", code, errBuf.String())
	}
	if start, end := prom.window(t); start != unixParam("2026-11-07T10:00:00Z") || end != unixParam("2026-11-07T10:30:00Z") {
		t.Fatalf("query_range window = [%s, %s], want run_window.json's", start, end)
	}

	if code := execute([]string{"report", "-dest", dir}, &out, &errBuf); code != 0 {
		t.Fatalf("bench report failed (code=%d): %s", code, errBuf.String())
	}
	raw, err := os.ReadFile(filepath.Join(dir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	var rep struct {
		Stats []swebench.Stat `json:"stats"`
	}
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatal(err)
	}
	for _, st := range rep.Stats {
		if st.Event == swebench.EventTTFI {
			// 16 - 12 observations in the window, not the trace's one.
			if st.Source != "prom" || st.Count != 4 {
				t.Fatalf("ttfi stat = %+v, want source prom with count 4", st)
			}
			return
		}
	}
	t.Fatalf("report has no ttfi stat: %+v", rep.Stats)
}

// AC-22: -window-start and -window-end override run_window.json.
func TestMeasureWindowFlagsOverrideRunWindow(t *testing.T) {
	prom := newWindowPromServer(t)
	dir := t.TempDir()
	writeRunWindow(t, dir, "2026-11-07T10:00:00Z", "2026-11-07T10:30:00Z")
	var out, errBuf bytes.Buffer
	if code := execute([]string{
		"measure", "-run-id", "win", "-prom-url", prom.URL, "-dest", dir,
		"-window-start", "2026-11-07T10:05:00Z", "-window-end", "2026-11-07T10:20:00Z",
	}, &out, &errBuf); code != 0 {
		t.Fatalf("bench measure failed (code=%d): %s", code, errBuf.String())
	}
	if start, end := prom.window(t); start != unixParam("2026-11-07T10:05:00Z") || end != unixParam("2026-11-07T10:20:00Z") {
		t.Fatalf("query_range window = [%s, %s], want the flags'", start, end)
	}
}

// AC-22: a window needs both ends and an end not before its start, and does
// not apply to the -interval sampler.
func TestMeasureWindowRejectsAnIncompleteWindow(t *testing.T) {
	prom := newWindowPromServer(t)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-window-start", "2026-11-07T10:05:00Z"}, "set both"},
		{[]string{"-window-start", "2026-11-07T10:05:00Z", "-window-end", "2026-11-07T10:00:00Z"}, "before start"},
		{[]string{"-window-start", "yesterday", "-window-end", "2026-11-07T10:00:00Z"}, "-window-start"},
		{[]string{"-interval", "1s", "-window-start", "2026-11-07T10:05:00Z", "-window-end", "2026-11-07T10:20:00Z"}, "do not apply with -interval"},
	} {
		var out, errBuf bytes.Buffer
		args := append([]string{"measure", "-prom-url", prom.URL, "-dest", t.TempDir()}, tc.args...)
		if code := execute(args, &out, &errBuf); code == 0 || !strings.Contains(errBuf.String(), tc.want) {
			t.Errorf("%v: code=%d stderr=%q, want an error naming %q", tc.args, code, errBuf.String(), tc.want)
		}
	}
	var out, errBuf bytes.Buffer
	if code := execute([]string{
		"measure", "-dest", t.TempDir(),
		"-window-start", "2026-11-07T10:05:00Z", "-window-end", "2026-11-07T10:20:00Z",
	}, &out, &errBuf); code == 0 || !strings.Contains(errBuf.String(), "require -prom-url") {
		t.Errorf("window without -prom-url: code=%d stderr=%q, want an error naming %q", code, errBuf.String(), "require -prom-url")
	}
}

// AC-22: without -prom-url, bench measure does not read <dest>/run_window.json,
// so a malformed file does not break a non-Prometheus invocation.
func TestMeasureWindowSkippedWithoutPromURL(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "run_window.json"), []byte("{not-json"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	if code := execute([]string{"measure", "-run-id", "win", "-dest", dir}, &out, &errBuf); code != 0 {
		t.Fatalf("non-Prometheus bench measure failed with malformed run_window.json (code=%d): %s", code, errBuf.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "measurements.json")); err != nil {
		t.Fatalf("missing measurements.json: %v", err)
	}
}
