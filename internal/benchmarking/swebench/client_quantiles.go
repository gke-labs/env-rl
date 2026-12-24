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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
)

const (
	defaultDDSketchAlpha    = 0.01
	defaultDDSketchMinValue = 1e-9
)

// DDSketch is the Go counterpart to ate_env_rl.telemetry.metrics.DDSketch:
// a mergeable logarithmic-bucket quantile digest with bounded relative error.
type DDSketch struct {
	Alpha     float64          `json:"alpha"`
	MinValue  float64          `json:"min_value"`
	ZeroCount int64            `json:"zero_count"`
	Bins      map[string]int64 `json:"bins"`
}

func (s *DDSketch) params() (alpha, minVal, gamma, logGamma float64) {
	alpha = s.Alpha
	if alpha <= 0 || alpha >= 1 || math.IsNaN(alpha) {
		alpha = defaultDDSketchAlpha
	}
	minVal = s.MinValue
	if minVal <= 0 || math.IsNaN(minVal) {
		minVal = defaultDDSketchMinValue
	}
	gamma = (1.0 + alpha) / (1.0 - alpha)
	logGamma = math.Log(gamma)
	return alpha, minVal, gamma, logGamma
}

// Count returns the total number of observations recorded in the sketch.
func (s *DDSketch) Count() int64 {
	if s == nil {
		return 0
	}
	total := s.ZeroCount
	for _, cnt := range s.Bins {
		if cnt > 0 {
			total += cnt
		}
	}
	return total
}

// Add inserts value (with count weight) into the sketch.
func (s *DDSketch) Add(value float64, weight int64) {
	if s == nil || weight <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	_, minVal, _, logGamma := s.params()
	if value < 0 {
		value = 0
	}
	if value <= minVal {
		s.ZeroCount += weight
		return
	}
	idx := int(math.Ceil(math.Log(value) / logGamma))
	if s.Bins == nil {
		s.Bins = make(map[string]int64)
	}
	key := strconv.Itoa(idx)
	s.Bins[key] += weight
}

// Merge folds another DDSketch into s. When alpha and min_value match, bins
// are summed directly; otherwise each bin's midpoint is re-binned into s.
func (s *DDSketch) Merge(other *DDSketch) {
	if s == nil || other == nil {
		return
	}
	sAlpha, sMin, _, _ := s.params()
	oAlpha, oMin, oGamma, _ := other.params()
	if s.Alpha == 0 {
		s.Alpha = sAlpha
	}
	if s.MinValue == 0 {
		s.MinValue = sMin
	}
	s.ZeroCount += other.ZeroCount
	if len(other.Bins) == 0 {
		return
	}
	sameParams := math.Abs(sAlpha-oAlpha) <= 1e-12 && math.Abs(sMin-oMin) <= 1e-18
	if sameParams {
		if s.Bins == nil {
			s.Bins = make(map[string]int64, len(other.Bins))
		}
		for k, cnt := range other.Bins {
			if cnt > 0 {
				s.Bins[k] += cnt
			}
		}
		return
	}
	for k, cnt := range other.Bins {
		if cnt <= 0 {
			continue
		}
		idx, err := strconv.Atoi(k)
		if err != nil {
			continue
		}
		val := 2.0 * math.Pow(oGamma, float64(idx)) / (oGamma + 1.0)
		s.Add(val, cnt)
	}
}

// Quantile estimates the q-th quantile (q in [0, 1]) in the sketch's native
// units (seconds), optionally clamped to [minVal, maxVal].
func (s *DDSketch) Quantile(q float64, minVal, maxVal *float64) (float64, bool) {
	total := s.Count()
	if total <= 0 {
		return 0, false
	}
	if q < 0 {
		q = 0
	} else if q > 1 {
		q = 1
	}
	_, _, gamma, _ := s.params()
	rank := q * float64(total-1)
	var est float64
	if rank < float64(s.ZeroCount) {
		est = 0
	} else {
		type bin struct {
			idx int
			cnt int64
		}
		bins := make([]bin, 0, len(s.Bins))
		for k, cnt := range s.Bins {
			if cnt <= 0 {
				continue
			}
			idx, err := strconv.Atoi(k)
			if err != nil {
				continue
			}
			bins = append(bins, bin{idx: idx, cnt: cnt})
		}
		sort.Slice(bins, func(i, j int) bool { return bins[i].idx < bins[j].idx })
		acc := float64(s.ZeroCount)
		for _, b := range bins {
			acc += float64(b.cnt)
			if acc > rank {
				est = 2.0 * math.Pow(gamma, float64(b.idx)) / (gamma + 1.0)
				break
			}
		}
	}
	if minVal != nil && est < *minVal {
		est = *minVal
	}
	if maxVal != nil && est > *maxVal {
		est = *maxVal
	}
	return est, true
}

// ClientOpSummary is one operation family entry in metrics-summary.json.
type ClientOpSummary struct {
	Count     int       `json:"count"`
	OK        int       `json:"ok"`
	Error     int       `json:"error"`
	Cancelled int       `json:"cancelled,omitempty"`
	SumS      float64   `json:"sum_s"`
	MaxS      float64   `json:"max_s"`
	MinS      *float64  `json:"min_s,omitempty"`
	P50S      *float64  `json:"p50_s,omitempty"`
	P90S      *float64  `json:"p90_s,omitempty"`
	P95S      *float64  `json:"p95_s,omitempty"`
	P99S      *float64  `json:"p99_s,omitempty"`
	Sketch    *DDSketch `json:"sketch,omitempty"`
}

// ClientSubphaseSummary is one (phase, source) entry in metrics-summary.json.
type ClientSubphaseSummary struct {
	Phase  string    `json:"phase"`
	Source string    `json:"source"`
	Count  int       `json:"count"`
	OK     int       `json:"ok"`
	Error  int       `json:"error"`
	SumS   float64   `json:"sum_s"`
	MaxS   float64   `json:"max_s"`
	MinS   *float64  `json:"min_s,omitempty"`
	P50S   *float64  `json:"p50_s,omitempty"`
	P90S   *float64  `json:"p90_s,omitempty"`
	P95S   *float64  `json:"p95_s,omitempty"`
	P99S   *float64  `json:"p99_s,omitempty"`
	Sketch *DDSketch `json:"sketch,omitempty"`
}

// ClientMetricsSummary is the JSON payload written by
// ate_env_rl.telemetry.metrics.write_metrics_summary (metrics-summary.json).
type ClientMetricsSummary struct {
	SchemaVersion string                           `json:"schema_version,omitempty"`
	RunID         string                           `json:"run_id,omitempty"`
	WorkerID      string                           `json:"worker_id,omitempty"`
	GeneratedAt   string                           `json:"generated_at,omitempty"`
	Ops           map[string]ClientOpSummary       `json:"ops,omitempty"`
	Subphases     map[string]ClientSubphaseSummary `json:"subphases,omitempty"`
}

// MergeClientMetricsSummaries merges multiple worker metrics-summary payloads
// into one combined summary by summing counts/sums, taking global min/max,
// and merging DDSketches per family.
func MergeClientMetricsSummaries(summaries ...*ClientMetricsSummary) *ClientMetricsSummary {
	merged := &ClientMetricsSummary{
		SchemaVersion: "v1",
		Ops:           make(map[string]ClientOpSummary),
		Subphases:     make(map[string]ClientSubphaseSummary),
	}
	for _, s := range summaries {
		if s == nil {
			continue
		}
		if merged.RunID == "" && s.RunID != "" {
			merged.RunID = s.RunID
		}
		for op, cur := range s.Ops {
			dst := merged.Ops[op]
			dst.Count += cur.Count
			dst.OK += cur.OK
			dst.Error += cur.Error
			dst.Cancelled += cur.Cancelled
			dst.SumS += cur.SumS
			if cur.MaxS > dst.MaxS {
				dst.MaxS = cur.MaxS
			}
			if cur.MinS != nil {
				v := *cur.MinS
				if dst.MinS == nil || v < *dst.MinS {
					dst.MinS = &v
				}
			}
			if cur.Sketch != nil {
				if dst.Sketch == nil {
					dst.Sketch = &DDSketch{Alpha: cur.Sketch.Alpha, MinValue: cur.Sketch.MinValue}
				}
				dst.Sketch.Merge(cur.Sketch)
			}
			merged.Ops[op] = dst
		}
		for key, cur := range s.Subphases {
			phase := cur.Phase
			src := cur.Source
			if phase == "" {
				if parts := strings.SplitN(key, ":", 2); len(parts) == 2 {
					phase, src = parts[0], parts[1]
				} else {
					phase = key
				}
			}
			if src == "" {
				src = "direct"
			}
			normKey := phase + ":" + src
			dst := merged.Subphases[normKey]
			dst.Phase = phase
			dst.Source = src
			dst.Count += cur.Count
			dst.OK += cur.OK
			dst.Error += cur.Error
			dst.SumS += cur.SumS
			if cur.MaxS > dst.MaxS {
				dst.MaxS = cur.MaxS
			}
			if cur.MinS != nil {
				v := *cur.MinS
				if dst.MinS == nil || v < *dst.MinS {
					dst.MinS = &v
				}
			}
			if cur.Sketch != nil {
				if dst.Sketch == nil {
					dst.Sketch = &DDSketch{Alpha: cur.Sketch.Alpha, MinValue: cur.Sketch.MinValue}
				}
				dst.Sketch.Merge(cur.Sketch)
			}
			merged.Subphases[normKey] = dst
		}
	}
	if len(merged.Ops) == 0 && len(merged.Subphases) == 0 {
		return nil
	}
	return merged
}

// LoadClientMetricsSummaries discovers and merges all client metrics-summary
// files under destDir: metrics-summary.json, metrics-summary-*.json, and
// metrics_summaries/*.json. Returns (nil, nil) when none exist.
func LoadClientMetricsSummaries(destDir string) (*ClientMetricsSummary, error) {
	if destDir == "" {
		return nil, nil
	}
	var paths []string
	seen := make(map[string]bool)
	add := func(p string) {
		if !seen[p] {
			seen[p] = true
			paths = append(paths, p)
		}
	}
	if info, err := os.Stat(filepath.Join(destDir, "metrics-summary.json")); err == nil && !info.IsDir() {
		add(filepath.Join(destDir, "metrics-summary.json"))
	}
	for _, pat := range []string{
		filepath.Join(destDir, "metrics-summary-*.json"),
		filepath.Join(destDir, "metrics_summaries", "*.json"),
	} {
		matches, err := filepath.Glob(pat)
		if err != nil {
			return nil, err
		}
		sort.Strings(matches)
		for _, m := range matches {
			add(m)
		}
	}
	if len(paths) == 0 {
		return nil, nil
	}
	summaries := make([]*ClientMetricsSummary, 0, len(paths))
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", p, err)
		}
		var s ClientMetricsSummary
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, fmt.Errorf("parsing %s: %w", p, err)
		}
		summaries = append(summaries, &s)
	}
	return MergeClientMetricsSummaries(summaries...), nil
}

func sketchStatFromAgg(count, failed int, sumS, maxS float64, minS *float64, sketch *DDSketch) (Stat, promHistogramDetail, bool) {
	if count <= 0 || sketch == nil || sketch.Count() <= 0 {
		return Stat{}, promHistogramDetail{}, false
	}
	maxVal := maxS
	p50, ok50 := sketch.Quantile(0.50, minS, &maxVal)
	p90, ok90 := sketch.Quantile(0.90, minS, &maxVal)
	p95, ok95 := sketch.Quantile(0.95, minS, &maxVal)
	p99, ok99 := sketch.Quantile(0.99, minS, &maxVal)
	if !ok50 || !ok90 || !ok95 || !ok99 {
		return Stat{}, promHistogramDetail{}, false
	}
	var detail promHistogramDetail
	detail.SumMS = round2(sumS * 1000.0)
	detail.P99MS = round2(p99 * 1000.0)
	if minS != nil {
		detail.MinMS = round2(*minS * 1000.0)
	}
	st := Stat{
		Source: "client_sketch",
		Count:  count,
		Failed: failed,
		P50MS:  round2(p50 * 1000.0),
		P90MS:  round2(p90 * 1000.0),
		P95MS:  round2(p95 * 1000.0),
		MaxMS:  round2(maxS * 1000.0),
	}
	return st, detail, true
}

func (s *ClientMetricsSummary) opStat(op string) (Stat, promHistogramDetail, bool) {
	if s == nil {
		return Stat{}, promHistogramDetail{}, false
	}
	cur, ok := s.Ops[op]
	if !ok {
		return Stat{}, promHistogramDetail{}, false
	}
	return sketchStatFromAgg(cur.Count, cur.Error, cur.SumS, cur.MaxS, cur.MinS, cur.Sketch)
}

func (s *ClientMetricsSummary) subphaseStat(phase, sourceFilter string) (Stat, promHistogramDetail, bool) {
	if s == nil {
		return Stat{}, promHistogramDetail{}, false
	}
	var count, failed int
	var sumS, maxS float64
	var minS *float64
	var merged *DDSketch
	for _, cur := range s.Subphases {
		if cur.Phase != phase {
			continue
		}
		if sourceFilter != "" && cur.Source != sourceFilter {
			continue
		}
		if cur.Count <= 0 || cur.Sketch == nil || cur.Sketch.Count() <= 0 {
			continue
		}
		count += cur.Count
		failed += cur.Error
		sumS += cur.SumS
		if cur.MaxS > maxS {
			maxS = cur.MaxS
		}
		if cur.MinS != nil {
			v := *cur.MinS
			if minS == nil || v < *minS {
				minS = &v
			}
		}
		if merged == nil {
			merged = &DDSketch{Alpha: cur.Sketch.Alpha, MinValue: cur.Sketch.MinValue}
		}
		merged.Merge(cur.Sketch)
	}
	return sketchStatFromAgg(count, failed, sumS, maxS, minS, merged)
}

// ApplyClientMetricsSummary upgrades report latency quantiles from
// bucket-interpolated Prometheus histograms to exact client-side DDSketch
// quantiles loaded from metrics-summary.json (issue #22). Families absent
// from summary keep their existing Prometheus or trace stats.
func (rep *Report) ApplyClientMetricsSummary(summary *ClientMetricsSummary) {
	if rep == nil || summary == nil {
		return
	}
	if rep.CustomMetrics == nil {
		rep.CustomMetrics = make(map[string]schema.MetricSummary)
	}

	if sw, d, ok := summary.subphaseStat("slot_wait", ""); ok {
		rep.CustomMetrics["sdk_slot_wait_ms"] = statToMetricSummaryMS(sw, d)
	}
	if wc, d, ok := summary.subphaseStat("wire_claim", ""); ok {
		rep.CustomMetrics["wire_claim_to_ready_ms"] = statToMetricSummaryMS(wc, d)
	}
	if rf, d, ok := summary.subphaseStat("ready_to_first_command", ""); ok {
		rep.CustomMetrics["ready_to_first_cmd_ms"] = statToMetricSummaryMS(rf, d)
	}

	if ttfi, _, ok := summary.subphaseStat("ttfi", ""); ok {
		ttfi.Event = EventTTFI
		rep.upsertStatPrimary(ttfi)
	} else if ttfi, _, ok := summary.opStat("ttfi"); ok {
		ttfi.Event = EventTTFI
		rep.upsertStatPrimary(ttfi)
	}
	if createSt, _, ok := summary.subphaseStat("wire_claim", "cold_create"); ok {
		createSt.Event = EventCreate
		rep.upsertStatPrimary(createSt)
	}
	if wakeSt, _, ok := summary.opStat("warm_claim"); ok {
		wakeSt.Event = EventWake
		rep.upsertStatPrimary(wakeSt)
	}
	if suspSt, _, ok := summary.opStat("suspend"); ok {
		suspSt.Event = EventSuspend
		rep.upsertStatPrimary(suspSt)
	}
	if delSt, _, ok := summary.opStat("release"); ok {
		delSt.Event = EventDelete
		rep.upsertStatPrimary(delSt)
	}
	if execSt, _, ok := summary.opStat("exec"); ok {
		execSt.Event = EventPhase
		execSt.Name = "agent_exec"
		rep.upsertStatPrimary(execSt)
	}
	if gradeSt, _, ok := summary.subphaseStat("grade", ""); ok {
		gradePhase := gradeSt
		gradePhase.Event = EventPhase
		gradePhase.Name = "grade"
		rep.upsertStatPrimary(gradePhase)
		gradeStep := gradeSt
		gradeStep.Event = EventStep
		gradeStep.Name = "grade"
		rep.upsertStatPrimary(gradeStep)
	} else if gradeSt, _, ok := summary.opStat("grade"); ok {
		gradePhase := gradeSt
		gradePhase.Event = EventPhase
		gradePhase.Name = "grade"
		rep.upsertStatPrimary(gradePhase)
		gradeStep := gradeSt
		gradeStep.Event = EventStep
		gradeStep.Name = "grade"
		rep.upsertStatPrimary(gradeStep)
	}
	if rfSt, _, ok := summary.subphaseStat("read_file", ""); ok {
		rfSt.Event = EventPhase
		rfSt.Name = "read_file"
		rep.upsertStatPrimary(rfSt)
	} else if rfSt, _, ok := summary.opStat("read_file"); ok {
		rfSt.Event = EventPhase
		rfSt.Name = "read_file"
		rep.upsertStatPrimary(rfSt)
	}
	if wfSt, _, ok := summary.subphaseStat("write_file", ""); ok {
		wfSt.Event = EventPhase
		wfSt.Name = "write_file"
		rep.upsertStatPrimary(wfSt)
	} else if wfSt, _, ok := summary.opStat("write_file"); ok {
		wfSt.Event = EventPhase
		wfSt.Name = "write_file"
		rep.upsertStatPrimary(wfSt)
	}

	rep.refreshHeadlineFromReport()
}
