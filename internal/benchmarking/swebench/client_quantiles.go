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
	"errors"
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
	defaultDDSketchAlpha         = 0.01
	defaultDDSketchMinValue      = 1e-9
	clientMetricsSummarySchemaV1 = "v1"
)

var maxLogFloat64 = math.Log(math.MaxFloat64)

// DDSketch is the Go counterpart to ate_env_rl.telemetry.metrics.DDSketch:
// a mergeable logarithmic-bucket quantile digest giving approximate quantiles
// within relative error Alpha, with bin count bounded per latency range.
type DDSketch struct {
	Alpha     float64          `json:"alpha"`
	MinValue  float64          `json:"min_value"`
	ZeroCount int64            `json:"zero_count"`
	Bins      map[string]int64 `json:"bins"`
}

func relClose(a, b float64) bool {
	diff := math.Abs(a - b)
	scale := math.Max(math.Abs(a), math.Abs(b))
	return diff <= 1e-12*scale
}

func validateSketchParams(alpha, minVal float64) (gamma, logGamma, logScale float64, err error) {
	if math.IsNaN(alpha) || math.IsInf(alpha, 0) || alpha <= 0 || alpha >= 1 {
		return 0, 0, 0, fmt.Errorf("ddsketch alpha must be finite and in (0, 1), got %v", alpha)
	}
	if math.IsNaN(minVal) || math.IsInf(minVal, 0) || minVal <= 0 {
		return 0, 0, 0, fmt.Errorf("ddsketch min_value must be finite and > 0, got %v", minVal)
	}
	gamma = (1.0 + alpha) / (1.0 - alpha)
	if math.IsNaN(gamma) || math.IsInf(gamma, 0) {
		return 0, 0, 0, fmt.Errorf("ddsketch alpha produces non-finite gamma: %v", alpha)
	}
	logGamma = math.Log(gamma)
	if math.IsNaN(logGamma) || math.IsInf(logGamma, 0) || logGamma <= 0 {
		return 0, 0, 0, fmt.Errorf("ddsketch alpha too small to form distinct buckets: %v", alpha)
	}
	logScale = math.Log(2.0 / (gamma + 1.0))
	return gamma, logGamma, logScale, nil
}

func sketchBinValue(idx int, logGamma, logScale float64) float64 {
	logVal := float64(idx)*logGamma + logScale
	if logVal >= maxLogFloat64 {
		return math.MaxFloat64
	}
	if logVal < -745.0 {
		return 0
	}
	v := math.Exp(logVal)
	if math.IsInf(v, 0) {
		return math.MaxFloat64
	}
	return v
}

// Validate checks that s has valid parameters, integer bin keys, and
// non-negative counts that do not overflow int64.
func (s *DDSketch) Validate() error {
	if s == nil {
		return nil
	}
	if _, _, _, err := validateSketchParams(s.Alpha, s.MinValue); err != nil {
		return err
	}
	if s.ZeroCount < 0 {
		return fmt.Errorf("ddsketch zero_count must be >= 0, got %d", s.ZeroCount)
	}
	total := s.ZeroCount
	for k, cnt := range s.Bins {
		if _, err := strconv.Atoi(k); err != nil {
			return fmt.Errorf("ddsketch invalid bin key %q: %w", k, err)
		}
		if cnt < 0 {
			return fmt.Errorf("ddsketch negative bin count for key %q: %d", k, cnt)
		}
		if cnt > math.MaxInt64-total {
			return fmt.Errorf("ddsketch total count overflows int64")
		}
		total += cnt
	}
	return nil
}

// Count returns the total number of observations recorded in valid bins of the
// sketch, saturating at math.MaxInt64 on overflow.
func (s *DDSketch) Count() int64 {
	if s == nil || s.ZeroCount < 0 {
		return 0
	}
	total := s.ZeroCount
	for k, cnt := range s.Bins {
		if cnt <= 0 {
			continue
		}
		if _, err := strconv.Atoi(k); err != nil {
			continue
		}
		if cnt > math.MaxInt64-total {
			return math.MaxInt64
		}
		total += cnt
	}
	return total
}

// Add inserts value (with count weight) into the sketch. Zero-valued Alpha and
// MinValue are initialized to the defaults before insertion so marshaled JSON
// is always valid for both Go and Python decoders.
func (s *DDSketch) Add(value float64, weight int64) {
	if s == nil || weight <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	if s.Alpha == 0 {
		s.Alpha = defaultDDSketchAlpha
	}
	if s.MinValue == 0 {
		s.MinValue = defaultDDSketchMinValue
	}
	_, logGamma, _, err := validateSketchParams(s.Alpha, s.MinValue)
	if err != nil {
		return
	}
	if value < 0 {
		value = 0
	}
	if value <= s.MinValue {
		if weight <= math.MaxInt64-s.ZeroCount {
			s.ZeroCount += weight
		}
		return
	}
	rawIdx := math.Ceil(math.Log(value) / logGamma)
	if math.IsNaN(rawIdx) || math.IsInf(rawIdx, 0) || rawIdx < float64(math.MinInt/2) || rawIdx > float64(math.MaxInt/2) {
		return
	}
	idx := int(rawIdx)
	if s.Bins == nil {
		s.Bins = make(map[string]int64)
	}
	key := strconv.Itoa(idx)
	if weight <= math.MaxInt64-s.Bins[key] {
		s.Bins[key] += weight
	}
}

// Merge folds another DDSketch into s by bin-wise count addition. Both sketches
// must have matching (alpha, min_value) parameters; mismatched parameters
// return an error rather than silently degrading the relative error bound.
func (s *DDSketch) Merge(other *DDSketch) error {
	if s == nil || other == nil {
		return nil
	}
	if s.Alpha == 0 && s.MinValue == 0 && s.ZeroCount == 0 && len(s.Bins) == 0 {
		if other.Alpha != 0 {
			s.Alpha = other.Alpha
		} else {
			s.Alpha = defaultDDSketchAlpha
		}
		if other.MinValue != 0 {
			s.MinValue = other.MinValue
		} else {
			s.MinValue = defaultDDSketchMinValue
		}
	}
	if err := s.Validate(); err != nil {
		return fmt.Errorf("destination sketch invalid: %w", err)
	}
	if err := other.Validate(); err != nil {
		return fmt.Errorf("source sketch invalid: %w", err)
	}
	if !relClose(s.Alpha, other.Alpha) || !relClose(s.MinValue, other.MinValue) {
		return fmt.Errorf(
			"cannot merge DDSketches with different parameters: (alpha=%g, min_value=%g) vs (alpha=%g, min_value=%g)",
			s.Alpha, s.MinValue, other.Alpha, other.MinValue,
		)
	}
	sTotal := s.Count()
	oTotal := other.Count()
	if oTotal > math.MaxInt64-sTotal {
		return fmt.Errorf("merged ddsketch count overflows int64")
	}
	s.ZeroCount += other.ZeroCount
	if len(other.Bins) == 0 {
		return nil
	}
	if s.Bins == nil {
		s.Bins = make(map[string]int64, len(other.Bins))
	}
	for k, cnt := range other.Bins {
		if cnt <= 0 {
			continue
		}
		idx, err := strconv.Atoi(k)
		if err != nil {
			return fmt.Errorf("ddsketch invalid bin key %q: %w", k, err)
		}
		canon := strconv.Itoa(idx)
		s.Bins[canon] += cnt
	}
	return nil
}

// Quantile estimates the q-th quantile (q in [0, 1]) in the sketch's native
// units (seconds), optionally clamped to [minVal, maxVal]. Returns (0, false)
// when the sketch is empty or invalid, or when q is NaN.
func (s *DDSketch) Quantile(q float64, minVal, maxVal *float64) (float64, bool) {
	if s == nil || math.IsNaN(q) {
		return 0, false
	}
	if err := s.Validate(); err != nil {
		return 0, false
	}
	_, logGamma, logScale, err := validateSketchParams(s.Alpha, s.MinValue)
	if err != nil {
		return 0, false
	}
	type bin struct {
		idx int
		cnt int64
	}
	collapsed := make(map[int]int64, len(s.Bins))
	total := s.ZeroCount
	for k, cnt := range s.Bins {
		if cnt <= 0 {
			continue
		}
		idx, err := strconv.Atoi(k)
		if err != nil {
			return 0, false
		}
		if cnt > math.MaxInt64-total {
			return 0, false
		}
		collapsed[idx] += cnt
		total += cnt
	}
	if total <= 0 {
		return 0, false
	}
	bins := make([]bin, 0, len(collapsed))
	for idx, cnt := range collapsed {
		bins = append(bins, bin{idx: idx, cnt: cnt})
	}
	sort.Slice(bins, func(i, j int) bool { return bins[i].idx < bins[j].idx })

	var est float64
	switch {
	case q <= 0:
		if s.ZeroCount > 0 || len(bins) == 0 {
			est = 0
		} else {
			est = sketchBinValue(bins[0].idx, logGamma, logScale)
		}
	case q >= 1:
		if len(bins) > 0 {
			est = sketchBinValue(bins[len(bins)-1].idx, logGamma, logScale)
		} else {
			est = 0
		}
	default:
		rank := q * float64(total-1)
		if rank < float64(s.ZeroCount) || len(bins) == 0 {
			est = 0
		} else {
			acc := s.ZeroCount
			est = sketchBinValue(bins[len(bins)-1].idx, logGamma, logScale)
			for _, b := range bins {
				acc += b.cnt
				if float64(acc) > rank {
					est = sketchBinValue(b.idx, logGamma, logScale)
					break
				}
			}
		}
	}
	if minVal != nil && !math.IsNaN(*minVal) && !math.IsInf(*minVal, 0) && est < *minVal {
		est = *minVal
	}
	if maxVal != nil && !math.IsNaN(*maxVal) && !math.IsInf(*maxVal, 0) && est > *maxVal {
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
	MaxS      *float64  `json:"max_s,omitempty"`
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
	MaxS   *float64  `json:"max_s,omitempty"`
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

func validateSecondsPtr(label string, v *float64) error {
	if v == nil {
		return nil
	}
	if math.IsNaN(*v) || math.IsInf(*v, 0) || *v < 0 {
		return fmt.Errorf("%s must be finite and >= 0, got %v", label, *v)
	}
	if math.IsInf(*v*1000.0, 0) {
		return fmt.Errorf("%s*1000 overflows float64: %v", label, *v)
	}
	return nil
}

func validateSummaryNumericFields(
	prefix string,
	count, okCnt, errCnt, cancelCnt int,
	sumS float64,
	minS, maxS, p50S, p90S, p95S, p99S *float64,
	sketch *DDSketch,
) error {
	if count < 0 || okCnt < 0 || errCnt < 0 || cancelCnt < 0 {
		return fmt.Errorf("%s has negative count", prefix)
	}
	if math.IsNaN(sumS) || math.IsInf(sumS, 0) || sumS < 0 || math.IsInf(sumS*1000.0, 0) {
		return fmt.Errorf("%s.sum_s must be finite and >= 0 (with sum_s*1000 finite), got %v", prefix, sumS)
	}
	if count > 0 && maxS == nil {
		return fmt.Errorf("%s.max_s is required when count > 0", prefix)
	}
	for _, pair := range []struct {
		name string
		val  *float64
	}{
		{"min_s", minS},
		{"max_s", maxS},
		{"p50_s", p50S},
		{"p90_s", p90S},
		{"p95_s", p95S},
		{"p99_s", p99S},
	} {
		if err := validateSecondsPtr(prefix+"."+pair.name, pair.val); err != nil {
			return err
		}
	}
	if sketch != nil {
		if err := sketch.Validate(); err != nil {
			return fmt.Errorf("%s.sketch: %w", prefix, err)
		}
	}
	return nil
}

// Validate checks schema_version, numeric bounds, and embedded sketches.
func (s *ClientMetricsSummary) Validate() error {
	if s == nil {
		return nil
	}
	if s.SchemaVersion != clientMetricsSummarySchemaV1 {
		return fmt.Errorf("unsupported client metrics summary schema_version %q (want %q)", s.SchemaVersion, clientMetricsSummarySchemaV1)
	}
	for op, cur := range s.Ops {
		if err := validateSummaryNumericFields(
			"ops."+op,
			cur.Count, cur.OK, cur.Error, cur.Cancelled,
			cur.SumS, cur.MinS, cur.MaxS, cur.P50S, cur.P90S, cur.P95S, cur.P99S, cur.Sketch,
		); err != nil {
			return err
		}
	}
	for key, cur := range s.Subphases {
		if err := validateSummaryNumericFields(
			"subphases."+key,
			cur.Count, cur.OK, cur.Error, 0,
			cur.SumS, cur.MinS, cur.MaxS, cur.P50S, cur.P90S, cur.P95S, cur.P99S, cur.Sketch,
		); err != nil {
			return err
		}
	}
	return nil
}

func normalizeSubphaseKey(key, phase, src string) (string, string) {
	keyPhase, keySrc, hasColon := strings.Cut(key, ":")
	if phase == "" {
		phase = keyPhase
	}
	if src == "" {
		if hasColon && keySrc != "" {
			src = keySrc
		} else {
			src = "direct"
		}
	}
	return phase, src
}

func populateSummaryQuantiles(count int, minS, maxS *float64, sketch *DDSketch) (p50, p90, p95, p99 *float64) {
	if count <= 0 || sketch == nil || sketch.Count() != int64(count) {
		return nil, nil, nil, nil
	}
	q50, ok50 := sketch.Quantile(0.50, minS, maxS)
	q90, ok90 := sketch.Quantile(0.90, minS, maxS)
	q95, ok95 := sketch.Quantile(0.95, minS, maxS)
	q99, ok99 := sketch.Quantile(0.99, minS, maxS)
	if !ok50 || !ok90 || !ok95 || !ok99 {
		return nil, nil, nil, nil
	}
	return &q50, &q90, &q95, &q99
}

// MergeClientMetricsSummaries merges multiple worker metrics-summary payloads
// into one combined summary by summing counts/sums, taking global min/max,
// merging DDSketches per family, and populating merged P50S..P99S.
//
// It validates every summary, rejects duplicate non-empty worker_id or
// mismatched non-empty run_id, and drops the merged sketch for any family
// where a contributing worker with count > 0 lacks a complete sketch.
func MergeClientMetricsSummaries(summaries ...*ClientMetricsSummary) (*ClientMetricsSummary, error) {
	merged := &ClientMetricsSummary{
		SchemaVersion: clientMetricsSummarySchemaV1,
		Ops:           make(map[string]ClientOpSummary),
		Subphases:     make(map[string]ClientSubphaseSummary),
	}
	seenWorkers := make(map[string]bool)
	opIncomplete := make(map[string]bool)
	subIncomplete := make(map[string]bool)
	opMissingMin := make(map[string]bool)
	subMissingMin := make(map[string]bool)

	for _, s := range summaries {
		if s == nil {
			continue
		}
		if err := s.Validate(); err != nil {
			return nil, err
		}
		if s.WorkerID != "" {
			if seenWorkers[s.WorkerID] {
				return nil, fmt.Errorf("duplicate worker_id %q in client metrics summaries", s.WorkerID)
			}
			seenWorkers[s.WorkerID] = true
		}
		if s.RunID != "" {
			if merged.RunID == "" {
				merged.RunID = s.RunID
			} else if merged.RunID != s.RunID {
				return nil, fmt.Errorf("mismatched run_id in client metrics summaries: %q vs %q", merged.RunID, s.RunID)
			}
		}

		opKeys := make([]string, 0, len(s.Ops))
		for op := range s.Ops {
			opKeys = append(opKeys, op)
		}
		sort.Strings(opKeys)
		for _, op := range opKeys {
			cur := s.Ops[op]
			dst := merged.Ops[op]
			dst.Count += cur.Count
			dst.OK += cur.OK
			dst.Error += cur.Error
			dst.Cancelled += cur.Cancelled
			dst.SumS += cur.SumS
			if cur.MinS != nil && cur.MaxS != nil && *cur.MinS > *cur.MaxS {
				return nil, fmt.Errorf("op %q has reversed bounds: min_s=%g > max_s=%g", op, *cur.MinS, *cur.MaxS)
			}
			if cur.MaxS != nil {
				v := *cur.MaxS
				if dst.MaxS == nil || v > *dst.MaxS {
					dst.MaxS = &v
				}
			}
			if cur.MinS != nil {
				if !opMissingMin[op] {
					v := *cur.MinS
					if dst.MinS == nil || v < *dst.MinS {
						dst.MinS = &v
					}
				}
			} else if cur.Count > 0 {
				opMissingMin[op] = true
				dst.MinS = nil
			}
			if cur.Count > 0 && !opIncomplete[op] {
				if cur.Sketch == nil || cur.Sketch.Count() != int64(cur.Count) {
					opIncomplete[op] = true
					dst.Sketch = nil
				} else {
					if dst.Sketch == nil {
						dst.Sketch = &DDSketch{Alpha: cur.Sketch.Alpha, MinValue: cur.Sketch.MinValue}
					}
					if err := dst.Sketch.Merge(cur.Sketch); err != nil {
						return nil, fmt.Errorf("merging op %q sketch: %w", op, err)
					}
				}
			}
			merged.Ops[op] = dst
		}

		subKeys := make([]string, 0, len(s.Subphases))
		for k := range s.Subphases {
			subKeys = append(subKeys, k)
		}
		sort.Strings(subKeys)
		for _, key := range subKeys {
			cur := s.Subphases[key]
			phase, src := normalizeSubphaseKey(key, cur.Phase, cur.Source)
			normKey := phase + ":" + src
			dst := merged.Subphases[normKey]
			dst.Phase = phase
			dst.Source = src
			dst.Count += cur.Count
			dst.OK += cur.OK
			dst.Error += cur.Error
			dst.SumS += cur.SumS
			if cur.MinS != nil && cur.MaxS != nil && *cur.MinS > *cur.MaxS {
				return nil, fmt.Errorf("subphase %q has reversed bounds: min_s=%g > max_s=%g", normKey, *cur.MinS, *cur.MaxS)
			}
			if cur.MaxS != nil {
				v := *cur.MaxS
				if dst.MaxS == nil || v > *dst.MaxS {
					dst.MaxS = &v
				}
			}
			if cur.MinS != nil {
				if !subMissingMin[normKey] {
					v := *cur.MinS
					if dst.MinS == nil || v < *dst.MinS {
						dst.MinS = &v
					}
				}
			} else if cur.Count > 0 {
				subMissingMin[normKey] = true
				dst.MinS = nil
			}
			if cur.Count > 0 && !subIncomplete[normKey] {
				if cur.Sketch == nil || cur.Sketch.Count() != int64(cur.Count) {
					subIncomplete[normKey] = true
					dst.Sketch = nil
				} else {
					if dst.Sketch == nil {
						dst.Sketch = &DDSketch{Alpha: cur.Sketch.Alpha, MinValue: cur.Sketch.MinValue}
					}
					if err := dst.Sketch.Merge(cur.Sketch); err != nil {
						return nil, fmt.Errorf("merging subphase %q sketch: %w", normKey, err)
					}
				}
			}
			merged.Subphases[normKey] = dst
		}
	}

	if len(merged.Ops) == 0 && len(merged.Subphases) == 0 {
		return nil, nil
	}

	for op, dst := range merged.Ops {
		if opIncomplete[op] {
			dst.Sketch = nil
		}
		dst.P50S, dst.P90S, dst.P95S, dst.P99S = populateSummaryQuantiles(dst.Count, dst.MinS, dst.MaxS, dst.Sketch)
		merged.Ops[op] = dst
	}
	for k, dst := range merged.Subphases {
		if subIncomplete[k] {
			dst.Sketch = nil
		}
		dst.P50S, dst.P90S, dst.P95S, dst.P99S = populateSummaryQuantiles(dst.Count, dst.MinS, dst.MaxS, dst.Sketch)
		merged.Subphases[k] = dst
	}
	return merged, nil
}

// LoadClientMetricsSummaries discovers, strictly decodes, validates, and merges
// client metrics-summary files under destDir: either a single
// metrics-summary.json OR per-worker files (metrics-summary-*.json and
// metrics_summaries/*.json). Mixing metrics-summary.json with worker files
// fails loudly to prevent double-counting. Returns (nil, nil) when none exist.
func LoadClientMetricsSummaries(destDir string) (*ClientMetricsSummary, error) {
	if destDir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(destDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading %s: %w", destDir, err)
	}

	var singlePath string
	var workerPaths []string

	for _, e := range entries {
		name := e.Name()
		isSingle := name == "metrics-summary.json"
		isWorker := strings.HasPrefix(name, "metrics-summary-") && strings.HasSuffix(name, ".json")
		if !isSingle && !isWorker {
			continue
		}
		fullPath := filepath.Join(destDir, name)
		info, statErr := os.Stat(fullPath)
		if statErr != nil {
			return nil, fmt.Errorf("stat %s: %w", fullPath, statErr)
		}
		if info.IsDir() {
			continue
		}
		if isSingle {
			singlePath = fullPath
		} else {
			workerPaths = append(workerPaths, fullPath)
		}
	}

	subDir := filepath.Join(destDir, "metrics_summaries")
	subEntries, subErr := os.ReadDir(subDir)
	if subErr != nil {
		if !errors.Is(subErr, os.ErrNotExist) {
			return nil, fmt.Errorf("reading %s: %w", subDir, subErr)
		}
	} else {
		for _, e := range subEntries {
			name := e.Name()
			if !strings.HasSuffix(name, ".json") {
				continue
			}
			fullPath := filepath.Join(subDir, name)
			info, statErr := os.Stat(fullPath)
			if statErr != nil {
				return nil, fmt.Errorf("stat %s: %w", fullPath, statErr)
			}
			if info.IsDir() {
				continue
			}
			workerPaths = append(workerPaths, fullPath)
		}
	}

	if singlePath != "" && len(workerPaths) > 0 {
		return nil, fmt.Errorf(
			"ambiguous client metrics summaries in %s: %s coexists with %d worker summary file(s)",
			destDir, filepath.Base(singlePath), len(workerPaths),
		)
	}

	var paths []string
	if singlePath != "" {
		paths = []string{singlePath}
	} else {
		sort.Strings(workerPaths)
		paths = workerPaths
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
		s, err := schema.DecodeJSONStrict[ClientMetricsSummary](bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", p, err)
		}
		summaries = append(summaries, &s)
	}
	return MergeClientMetricsSummaries(summaries...)
}

func sketchStatFromAgg(count, failed int, sumS float64, minS, maxS *float64, sketch *DDSketch) (Stat, promHistogramDetail, bool) {
	if count <= 0 || sketch == nil || sketch.Count() != int64(count) {
		return Stat{}, promHistogramDetail{}, false
	}
	if maxS == nil || math.IsNaN(*maxS) || math.IsInf(*maxS, 0) || math.IsInf(*maxS*1000.0, 0) {
		return Stat{}, promHistogramDetail{}, false
	}
	p50, ok50 := sketch.Quantile(0.50, minS, maxS)
	p90, ok90 := sketch.Quantile(0.90, minS, maxS)
	p95, ok95 := sketch.Quantile(0.95, minS, maxS)
	p99, ok99 := sketch.Quantile(0.99, minS, maxS)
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
		P99MS:  detail.P99MS,
		MaxMS:  round2(*maxS * 1000.0),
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
	return sketchStatFromAgg(cur.Count, cur.Error, cur.SumS, cur.MinS, cur.MaxS, cur.Sketch)
}

func (s *ClientMetricsSummary) subphaseStat(phase, sourceFilter string) (Stat, promHistogramDetail, bool) {
	if s == nil {
		return Stat{}, promHistogramDetail{}, false
	}
	keys := make([]string, 0, len(s.Subphases))
	for k := range s.Subphases {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var count, failed int
	var sumS float64
	var minS, maxS *float64
	var missingMin bool
	var merged *DDSketch
	for _, k := range keys {
		cur := s.Subphases[k]
		p, src := normalizeSubphaseKey(k, cur.Phase, cur.Source)
		if p != phase {
			continue
		}
		if sourceFilter != "" && src != sourceFilter {
			continue
		}
		if cur.Count <= 0 {
			continue
		}
		if cur.Sketch == nil || cur.Sketch.Count() != int64(cur.Count) {
			return Stat{}, promHistogramDetail{}, false
		}
		count += cur.Count
		failed += cur.Error
		sumS += cur.SumS
		if cur.MaxS != nil {
			v := *cur.MaxS
			if maxS == nil || v > *maxS {
				maxS = &v
			}
		}
		if cur.MinS != nil {
			if !missingMin {
				v := *cur.MinS
				if minS == nil || v < *minS {
					minS = &v
				}
			}
		} else {
			missingMin = true
			minS = nil
		}
		if merged == nil {
			merged = &DDSketch{Alpha: cur.Sketch.Alpha, MinValue: cur.Sketch.MinValue}
		}
		if err := merged.Merge(cur.Sketch); err != nil {
			return Stat{}, promHistogramDetail{}, false
		}
	}
	return sketchStatFromAgg(count, failed, sumS, minS, maxS, merged)
}

// combinedSubphaseAndOpStat merges disjoint SandboxHandle subphase observations
// and direct Env op observations (used for read_file and write_file).
func (s *ClientMetricsSummary) combinedSubphaseAndOpStat(name string) (Stat, promHistogramDetail, bool) {
	if s == nil {
		return Stat{}, promHistogramDetail{}, false
	}
	keys := make([]string, 0, len(s.Subphases))
	for k := range s.Subphases {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var count, failed int
	var sumS float64
	var minS, maxS *float64
	var missingMin bool
	var merged *DDSketch
	addEntry := func(cnt, errCnt int, sSum float64, eMin, eMax *float64, sk *DDSketch) bool {
		if cnt <= 0 {
			return true
		}
		if sk == nil || sk.Count() != int64(cnt) {
			return false
		}
		count += cnt
		failed += errCnt
		sumS += sSum
		if eMax != nil {
			v := *eMax
			if maxS == nil || v > *maxS {
				maxS = &v
			}
		}
		if eMin != nil {
			if !missingMin {
				v := *eMin
				if minS == nil || v < *minS {
					minS = &v
				}
			}
		} else {
			missingMin = true
			minS = nil
		}
		if merged == nil {
			merged = &DDSketch{Alpha: sk.Alpha, MinValue: sk.MinValue}
		}
		return merged.Merge(sk) == nil
	}

	for _, k := range keys {
		cur := s.Subphases[k]
		p, _ := normalizeSubphaseKey(k, cur.Phase, cur.Source)
		if p != name {
			continue
		}
		if !addEntry(cur.Count, cur.Error, cur.SumS, cur.MinS, cur.MaxS, cur.Sketch) {
			return Stat{}, promHistogramDetail{}, false
		}
	}
	if opCur, ok := s.Ops[name]; ok {
		if !addEntry(opCur.Count, opCur.Error, opCur.SumS, opCur.MinS, opCur.MaxS, opCur.Sketch) {
			return Stat{}, promHistogramDetail{}, false
		}
	}
	return sketchStatFromAgg(count, failed, sumS, minS, maxS, merged)
}

func (rep *Report) upsertStatClientSketch(st Stat) bool {
	if st.Count <= 0 {
		return false
	}
	for i := range rep.Stats {
		if rep.Stats[i].Event == st.Event && rep.Stats[i].Name == st.Name {
			if rep.Stats[i].Source == "prom" && st.Count < rep.Stats[i].Count {
				return false
			}
			break
		}
	}
	rep.upsertStatPrimary(st)
	return true
}

func (rep *Report) upsertCustomMetricClientSketch(key string, ms schema.MetricSummary) {
	if existing, ok := rep.CustomMetrics[key]; ok && existing.Count > ms.Count {
		return
	}
	rep.CustomMetrics[key] = ms
}

// ApplyClientMetricsSummary upgrades report latency quantiles from
// bucket-interpolated Prometheus histograms to approximate client-side DDSketch
// quantiles loaded from metrics-summary*.json (AC-28, issue #22). Families
// absent from summary, families with incomplete sketches, or families whose
// summary count is lower than an existing Prometheus stat keep their existing
// Prometheus or trace stats. Returns an error when summary.RunID disagrees with
// rep.RunID.
func (rep *Report) distinctRunIDList() []string {
	seen := make(map[string]struct{})
	if rep.RunID != "" {
		seen[rep.RunID] = struct{}{}
	}
	for _, r := range rep.Runs {
		if r != "" {
			seen[r] = struct{}{}
		}
	}
	for r := range rep.distinctEventRunIDs {
		if r != "" {
			seen[r] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for r := range seen {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

func (rep *Report) ApplyClientMetricsSummary(summary *ClientMetricsSummary) error {
	if rep == nil || summary == nil {
		return nil
	}
	distinct := rep.distinctRunIDList()
	if len(distinct) > 1 {
		return fmt.Errorf("cannot apply single-run client metrics summary (%q) to multi-run report (%v)", summary.RunID, distinct)
	}
	repRunID := ""
	if len(distinct) == 1 {
		repRunID = distinct[0]
	}
	if repRunID != "" && summary.RunID != "" && repRunID != summary.RunID {
		return fmt.Errorf("client metrics summary run_id %q does not match report run_id %q", summary.RunID, repRunID)
	}
	if rep.CustomMetrics == nil {
		rep.CustomMetrics = make(map[string]schema.MetricSummary)
	}

	if sw, d, ok := summary.subphaseStat("slot_wait", ""); ok {
		rep.upsertCustomMetricClientSketch("sdk_slot_wait_ms", statToMetricSummaryMS(sw, d))
	}
	if wc, d, ok := summary.subphaseStat("wire_claim", ""); ok {
		rep.upsertCustomMetricClientSketch("wire_claim_to_ready_ms", statToMetricSummaryMS(wc, d))
	}
	if rf, d, ok := summary.subphaseStat("ready_to_first_command", ""); ok {
		rep.upsertCustomMetricClientSketch("ready_to_first_cmd_ms", statToMetricSummaryMS(rf, d))
	}

	if ttfi, _, ok := summary.subphaseStat("ttfi", ""); ok {
		ttfi.Event = EventTTFI
		rep.upsertStatClientSketch(ttfi)
	} else if ttfi, _, ok := summary.opStat("ttfi"); ok {
		ttfi.Event = EventTTFI
		rep.upsertStatClientSketch(ttfi)
	}
	if createSt, _, ok := summary.subphaseStat("wire_claim", "cold_create"); ok {
		createSt.Event = EventCreate
		rep.upsertStatClientSketch(createSt)
	}
	if wakeSt, _, ok := summary.opStat("warm_claim"); ok {
		wakeSt.Event = EventWake
		rep.upsertStatClientSketch(wakeSt)
	}
	if suspSt, _, ok := summary.opStat("suspend"); ok {
		suspSt.Event = EventSuspend
		if rep.upsertStatClientSketch(suspSt) && rep.HardwareCost != nil && rep.HardwareCost.SandboxPodWSSP50MiB > 0 {
			for i := range rep.Stats {
				if rep.Stats[i].Event == EventSuspend && rep.Stats[i].SizeMBP50 == 0 && rep.Stats[i].Count > 0 {
					rep.Stats[i].SizeMBP50 = round2(rep.HardwareCost.SandboxPodWSSP50MiB)
					wssMax := round2(rep.HardwareCost.SandboxPodWSSMaxMiB)
					if wssMax == 0 {
						wssMax = rep.Stats[i].SizeMBP50
					}
					rep.Stats[i].SizeMBP95 = wssMax
					rep.Stats[i].SizeMBMax = wssMax
					if rep.Stats[i].P50MS > 0 {
						rep.Stats[i].CheckpointMBS = round2(rep.Stats[i].SizeMBP50 / (rep.Stats[i].P50MS / 1000.0))
					}
				}
			}
		}
	}
	if delSt, _, ok := summary.opStat("release"); ok {
		delSt.Event = EventDelete
		rep.upsertStatClientSketch(delSt)
	}
	if execSt, _, ok := summary.opStat("exec"); ok {
		execSt.Event = EventPhase
		execSt.Name = "agent_exec"
		rep.upsertStatClientSketch(execSt)
	}
	if gradeSt, _, ok := summary.subphaseStat("grade", ""); ok {
		gradePhase := gradeSt
		gradePhase.Event = EventPhase
		gradePhase.Name = "grade"
		rep.upsertStatClientSketch(gradePhase)
		gradeStep := gradeSt
		gradeStep.Event = EventStep
		gradeStep.Name = "grade"
		rep.upsertStatClientSketch(gradeStep)
	} else if gradeSt, _, ok := summary.opStat("grade"); ok {
		gradePhase := gradeSt
		gradePhase.Event = EventPhase
		gradePhase.Name = "grade"
		rep.upsertStatClientSketch(gradePhase)
		gradeStep := gradeSt
		gradeStep.Event = EventStep
		gradeStep.Name = "grade"
		rep.upsertStatClientSketch(gradeStep)
	}
	if rfSt, _, ok := summary.combinedSubphaseAndOpStat("read_file"); ok {
		rfSt.Event = EventPhase
		rfSt.Name = "read_file"
		rep.upsertStatClientSketch(rfSt)
	}
	if wfSt, _, ok := summary.combinedSubphaseAndOpStat("write_file"); ok {
		wfSt.Event = EventPhase
		wfSt.Name = "write_file"
		rep.upsertStatClientSketch(wfSt)
	}

	rep.refreshHeadlineFromReport()
	return nil
}
