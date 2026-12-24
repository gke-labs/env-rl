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
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	env "github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const pinnedProbeCleanupTimeout = 60 * time.Second

func suspendProbeLocal(ctx context.Context, sb Sandbox) error {
	if as, ok := sb.(AsyncSuspender); ok {
		return as.SuspendAsync(ctx)
	}
	if ms, ok := sb.(ModeSuspender); ok {
		return ms.SuspendWithMode(ctx, true)
	}
	return errors.New("sandbox does not support local suspend mode")
}

func isProbeNotFound(err error) bool {
	return errors.Is(err, env.ErrNotFound) || status.Code(err) == codes.NotFound
}

// coverImagePinned warms one (image, domain) pair and keeps one locally
// suspended (SUSPEND_MODE_LOCAL) probe per distinct node instead of deleting
// all probes, so each node keeps the image layers and golden snapshot
// referenced until swebench-loader preflight-reap removes them (issue #14).
func (w *PreflightWarmer) coverImagePinned(
	ctx context.Context,
	di, ii int,
	d schema.PlacementDomain,
	img string,
	pinner ProbePinner,
) schema.ImageCoverage {
	o := w.opts
	ic := schema.ImageCoverage{Image: img, Nodes: []string{}, Wanted: d.Nodes}
	pinned := make(map[string]string, d.Nodes)
	var (
		probes    int
		failed    int
		rounds    int
		lastErr   string
		undeleted []string
	)
	runPrefix := warmRunID(o.RunID, di, ii, 1)
	width := d.Nodes * o.ProbesPerNode

	type probeOutcome struct {
		id   string
		node string
		sb   Sandbox
		dur  time.Duration
		err  error
	}

	deleteProbe := func(id string, sb Sandbox) error {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pinnedProbeCleanupTimeout)
		defer cancel()
		var err error
		if sb != nil {
			err = sb.Delete(dctx)
		} else {
			err = pinner.Delete(dctx, id)
		}
		if err != nil && !isProbeNotFound(err) {
			return err
		}
		return nil
	}

	for round := 1; round <= o.MaxRounds && len(pinned) < d.Nodes; round++ {
		if ctx.Err() != nil {
			lastErr = ctx.Err().Error()
			break
		}
		rounds = round
		results := make([]probeOutcome, width)
		var wg sync.WaitGroup
		for slot := 0; slot < width; slot++ {
			wg.Add(1)
			go func(slot int) {
				defer wg.Done()
				id := fmt.Sprintf("%s-%d-%d", runPrefix, round, slot)
				pctx, cancel := context.WithTimeout(ctx, o.ProbeTimeout)
				defer cancel()
				t0 := o.now()
				node, sb, err := pinner.CreateProbe(pctx, id, img, CreateOptions{WorkerSelector: d.Selector})
				results[slot] = probeOutcome{
					id:   id,
					node: node,
					sb:   sb,
					dur:  o.now().Sub(t0),
					err:  err,
				}
			}(slot)
		}
		wg.Wait()

		// Choose at most one newly discovered probe per node to pin with local
		// suspend; delete all duplicates and failed leftovers.
		roundFailed := 0
		var toPin []probeOutcome
		var toDelete []probeOutcome
		claimed := make(map[string]bool)
		for _, r := range results {
			probes++
			if r.err != nil {
				failed++
				roundFailed++
				lastErr = r.err.Error()
				w.record(Event{
					Event:    EventPreflightProbe,
					Image:    img,
					Env:      r.id,
					Node:     r.node,
					Attempts: round,
					DurMS:    DurMS(r.dur),
					OK:       false,
					Err:      r.err.Error(),
					Labels:   map[string]string{"domain": d.Name, "pin": "local"},
				})
				if r.sb != nil || r.node != "" {
					toDelete = append(toDelete, r)
				}
				continue
			}
			w.record(Event{
				Event:    EventPreflightProbe,
				Image:    img,
				Env:      r.id,
				Node:     r.node,
				Attempts: round,
				DurMS:    DurMS(r.dur),
				OK:       true,
				Labels:   map[string]string{"domain": d.Name, "pin": "local"},
			})
			if pinned[r.node] == "" && !claimed[r.node] && ctx.Err() == nil {
				claimed[r.node] = true
				toPin = append(toPin, r)
			} else {
				toDelete = append(toDelete, r)
			}
		}

		// Locally suspend chosen probes in parallel.
		var pinMu sync.Mutex
		var pinWG sync.WaitGroup
		for _, r := range toPin {
			pinWG.Add(1)
			go func(r probeOutcome) {
				defer pinWG.Done()
				sctx, cancel := context.WithTimeout(ctx, o.ProbeTimeout)
				err := suspendProbeLocal(sctx, r.sb)
				cancel()
				pinMu.Lock()
				defer pinMu.Unlock()
				if err != nil {
					failed++
					lastErr = fmt.Sprintf("local suspend %s on %s: %v", r.id, r.node, err)
					o.Logger.Warn("preflight: local suspend failed for pinned probe; deleting it",
						slog.String("image", img), slog.String("domain", d.Name),
						slog.String("probe", r.id), slog.String("node", r.node), slog.Any("err", err))
					toDelete = append(toDelete, r)
					return
				}
				pinned[r.node] = r.id
			}(r)
		}
		pinWG.Wait()

		// Delete duplicate and failed probes in parallel.
		var delMu sync.Mutex
		var delWG sync.WaitGroup
		for _, r := range toDelete {
			delWG.Add(1)
			go func(r probeOutcome) {
				defer delWG.Done()
				if err := deleteProbe(r.id, r.sb); err != nil {
					delMu.Lock()
					undeleted = append(undeleted, r.id)
					delMu.Unlock()
				}
			}(r)
		}
		delWG.Wait()

		if roundFailed == width {
			o.Logger.Warn("preflight: every pinned probe of round failed",
				slog.String("image", img), slog.String("domain", d.Name),
				slog.Int("round", round), slog.String("err", lastErr))
			break
		}
	}

	nodes := make([]string, 0, len(pinned))
	for n := range pinned {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)
	ic.Nodes = nodes
	if len(pinned) > 0 {
		ic.PinnedProbes = pinned
	}
	ic.Probes = probes
	ic.Failed = failed
	ic.Rounds = rounds
	ic.Complete = len(ic.Nodes) >= d.Nodes
	if !ic.Complete {
		ic.Error = lastErr
	}
	if len(undeleted) > 0 {
		sort.Strings(undeleted)
		ic.UndeletedProbes = undeleted
	}
	if o.Recorder != nil {
		_ = o.Recorder.Flush()
	}
	return ic
}

// PinnedProbes lists every pinned probe environment ID recorded in r, sorted
// and deduplicated.
func PinnedProbes(r *schema.PreflightCoverage) []string {
	if r == nil {
		return nil
	}
	seen := make(map[string]bool)
	for _, d := range r.Domains {
		for _, ic := range d.Images {
			for _, id := range ic.PinnedProbes {
				if id != "" {
					seen[id] = true
				}
			}
		}
	}
	return sortedKeys(seen)
}

// ReapResult summarizes a ReapPinnedProbes run.
type ReapResult struct {
	Total       int               `json:"total"`
	Deleted     int               `json:"deleted"`
	AlreadyGone int               `json:"already_gone"`
	Failed      map[string]string `json:"failed,omitempty"`
}

// ReapPinnedProbes deletes every pinned probe recorded in coverage using
// deleter, up to concurrency deletions in flight at once. Already-deleted
// environments (NotFound) count as AlreadyGone rather than failures so
// preflight-reap is safe to rerun.
func ReapPinnedProbes(
	ctx context.Context,
	coverage *schema.PreflightCoverage,
	deleter func(ctx context.Context, id string) error,
	concurrency int,
) (ReapResult, error) {
	ids := PinnedProbes(coverage)
	res := ReapResult{Total: len(ids)}
	if len(ids) == 0 {
		return res, nil
	}
	if deleter == nil {
		return res, errors.New("preflight-reap: deleter is required")
	}
	if concurrency < 1 {
		concurrency = 16
	}
	var mu sync.Mutex
	failed := make(map[string]string)
	forEach(ctx, len(ids), concurrency, func(i int) {
		id := ids[i]
		err := deleter(ctx, id)
		mu.Lock()
		defer mu.Unlock()
		switch {
		case err == nil:
			res.Deleted++
		case isProbeNotFound(err):
			res.AlreadyGone++
		default:
			failed[id] = err.Error()
		}
	})
	if len(failed) > 0 {
		res.Failed = failed
		keys := make([]string, 0, len(failed))
		for k := range failed {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, min(len(keys), 5))
		for _, k := range keys[:min(len(keys), 5)] {
			parts = append(parts, fmt.Sprintf("%s: %s", k, failed[k]))
		}
		return res, fmt.Errorf("preflight-reap: failed to delete %d of %d pinned probes (%s)", len(failed), len(ids), strings.Join(parts, "; "))
	}
	if ctx.Err() != nil {
		return res, ctx.Err()
	}
	return res, nil
}
