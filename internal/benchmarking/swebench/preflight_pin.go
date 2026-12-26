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
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	pinnedProbeCleanupTimeout = 60 * time.Second
	maxLateCreateSettleDelay  = 2 * time.Second
)

func checkPinLocalSupport(ctx context.Context, pinner ProbePinner) error {
	if eb, ok := pinner.(*EnvBackend); ok {
		if err := eb.checkSuspendLocal(ctx, "-pin-local", "omit -pin-local"); err != nil {
			return fmt.Errorf("preflight -pin-local: %w", err)
		}
		return nil
	}
	if err := pinner.CheckSuspendLocal(ctx); err != nil {
		return fmt.Errorf("preflight -pin-local: %w", err)
	}
	return nil
}

func suspendProbeLocal(ctx context.Context, sb Sandbox) error {
	if as, ok := sb.(AsyncSuspender); ok {
		return as.SuspendAsync(ctx)
	}
	if ms, ok := sb.(ModeSuspender); ok {
		return ms.SuspendWithMode(ctx, true)
	}
	return errors.New("sandbox does not support local suspend mode")
}

// cutOffCreateError marks a CreateProbe error whose sequence included at least
// one cut-off create attempt, so coverImagePinned retains uncertain=true even
// when a subsequent retry failed with a non-uncertain code (such as
// ResourceExhausted).
type cutOffCreateError struct {
	err error
}

func (e cutOffCreateError) Error() string { return e.err.Error() }
func (e cutOffCreateError) Unwrap() error { return e.err }

type cutOffReporter interface {
	wasCutOff() bool
}

func isCutOffOutcome(sb Sandbox, err error) bool {
	var ce cutOffCreateError
	if errors.As(err, &ce) {
		return true
	}
	if cr, ok := sb.(cutOffReporter); ok && cr.wasCutOff() {
		return true
	}
	return false
}

// probeCreateOutcomeUnknown reports whether a CreateProbe failure leaves it
// unknown whether the probe environment was created on the control plane (the
// call was cut off rather than refused). Refusals (AlreadyExists,
// InvalidArgument, FailedPrecondition, PermissionDenied, ResourceExhausted,
// NotFound) did not create a probe belonging to this pass and must not trigger
// deletion (PW-25).
func probeCreateOutcomeUnknown(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, env.ErrNotFound) ||
		errors.Is(err, env.ErrInvalidArgument) ||
		errors.Is(err, env.ErrPermissionDenied) ||
		errors.Is(err, env.ErrFailedPrecondition) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Unknown, codes.Internal, codes.Aborted:
		return true
	}
	return false
}

// selectorKey returns a canonical string key for a worker selector map so
// domains sharing a selector share one client-side pinSlotPool.
func selectorKey(sel map[string]string) string {
	if len(sel) == 0 {
		return ""
	}
	keys := make([]string, 0, len(sel))
	for k := range sel {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('\x00')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(sel[k])
	}
	return b.String()
}

// pinSlotPool bounds total probes in flight across concurrent coverImagePinned
// calls sharing a worker selector (capacity is the max over participating
// domains sharing that selector).
type pinSlotPool struct {
	mu     sync.Mutex
	avail  int
	notify chan struct{}
}

func newPinSlotPool(capacity int) *pinSlotPool {
	return &pinSlotPool{avail: capacity, notify: make(chan struct{})}
}

func (p *pinSlotPool) acquire(ctx context.Context, n int) error {
	for {
		p.mu.Lock()
		if p.avail >= n {
			p.avail -= n
			p.mu.Unlock()
			return nil
		}
		ch := p.notify
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (p *pinSlotPool) release(n int) {
	p.mu.Lock()
	p.avail += n
	close(p.notify)
	p.notify = make(chan struct{})
	p.mu.Unlock()
}

// coverImagePinned requests local suspend for one probe per observed node.
// Substrate v1.1.0 retains the probe's own checkpoint, but releases the
// bundle and restore references. The probe cannot guarantee that a later
// job finds the image layers or golden snapshot in cache (issue #14).
func (w *PreflightWarmer) coverImagePinned(
	ctx context.Context,
	di, ii int,
	d schema.PlacementDomain,
	img string,
	pinner ProbePinner,
	slots *pinSlotPool,
) schema.ImageCoverage {
	o := w.opts
	ic := schema.ImageCoverage{Image: img, Nodes: []string{}, Wanted: d.Nodes}
	if o.ProbesPerNode <= 0 || d.Nodes > apiservice.MaxWarmProbes/o.ProbesPerNode {
		ic.Error = fmt.Sprintf("domain %s (%d nodes x %d probes per node) exceeds the %d probes a round may start", d.Name, d.Nodes, o.ProbesPerNode, apiservice.MaxWarmProbes)
		return ic
	}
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
	settleDelay := min(o.wakeBackoff, maxLateCreateSettleDelay)

	type probeOutcome struct {
		id        string
		node      string
		sb        Sandbox
		dur       time.Duration
		err       error
		uncertain bool
	}

	deleteProbe := func(id string, sb Sandbox, uncertain bool) error {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pinnedProbeCleanupTimeout)
		defer cancel()
		callDelete := func() error {
			if sb != nil {
				return sb.Delete(dctx)
			}
			return pinner.Delete(dctx, id)
		}
		err := callDelete()
		if err != nil && !isNotFound(err) {
			return err
		}
		if !uncertain || settleDelay <= 0 {
			return nil
		}
		// PW-12 (single settle re-check; no post-round List sweep): a cut-off
		// create may commit on the control plane after our immediate delete
		// returned NotFound or nil (e.g., Unavailable then NotFound in
		// deleteLimits.do). Re-check once after a bounded settle pause.
		select {
		case <-dctx.Done():
			return nil
		case <-time.After(settleDelay):
		}
		if err2 := callDelete(); err2 != nil && !isNotFound(err2) {
			return err2
		}
		return nil
	}

	for round := 1; round <= o.MaxRounds && len(pinned) < d.Nodes; round++ {
		if ctx.Err() != nil {
			lastErr = ctx.Err().Error()
			break
		}
		if slots != nil {
			if err := slots.acquire(ctx, width); err != nil {
				lastErr = err.Error()
				break
			}
		}
		stop := func() bool {
			if slots != nil {
				defer slots.release(width)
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

			// Choose at most one newly discovered probe per node to retain with
			// local suspend; delete duplicates, empty-node returns, and failed
			// or uncertain leftovers.
			roundFailed := 0
			var toPin []probeOutcome
			var toDelete []probeOutcome
			claimed := make(map[string]bool)
			for _, r := range results {
				probes++
				emptyNode := false
				if r.err == nil && r.node == "" {
					emptyNode = true
					r.err = fmt.Errorf("probe %s returned empty node", r.id)
				}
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
						Labels:   map[string]string{"domain": d.Name, "pin": "local", "retained": "false"},
					})
					r.uncertain = !emptyNode && (probeCreateOutcomeUnknown(r.err) || isCutOffOutcome(r.sb, r.err))
					if r.sb != nil || r.node != "" || emptyNode || r.uncertain {
						toDelete = append(toDelete, r)
					}
					continue
				}
				r.uncertain = isCutOffOutcome(r.sb, nil)
				if pinned[r.node] == "" && !claimed[r.node] && ctx.Err() == nil {
					claimed[r.node] = true
					toPin = append(toPin, r)
				} else {
					w.record(Event{
						Event:    EventPreflightProbe,
						Image:    img,
						Env:      r.id,
						Node:     r.node,
						Attempts: round,
						DurMS:    DurMS(r.dur),
						OK:       true,
						Labels:   map[string]string{"domain": d.Name, "pin": "local", "retained": "false"},
					})
					toDelete = append(toDelete, r)
				}
			}

			// Locally suspend chosen probes in parallel, emitting each probe's
			// event only after local suspend finishes so failures record ok=false.
			var pinMu sync.Mutex
			var pinWG sync.WaitGroup
			pinFailed := 0
			for _, r := range toPin {
				pinWG.Add(1)
				go func(r probeOutcome) {
					defer pinWG.Done()
					t0 := o.now()
					sctx, cancel := context.WithTimeout(ctx, o.ProbeTimeout)
					err := suspendProbeLocal(sctx, r.sb)
					cancel()
					totalDur := r.dur + o.now().Sub(t0)
					pinMu.Lock()
					defer pinMu.Unlock()
					if err != nil {
						failed++
						pinFailed++
						errMsg := fmt.Sprintf("local suspend %s on %s: %v", r.id, r.node, err)
						lastErr = errMsg
						o.Logger.Warn("preflight: local suspend failed for pinned probe; deleting it",
							slog.String("image", img), slog.String("domain", d.Name),
							slog.String("probe", r.id), slog.String("node", r.node), slog.Any("err", err))
						w.record(Event{
							Event:    EventPreflightProbe,
							Image:    img,
							Env:      r.id,
							Node:     r.node,
							Attempts: round,
							DurMS:    DurMS(totalDur),
							OK:       false,
							Err:      errMsg,
							Labels:   map[string]string{"domain": d.Name, "pin": "local", "retained": "false"},
						})
						toDelete = append(toDelete, r)
						return
					}
					pinned[r.node] = r.id
					w.record(Event{
						Event:    EventPreflightProbe,
						Image:    img,
						Env:      r.id,
						Node:     r.node,
						Attempts: round,
						DurMS:    DurMS(totalDur),
						OK:       true,
						Labels:   map[string]string{"domain": d.Name, "pin": "local", "retained": "true"},
					})
				}(r)
			}
			pinWG.Wait()

			// Delete duplicate, failed-suspend, and uncertain-create probes in parallel.
			var delMu sync.Mutex
			var delWG sync.WaitGroup
			for _, r := range toDelete {
				delWG.Add(1)
				go func(r probeOutcome) {
					defer delWG.Done()
					if err := deleteProbe(r.id, r.sb, r.uncertain); err != nil {
						o.Logger.Warn("preflight: failed to delete probe",
							slog.String("image", img), slog.String("domain", d.Name),
							slog.String("probe", r.id), slog.Any("err", err))
						delMu.Lock()
						undeleted = append(undeleted, r.id)
						delMu.Unlock()
					}
				}(r)
			}
			delWG.Wait()

			if roundFailed == width || (len(toPin) > 0 && pinFailed == len(toPin)) {
				o.Logger.Warn("preflight: every pinned probe of round failed",
					slog.String("image", img), slog.String("domain", d.Name),
					slog.Int("round", round), slog.String("err", lastErr))
				return true
			}
			return false
		}()
		if stop {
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
	Skipped     int               `json:"skipped"`
	Failed      map[string]string `json:"failed,omitempty"`
}

// ReapPinnedProbes deletes every pinned probe recorded in coverage using
// deleter, up to concurrency deletions in flight at once. Each delete call is
// bounded by deleteRetryBudget (covering both any client-side delete-rate
// limiter wait and delete retries). Already-deleted environments (NotFound)
// count as AlreadyGone rather than failures so preflight-reap is safe to rerun.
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
		if ctx.Err() != nil {
			return
		}
		id := ids[i]
		dctx, cancel := context.WithTimeout(ctx, deleteRetryBudget)
		err := deleter(dctx, id)
		cancel()
		mu.Lock()
		defer mu.Unlock()
		switch {
		case err == nil:
			res.Deleted++
		case isNotFound(err):
			res.AlreadyGone++
		default:
			failed[id] = err.Error()
		}
	})
	res.Skipped = res.Total - res.Deleted - res.AlreadyGone - len(failed)
	var errs []error
	if len(failed) > 0 {
		res.Failed = failed
		keys := make([]string, 0, len(failed))
		for k := range failed {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s: %s", k, failed[k]))
		}
		errs = append(errs, fmt.Errorf("preflight-reap: failed to delete %d of %d pinned probes (%s)", len(failed), len(ids), strings.Join(parts, "; ")))
	}
	if ctx.Err() != nil {
		errs = append(errs, ctx.Err())
	}
	if len(errs) > 0 {
		return res, errors.Join(errs...)
	}
	return res, nil
}
