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
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
)

// syncBarrier releases its waiters once n have arrived, then resets.
type syncBarrier struct {
	mu      sync.Mutex
	n       int
	waiting int
	ch      chan struct{}
}

func newSyncBarrier(n int) *syncBarrier {
	return &syncBarrier{n: n, ch: make(chan struct{})}
}

func (b *syncBarrier) wait(ctx context.Context) error {
	b.mu.Lock()
	b.waiting++
	ch := b.ch
	if b.waiting == b.n {
		b.waiting = 0
		b.ch = make(chan struct{})
		close(ch)
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

type coldStartBackend struct {
	mu                sync.Mutex
	created           map[string]int
	createInflight    atomic.Int32
	maxCreateInflight atomic.Int32
	coldInflight      atomic.Int32
	maxColdInflight   atomic.Int32
	awake             atomic.Int32
	maxAwake          atomic.Int32

	coldBarrier *syncBarrier
	workBarrier *syncBarrier
	wakeBarrier *syncBarrier
	createDelay time.Duration
	coldDelay   time.Duration
	coldErr     error
}

func newColdStartBackend() *coldStartBackend {
	return &coldStartBackend{created: map[string]int{}}
}

func bumpMax(cur, maxVal *atomic.Int32, delta int32) {
	n := cur.Add(delta)
	for {
		m := maxVal.Load()
		if n <= m || maxVal.CompareAndSwap(m, n) {
			return
		}
	}
}

func (b *coldStartBackend) Create(ctx context.Context, id, _ string) (Sandbox, error) {
	bumpMax(&b.createInflight, &b.maxCreateInflight, 1)
	defer b.createInflight.Add(-1)
	if b.createDelay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(b.createDelay):
		}
	}
	if b.coldBarrier != nil {
		if err := b.coldBarrier.wait(ctx); err != nil {
			return nil, err
		}
	}
	b.mu.Lock()
	b.created[id]++
	b.mu.Unlock()
	bumpMax(&b.awake, &b.maxAwake, 1)
	return &coldStartSandbox{b: b, id: id, fresh: true}, nil
}

func (b *coldStartBackend) Delete(_ context.Context, _ string) error { return nil }

type coldStartSandbox struct {
	b      *coldStartBackend
	id     string
	mu     sync.Mutex
	fresh  bool
	parked bool
}

func (s *coldStartSandbox) Run(ctx context.Context, command string, _ time.Duration) (Result, error) {
	s.mu.Lock()
	wasFresh := s.fresh
	wasParked := s.parked
	s.fresh = false
	s.parked = false
	s.mu.Unlock()

	if wasParked {
		bumpMax(&s.b.awake, &s.b.maxAwake, 1)
		if s.b.wakeBarrier != nil {
			if err := s.b.wakeBarrier.wait(ctx); err != nil {
				return Result{}, err
			}
		}
	}
	if wasFresh {
		bumpMax(&s.b.coldInflight, &s.b.maxColdInflight, 1)
		defer s.b.coldInflight.Add(-1)
		if s.b.coldDelay > 0 {
			select {
			case <-ctx.Done():
				return Result{}, ctx.Err()
			case <-time.After(s.b.coldDelay):
			}
		}
		if s.b.coldBarrier != nil {
			if err := s.b.coldBarrier.wait(ctx); err != nil {
				return Result{}, err
			}
		}
		if s.b.coldErr != nil {
			return Result{}, s.b.coldErr
		}
	}
	if command == "work" && s.b.workBarrier != nil {
		if err := s.b.workBarrier.wait(ctx); err != nil {
			return Result{}, err
		}
	}
	return Result{ExitCode: 0}, nil
}

func (s *coldStartSandbox) WriteFile(context.Context, string, []byte, fs.FileMode) error { return nil }

func (s *coldStartSandbox) Suspend(context.Context) error {
	s.mu.Lock()
	if !s.parked {
		s.parked = true
		s.b.awake.Add(-1)
	}
	s.mu.Unlock()
	return nil
}

func (s *coldStartSandbox) Delete(context.Context) error {
	s.mu.Lock()
	if !s.parked {
		s.parked = true
		s.b.awake.Add(-1)
	}
	s.mu.Unlock()
	return nil
}

// SL-5 and SL-7 (docs/plans/swebench-loader/acceptance-criteria.md):
// -create-width caps concurrent creates and first-command cold boots on fresh
// steps, then releases the slot before Step.Think so all -width environments
// overlap during think and later commands.
func TestSL5CreateWidthCapsColdStartsBeforeThink(t *testing.T) {
	traj, err := ParseTrajectory([]byte(`
name: cold-then-think
steps:
  - name: probe
    run: "true"
  - name: work
    think: 20ms
    run: "work"
    reward: true
`))
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name          string
		park          Park
		parkEach      bool
		imagesPerStep int
	}{
		{name: "park-each suspend", park: ParkSuspend, parkEach: true},
		{name: "barrier suspend", park: ParkSuspend, parkEach: false},
		{name: "park-each delete", park: ParkDelete, parkEach: true},
		{name: "window delete", park: ParkDelete, imagesPerStep: 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newColdStartBackend()
			b.coldBarrier = newSyncBarrier(2)
			b.workBarrier = newSyncBarrier(6)

			var out bytes.Buffer
			cfg := baseConfig(t, b, &out)
			cfg.Trajectory = traj
			cfg.Mode = ModeSteps
			cfg.Park = tc.park
			cfg.ParkEach = tc.parkEach
			cfg.ImagesPerStep = tc.imagesPerStep
			cfg.Instances = instances(6)
			cfg.Rollouts = 1
			cfg.Steps = 1
			cfg.Width = 6
			cfg.CreateWidth = 2

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			sum, err := Run(ctx, cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if sum.Tasks != 6 || sum.Failed != 0 {
				t.Fatalf("summary = %+v, want 6 tasks and 0 failures", sum)
			}
			if got := b.maxCreateInflight.Load(); got != 2 {
				t.Errorf("maxCreateInflight = %d, want 2", got)
			}
			if got := b.maxColdInflight.Load(); got != 2 {
				t.Errorf("maxColdInflight = %d, want 2", got)
			}
			if got := b.maxAwake.Load(); got != 6 {
				t.Errorf("maxAwake = %d, want 6 (slot released before think)", got)
			}
			for _, ev := range parseEvents(t, out.String()) {
				if ev.Event == EventRun && ev.Labels["create_width"] != "2" {
					t.Errorf("run labels = %v, want create_width=2", ev.Labels)
				}
			}
		})
	}
}

// SL-5: wakes of a suspended fleet on later steps run at full -width rather
// than -create-width.
func TestSL5CreateWidthLeavesWakesAtWidth(t *testing.T) {
	traj, err := ParseTrajectory([]byte(`
name: wake-at-width
steps:
  - name: probe
    run: "true"
    reward: true
`))
	if err != nil {
		t.Fatal(err)
	}
	b := newColdStartBackend()
	b.coldBarrier = newSyncBarrier(2)
	b.wakeBarrier = newSyncBarrier(6)

	cfg := baseConfig(t, b, nil)
	cfg.Trajectory = traj
	cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, ParkSuspend, true
	cfg.Instances, cfg.Rollouts, cfg.Steps = instances(6), 1, 2
	cfg.Width, cfg.CreateWidth = 6, 2

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sum, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Tasks != 12 || sum.Failed != 0 {
		t.Fatalf("summary = %+v, want 12 tasks and 0 failures", sum)
	}
	if got := b.maxColdInflight.Load(); got != 2 {
		t.Errorf("step 1 cold inflight = %d, want 2", got)
	}
}

// SL-6: Config.validate refuses invalid -create-width combinations.
func TestSL6ValidateCreateWidth(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:    "negative",
			mutate:  func(c *Config) { c.CreateWidth = -1 },
			wantErr: ">= 0",
		},
		{
			name:    "above width",
			mutate:  func(c *Config) { c.CreateWidth = 5 },
			wantErr: "must not exceed width",
		},
		{
			name:    "eval mode",
			mutate:  func(c *Config) { c.Mode, c.TasksPerImage, c.CreateWidth = ModeEval, 1, 2 },
			wantErr: "steps mode",
		},
		{
			name:    "open-loop mode",
			mutate:  func(c *Config) { c.Mode, c.ArrivalRate, c.CreateWidth = ModeOpenLoop, 10, 2 },
			wantErr: "steps mode",
		},
		{
			name:    "with strategy",
			mutate:  func(c *Config) { c.Strategy, c.Steps, c.Park, c.CreateWidth = StrategyNaive, 1, "", 2 },
			wantErr: "step loop",
		},
		{
			name: "with schedule",
			mutate: func(c *Config) {
				c.CreateWidth = 2
				c.Schedule = &schema.Schedule{SchemaVersion: "v1", Jobs: []schema.ScheduledJob{{Job: "j", ParkPolicy: schema.ParkSuspendSync}}}
			},
			wantErr: "step loop",
		},
		{
			name:    "with tasks per step",
			mutate:  func(c *Config) { c.TasksPerStep, c.CreateWidth = 2, 2 },
			wantErr: "step loop",
		},
		{
			name:    "with group size",
			mutate:  func(c *Config) { c.GroupSize, c.CreateWidth = 2, 2 },
			wantErr: "step loop",
		},
		{
			name:    "with step pause",
			mutate:  func(c *Config) { c.StepPause, c.CreateWidth = time.Second, 2 },
			wantErr: "step loop",
		},
		{
			name:    "with prefetch",
			mutate:  func(c *Config) { c.Prefetch, c.CreateWidth = true, 2 },
			wantErr: "step loop",
		},
		{
			name:    "valid equal to width",
			mutate:  func(c *Config) { c.CreateWidth = 4 },
			wantErr: "",
		},
		{
			name:    "valid zero default",
			mutate:  func(c *Config) { c.CreateWidth = 0 },
			wantErr: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseConfig(t, newFake(), nil)
			cfg.Mode, cfg.Park = ModeSteps, ParkSuspend
			cfg.Width, cfg.Rollouts, cfg.Steps = 4, 1, 1
			tc.mutate(&cfg)
			err := cfg.validate()
			switch {
			case tc.wantErr == "" && err != nil:
				t.Errorf("validate() = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Errorf("validate() = %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

// SL-7: create_width is declared in LoaderLabelKeys, omitted when 0, and
// rejected as an operator -label.
func TestSL7CreateWidthLabel(t *testing.T) {
	if !slices.Contains(LoaderLabelKeys, "create_width") {
		t.Fatal("LoaderLabelKeys lacks create_width")
	}
	cfg := baseConfig(t, newFake(), nil)
	cfg.Mode, cfg.Park, cfg.Width, cfg.Rollouts, cfg.Steps = ModeSteps, ParkSuspend, 4, 1, 1
	if _, ok := cfg.labels()["create_width"]; ok {
		t.Errorf("create_width=0 must omit label, got %v", cfg.labels())
	}
	cfg.CreateWidth = 2
	if got := cfg.labels()["create_width"]; got != "2" {
		t.Errorf("create_width = %q, want 2", got)
	}
	cfg.CreateWidth = 0
	cfg.Labels = map[string]string{"create_width": "2"}
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "label create_width") {
		t.Errorf("validate() with -label create_width = %v, want refused", err)
	}
}

// TestCreateSemWaitMetrics verifies that when CreateWidth < Width, EventTTFI
// and EventTTFIC record create_sem_wait_ms and end-to-end latency including
// semaphore wait, BuildReport surfaces them on HeadlineBaseline, and runs with
// CreateWidth == 0 omit them.
func TestCreateSemWaitMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &wakeLimitBackend{}
		// Use a tiny wrapper with a deterministic create delay so 2 of 4
		// concurrent tasks wait 50ms on createSem (CreateWidth=2, Width=4).
		cb := &delayedCreateBackend{Backend: b, delay: 50 * time.Millisecond}
		var buf bytes.Buffer
		cfg := baseConfig(t, cb, &buf)
		cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, ParkSuspend, true
		cfg.Width, cfg.CreateWidth, cfg.Rollouts, cfg.Steps = 4, 2, 1, 1
		cfg.Instances = instances(4)
		cfg.Trajectory = &Trajectory{Name: "t", Steps: []Step{{Name: "probe", Run: "true"}}}

		sum, err := Run(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if sum.Failed != 0 {
			t.Fatalf("failed = %d, want 0", sum.Failed)
		}

		evs := parseEvents(t, buf.String())
		var waited, ttfiCount, ttficCount int
		for _, ev := range evs {
			switch ev.Event {
			case EventTTFI:
				ttfiCount++
				w, ok := ev.Metrics["create_sem_wait_ms"]
				if !ok {
					t.Fatalf("EventTTFI missing create_sem_wait_ms metric: %v", ev.Metrics)
				}
				e2e, ok := ev.Metrics["ttfi_with_create_sem_ms"]
				if !ok {
					t.Fatalf("EventTTFI missing ttfi_with_create_sem_ms metric: %v", ev.Metrics)
				}
				if w >= 40 {
					waited++
				}
				if e2e < ev.DurMS+w-0.2 {
					t.Errorf("ttfi_with_create_sem_ms=%v < dur_ms(%v)+wait(%v)", e2e, ev.DurMS, w)
				}
			case EventTTFIC:
				ttficCount++
				if _, ok := ev.Metrics["ttfic_with_create_sem_ms"]; !ok {
					t.Fatalf("EventTTFIC missing ttfic_with_create_sem_ms metric: %v", ev.Metrics)
				}
			}
		}
		if ttfiCount != 4 || ttficCount != 4 {
			t.Fatalf("got ttfi=%d ttfic=%d, want 4 each", ttfiCount, ttficCount)
		}
		if waited < 2 {
			t.Errorf("only %d of 4 creates waited >=40ms on createSem, want >=2", waited)
		}

		evPath := filepath.Join(t.TempDir(), "events.jsonl")
		if err := os.WriteFile(evPath, buf.Bytes(), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		rep, err := BuildReport(evPath)
		if err != nil {
			t.Fatalf("BuildReport: %v", err)
		}
		if rep.Headline == nil {
			t.Fatal("Headline is nil")
		}
		if rep.Headline.CreateSemWaitP99MS < 40 {
			t.Errorf("Headline.CreateSemWaitP99MS = %v, want >= 40", rep.Headline.CreateSemWaitP99MS)
		}
		if rep.Headline.TTFIWithCreateSemP99MS < rep.Headline.TTFIP99MS+40-0.5 {
			t.Errorf("Headline.TTFIWithCreateSemP99MS = %v, want >= TTFIP99(%v)+40", rep.Headline.TTFIWithCreateSemP99MS, rep.Headline.TTFIP99MS)
		}
		var md bytes.Buffer
		rep.WriteMarkdown(&md)
		if !strings.Contains(md.String(), "Loader Create-Semaphore Wait") {
			t.Errorf("markdown report missing Loader Create-Semaphore Wait row")
		}
	})

	t.Run("omitted when CreateWidth is 0", func(t *testing.T) {
		var buf bytes.Buffer
		cfg := baseConfig(t, newFake(), &buf)
		cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, ParkSuspend, true
		cfg.Width, cfg.CreateWidth, cfg.Rollouts, cfg.Steps = 4, 0, 1, 1
		cfg.Instances = instances(4)
		if _, err := Run(t.Context(), cfg); err != nil {
			t.Fatalf("Run: %v", err)
		}
		for _, ev := range parseEvents(t, buf.String()) {
			if ev.Event == EventTTFI {
				if _, ok := ev.Metrics["create_sem_wait_ms"]; ok {
					t.Errorf("unexpected create_sem_wait_ms when CreateWidth=0: %v", ev.Metrics)
				}
			}
		}
	})

	t.Run("barrier mode does not double count replay wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := newColdStartBackend()
			b.coldDelay = 50 * time.Millisecond
			var buf bytes.Buffer
			cfg := baseConfig(t, b, &buf)
			cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, ParkSuspend, false
			cfg.Width, cfg.CreateWidth, cfg.Rollouts, cfg.Steps = 4, 2, 1, 1
			cfg.Instances = instances(4)
			cfg.Trajectory = &Trajectory{Name: "t", Steps: []Step{{Name: "probe", Run: "true"}}}

			sum, err := Run(t.Context(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if sum.Failed != 0 {
				t.Fatalf("failed = %d, want 0", sum.Failed)
			}

			var waited, ttfiCount, ttficCount int
			for _, ev := range parseEvents(t, buf.String()) {
				switch ev.Event {
				case EventTTFI:
					ttfiCount++
					w, ok := ev.Metrics["create_sem_wait_ms"]
					if !ok {
						t.Fatalf("EventTTFI missing create_sem_wait_ms: %v", ev.Metrics)
					}
					e2e, ok := ev.Metrics["ttfi_with_create_sem_ms"]
					if !ok {
						t.Fatalf("EventTTFI missing ttfi_with_create_sem_ms: %v", ev.Metrics)
					}
					if w == 50 {
						waited++
					}
					if e2e != ev.DurMS {
						t.Errorf("barrier mode EventTTFI ttfi_with_create_sem_ms=%v, want dur_ms=%v (wait=%v already included)", e2e, ev.DurMS, w)
					}
				case EventTTFIC:
					ttficCount++
					e2e, ok := ev.Metrics["ttfic_with_create_sem_ms"]
					if !ok {
						t.Fatalf("EventTTFIC missing ttfic_with_create_sem_ms: %v", ev.Metrics)
					}
					if e2e != ev.DurMS {
						t.Errorf("barrier mode EventTTFIC ttfic_with_create_sem_ms=%v, want dur_ms=%v (wait already included)", e2e, ev.DurMS)
					}
				}
			}
			if ttfiCount != 4 || ttficCount != 4 {
				t.Fatalf("got ttfi=%d ttfic=%d, want 4 each", ttfiCount, ttficCount)
			}
			if waited != 2 {
				t.Errorf("got %d tasks with create_sem_wait_ms=50, want 2", waited)
			}

			evPath := filepath.Join(t.TempDir(), "events.jsonl")
			if err := os.WriteFile(evPath, buf.Bytes(), 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			rep, err := BuildReport(evPath)
			if err != nil {
				t.Fatalf("BuildReport: %v", err)
			}
			if rep.Headline.CreateSemWaitP99MS != 50 {
				t.Errorf("Headline.CreateSemWaitP99MS = %v, want 50", rep.Headline.CreateSemWaitP99MS)
			}
			if rep.Headline.TTFIP99MS != 50 {
				t.Errorf("Headline.TTFIP99MS = %v, want 50", rep.Headline.TTFIP99MS)
			}
			if rep.Headline.TTFIWithCreateSemP99MS != 50 {
				t.Errorf("Headline.TTFIWithCreateSemP99MS = %v, want 50 (must not double-count)", rep.Headline.TTFIWithCreateSemP99MS)
			}
		})
	})

	t.Run("adopt barrier acquires createSem once and does not double count", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := &adoptCreateWidthBackend{
				coldStartBackend: newColdStartBackend(),
				existing:         map[string]bool{},
			}
			b.createDelay = 50 * time.Millisecond
			b.coldDelay = 50 * time.Millisecond
			var buf bytes.Buffer
			cfg := baseConfig(t, b, &buf)
			cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, ParkSuspend, false
			cfg.Adopt, cfg.Keep = true, true
			cfg.Width, cfg.CreateWidth, cfg.Rollouts, cfg.Steps = 6, 2, 1, 1
			cfg.Instances = instances(6)
			cfg.Trajectory = &Trajectory{Name: "t", Steps: []Step{{Name: "probe", Run: "true"}}}
			for _, in := range cfg.Instances[:2] {
				b.existing[EnvID(cfg.RunID, in.InstanceID, 0)] = true
			}

			sum, err := Run(t.Context(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if sum.Tasks != 6 || sum.Failed != 0 {
				t.Fatalf("summary = %+v, want 6 tasks and 0 failures", sum)
			}
			if got := b.maxCreateInflight.Load(); got > 2 {
				t.Errorf("maxCreateInflight = %d, want <= 2", got)
			}
			if got := b.maxColdInflight.Load(); got != 2 {
				t.Errorf("maxColdInflight = %d, want 2", got)
			}

			var wakeCount, ttfiCount, ttficCount, waited int
			for _, ev := range parseEvents(t, buf.String()) {
				switch ev.Event {
				case EventWake:
					wakeCount++
					if _, ok := ev.Metrics["create_sem_wait_ms"]; ok {
						t.Errorf("adopted EventWake should not record create_sem_wait_ms: %v", ev.Metrics)
					}
				case EventTTFI:
					ttfiCount++
					w, ok := ev.Metrics["create_sem_wait_ms"]
					if !ok {
						t.Fatalf("fallback EventTTFI missing create_sem_wait_ms: %v", ev.Metrics)
					}
					if w > 50 {
						t.Errorf("fallback EventTTFI create_sem_wait_ms=%v > 50 (createSem acquired twice)", w)
					}
					if w == 50 {
						waited++
					}
					if got := ev.Metrics["ttfi_with_create_sem_ms"]; got != ev.DurMS {
						t.Errorf("adopt barrier EventTTFI ttfi_with_create_sem_ms=%v, want dur_ms=%v", got, ev.DurMS)
					}
				case EventTTFIC:
					ttficCount++
					if got := ev.Metrics["ttfic_with_create_sem_ms"]; got != ev.DurMS {
						t.Errorf("adopt barrier EventTTFIC ttfic_with_create_sem_ms=%v, want dur_ms=%v", got, ev.DurMS)
					}
				}
			}
			if wakeCount != 2 || ttfiCount != 4 || ttficCount != 4 {
				t.Fatalf("got wake=%d ttfi=%d ttfic=%d, want 2/4/4", wakeCount, ttfiCount, ttficCount)
			}
			if waited != 2 {
				t.Errorf("got %d fallback tasks with create_sem_wait_ms=50, want 2", waited)
			}
		})
	})

	t.Run("adopt park-each records pre-createStart wait only on fallback creates", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := &adoptCreateWidthBackend{
				coldStartBackend: newColdStartBackend(),
				existing:         map[string]bool{},
			}
			b.createDelay = 50 * time.Millisecond
			var buf bytes.Buffer
			cfg := baseConfig(t, b, &buf)
			cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, ParkSuspend, true
			cfg.Adopt, cfg.Keep = true, true
			cfg.Width, cfg.CreateWidth, cfg.Rollouts, cfg.Steps = 6, 2, 1, 1
			cfg.Instances = instances(6)
			cfg.Trajectory = &Trajectory{Name: "t", Steps: []Step{{Name: "probe", Run: "true"}}}
			for _, in := range cfg.Instances[:2] {
				b.existing[EnvID(cfg.RunID, in.InstanceID, 0)] = true
			}

			sum, err := Run(t.Context(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if sum.Tasks != 6 || sum.Failed != 0 {
				t.Fatalf("summary = %+v, want 6 tasks and 0 failures", sum)
			}

			var wakeCount, ttfiCount, ttficCount, waited int
			for _, ev := range parseEvents(t, buf.String()) {
				switch ev.Event {
				case EventWake:
					wakeCount++
					if _, ok := ev.Metrics["create_sem_wait_ms"]; ok {
						t.Errorf("adopted EventWake should not record create_sem_wait_ms: %v", ev.Metrics)
					}
				case EventTTFI:
					ttfiCount++
					w := ev.Metrics["create_sem_wait_ms"]
					if w == 50 {
						waited++
					}
					if got, want := ev.Metrics["ttfi_with_create_sem_ms"], ev.DurMS+w; got != want {
						t.Errorf("adopt park-each EventTTFI ttfi_with_create_sem_ms=%v, want %v", got, want)
					}
				case EventTTFIC:
					ttficCount++
					if _, ok := ev.Metrics["ttfic_with_create_sem_ms"]; !ok {
						t.Errorf("adopt park-each EventTTFIC missing ttfic_with_create_sem_ms")
					}
				}
			}
			if wakeCount != 2 || ttfiCount != 4 || ttficCount != 4 {
				t.Fatalf("got wake=%d ttfi=%d ttfic=%d, want 2/4/4", wakeCount, ttfiCount, ttficCount)
			}
			if waited != 2 {
				t.Errorf("got %d fallback tasks with create_sem_wait_ms=50, want 2", waited)
			}
		})
	})

	t.Run("omitted on failed first command", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := newColdStartBackend()
			b.createDelay = 50 * time.Millisecond
			b.coldErr = errors.New("cold boot failed")
			var buf bytes.Buffer
			cfg := baseConfig(t, b, &buf)
			cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, ParkSuspend, true
			cfg.Width, cfg.CreateWidth, cfg.Rollouts, cfg.Steps = 4, 2, 1, 1
			cfg.Instances = instances(4)
			cfg.Trajectory = &Trajectory{Name: "t", Steps: []Step{{Name: "probe", Run: "true"}}}

			sum, err := Run(t.Context(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if sum.Failed != 4 {
				t.Fatalf("failed = %d, want 4", sum.Failed)
			}

			var ttfiCount, ttficCount int
			for _, ev := range parseEvents(t, buf.String()) {
				switch ev.Event {
				case EventTTFI:
					ttfiCount++
					if ev.OK {
						t.Fatalf("EventTTFI OK=true, want false")
					}
					for _, k := range []string{"create_sem_wait_ms", "ttfi_with_create_sem_ms"} {
						if _, ok := ev.Metrics[k]; ok {
							t.Errorf("failed EventTTFI unexpectedly recorded %s: %v", k, ev.Metrics)
						}
					}
				case EventTTFIC:
					ttficCount++
					if ev.OK {
						t.Fatalf("EventTTFIC OK=true, want false")
					}
					if _, ok := ev.Metrics["ttfic_with_create_sem_ms"]; ok {
						t.Errorf("failed EventTTFIC unexpectedly recorded ttfic_with_create_sem_ms: %v", ev.Metrics)
					}
				}
			}
			if ttfiCount != 4 || ttficCount != 4 {
				t.Fatalf("got ttfi=%d ttfic=%d, want 4 each", ttfiCount, ttficCount)
			}

			evPath := filepath.Join(t.TempDir(), "events.jsonl")
			if err := os.WriteFile(evPath, buf.Bytes(), 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			rep, err := BuildReport(evPath)
			if err != nil {
				t.Fatalf("BuildReport: %v", err)
			}
			if rep.Headline != nil {
				if rep.Headline.TTFIP99MS != 0 || rep.Headline.CreateSemWaitP99MS != 0 || rep.Headline.TTFIWithCreateSemP99MS != 0 {
					t.Errorf("failed run reported non-zero TTFI/createSem metrics: ttfi=%v wait=%v with_sem=%v",
						rep.Headline.TTFIP99MS, rep.Headline.CreateSemWaitP99MS, rep.Headline.TTFIWithCreateSemP99MS)
				}
			}
		})
	})
}

type delayedCreateBackend struct {
	Backend
	delay time.Duration
}

func (d *delayedCreateBackend) Create(ctx context.Context, id, image string) (Sandbox, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(d.delay):
	}
	return d.Backend.Create(ctx, id, image)
}
