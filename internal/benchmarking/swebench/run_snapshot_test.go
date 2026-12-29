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
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	env "github.com/agent-substrate/env/clients/go"
	"github.com/agent-substrate/env/guest"
	"github.com/agent-substrate/env/internal/apiservice"
	"github.com/agent-substrate/env/internal/ate"
	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/internaltest/fakecontrol"
	"github.com/agent-substrate/env/internal/internaltest/fakerouter"
	"github.com/agent-substrate/env/internal/portproxy"
	"github.com/agent-substrate/env/internal/unknownfields"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type snapCreateCall struct {
	envID      string
	snapshotID string
}

type snapSeedCall struct {
	id         string
	snapshotID string
	image      string
}

type snapDeleteCall struct {
	snapshotID  string
	ctxErr      error
	hasDeadline bool
	liveSeeded  []string
	activeDels  int32
}

// snapshotFake is an in-memory Backend + Snapshotter that tracks strict
// ordering between environment deletes and snapshot deletes and supports
// per-operation hooks for deterministic concurrency and failure tests.
type snapshotFake struct {
	*fakeBackend

	smu           sync.Mutex
	snapCreates   []snapCreateCall
	snapSeeds     []snapSeedCall
	snapDeletes   []snapDeleteCall
	storedSnaps   map[string]bool
	liveSeeded    map[string]string // envID -> snapshotID
	ops           []string
	activeEnvDels atomic.Int32
	snapDelBegun  atomic.Bool
	envDelAfter   atomic.Int32

	onCreateHook         func(ctx context.Context, id, image string) error
	onCreateFromSnapHook func(ctx context.Context, id, snapshotID, image string) error
	onCreateSnapHook     func(ctx context.Context, envID, snapshotID string) error
	onDeleteSnapHook     func(ctx context.Context, snapshotID string) error
	onRunHook            func(ctx context.Context, id, cmd string, seeded bool) (Result, bool, error)
	onDeleteEnvHook      func(ctx context.Context, id string) error
	onDeleteByIDHook     func(ctx context.Context, id string)
}

func newSnapshotFake() *snapshotFake {
	return &snapshotFake{
		fakeBackend: newFake(),
		storedSnaps: map[string]bool{},
		liveSeeded:  map[string]string{},
	}
}

func (f *snapshotFake) recordOp(op string) {
	f.smu.Lock()
	f.ops = append(f.ops, op)
	f.smu.Unlock()
}

func (f *snapshotFake) Create(ctx context.Context, id, image string) (Sandbox, error) {
	if f.onCreateHook != nil {
		if err := f.onCreateHook(ctx, id, image); err != nil {
			return nil, err
		}
	}
	sb, err := f.fakeBackend.Create(ctx, id, image)
	if err != nil {
		return nil, err
	}
	f.recordOp("create:" + id)
	return &snapshotFakeSandbox{fakeSandbox: sb.(*fakeSandbox), sf: f}, nil
}

func (f *snapshotFake) CreateSnapshot(ctx context.Context, envID, snapshotID string) error {
	f.smu.Lock()
	f.snapCreates = append(f.snapCreates, snapCreateCall{envID: envID, snapshotID: snapshotID})
	f.ops = append(f.ops, "snap_create:"+envID+":"+snapshotID)
	f.smu.Unlock()
	if f.onCreateSnapHook != nil {
		if err := f.onCreateSnapHook(ctx, envID, snapshotID); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	f.smu.Lock()
	f.storedSnaps[snapshotID] = true
	f.smu.Unlock()
	return nil
}

func (f *snapshotFake) CreateFromSnapshot(ctx context.Context, id, snapshotID, image string) (Sandbox, error) {
	f.smu.Lock()
	f.snapSeeds = append(f.snapSeeds, snapSeedCall{id: id, snapshotID: snapshotID, image: image})
	exists := f.storedSnaps[snapshotID]
	f.smu.Unlock()
	if f.onCreateFromSnapHook != nil {
		if err := f.onCreateFromSnapHook(ctx, id, snapshotID, image); err != nil {
			return nil, err
		}
	}
	if !exists {
		return nil, status.Errorf(codes.NotFound, "snapshot %s not found", snapshotID)
	}
	f.bumpAwake(1)
	f.smu.Lock()
	f.liveSeeded[id] = snapshotID
	f.ops = append(f.ops, "create_from_snap:"+id+":"+snapshotID)
	f.smu.Unlock()
	return &snapshotFakeSandbox{
		fakeSandbox: &fakeSandbox{b: f.fakeBackend, id: id},
		sf:          f,
		seeded:      true,
	}, nil
}

func (f *snapshotFake) Delete(ctx context.Context, id string) error {
	if f.snapDelBegun.Load() {
		f.envDelAfter.Add(1)
	}
	f.activeEnvDels.Add(1)
	defer f.activeEnvDels.Add(-1)
	if f.onDeleteByIDHook != nil {
		f.onDeleteByIDHook(ctx, id)
	}
	f.recordOp("delete_by_id:" + id)
	return f.fakeBackend.Delete(ctx, id)
}

func (f *snapshotFake) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	f.snapDelBegun.Store(true)
	_, hasDeadline := ctx.Deadline()
	active := f.activeEnvDels.Load()
	f.smu.Lock()
	var borrowers []string
	for envID, sid := range f.liveSeeded {
		if sid == snapshotID {
			borrowers = append(borrowers, envID)
		}
	}
	slices.Sort(borrowers)
	f.snapDeletes = append(f.snapDeletes, snapDeleteCall{
		snapshotID:  snapshotID,
		ctxErr:      ctx.Err(),
		hasDeadline: hasDeadline,
		liveSeeded:  borrowers,
		activeDels:  active,
	})
	f.ops = append(f.ops, "snap_delete:"+snapshotID)
	exists := f.storedSnaps[snapshotID]
	f.smu.Unlock()

	if f.onDeleteSnapHook != nil {
		if err := f.onDeleteSnapHook(ctx, snapshotID); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !exists {
		return status.Errorf(codes.NotFound, "snapshot %s not found", snapshotID)
	}
	if len(borrowers) > 0 {
		return status.Errorf(codes.FailedPrecondition, "snapshot %s still borrowed by %v", snapshotID, borrowers)
	}
	f.smu.Lock()
	delete(f.storedSnaps, snapshotID)
	f.smu.Unlock()
	return nil
}

type snapshotFakeSandbox struct {
	*fakeSandbox
	sf     *snapshotFake
	seeded bool
}

func (s *snapshotFakeSandbox) Run(ctx context.Context, command string, timeout time.Duration) (Result, error) {
	if s.sf.onRunHook != nil {
		if res, handled, err := s.sf.onRunHook(ctx, s.id, command, s.seeded); handled {
			if err == nil {
				s.sf.recordOp("run:" + s.id + ":" + command)
			}
			return res, err
		}
	}
	res, err := s.fakeSandbox.Run(ctx, command, timeout)
	if err == nil {
		s.sf.recordOp("run:" + s.id + ":" + command)
	}
	return res, err
}

func (s *snapshotFakeSandbox) Delete(ctx context.Context) error {
	if s.sf.snapDelBegun.Load() {
		s.sf.envDelAfter.Add(1)
	}
	s.sf.activeEnvDels.Add(1)
	defer s.sf.activeEnvDels.Add(-1)
	if s.sf.onDeleteEnvHook != nil {
		if err := s.sf.onDeleteEnvHook(ctx, s.id); err != nil {
			return err
		}
	}
	err := s.fakeSandbox.Delete(ctx)
	if err == nil {
		s.sf.smu.Lock()
		delete(s.sf.liveSeeded, s.id)
		s.sf.ops = append(s.sf.ops, "delete_env:"+s.id)
		s.sf.smu.Unlock()
	}
	return err
}

type adoptSnapshotFake struct {
	*snapshotFake
}

func (a *adoptSnapshotFake) Adopt(context.Context, string) (Sandbox, error) {
	return nil, status.Error(codes.NotFound, "missing")
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func mustParseSnapshotTraj(t *testing.T, yamlSrc string) *Trajectory {
	t.Helper()
	traj, err := ParseTrajectory([]byte(yamlSrc))
	if err != nil {
		t.Fatalf("ParseTrajectory: %v", err)
	}
	return traj
}

func defaultSnapshotTraj(t *testing.T) *Trajectory {
	t.Helper()
	return mustParseSnapshotTraj(t, `
name: snap-traj
setup:
  - name: setup1
    run: "setup-1"
reset:
  - name: rst
    run: "reset-cmd"
steps:
  - name: work
    run: "work-cmd"
    reward: true
`)
}

func countMapSum(m map[string]int) int {
	total := 0
	for _, v := range m {
		total += v
	}
	return total
}

// TestSL37SnapshotAfterSetupSeedsRollouts checks SL-37: seeding across barrier
// and -park-each, all supported park modes, multi-step delete and suspend,
// multi-step Setup, rollouts=1, snapshot key separation, leader wake retry and
// wake_sem_wait_ms, CreateTimeout on CreateSnapshot, and CreateFromSnapshot
// failure cleanup.
func TestSL37SnapshotAfterSetupSeedsRollouts(t *testing.T) {
	traj := defaultSnapshotTraj(t)

	for _, tc := range []struct {
		name     string
		park     Park
		parkEach bool
		steps    int
		rollouts int
		wantCold int
		wantSeed int
		wantRst  int
	}{
		{name: "none barrier", park: ParkNone, parkEach: false, steps: 2, rollouts: 3, wantCold: 1, wantSeed: 2, wantRst: 3},
		{name: "delete barrier 2 steps", park: ParkDelete, parkEach: false, steps: 2, rollouts: 3, wantCold: 1, wantSeed: 5, wantRst: 0},
		{name: "delete park-each 2 steps", park: ParkDelete, parkEach: true, steps: 2, rollouts: 3, wantCold: 1, wantSeed: 5, wantRst: 0},
		{name: "suspend barrier 2 steps", park: ParkSuspend, parkEach: false, steps: 2, rollouts: 3, wantCold: 1, wantSeed: 2, wantRst: 3},
		{name: "suspend park-each 2 steps", park: ParkSuspend, parkEach: true, steps: 2, rollouts: 3, wantCold: 1, wantSeed: 2, wantRst: 3},
		{name: "suspend-sync barrier", park: ParkSuspendSync, parkEach: false, steps: 2, rollouts: 2, wantCold: 1, wantSeed: 1, wantRst: 2},
		{name: "suspend-sync park-each", park: ParkSuspendSync, parkEach: true, steps: 2, rollouts: 2, wantCold: 1, wantSeed: 1, wantRst: 2},
		{name: "suspend-async barrier", park: ParkSuspendAsync, parkEach: false, steps: 2, rollouts: 2, wantCold: 1, wantSeed: 1, wantRst: 2},
		{name: "suspend-async park-each", park: ParkSuspendAsync, parkEach: true, steps: 2, rollouts: 2, wantCold: 1, wantSeed: 1, wantRst: 2},
		{name: "rollouts=1 1 step", park: ParkDelete, parkEach: false, steps: 1, rollouts: 1, wantCold: 1, wantSeed: 0, wantRst: 0},
		{name: "rollouts=1 2 steps delete", park: ParkDelete, parkEach: false, steps: 2, rollouts: 1, wantCold: 1, wantSeed: 1, wantRst: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSnapshotFake()
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = traj
			cfg.Mode = ModeSteps
			cfg.Park = tc.park
			cfg.ParkEach = tc.parkEach
			cfg.SnapshotAfterSetup = true
			cfg.Instances = instances(1)
			cfg.Rollouts = tc.rollouts
			cfg.Steps = tc.steps
			cfg.Width = 4

			sum, err := Run(context.Background(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			wantTasks := tc.rollouts * tc.steps
			if sum.Tasks != wantTasks || sum.Failed != 0 || sum.Rewarded != wantTasks {
				t.Fatalf("summary = %+v, want tasks=%d failed=0 rewarded=%d", sum, wantTasks, wantTasks)
			}
			if got := countMapSum(f.created); got != tc.wantCold {
				t.Errorf("cold creates = %d, want %d", got, tc.wantCold)
			}
			if got := len(f.snapSeeds); got != tc.wantSeed {
				t.Errorf("seeded creates = %d, want %d", got, tc.wantSeed)
			}
			if len(f.snapCreates) != 1 {
				t.Fatalf("snapCreates = %v, want 1", f.snapCreates)
			}
			snapID := f.snapCreates[0].snapshotID
			if len(f.snapDeletes) != 1 || f.snapDeletes[0].snapshotID != snapID {
				t.Errorf("snapDeletes = %+v, want 1 for %s", f.snapDeletes, snapID)
			}

			var setups, resets, step2SeededTasks int
			for _, ev := range parseEvents(t, out.String()) {
				if ev.Event == EventStep && ev.Name == "setup1" {
					setups++
				}
				if ev.Event == EventStep && ev.Name == "rst" {
					resets++
				}
				if ev.Event == EventTask && ev.Step == 2 && ev.Snapshot != "" {
					step2SeededTasks++
				}
			}
			if setups != 1 {
				t.Errorf("setup1 ran %d times, want 1", setups)
			}
			if resets != tc.wantRst {
				t.Errorf("rst ran %d times, want %d", resets, tc.wantRst)
			}
			if tc.steps == 2 {
				wantStep2Seeded := 0
				if tc.park == ParkDelete {
					wantStep2Seeded = tc.rollouts
				}
				if step2SeededTasks != wantStep2Seeded {
					t.Errorf("step 2 tasks with snapshot = %d, want %d", step2SeededTasks, wantStep2Seeded)
				}
			}
		})
	}

	t.Run("multi-step setup snapshots only after last setup step", func(t *testing.T) {
		multi := mustParseSnapshotTraj(t, `
name: multi-setup
setup:
  - name: s1
    run: "setup-a"
  - name: s2
    run: "setup-b"
steps:
  - name: work
    run: "work-cmd"
    reward: true
`)
		f := newSnapshotFake()
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = multi
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 2, 1, 2

		sum, err := Run(context.Background(), cfg)
		if err != nil || sum.Failed != 0 {
			t.Fatalf("Run = (%+v, %v), want 0 failures", sum, err)
		}
		leader := f.snapCreates[0].envID
		idxA := slices.Index(f.ops, "run:"+leader+":setup-a")
		idxB := slices.Index(f.ops, "run:"+leader+":setup-b")
		idxSnap := slices.IndexFunc(f.ops, func(s string) bool { return strings.HasPrefix(s, "snap_create:"+leader+":") })
		idxWork := slices.Index(f.ops, "run:"+leader+":work-cmd")
		if !(idxA >= 0 && idxA < idxB && idxB < idxSnap && idxSnap < idxWork) {
			t.Fatalf("unexpected op order (a=%d b=%d snap=%d work=%d): %v", idxA, idxB, idxSnap, idxWork, f.ops)
		}
		for _, op := range f.ops {
			if (strings.HasSuffix(op, ":setup-a") || strings.HasSuffix(op, ":setup-b")) && !strings.HasPrefix(op, "run:"+leader+":") {
				t.Errorf("seeded rollout ran setup: %s", op)
			}
		}
	})

	t.Run("distinct keys for trajectory mix and same-name different setup", func(t *testing.T) {
		for _, sameName := range []bool{false, true} {
			nameB := "traj-b"
			if sameName {
				nameB = "traj-a"
			}
			tA := mustParseSnapshotTraj(t, `
name: traj-a
setup:
  - name: init
    run: "setup-a"
steps:
  - name: work
    run: "work-a"
    reward: true
`)
			tB := mustParseSnapshotTraj(t, fmt.Sprintf(`
name: %s
setup:
  - name: init
    run: "setup-b"
steps:
  - name: work
    run: "work-b"
    reward: true
`, nameB))
			f := newSnapshotFake()
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = nil
			cfg.Trajectories = []*Trajectory{tA, tB}
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 4, 1, 4

			sum, err := Run(context.Background(), cfg)
			if err != nil || sum.Failed != 0 {
				t.Fatalf("sameName=%v: Run = (%+v, %v)", sameName, sum, err)
			}
			if len(f.snapCreates) != 2 || len(f.snapSeeds) != 2 {
				t.Fatalf("sameName=%v: snapCreates=%d snapSeeds=%d, want 2 and 2", sameName, len(f.snapCreates), len(f.snapSeeds))
			}
			if f.snapCreates[0].snapshotID == f.snapCreates[1].snapshotID {
				t.Fatalf("sameName=%v: duplicate snapshot ID %s", sameName, f.snapCreates[0].snapshotID)
			}
		}
	})

	t.Run("distinct keys for two instances sharing one image", func(t *testing.T) {
		f := newSnapshotFake()
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances = instances(2) // both use reg/img@goodDigest
		cfg.Rollouts, cfg.Steps, cfg.Width = 2, 1, 4

		sum, err := Run(context.Background(), cfg)
		if err != nil || sum.Failed != 0 {
			t.Fatalf("Run = (%+v, %v)", sum, err)
		}
		if len(f.snapCreates) != 2 || len(f.snapSeeds) != 2 {
			t.Fatalf("snapCreates=%d snapSeeds=%d, want 2 and 2", len(f.snapCreates), len(f.snapSeeds))
		}
	})

	t.Run("distinct keys for different image and different name with identical setup", func(t *testing.T) {
		instA := instances(1)[0]
		instB := instA
		instB.Image = "reg/other@sha256:" + strings.Repeat("b", 64)
		if makeSnapshotKey(instA, traj) == makeSnapshotKey(instB, traj) {
			t.Fatal("same instanceID with different image produced identical snapshotKey")
		}

		makeNamed := func(name string) *Trajectory {
			return mustParseSnapshotTraj(t, fmt.Sprintf(`
name: %s
setup:
  - name: init
    run: "same-setup"
steps:
  - name: work
    run: "work-cmd"
    reward: true
`, name))
		}
		tA, tB := makeNamed("name-a"), makeNamed("name-b")
		if makeSnapshotKey(instA, tA) == makeSnapshotKey(instA, tB) {
			t.Fatal("different trajectory names with identical setup produced identical snapshotKey")
		}
		f := newSnapshotFake()
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = nil
		cfg.Trajectories = []*Trajectory{tA, tB}
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = []Instance{instA}, 4, 1, 4
		sum, err := Run(context.Background(), cfg)
		if err != nil || sum.Failed != 0 {
			t.Fatalf("Run = (%+v, %v)", sum, err)
		}
		if len(f.snapCreates) != 2 || len(f.snapSeeds) != 2 {
			t.Fatalf("snapCreates=%d snapSeeds=%d, want 2 and 2", len(f.snapCreates), len(f.snapSeeds))
		}
	})

	t.Run("distinct keys for binary non-UTF-8 write.file payloads", func(t *testing.T) {
		loadBin := func(sub string, payload []byte) *Trajectory {
			dir := filepath.Join(t.TempDir(), sub)
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "blob.bin"), payload, 0o644); err != nil {
				t.Fatal(err)
			}
			yamlPath := filepath.Join(dir, "t.yaml")
			src := "name: bin\nsetup:\n  - name: put\n    write:\n      path: /tmp/blob\n      file: blob.bin\nsteps:\n  - name: work\n    run: work-cmd\n    reward: true\n"
			if err := os.WriteFile(yamlPath, []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			tr, err := LoadTrajectoryFile(yamlPath)
			if err != nil {
				t.Fatalf("LoadTrajectoryFile(%s): %v", yamlPath, err)
			}
			return tr
		}
		t1 := loadBin("d1", []byte{0x80, 0x01, 0xff})
		t2 := loadBin("d2", []byte{0x81, 0x01, 0xfe})
		inst := instances(1)[0]
		if makeSnapshotKey(inst, t1) == makeSnapshotKey(inst, t2) {
			t.Fatal("distinct non-UTF-8 binary write.file payloads collided in makeSnapshotKey")
		}
		f := newSnapshotFake()
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = nil
		cfg.Trajectories = []*Trajectory{t1, t2}
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = []Instance{inst}, 4, 1, 4
		sum, err := Run(context.Background(), cfg)
		if err != nil || sum.Failed != 0 {
			t.Fatalf("Run = (%+v, %v)", sum, err)
		}
		if len(f.snapCreates) != 2 || len(f.snapSeeds) != 2 {
			t.Fatalf("snapCreates=%d snapSeeds=%d, want 2 and 2", len(f.snapCreates), len(f.snapSeeds))
		}
	})

	t.Run("leader first step after snapshot retries transient error and records wake", func(t *testing.T) {
		f := newSnapshotFake()
		var leaderWorkAttempts atomic.Int32
		f.onRunHook = func(_ context.Context, _ string, cmd string, seeded bool) (Result, bool, error) {
			if !seeded && cmd == "work-cmd" {
				if leaderWorkAttempts.Add(1) <= 2 {
					return Result{}, true, status.Error(codes.Unavailable, "waking from snapshot")
				}
			}
			return Result{}, false, nil
		}
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkSuspend, true
		cfg.Instances, cfg.Rollouts, cfg.Steps = instances(1), 2, 1
		cfg.Width, cfg.WakeWidth = 2, 1
		cfg.WakeBackoff = time.Millisecond
		cfg.WakeBudget = time.Second

		sum, err := Run(context.Background(), cfg)
		if err != nil || sum.Failed != 0 {
			t.Fatalf("Run = (%+v, %v), want 0 failures", sum, err)
		}
		leader := f.snapCreates[0].envID
		var wakes []Event
		for _, ev := range parseEvents(t, out.String()) {
			if ev.Event == EventWake {
				wakes = append(wakes, ev)
			}
		}
		if len(wakes) != 1 {
			t.Fatalf("wake events = %+v, want 1", wakes)
		}
		w := wakes[0]
		if w.Env != leader || !w.OK || w.Attempts != 3 || w.Phase != PhaseSnapshotWake {
			t.Errorf("wake = %+v, want env=%s ok=true attempts=3 phase=%s", w, leader, PhaseSnapshotWake)
		}
		if _, ok := w.Metrics["wake_sem_wait_ms"]; !ok {
			t.Errorf("wake metrics = %v, want wake_sem_wait_ms", w.Metrics)
		}
		if _, ok := w.Metrics["wake_with_wake_sem_ms"]; !ok {
			t.Errorf("wake metrics = %v, want wake_with_wake_sem_ms", w.Metrics)
		}
	})

	t.Run("leader wakes once, releases wakeSem before Steps[1].Think, and does not retry Steps[1]", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			twoStep := mustParseSnapshotTraj(t, `
name: two-step-wake
setup:
  - name: setup1
    run: "setup-1"
steps:
  - name: w1
    run: "work-1"
  - name: w2
    think: 200ms
    run: "work-2"
    reward: true
`)
			f := newSnapshotFake()
			insts := instances(2)
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = twoStep
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkSuspend, true
			cfg.Instances, cfg.Rollouts, cfg.Steps = insts, 1, 1
			cfg.Width, cfg.WakeWidth = 2, 1
			cfg.WakeBackoff = time.Millisecond
			cfg.WakeBudget = time.Second

			leader0 := EnvID(cfg.RunID, insts[0].InstanceID, 0)
			leader1 := EnvID(cfg.RunID, insts[1].InstanceID, 0)
			var (
				ready       atomic.Int32
				bothSnapped = make(chan struct{})
				w2Attempts  atomic.Int32
				mu          sync.Mutex
				w1Start     = map[string]time.Time{}
				w1End       = map[string]time.Time{}
				w2Start     = map[string]time.Time{}
			)
			f.onCreateSnapHook = func(ctx context.Context, _, _ string) error {
				if ready.Add(1) == 2 {
					close(bothSnapped)
				}
				select {
				case <-bothSnapped:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			f.onRunHook = func(_ context.Context, id, cmd string, _ bool) (Result, bool, error) {
				switch cmd {
				case "work-1":
					mu.Lock()
					w1Start[id] = time.Now()
					mu.Unlock()
					time.Sleep(10 * time.Millisecond)
					mu.Lock()
					w1End[id] = time.Now()
					mu.Unlock()
					return Result{Stdout: "ok"}, true, nil
				case "work-2":
					mu.Lock()
					w2Start[id] = time.Now()
					mu.Unlock()
					if id == leader0 {
						w2Attempts.Add(1)
						return Result{}, true, status.Error(codes.Unavailable, "step 2 transient")
					}
					return Result{Stdout: "ok"}, true, nil
				}
				return Result{Stdout: "ok"}, true, nil
			}

			sum, err := Run(context.Background(), cfg)
			if err != nil || sum.Tasks != 2 || sum.Failed != 1 {
				t.Fatalf("Run = (%+v, %v), want 2 tasks, 1 failed", sum, err)
			}
			if got := w2Attempts.Load(); got != 1 {
				t.Errorf("Steps[1] attempts on leader0 = %d, want 1 (no retry)", got)
			}
			first, second := leader0, leader1
			if w1Start[second].Before(w1Start[first]) {
				first, second = second, first
			}
			if w1Start[second].Before(w1End[first]) {
				t.Errorf("second leader w1 started at %v before first w1 ended at %v", w1Start[second], w1End[first])
			}
			if !w1Start[second].Before(w2Start[first]) {
				t.Errorf("second leader w1 started at %v, want during first leader Steps[1].Think (before %v)", w1Start[second], w2Start[first])
			}
			wakesByEnv := map[string]int{}
			for _, ev := range parseEvents(t, out.String()) {
				if ev.Event == EventWake {
					wakesByEnv[ev.Env]++
					if ev.Phase != PhaseSnapshotWake {
						t.Errorf("wake phase = %q, want %q", ev.Phase, PhaseSnapshotWake)
					}
				}
			}
			if wakesByEnv[leader0] != 1 || wakesByEnv[leader1] != 1 {
				t.Errorf("wakesByEnv = %v, want 1 per leader", wakesByEnv)
			}
		})
	})

	t.Run("PaceStartToStart subtracts only prior step duration across CreateSnapshot", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			paced := mustParseSnapshotTraj(t, `
name: paced-snap
pace_start_to_start: true
setup:
  - name: s1
    run: "setup-1"
steps:
  - name: w1
    think: 100ms
    run: "work-1"
    reward: true
`)
			f := newSnapshotFake()
			var s1Start, w1Start time.Time
			f.onRunHook = func(_ context.Context, _, cmd string, _ bool) (Result, bool, error) {
				switch cmd {
				case "setup-1":
					s1Start = time.Now()
					time.Sleep(10 * time.Millisecond)
				case "work-1":
					w1Start = time.Now()
				}
				return Result{Stdout: "ok"}, true, nil
			}
			f.onCreateSnapHook = func(context.Context, string, string) error {
				time.Sleep(80 * time.Millisecond)
				return nil
			}
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = paced
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 1, 1, 1

			sum, err := Run(context.Background(), cfg)
			if err != nil || sum.Tasks != 1 || sum.Failed != 0 {
				t.Fatalf("Run = (%+v, %v), want 1 task, 0 failed", sum, err)
			}
			// 10ms Setup[0] + 80ms CreateSnapshot + (100ms - 10ms) think = 180ms.
			if got := w1Start.Sub(s1Start); got != 180*time.Millisecond {
				t.Errorf("s1->w1 = %v, want 180ms", got)
			}
		})
	})

	t.Run("CreateSnapshot respects CreateTimeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newSnapshotFake()
			f.onCreateSnapHook = func(ctx context.Context, _, _ string) error {
				<-ctx.Done()
				return ctx.Err()
			}
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = traj
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 2, 1, 2
			cfg.CreateTimeout = 25 * time.Millisecond

			start := time.Now()
			sum, err := Run(context.Background(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if elapsed := time.Since(start); elapsed < 25*time.Millisecond || elapsed > time.Second {
				t.Errorf("elapsed = %v, want bounded near 25ms", elapsed)
			}
			if sum.Tasks != 2 || sum.Failed != 1 {
				t.Errorf("summary = %+v, want 2 tasks, 1 failed", sum)
			}
			// DeadlineExceeded is a cut-off error, so teardown probes DeleteSnapshot.
			if len(f.snapDeletes) != 1 {
				t.Errorf("snapDeletes = %+v, want 1", f.snapDeletes)
			}
		})
	})

	t.Run("CreateFromSnapshot failure marks task failed and cleans up env without early snapshot delete", func(t *testing.T) {
		f := newSnapshotFake()
		var failedID string
		var failOnce sync.Once
		f.onCreateFromSnapHook = func(_ context.Context, id, _, _ string) error {
			var err error
			failOnce.Do(func() {
				failedID = id
				err = status.Error(codes.Unavailable, "seed create failed")
			})
			return err
		}
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 3, 1, 2

		sum, err := Run(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if sum.Tasks != 3 || sum.Failed != 1 {
			t.Fatalf("summary = %+v, want 3 tasks, 1 failed", sum)
		}
		if f.deletedByID[failedID] != 1 {
			t.Errorf("deletedByID[%s] = %d, want 1", failedID, f.deletedByID[failedID])
		}
		if f.envDelAfter.Load() != 0 {
			t.Errorf("env deletes after snap delete = %d, want 0", f.envDelAfter.Load())
		}
		snapID := f.snapCreates[0].snapshotID
		foundFailedTask := false
		for _, ev := range parseEvents(t, out.String()) {
			if ev.Event == EventTask && ev.Env == failedID && !ev.OK {
				foundFailedTask = true
				if ev.Snapshot != snapID {
					t.Errorf("failed task snapshot = %q, want %q", ev.Snapshot, snapID)
				}
			}
		}
		if !foundFailedTask {
			t.Errorf("missing failed task event for %s", failedID)
		}
	})

	// A refused CreateFromSnapshot created nothing, so the loader must not
	// delete an environment of that name, which it may not own.
	for _, code := range []codes.Code{codes.AlreadyExists, codes.NotFound, codes.InvalidArgument, codes.FailedPrecondition} {
		t.Run("CreateFromSnapshot refusal "+code.String()+" skips cleanup delete", func(t *testing.T) {
			f := newSnapshotFake()
			var failedID string
			var failOnce sync.Once
			f.onCreateFromSnapHook = func(_ context.Context, id, _, _ string) error {
				var err error
				failOnce.Do(func() {
					failedID = id
					err = status.Error(code, "refused")
				})
				return err
			}
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = traj
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 3, 1, 2

			sum, err := Run(context.Background(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if sum.Tasks != 3 || sum.Failed != 1 {
				t.Fatalf("summary = %+v, want 3 tasks, 1 failed", sum)
			}
			if n := f.deletedByID[failedID]; n != 0 {
				t.Errorf("deletedByID[%s] = %d, want 0 after a %v refusal", failedID, n, code)
			}
		})
	}
}

// TestSL37SnapshotAfterSetupConcurrencyNoDeadlock checks SL-37: waiting
// followers hold no -width, -create-width, or -wake-width slot, -width 1 and
// -create-width 1 never deadlock, and createSem releases after Setup[0] before
// CreateSnapshot.
func TestSL37SnapshotAfterSetupConcurrencyNoDeadlock(t *testing.T) {
	traj := defaultSnapshotTraj(t)

	for _, parkEach := range []bool{false, true} {
		name := "width1 createWidth1 barrier"
		if parkEach {
			name = "width1 createWidth1 park-each"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newSnapshotFake()
				var out bytes.Buffer
				cfg := baseConfig(t, f, &out)
				cfg.Trajectory = traj
				cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, ParkDelete, parkEach
				cfg.SnapshotAfterSetup = true
				cfg.Instances, cfg.Rollouts, cfg.Steps = instances(1), 3, 2
				cfg.Width, cfg.CreateWidth = 1, 1

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				sum, err := Run(ctx, cfg)
				if err != nil || sum.Tasks != 6 || sum.Failed != 0 {
					t.Fatalf("Run = (%+v, %v), want 6 tasks, 0 failed", sum, err)
				}
				if len(f.snapCreates) != 1 || len(f.snapSeeds) != 5 {
					t.Errorf("snapCreates=%d snapSeeds=%d, want 1 and 5", len(f.snapCreates), len(f.snapSeeds))
				}
			})
		})
	}

	t.Run("create-width 1 and wake-width 1 honored with contending leaders", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newSnapshotFake()
			var (
				coldCur, coldMax atomic.Int32
				wakeCur, wakeMax atomic.Int32
				mu               sync.Mutex
				coldRelease      = map[string]func(){}
				leaderWorkSeen   = map[string]bool{}
				leadersReady     atomic.Int32
				bothSnapped      = make(chan struct{})
			)
			enterCold := func(id string) {
				bumpMax(&coldCur, &coldMax, 1)
				mu.Lock()
				coldRelease[id] = func() { bumpMax(&coldCur, &coldMax, -1) }
				mu.Unlock()
				time.Sleep(2 * time.Millisecond)
			}
			f.onCreateHook = func(_ context.Context, id, _ string) error {
				enterCold(id)
				return nil
			}
			f.onCreateFromSnapHook = func(_ context.Context, id, _, _ string) error {
				enterCold(id)
				return nil
			}
			f.onCreateSnapHook = func(ctx context.Context, _, _ string) error {
				if leadersReady.Add(1) == 2 {
					close(bothSnapped)
				}
				select {
				case <-bothSnapped:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			f.onRunHook = func(_ context.Context, id, cmd string, seeded bool) (Result, bool, error) {
				mu.Lock()
				rel := coldRelease[id]
				delete(coldRelease, id)
				isLeaderWake := !seeded && cmd == "work-cmd" && !leaderWorkSeen[id]
				if isLeaderWake {
					leaderWorkSeen[id] = true
				}
				mu.Unlock()
				if rel != nil {
					defer rel()
				}
				if isLeaderWake || cmd == "reset-cmd" {
					bumpMax(&wakeCur, &wakeMax, 1)
					defer bumpMax(&wakeCur, &wakeMax, -1)
					time.Sleep(5 * time.Millisecond)
				} else {
					time.Sleep(2 * time.Millisecond)
				}
				return Result{Stdout: "ok"}, true, nil
			}

			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = traj
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkSuspend, true
			cfg.Instances, cfg.Rollouts, cfg.Steps = instances(2), 3, 2
			cfg.Width, cfg.CreateWidth, cfg.WakeWidth = 3, 1, 1

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			sum, err := Run(ctx, cfg)
			if err != nil || sum.Tasks != 12 || sum.Failed != 0 {
				t.Fatalf("Run = (%+v, %v), want 12 tasks, 0 failed", sum, err)
			}
			if got := coldMax.Load(); got != 1 {
				t.Errorf("maxColdInflight = %d, want 1", got)
			}
			if got := wakeMax.Load(); got != 1 {
				t.Errorf("maxWakeInflight = %d, want 1", got)
			}
		})
	})

	for _, tc := range []struct {
		name        string
		blockInSnap bool
		createWidth int
	}{
		{name: "waiters hold no width slot during leader setup", blockInSnap: false, createWidth: 0},
		{name: "waiters hold no width slot and createSem released before CreateSnapshot", blockInSnap: true, createWidth: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newSnapshotFake()
				insts := instances(2)
				var out bytes.Buffer
				cfg := baseConfig(t, f, &out)
				cfg.Trajectory = traj
				cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
				cfg.Instances, cfg.Rollouts, cfg.Steps = insts, 4, 1
				cfg.Width, cfg.CreateWidth = 2, tc.createWidth

				leader0 := EnvID(cfg.RunID, insts[0].InstanceID, 0)
				leader1 := EnvID(cfg.RunID, insts[1].InstanceID, 0)
				inst1Snapped := make(chan struct{})
				if !tc.blockInSnap {
					f.onRunHook = func(ctx context.Context, id, cmd string, _ bool) (Result, bool, error) {
						if id == leader0 && cmd == "setup-1" {
							select {
							case <-inst1Snapped:
							case <-ctx.Done():
								return Result{}, true, ctx.Err()
							}
						}
						return Result{}, false, nil
					}
				}
				f.onCreateSnapHook = func(ctx context.Context, envID, _ string) error {
					if envID == leader1 {
						close(inst1Snapped)
						return nil
					}
					if tc.blockInSnap && envID == leader0 {
						select {
						case <-inst1Snapped:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				}

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				sum, err := Run(ctx, cfg)
				if err != nil || sum.Tasks != 8 || sum.Failed != 0 {
					t.Fatalf("Run = (%+v, %v), want 8 tasks, 0 failed", sum, err)
				}
				if len(f.snapCreates) != 2 || len(f.snapSeeds) != 6 {
					t.Errorf("snapCreates=%d snapSeeds=%d, want 2 and 6", len(f.snapCreates), len(f.snapSeeds))
				}
			})
		})
	}
}

// TestSL37SnapshotAfterSetupLeaderFailureAndRetry checks SL-37: leader failures
// in Create, Setup (RPC error and ExpectExit mismatch), and CreateSnapshot
// unblock same-step followers to run fresh Create + Setup without snapshotting.
// Failed keys clear before the next -park delete step. Leader Steps failure
// keeps the snapshot valid, and cancellation unblocks waiters without launching
// followers.
func TestSL37SnapshotAfterSetupLeaderFailureAndRetry(t *testing.T) {
	traj := defaultSnapshotTraj(t)
	twoSetup := mustParseSnapshotTraj(t, `
name: two-setup
setup:
  - name: s1
    run: "setup-1"
  - name: s2
    run: "setup-2"
    expect_exit: 0
steps:
  - name: work
    run: "work-cmd"
    reward: true
`)

	for _, tc := range []struct {
		name           string
		width          int
		useTwoSetup    bool
		wantSnapCreate int
		setup          func(f *snapshotFake, leader string)
	}{
		{
			name:  "leader Create failure",
			width: 4,
			setup: func(f *snapshotFake, leader string) {
				f.failCreate[leader] = true
			},
		},
		{
			name:  "leader Setup RPC failure",
			width: 4,
			setup: func(f *snapshotFake, leader string) {
				f.onRunHook = func(_ context.Context, id, cmd string, _ bool) (Result, bool, error) {
					if id == leader && cmd == "setup-1" {
						return Result{}, true, status.Error(codes.InvalidArgument, "bad setup")
					}
					return Result{}, false, nil
				}
			},
		},
		{
			name:        "leader Setup ExpectExit mismatch on step 2",
			width:       4,
			useTwoSetup: true,
			setup: func(f *snapshotFake, leader string) {
				f.onRunHook = func(_ context.Context, id, cmd string, _ bool) (Result, bool, error) {
					if id == leader && cmd == "setup-2" {
						return Result{ExitCode: 2, Stderr: "boom"}, true, nil
					}
					return Result{}, false, nil
				}
			},
		},
		{
			name:           "leader CreateSnapshot failure width 1",
			width:          1,
			wantSnapCreate: 1,
			setup: func(f *snapshotFake, _ string) {
				f.onCreateSnapHook = func(context.Context, string, string) error {
					return status.Error(codes.FailedPrecondition, "cannot snapshot")
				}
			},
		},
		{
			name:           "leader CreateSnapshot failure width 4",
			width:          4,
			wantSnapCreate: 1,
			setup: func(f *snapshotFake, _ string) {
				f.onCreateSnapHook = func(context.Context, string, string) error {
					return status.Error(codes.FailedPrecondition, "cannot snapshot")
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSnapshotFake()
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = traj
			if tc.useTwoSetup {
				cfg.Trajectory = twoSetup
			}
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 3, 1, tc.width
			leader := EnvID(cfg.RunID, cfg.Instances[0].InstanceID, 0)
			tc.setup(f, leader)

			sum, err := Run(context.Background(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if sum.Tasks != 3 || sum.Failed != 1 || sum.Rewarded != 2 {
				t.Fatalf("summary = %+v, want tasks=3 failed=1 rewarded=2", sum)
			}
			if len(f.snapCreates) != tc.wantSnapCreate {
				t.Errorf("snapCreates = %v, want %d", f.snapCreates, tc.wantSnapCreate)
			}
			if len(f.snapSeeds) != 0 {
				t.Errorf("snapSeeds = %v, want 0", f.snapSeeds)
			}
			if got := countMapSum(f.created); got != 3 {
				t.Errorf("cold creates = %d, want 3", got)
			}
			if slices.Contains(f.ops, "run:"+leader+":work-cmd") {
				t.Errorf("failed leader ran work-cmd: %v", f.ops)
			}
		})
	}

	t.Run("leader Create failure unblocks follower before cleanup Delete finishes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newSnapshotFake()
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = traj
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 2, 1, 2
			leader := EnvID(cfg.RunID, cfg.Instances[0].InstanceID, 0)
			f.failCreate[leader] = true

			followerStarted := make(chan struct{})
			var startedBeforeDeleteDone atomic.Bool
			f.onCreateHook = func(_ context.Context, id, _ string) error {
				if id != leader {
					close(followerStarted)
				}
				return nil
			}
			f.onDeleteByIDHook = func(_ context.Context, id string) {
				if id != leader {
					return
				}
				select {
				case <-followerStarted:
					startedBeforeDeleteDone.Store(true)
				case <-time.After(time.Second):
				}
			}

			sum, err := Run(context.Background(), cfg)
			if err != nil || sum.Tasks != 2 || sum.Failed != 1 {
				t.Fatalf("Run = (%+v, %v), want 2 tasks, 1 failed", sum, err)
			}
			if !startedBeforeDeleteDone.Load() {
				t.Fatal("follower did not start Create before leader cleanup Delete finished")
			}
		})
	})

	t.Run("failed key clears before next park delete step", func(t *testing.T) {
		f := newSnapshotFake()
		var snapCalls atomic.Int32
		f.onCreateSnapHook = func(context.Context, string, string) error {
			if snapCalls.Add(1) == 1 {
				return status.Error(codes.FailedPrecondition, "step 1 refused")
			}
			return nil
		}
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 3, 2, 3

		sum, err := Run(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		// Step 1: 3 tasks (leader fails, 2 fall back and pass).
		// Step 2: 2 surviving tasks (1 new leader snapshots, 1 seeded).
		if sum.Tasks != 5 || sum.Failed != 1 || sum.Rewarded != 4 {
			t.Fatalf("summary = %+v, want tasks=5 failed=1 rewarded=4", sum)
		}
		if len(f.snapCreates) != 2 || len(f.snapSeeds) != 1 {
			t.Fatalf("snapCreates=%v snapSeeds=%v, want 2 and 1", f.snapCreates, f.snapSeeds)
		}
		if f.snapSeeds[0].snapshotID != f.snapCreates[1].snapshotID {
			t.Errorf("seeded from %q, want step 2 snapshot %q", f.snapSeeds[0].snapshotID, f.snapCreates[1].snapshotID)
		}
		if len(f.snapDeletes) != 1 || f.snapDeletes[0].snapshotID != f.snapCreates[1].snapshotID {
			t.Errorf("snapDeletes = %+v, want only step 2 snapshot", f.snapDeletes)
		}
	})

	t.Run("leader Steps failure after CreateSnapshot keeps snapshot valid", func(t *testing.T) {
		f := newSnapshotFake()
		f.onRunHook = func(_ context.Context, _ string, cmd string, seeded bool) (Result, bool, error) {
			if !seeded && cmd == "work-cmd" {
				return Result{}, true, status.Error(codes.InvalidArgument, "leader work failed")
			}
			return Result{}, false, nil
		}
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 3, 1, 1

		sum, err := Run(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if sum.Tasks != 3 || sum.Failed != 1 || sum.Rewarded != 2 {
			t.Fatalf("summary = %+v, want tasks=3 failed=1 rewarded=2", sum)
		}
		if len(f.snapCreates) != 1 || len(f.snapSeeds) != 2 {
			t.Errorf("snapCreates=%d snapSeeds=%d, want 1 and 2", len(f.snapCreates), len(f.snapSeeds))
		}
	})

	for _, inSnap := range []bool{false, true} {
		name := "cancel while leader blocked in Setup"
		if inSnap {
			name = "cancel while leader blocked in CreateSnapshot"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newSnapshotFake()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if !inSnap {
					f.onRunHook = func(rctx context.Context, _, cmd string, _ bool) (Result, bool, error) {
						if cmd == "setup-1" {
							cancel()
							<-rctx.Done()
							return Result{}, true, rctx.Err()
						}
						return Result{}, false, nil
					}
				} else {
					f.onCreateSnapHook = func(sctx context.Context, _, _ string) error {
						cancel()
						<-sctx.Done()
						return sctx.Err()
					}
				}
				var out bytes.Buffer
				cfg := baseConfig(t, f, &out)
				cfg.Trajectory = traj
				cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
				cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 4, 1, 4

				_, err := Run(ctx, cfg)
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Run err = %v, want context.Canceled", err)
				}
				if got := countMapSum(f.created); got != 1 {
					t.Errorf("created = %d, want 1 (no followers launched after cancel)", got)
				}
				if len(f.snapSeeds) != 0 {
					t.Errorf("snapSeeds = %v, want 0", f.snapSeeds)
				}
			})
		})
	}
}

// TestSL37SnapshotIDFormat checks SL-37: snapshot IDs are valid DNS-1123 labels
// at most 63 characters, never start with "fork-", match the expected format,
// are unique across calls, and produce distinct digests for distinct keys.
func TestSL37SnapshotIDFormat(t *testing.T) {
	key := snapshotKey{instanceID: "inst-1", image: "reg/img@sha256:abc", trajectory: "t1", setupHash: "h1"}
	for _, runID := range []string{"a", "fork", "fork-test", strings.Repeat("r", maxRunIDLen)} {
		re := regexp.MustCompile(`^snap-` + regexp.QuoteMeta(runID) + `-[0-9a-f]{12}-[0-9a-f]{16}$`)
		seen := map[string]bool{}
		for range 16 {
			id := newSnapshotID(runID, key)
			if !portproxy.IsDNSLabel(id) {
				t.Errorf("id %q is not a valid DNS-1123 label", id)
			}
			if len(id) > 63 {
				t.Errorf("len(%q) = %d, want <= 63", id, len(id))
			}
			if strings.HasPrefix(id, "fork-") {
				t.Errorf("id %q starts with fork-", id)
			}
			if !re.MatchString(id) {
				t.Errorf("id %q does not match %s", id, re)
			}
			if seen[id] {
				t.Errorf("duplicate id %q", id)
			}
			seen[id] = true
		}
	}

	digestOf := func(k snapshotKey) string {
		return strings.Split(newSnapshotID("r", k), "-")[2]
	}
	k1 := snapshotKey{instanceID: "a\x00b", image: "c", trajectory: "t", setupHash: "h"}
	k2 := snapshotKey{instanceID: "a", image: "b\x00c", trajectory: "t", setupHash: "h"}
	k3 := snapshotKey{instanceID: "a\x00b", image: "c", trajectory: "t", setupHash: "h2"}
	if d1, d2, d3 := digestOf(k1), digestOf(k2), digestOf(k3); d1 == d2 || d1 == d3 || d2 == d3 {
		t.Errorf("digests collided: %q %q %q", d1, d2, d3)
	}
}

type recordedCreateEnv struct {
	id             string
	atespace       string
	hasTemplate    bool
	rootfsImage    string
	sourceSnapshot string
	workerSelector map[string]string
}

type recordedCreateSnap struct {
	id          string
	atespace    string
	sourceEnvID string
}

type recordedDeleteSnap struct {
	id       string
	atespace string
	force    bool
}

type snapshotAPITestEnv struct {
	addr     string
	workDir  string
	control  *fakecontrol.Server
	router   *fakerouter.Router
	guestSrv *grpc.Server

	mu          sync.Mutex
	failDelErrs []error
	createEnvs  []recordedCreateEnv
	createSnaps []recordedCreateSnap
	deleteSnap  []recordedDeleteSnap
}

func newSnapshotAPITestEnv(t *testing.T, atespace string) *snapshotAPITestEnv {
	t.Helper()
	control := fakecontrol.New()
	controlAddr, stopControl, err := control.Serve()
	if err != nil {
		t.Fatalf("control.Serve: %v", err)
	}
	t.Cleanup(stopControl)

	control.AddTemplate(&ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: atespace, Name: "default-template", Uid: "tmpl-uid-1"},
		Containers: []*ateapipb.Container{{
			Name:    "guest",
			Image:   "example.com/ate-env-guest@" + goodDigest,
			Command: []string{"/ko-app/ate-env-guest"},
		}},
	})

	router := fakerouter.New()
	// Mirror atenet-router: a request to a SUSPENDED actor triggers ResumeActor
	// and returns 503 on that attempt so the next attempt sees it RUNNING.
	router.Running = func(id string) bool {
		switch control.Status(id) {
		case ateapipb.ActorState_ACTOR_STATE_RUNNING:
			return true
		case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
			_, _ = control.ResumeActor(context.Background(), &ateapipb.ResumeActorRequest{
				Actor: &ateapipb.ObjectRef{Atespace: atespace, Name: id},
			})
		}
		return false
	}
	routerAddr, stopRouter := router.Serve()
	t.Cleanup(stopRouter)

	workDir := t.TempDir()
	guestSrv, cleanupGuest, err := guest.NewServer(guest.Config{
		Workspace:        workDir,
		EnableProcess:    true,
		EnableFileSystem: true,
	})
	if err != nil {
		t.Fatalf("guest.NewServer: %v", err)
	}
	t.Cleanup(cleanupGuest)

	client, err := ate.New(ate.Options{
		ControlAddr: controlAddr,
		RouterAddr:  routerAddr,
		SkipVerify:  true,
	})
	if err != nil {
		t.Fatalf("ate.New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	srv := apiservice.New(client, routerAddr, "")
	t.Cleanup(srv.Close)

	te := &snapshotAPITestEnv{
		workDir:  workDir,
		control:  control,
		router:   router,
		guestSrv: guestSrv,
	}
	record := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		switch r := req.(type) {
		case *ateenvv1alpha.CreateEnvironmentRequest:
			te.mu.Lock()
			te.createEnvs = append(te.createEnvs, recordedCreateEnv{
				id:             r.GetId(),
				atespace:       r.GetAtespace(),
				hasTemplate:    r.GetTemplate() != nil,
				rootfsImage:    r.GetRootfsImage(),
				sourceSnapshot: r.GetSourceSnapshot(),
				workerSelector: maps.Clone(r.GetWorkerSelector()),
			})
			te.mu.Unlock()
		case *ateenvv1alpha.CreateSnapshotRequest:
			te.mu.Lock()
			te.createSnaps = append(te.createSnaps, recordedCreateSnap{
				id:          r.GetId(),
				atespace:    r.GetAtespace(),
				sourceEnvID: r.GetSourceEnvironmentId(),
			})
			te.mu.Unlock()
		case *ateenvv1alpha.DeleteSnapshotRequest:
			te.mu.Lock()
			te.deleteSnap = append(te.deleteSnap, recordedDeleteSnap{
				id:       r.GetId(),
				atespace: r.GetAtespace(),
				force:    r.GetForce(),
			})
			var inject error
			if len(te.failDelErrs) > 0 {
				inject = te.failDelErrs[0]
				te.failDelErrs = te.failDelErrs[1:]
			}
			te.mu.Unlock()
			if inject != nil {
				return nil, inject
			}
		}
		return handler(ctx, req)
	}

	grpcSrv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(unknownfields.UnaryServerInterceptor(), record),
		grpc.ChainStreamInterceptor(unknownfields.StreamServerInterceptor()),
	)
	ateenvv1alpha.RegisterEnvironmentServiceServer(grpcSrv, srv)
	ateenvv1alpha.RegisterProcessServiceServer(grpcSrv, srv)
	ateenvv1alpha.RegisterFileSystemServiceServer(grpcSrv, srv)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)
	te.addr = lis.Addr().String()
	return te
}

// TestSL37SnapshotAfterSetupOnEnvBackend checks SL-37 and SL-38 end to end
// against a real in-process apiservice.Server, fakecontrol, fakerouter, and
// guest server: CreateEnvironmentRequest fields and round-robin placement,
// force=false DeleteSnapshot, FailedPrecondition while a borrower lives,
// ResourceExhausted retry, NotFound, and teardown cleanup of a cut-off
// CreateTag that stored a tag.
func TestSL37SnapshotAfterSetupOnEnvBackend(t *testing.T) {
	const testAtespace = "team-a"
	te := newSnapshotAPITestEnv(t, testAtespace)
	img := "reg/img@" + goodDigest
	plan := &schema.ImagePlacement{
		SchemaVersion: schema.SchemaVersion,
		UnpackFactor:  1,
		Replication:   2,
		Domains: []schema.PlacementDomain{
			{Name: "d0", Selector: map[string]string{"ate-env/domain": "d0"}, Nodes: 1},
			{Name: "d1", Selector: map[string]string{"ate-env/domain": "d1"}, Nodes: 1},
		},
		Images: []schema.ImagePlacementEntry{
			{Image: img, Domains: []string{"d0", "d1"}},
		},
	}
	b, err := NewEnvBackend(te.addr, testAtespace, "default-template", 1, "", WithPlacement(plan))
	if err != nil {
		t.Fatalf("NewEnvBackend: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	b.deletes = deleteLimits{budget: time.Second, minWait: time.Millisecond, maxWait: 2 * time.Millisecond}

	inst := instances(1)[0]
	for k := range 3 {
		te.router.Register(EnvID("snap-e2e", inst.InstanceID, k), te.guestSrv)
	}
	traj := mustParseSnapshotTraj(t, `
name: e2e-snap
setup:
  - name: init
    run: "echo setup >> setup.log"
steps:
  - name: work
    run: "true"
    reward: true
`)

	var out bytes.Buffer
	cfg := baseConfig(t, b, &out)
	cfg.RunID = "snap-e2e"
	cfg.Trajectory = traj
	cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
	cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = []Instance{inst}, 3, 1, 3

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sum, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Tasks != 3 || sum.Failed != 0 {
		t.Fatalf("summary = %+v, want 3 tasks, 0 failed\nevents:\n%s", sum, out.String())
	}

	setupLog, err := os.ReadFile(filepath.Join(te.workDir, "setup.log"))
	if err != nil {
		t.Fatalf("read setup.log: %v", err)
	}
	if got := strings.Count(string(setupLog), "setup\n"); got != 1 {
		t.Errorf("setup ran %d times, want 1 (log=%q)", got, setupLog)
	}

	te.mu.Lock()
	creates := slices.Clone(te.createEnvs)
	snapCreates := slices.Clone(te.createSnaps)
	dels := slices.Clone(te.deleteSnap)
	te.mu.Unlock()

	if len(snapCreates) != 1 || snapCreates[0].atespace != testAtespace || snapCreates[0].sourceEnvID != EnvID("snap-e2e", inst.InstanceID, 0) {
		t.Errorf("CreateSnapshot calls = %+v, want 1 in atespace %s", snapCreates, testAtespace)
	}
	if len(creates) != 3 {
		t.Fatalf("CreateEnvironment calls = %d, want 3", len(creates))
	}
	var seededSnap string
	var domains []string
	var coldCount, seedCount int
	for _, c := range creates {
		if c.atespace != testAtespace {
			t.Errorf("create %s atespace = %q, want %s", c.id, c.atespace, testAtespace)
		}
		domains = append(domains, c.workerSelector["ate-env/domain"])
		if c.sourceSnapshot == "" {
			coldCount++
			if !c.hasTemplate || c.rootfsImage != img {
				t.Errorf("leader create = %+v, want template and rootfs %s", c, img)
			}
		} else {
			seedCount++
			seededSnap = c.sourceSnapshot
			if c.hasTemplate || c.rootfsImage != "" {
				t.Errorf("seeded create = %+v, want nil template and empty rootfs", c)
			}
		}
	}
	if coldCount != 1 || seedCount != 2 {
		t.Errorf("cold=%d seeded=%d, want 1 and 2", coldCount, seedCount)
	}
	slices.Sort(domains)
	if !slices.Equal(domains, []string{"d0", "d0", "d1"}) {
		t.Errorf("round-robin domains (sorted) = %v, want [d0 d0 d1]", domains)
	}
	if len(dels) != 1 || dels[0].id != seededSnap || dels[0].atespace != testAtespace || dels[0].force {
		t.Errorf("DeleteSnapshot calls = %+v, want 1 for %s in %s with force=false", dels, seededSnap, testAtespace)
	}
	if tags := te.control.TagNames(); len(tags) != 0 {
		t.Errorf("remaining tags = %v, want none", tags)
	}

	// Direct EnvBackend checks: FailedPrecondition while borrowed (no retry),
	// ResourceExhausted retry after borrower delete, then NotFound.
	te.router.Register("direct-src", te.guestSrv)
	src, err := b.Create(ctx, "direct-src", img)
	if err != nil {
		t.Fatalf("Create direct-src: %v", err)
	}
	if _, err := src.Run(ctx, "true", 5*time.Second); err != nil {
		t.Fatalf("Run direct-src: %v", err)
	}
	const directSnap = "snap-direct-1"
	if err := b.CreateSnapshot(ctx, "direct-src", directSnap); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	const directSnap2 = "snap-direct-2"
	if err := b.CreateSnapshot(ctx, "direct-src", directSnap2); err != nil {
		t.Fatalf("CreateSnapshot %s: %v", directSnap2, err)
	}
	child, err := b.CreateFromSnapshot(ctx, "direct-child", directSnap, img)
	if err != nil {
		t.Fatalf("CreateFromSnapshot: %v", err)
	}
	if err := src.Delete(ctx); err != nil {
		t.Fatalf("Delete direct-src: %v", err)
	}

	te.mu.Lock()
	before := len(te.deleteSnap)
	te.mu.Unlock()
	err = b.DeleteSnapshot(ctx, directSnap)
	if !errors.Is(err, env.ErrFailedPrecondition) {
		t.Fatalf("DeleteSnapshot with live borrower = %v, want ErrFailedPrecondition", err)
	}
	te.mu.Lock()
	afterRefusal := len(te.deleteSnap)
	te.mu.Unlock()
	if afterRefusal-before != 1 {
		t.Errorf("DeleteSnapshot attempts on FailedPrecondition = %d, want 1", afterRefusal-before)
	}
	if !slices.Contains(te.control.TagNames(), directSnap) {
		t.Errorf("tags = %v, want %s intact", te.control.TagNames(), directSnap)
	}

	if err := child.Delete(ctx); err != nil {
		t.Fatalf("Delete direct-child: %v", err)
	}
	te.mu.Lock()
	te.failDelErrs = []error{status.Error(codes.ResourceExhausted, "rate limited")}
	te.mu.Unlock()
	if err := b.DeleteSnapshot(ctx, directSnap); err != nil {
		t.Fatalf("DeleteSnapshot after borrower delete: %v", err)
	}
	te.mu.Lock()
	retryCalls := slices.Clone(te.deleteSnap[afterRefusal:])
	te.mu.Unlock()
	if len(retryCalls) != 2 || retryCalls[0].force || retryCalls[1].force {
		t.Errorf("retry DeleteSnapshot calls = %+v, want 2 with force=false", retryCalls)
	}
	if err := b.DeleteSnapshot(ctx, directSnap); !isNotFound(err) {
		t.Errorf("second DeleteSnapshot = %v, want NotFound", err)
	}

	// A retried NotFound carrying a rate-limit marker followed by a successful
	// delete must return nil rather than the stale NotFound from attempt 0.
	te.mu.Lock()
	te.failDelErrs = []error{status.Error(codes.NotFound, "googleapi: Error 429: rateLimitExceeded")}
	beforeNF429 := len(te.deleteSnap)
	te.mu.Unlock()
	if err := b.DeleteSnapshot(ctx, directSnap2); err != nil {
		t.Fatalf("DeleteSnapshot after retried NotFound 429 = %v, want nil", err)
	}
	te.mu.Lock()
	nf429Calls := len(te.deleteSnap) - beforeNF429
	te.mu.Unlock()
	if nf429Calls != 2 {
		t.Errorf("DeleteSnapshot calls after retried NotFound 429 = %d, want 2", nf429Calls)
	}

	// Cut-off CreateTag that stored a tag is deleted during Run teardown.
	for k := range 2 {
		te.router.Register(EnvID("snap-cut", inst.InstanceID, k), te.guestSrv)
	}
	te.control.FailCreateTags(1, codes.Unavailable, true)
	var cutOut bytes.Buffer
	cutCfg := baseConfig(t, b, &cutOut)
	cutCfg.RunID = "snap-cut"
	cutCfg.Trajectory = traj
	cutCfg.Mode, cutCfg.Park, cutCfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
	cutCfg.Instances, cutCfg.Rollouts, cutCfg.Steps, cutCfg.Width = []Instance{inst}, 2, 1, 2
	cutSum, err := Run(ctx, cutCfg)
	if err != nil {
		t.Fatalf("cut-off Run: %v", err)
	}
	if cutSum.Tasks != 2 || cutSum.Failed != 1 {
		t.Fatalf("cut-off summary = %+v, want 2 tasks, 1 failed", cutSum)
	}
	if tags := te.control.TagNames(); len(tags) != 0 {
		t.Errorf("remaining tags after cut-off cleanup = %v, want none", tags)
	}
	sawSnapDelOK := false
	for _, ev := range parseEvents(t, cutOut.String()) {
		if ev.Event == EventSnapshotDelete && ev.OK {
			sawSnapDelOK = true
		}
	}
	if !sawSnapDelOK {
		t.Errorf("missing ok snapshot_delete event after cut-off cleanup:\n%s", cutOut.String())
	}

	// Cut-off CreateTag that did NOT store a tag: NotFound on first attempt or
	// after ResourceExhausted emits no snapshot_delete event; NotFound after an
	// Unavailable retry counts as deleted and emits one ok snapshot_delete event.
	for _, tc := range []struct {
		name      string
		runID     string
		inject    []codes.Code
		wantCalls int
		wantEvs   int
	}{
		{name: "first attempt NotFound", runID: "snap-nf-0", wantCalls: 1, wantEvs: 0},
		{name: "ResourceExhausted then NotFound", runID: "snap-nf-1", inject: []codes.Code{codes.ResourceExhausted}, wantCalls: 2, wantEvs: 0},
		{name: "Unavailable then NotFound", runID: "snap-nf-2", inject: []codes.Code{codes.Unavailable}, wantCalls: 2, wantEvs: 1},
	} {
		t.Run("unstored cut-off "+tc.name, func(t *testing.T) {
			te.router.Register(EnvID(tc.runID, inst.InstanceID, 0), te.guestSrv)
			te.control.FailCreateTags(1, codes.Unavailable, false)
			te.mu.Lock()
			te.failDelErrs = nil
			for _, code := range tc.inject {
				te.failDelErrs = append(te.failDelErrs, status.Errorf(code, "injected delete snapshot error"))
			}
			delBefore := len(te.deleteSnap)
			te.mu.Unlock()

			var nfOut bytes.Buffer
			nfCfg := baseConfig(t, b, &nfOut)
			nfCfg.RunID = tc.runID
			nfCfg.Trajectory = traj
			nfCfg.Mode, nfCfg.Park, nfCfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			nfCfg.Instances, nfCfg.Rollouts, nfCfg.Steps, nfCfg.Width = []Instance{inst}, 1, 1, 1
			nfSum, err := Run(ctx, nfCfg)
			if err != nil || nfSum.Tasks != 1 || nfSum.Failed != 1 {
				t.Fatalf("Run = (%+v, %v), want 1 task, 1 failed", nfSum, err)
			}
			te.mu.Lock()
			gotCalls := len(te.deleteSnap) - delBefore
			te.mu.Unlock()
			if gotCalls != tc.wantCalls {
				t.Errorf("DeleteSnapshot calls = %d, want %d", gotCalls, tc.wantCalls)
			}
			var delEvs []Event
			for _, ev := range parseEvents(t, nfOut.String()) {
				if ev.Event == EventSnapshotDelete {
					delEvs = append(delEvs, ev)
				}
			}
			if len(delEvs) != tc.wantEvs {
				t.Fatalf("snapshot_delete events = %+v, want %d", delEvs, tc.wantEvs)
			}
			for _, ev := range delEvs {
				if !ev.OK || ev.Err != "" {
					t.Errorf("snapshot_delete = %+v, want ok with empty err", ev)
				}
			}
		})
	}

	// WithDeleteRate paces DeleteSnapshot calls through the backend limiter.
	t.Run("WithDeleteRate paces DeleteSnapshot", func(t *testing.T) {
		rb, err := NewEnvBackend(te.addr, testAtespace, "default-template", 1, "", WithDeleteRate(2))
		if err != nil {
			t.Fatalf("NewEnvBackend: %v", err)
		}
		t.Cleanup(func() { _ = rb.Close() })
		te.mu.Lock()
		delBefore := len(te.deleteSnap)
		te.mu.Unlock()

		rateCtx, rateCancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		defer rateCancel()
		for i := range 2 {
			if err := rb.DeleteSnapshot(rateCtx, fmt.Sprintf("snap-rate-%d", i)); !isNotFound(err) {
				t.Fatalf("delete %d within burst = %v, want NotFound", i, err)
			}
		}
		if err := rb.DeleteSnapshot(rateCtx, "snap-rate-2"); err == nil || !strings.Contains(err.Error(), "delete rate cap") {
			t.Fatalf("third DeleteSnapshot at 2/s with 400ms left = %v, want delete rate cap error", err)
		}
		te.mu.Lock()
		gotCalls := len(te.deleteSnap) - delBefore
		te.mu.Unlock()
		if gotCalls != 2 {
			t.Errorf("DeleteSnapshot RPCs sent = %d, want 2 (burst only)", gotCalls)
		}
	})
}

// TestSL38SnapshotCleanupOrderingAndErrors checks SL-38: strict delete ordering
// (including on cancellation with a detached deadline context), -keep, NotFound
// and FailedPrecondition handling, cut-off CreateSnapshot cleanup vs outright
// refusals, and cut-off warning with -keep.
func TestSL38SnapshotCleanupOrderingAndErrors(t *testing.T) {
	traj := defaultSnapshotTraj(t)

	for _, tc := range []struct {
		name     string
		park     Park
		parkEach bool
		steps    int
		cancel   bool
	}{
		{name: "barrier suspend", park: ParkSuspend, parkEach: false, steps: 1},
		{name: "park-each suspend", park: ParkSuspend, parkEach: true, steps: 1},
		{name: "park delete multi-step", park: ParkDelete, parkEach: false, steps: 2},
		{name: "canceled run", park: ParkDelete, parkEach: false, steps: 1, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newSnapshotFake()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				f.onDeleteEnvHook = func(context.Context, string) error {
					time.Sleep(5 * time.Millisecond)
					return nil
				}
				if tc.cancel {
					f.onRunHook = func(rctx context.Context, _, cmd string, seeded bool) (Result, bool, error) {
						if seeded && cmd == "work-cmd" {
							cancel()
							<-rctx.Done()
							return Result{}, true, rctx.Err()
						}
						return Result{}, false, nil
					}
				}
				var out bytes.Buffer
				cfg := baseConfig(t, f, &out)
				cfg.Trajectory = traj
				cfg.Mode, cfg.Park, cfg.ParkEach = ModeSteps, tc.park, tc.parkEach
				cfg.SnapshotAfterSetup = true
				cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 3, tc.steps, 3

				_, err := Run(ctx, cfg)
				if tc.cancel {
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("Run err = %v, want context.Canceled", err)
					}
				} else if err != nil {
					t.Fatalf("Run: %v", err)
				}
				if f.envDelAfter.Load() != 0 {
					t.Errorf("env deletes after snapshot delete = %d, want 0", f.envDelAfter.Load())
				}
				if len(f.snapDeletes) != 1 {
					t.Fatalf("snapDeletes = %+v, want 1", f.snapDeletes)
				}
				d := f.snapDeletes[0]
				if d.ctxErr != nil || !d.hasDeadline || len(d.liveSeeded) != 0 || d.activeDels != 0 {
					t.Errorf("snapDelete = %+v, want non-canceled ctx with deadline, 0 liveSeeded, 0 activeDels", d)
				}
			})
		})
	}

	for _, park := range []Park{ParkDelete, ParkSuspendAsync} {
		t.Run("keep skips DeleteSnapshot "+string(park), func(t *testing.T) {
			f := newSnapshotFake()
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = traj
			cfg.Mode, cfg.Park, cfg.Keep, cfg.SnapshotAfterSetup = ModeSteps, park, true, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 2, 1, 2
			if _, err := Run(context.Background(), cfg); err != nil {
				t.Fatalf("Run: %v", err)
			}
			if len(f.snapCreates) != 1 || len(f.snapDeletes) != 0 {
				t.Errorf("snapCreates=%d snapDeletes=%d, want 1 and 0", len(f.snapCreates), len(f.snapDeletes))
			}
		})
	}

	t.Run("NotFound on created snapshot records ok snapshot_delete", func(t *testing.T) {
		f := newSnapshotFake()
		f.onDeleteSnapHook = func(context.Context, string) error {
			return status.Error(codes.NotFound, "already gone")
		}
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 2, 1, 2
		if _, err := Run(context.Background(), cfg); err != nil {
			t.Fatalf("Run: %v", err)
		}
		var dels []Event
		for _, ev := range parseEvents(t, out.String()) {
			if ev.Event == EventSnapshotDelete {
				dels = append(dels, ev)
			}
		}
		if len(dels) != 1 || !dels[0].OK || dels[0].Err != "" {
			t.Errorf("snapshot_delete events = %+v, want 1 ok with empty err", dels)
		}
	})

	t.Run("FailedPrecondition logs warning and continues deleting other snapshots", func(t *testing.T) {
		f := newSnapshotFake()
		insts := instances(2)
		var out bytes.Buffer
		var logs syncBuffer
		cfg := baseConfig(t, f, &out)
		cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = insts, 2, 1, 2
		seeded0 := EnvID(cfg.RunID, insts[0].InstanceID, 1)
		f.failDelete[seeded0] = 10

		if _, err := Run(context.Background(), cfg); err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
		if len(f.snapDeletes) != 2 {
			t.Fatalf("snapDeletes = %+v, want 2", f.snapDeletes)
		}
		var okCount, failCount int
		for _, ev := range parseEvents(t, out.String()) {
			if ev.Event != EventSnapshotDelete {
				continue
			}
			if ev.OK {
				okCount++
			} else if strings.Contains(ev.Err, "FailedPrecondition") {
				failCount++
			}
		}
		if okCount != 1 || failCount != 1 {
			t.Errorf("snapshot_delete ok=%d failed=%d, want 1 and 1", okCount, failCount)
		}
		if !strings.Contains(logs.String(), "snapshot delete failed") {
			t.Errorf("logs = %q, want warning", logs.String())
		}
	})

	cutoffs := []struct {
		name string
		err  error
	}{
		{"Unavailable", fmt.Errorf("wrap: %w", status.Error(codes.Unavailable, "cut"))},
		{"DeadlineExceeded", status.Error(codes.DeadlineExceeded, "cut")},
		{"Canceled", status.Error(codes.Canceled, "cut")},
		{"Unknown", status.Error(codes.Unknown, "cut")},
		{"Internal", status.Error(codes.Internal, "cut")},
		{"Aborted", status.Error(codes.Aborted, "cut")},
		{"context.Canceled", fmt.Errorf("wrap: %w", context.Canceled)},
		{"context.DeadlineExceeded", context.DeadlineExceeded},
	}
	for _, tc := range cutoffs {
		t.Run("cut-off "+tc.name, func(t *testing.T) {
			for _, outcome := range []string{"not_found", "stored", "delete_err"} {
				f := newSnapshotFake()
				f.onCreateSnapHook = func(_ context.Context, _, snapID string) error {
					if outcome == "stored" {
						f.smu.Lock()
						f.storedSnaps[snapID] = true
						f.smu.Unlock()
					}
					return tc.err
				}
				if outcome == "delete_err" {
					f.onDeleteSnapHook = func(context.Context, string) error {
						return status.Error(codes.FailedPrecondition, "borrowed")
					}
				}
				var out bytes.Buffer
				cfg := baseConfig(t, f, &out)
				cfg.Trajectory = traj
				cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
				cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 1, 1, 1
				if _, err := Run(context.Background(), cfg); err != nil {
					t.Fatalf("%s: Run: %v", outcome, err)
				}
				if len(f.snapDeletes) != 1 {
					t.Fatalf("%s: snapDeletes = %+v, want 1", outcome, f.snapDeletes)
				}
				var dels []Event
				for _, ev := range parseEvents(t, out.String()) {
					if ev.Event == EventSnapshotDelete {
						dels = append(dels, ev)
					}
				}
				switch outcome {
				case "not_found":
					if len(dels) != 0 {
						t.Errorf("not_found: got %+v, want no snapshot_delete event", dels)
					}
				case "stored":
					if len(dels) != 1 || !dels[0].OK {
						t.Errorf("stored: got %+v, want 1 ok snapshot_delete", dels)
					}
				case "delete_err":
					if len(dels) != 1 || dels[0].OK {
						t.Errorf("delete_err: got %+v, want 1 failed snapshot_delete", dels)
					}
				}
			}
		})
	}

	refusals := []struct {
		name string
		err  error
	}{
		{"AlreadyExists", status.Error(codes.AlreadyExists, "exists")},
		{"AlreadyExists joined with Canceled", errors.Join(status.Error(codes.AlreadyExists, "exists"), context.Canceled)},
		{"Canceled joined with AlreadyExists", errors.Join(context.Canceled, status.Error(codes.AlreadyExists, "exists"))},
		{"InvalidArgument", status.Error(codes.InvalidArgument, "bad")},
		{"NotFound", status.Error(codes.NotFound, "missing")},
		{"FailedPrecondition", status.Error(codes.FailedPrecondition, "precond")},
		{"PermissionDenied", status.Error(codes.PermissionDenied, "denied")},
		{"ResourceExhausted", status.Error(codes.ResourceExhausted, "quota")},
		{"Unimplemented", status.Error(codes.Unimplemented, "unimpl")},
		{"env.ErrNotFound", fmt.Errorf("wrap: %w", env.ErrNotFound)},
		{"plain error", errors.New("refused")},
	}
	for _, tc := range refusals {
		t.Run("refusal "+tc.name, func(t *testing.T) {
			f := newSnapshotFake()
			f.onCreateSnapHook = func(context.Context, string, string) error {
				return tc.err
			}
			var out bytes.Buffer
			cfg := baseConfig(t, f, &out)
			cfg.Trajectory = traj
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 1, 1, 1
			if _, err := Run(context.Background(), cfg); err != nil {
				t.Fatalf("Run: %v", err)
			}
			if len(f.snapDeletes) != 0 {
				t.Errorf("snapDeletes = %+v, want 0", f.snapDeletes)
			}
		})
	}

	t.Run("cut-off with keep skips DeleteSnapshot and warns with snapshot ID", func(t *testing.T) {
		f := newSnapshotFake()
		f.onCreateSnapHook = func(context.Context, string, string) error {
			return status.Error(codes.Unavailable, "cut")
		}
		var out bytes.Buffer
		var logs syncBuffer
		cfg := baseConfig(t, f, &out)
		cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.Keep, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 1, 1, 1
		if _, err := Run(context.Background(), cfg); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(f.snapDeletes) != 0 {
			t.Errorf("snapDeletes = %+v, want 0", f.snapDeletes)
		}
		snapID := f.snapCreates[0].snapshotID
		if !strings.Contains(logs.String(), snapID) || !strings.Contains(logs.String(), "-keep") {
			t.Errorf("logs = %q, want warning naming %s and -keep", logs.String(), snapID)
		}
	})

	t.Run("cleanupTimeout is separate from env teardown and warns with skipped snapshot IDs", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newSnapshotFake()
			f.onDeleteEnvHook = func(ctx context.Context, _ string) error {
				<-ctx.Done()
				return ctx.Err()
			}
			f.onDeleteSnapHook = func(ctx context.Context, _ string) error {
				<-ctx.Done()
				return ctx.Err()
			}
			var out bytes.Buffer
			var logs syncBuffer
			cfg := baseConfig(t, f, &out)
			cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			cfg.Trajectory = traj
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(2), 1, 1, 1

			start := time.Now()
			if _, err := Run(context.Background(), cfg); err != nil {
				t.Fatalf("Run: %v", err)
			}
			elapsed := time.Since(start)
			if elapsed < 2*cleanupTimeout || elapsed > 2*cleanupTimeout+time.Second {
				t.Errorf("elapsed = %v, want near 2*cleanupTimeout (%v)", elapsed, 2*cleanupTimeout)
			}
			if len(f.snapCreates) != 2 || len(f.snapDeletes) != 1 {
				t.Fatalf("snapCreates=%d snapDeletes=%d, want 2 and 1", len(f.snapCreates), len(f.snapDeletes))
			}
			attemptedID := f.snapCreates[0].snapshotID
			skippedID := f.snapCreates[1].snapshotID
			if f.snapDeletes[0].snapshotID != attemptedID {
				t.Errorf("attempted %q, want %q", f.snapDeletes[0].snapshotID, attemptedID)
			}
			var skipLine string
			for line := range strings.SplitSeq(logs.String(), "\n") {
				if strings.Contains(line, "skipping remaining snapshots") {
					skipLine = line
				}
			}
			if skipLine == "" || !strings.Contains(skipLine, skippedID) || strings.Contains(skipLine, attemptedID) {
				t.Errorf("skip warning line = %q, want %s only (full logs: %s)", skipLine, skippedID, logs.String())
			}
		})
	})
}

// TestSL39ValidateSnapshotAfterSetup checks SL-39: Config.validate,
// ValidateConfig, and ValidateSnapshotDriver accept supported combinations and
// refuse every incompatible combination.
func TestSL39ValidateSnapshotAfterSetup(t *testing.T) {
	traj := defaultSnapshotTraj(t)
	emptySetup := mustParseSnapshotTraj(t, `
name: no-setup
steps:
  - name: work
    run: "work-cmd"
`)
	valid := func() Config {
		var out bytes.Buffer
		cfg := baseConfig(t, newSnapshotFake(), &out)
		cfg.Trajectory = traj
		cfg.Mode = ModeSteps
		cfg.Park = ParkDelete
		cfg.Rollouts = 2
		cfg.Steps = 1
		cfg.Width = 4
		cfg.SnapshotAfterSetup = true
		return cfg
	}

	for _, tc := range []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{"eval mode", func(c *Config) { c.Mode = ModeEval; c.TasksPerImage = 1 }, "steps mode"},
		{"open-loop mode", func(c *Config) { c.Mode = ModeOpenLoop; c.ArrivalRate = 1 }, "steps mode"},
		{"park fork", func(c *Config) { c.Park = ParkFork }, "park mode fork"},
		{"adopt on Snapshotter-only", func(c *Config) { c.Park = ParkSuspend; c.Adopt = true }, "cannot be combined with adopt"},
		{"adopt on Adopter+Snapshotter", func(c *Config) {
			c.Park = ParkSuspend
			c.Adopt = true
			c.Backend = &adoptSnapshotFake{snapshotFake: newSnapshotFake()}
		}, "cannot be combined with adopt"},
		{"images-per-step", func(c *Config) { c.ImagesPerStep = 1 }, "images per step"},
		{"strategy none", func(c *Config) { c.Strategy = StrategyNone }, "cannot be combined with a strategy"},
		{"schedule", func(c *Config) { c.Schedule = &schema.Schedule{} }, "working-set flags"},
		{"tasks-per-step", func(c *Config) { c.TasksPerStep = 1 }, "working-set flags"},
		{"group-size", func(c *Config) { c.GroupSize = 2 }, "working-set flags"},
		{"step-pause", func(c *Config) { c.StepPause = time.Second }, "working-set flags"},
		{"prefetch", func(c *Config) { c.Prefetch = true }, "working-set flags"},
		{"empty setup single", func(c *Config) { c.Trajectory = emptySetup }, "at least one setup step"},
		{"empty setup in mix", func(c *Config) { c.Trajectory = nil; c.Trajectories = []*Trajectory{traj, emptySetup} }, "no-setup"},
		{"backend without Snapshotter", func(c *Config) { c.Backend = newFake() }, "Snapshotter"},
		{"valid park none", func(c *Config) { c.Park = ParkNone }, ""},
		{"valid park delete", func(c *Config) { c.Park = ParkDelete }, ""},
		{"valid park suspend", func(c *Config) { c.Park = ParkSuspend }, ""},
		{"valid park suspend-sync", func(c *Config) { c.Park = ParkSuspendSync }, ""},
		{"valid park suspend-async", func(c *Config) { c.Park = ParkSuspendAsync }, ""},
		{"valid park-each", func(c *Config) { c.ParkEach = true }, ""},
		{"valid create-width", func(c *Config) { c.CreateWidth = 2 }, ""},
		{"valid wake-width", func(c *Config) { c.Park = ParkSuspend; c.WakeWidth = 2 }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(&cfg)
			err := cfg.validate()
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("validate() = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("validate() = %v, want error containing %q", err, tc.wantErr)
			}
		})
	}

	nilBackend := valid()
	nilBackend.Backend = nil
	if err := ValidateConfig(nilBackend); err != nil {
		t.Fatalf("ValidateConfig(nil backend) = %v, want nil", err)
	}

	for _, tc := range []struct {
		backend string
		access  string
		on      bool
		wantErr bool
	}{
		{"", "", true, false},
		{"substrate", "", true, false},
		{"", "ate-env-api", true, false},
		{"substrate", "ate-env-api", true, false},
		{"substrate", "direct", true, true},
		{"substrate", "sdk", true, true},
		{"agent-sandbox", "sdk", true, true},
		{"agent-sandbox", "ate-env-api", true, true},
		{"agent-sandbox", "sdk", false, false},
	} {
		err := ValidateSnapshotDriver(tc.backend, tc.access, tc.on)
		if (err != nil) != tc.wantErr {
			t.Errorf("ValidateSnapshotDriver(%q, %q, %v) = %v, wantErr=%v", tc.backend, tc.access, tc.on, err, tc.wantErr)
		}
	}
}

// TestSL39RunRejectsUnsupportedBackendAndServer checks SL-39: Run refuses a
// backend without Snapshotter and an EnvBackend whose server lacks the
// snapshots feature or predates GetServerInfo before creating any environment
// or recording any event.
func TestSL39RunRejectsUnsupportedBackendAndServer(t *testing.T) {
	ctx := context.Background()
	traj := defaultSnapshotTraj(t)

	f := newFake()
	var out bytes.Buffer
	cfg := baseConfig(t, f, &out)
	cfg.Trajectory = traj
	cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
	cfg.Rollouts, cfg.Steps = 2, 1
	if _, err := Run(ctx, cfg); err == nil || !strings.Contains(err.Error(), "Snapshotter") {
		t.Fatalf("Run on non-Snapshotter = %v, want Snapshotter error", err)
	}
	if len(f.created) != 0 || out.Len() != 0 {
		t.Fatalf("created=%v out=%q, want empty", f.created, out.String())
	}

	if err := newFakeBackend(t, &fakeAPI{features: []string{"rootfs_image", apiservice.FeatureSnapshots}}).CheckSnapshots(ctx); err != nil {
		t.Fatalf("CheckSnapshots with snapshots feature: %v", err)
	}
	if err := newFakeBackend(t, &fakeAPI{features: []string{"rootfs_image"}}).CheckSnapshots(ctx); err == nil || !strings.Contains(err.Error(), apiservice.FeatureSnapshots) {
		t.Fatalf("CheckSnapshots without snapshots feature = %v, want error naming %s", err, apiservice.FeatureSnapshots)
	}
	if err := newFakeBackend(t, &fakeAPI{}).CheckSnapshots(ctx); status.Code(err) != codes.Unimplemented || !strings.Contains(err.Error(), "-snapshot-after-setup") {
		t.Fatalf("CheckSnapshots without GetServerInfo = %v, want Unimplemented and flag hint", err)
	}

	for _, tc := range []struct {
		name     string
		features []string
		wantSub  string
	}{
		{"missing snapshots feature", []string{"rootfs_image"}, apiservice.FeatureSnapshots},
		{"predates GetServerInfo", nil, "predates GetServerInfo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &fakeAPI{features: tc.features}
			b := newFakeBackend(t, api)
			var buf bytes.Buffer
			c := baseConfig(t, b, &buf)
			c.Trajectory = traj
			c.Mode, c.Park, c.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			c.Rollouts, c.Steps = 2, 1
			_, err := Run(ctx, c)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("Run = %v, want error containing %q", err, tc.wantSub)
			}
			if len(api.created) != 0 || buf.Len() != 0 {
				t.Fatalf("created=%v out=%q, want empty", api.created, buf.String())
			}
		})
	}

	for _, code := range []codes.Code{codes.Unavailable, codes.Unauthenticated} {
		t.Run("GetServerInfo "+code.String(), func(t *testing.T) {
			api := &serverInfoErrAPI{err: status.Error(code, "server info failed")}
			srv := grpc.NewServer()
			ateenvv1alpha.RegisterEnvironmentServiceServer(srv, api)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("net.Listen: %v", err)
			}
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)

			b, err := NewEnvBackend(lis.Addr().String(), "ate-env", "default-template", 1, "")
			if err != nil {
				t.Fatalf("NewEnvBackend: %v", err)
			}
			t.Cleanup(func() { _ = b.Close() })

			if err := b.CheckSnapshots(ctx); status.Code(err) != code || !strings.Contains(err.Error(), "checking the ate-env-api for snapshots") {
				t.Fatalf("CheckSnapshots = %v (code %v), want code %v", err, status.Code(err), code)
			}
			var buf bytes.Buffer
			c := baseConfig(t, b, &buf)
			c.Trajectory = traj
			c.Mode, c.Park, c.SnapshotAfterSetup = ModeSteps, ParkDelete, true
			c.Rollouts, c.Steps = 2, 1
			if _, err := Run(ctx, c); status.Code(err) != code {
				t.Fatalf("Run = %v (code %v), want code %v", err, status.Code(err), code)
			}
			if api.creates.Load() != 0 || buf.Len() != 0 {
				t.Fatalf("creates=%d out=%q, want 0 and empty", api.creates.Load(), buf.String())
			}
		})
	}
}

type serverInfoErrAPI struct {
	ateenvv1alpha.UnimplementedEnvironmentServiceServer
	err     error
	creates atomic.Int32
}

func (a *serverInfoErrAPI) GetServerInfo(context.Context, *ateenvv1alpha.GetServerInfoRequest) (*ateenvv1alpha.GetServerInfoResponse, error) {
	return nil, a.err
}

func (a *serverInfoErrAPI) CreateEnvironment(context.Context, *ateenvv1alpha.CreateEnvironmentRequest) (*ateenvv1alpha.CreateEnvironmentResponse, error) {
	a.creates.Add(1)
	return &ateenvv1alpha.CreateEnvironmentResponse{}, nil
}

// TestSL40SnapshotEventsReportValidateCompare checks SL-40: event fields,
// strict JSONL and JSON-schema validation, stats_row.schema.json, Report
// summaries, WriteText, WriteMarkdown, WriteComparison, FaultClassification,
// Validate, Compare, ApplyMetricsPrimaryWithTraceFallback, OTel span snapshot
// attribute, and zero snapshot fields when SnapshotAfterSetup is false.
func TestSL40SnapshotEventsReportValidateCompare(t *testing.T) {
	traj := defaultSnapshotTraj(t)

	runOnce := func(runID string, snapOn bool, sr *tracetest.SpanRecorder) (*snapshotFake, []byte, *Report) {
		t.Helper()
		f := newSnapshotFake()
		var out bytes.Buffer
		cfg := baseConfig(t, f, &out)
		if sr != nil {
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			cfg.Recorder = NewRecorder(&out, WithTracer(tp.Tracer("swebench_loader")))
		}
		cfg.RunID = runID
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, snapOn
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 3, 1, 3
		sum, err := Run(context.Background(), cfg)
		if err != nil || sum.Tasks != 3 || sum.Failed != 0 {
			t.Fatalf("Run(%s) = (%+v, %v)", runID, sum, err)
		}
		rep, err := Summarize(bytes.NewReader(out.Bytes()))
		if err != nil {
			t.Fatalf("Summarize(%s): %v", runID, err)
		}
		return f, out.Bytes(), rep
	}

	sr := tracetest.NewSpanRecorder()
	f, snapJSONL, snapRep := runOnce("snap-on-1", true, sr)
	_, _, snapRep2 := runOnce("snap-on-2", true, nil)
	_, baseJSONL, baseRep := runOnce("snap-base", false, nil)

	snapID := f.snapCreates[0].snapshotID
	leader := f.snapCreates[0].envID

	var sawCreateSnap, sawDelSnap, sawLeaderWake bool
	var seededTTFI, seededTTFIC, seededTask int
	for _, ev := range parseEvents(t, string(snapJSONL)) {
		switch ev.Event {
		case EventSnapshotCreate:
			sawCreateSnap = true
			if ev.Snapshot != snapID || !ev.OK || ev.Err != "" || ev.DurMS < 0 {
				t.Errorf("snapshot_create = %+v", ev)
			}
		case EventSnapshotDelete:
			sawDelSnap = true
			if ev.Snapshot != snapID || !ev.OK || ev.Err != "" || ev.DurMS < 0 {
				t.Errorf("snapshot_delete = %+v", ev)
			}
		case EventWake:
			if ev.Env != leader || ev.Phase != PhaseSnapshotWake {
				t.Errorf("wake = %+v, want leader %s with phase %s", ev, leader, PhaseSnapshotWake)
			}
			sawLeaderWake = true
		case EventCreate:
			if ev.Env == leader {
				if ev.Source != string(schema.SourceColdCreate) || ev.Snapshot != "" {
					t.Errorf("leader create = %+v, want source=cold_create and empty snapshot", ev)
				}
			} else if ev.Source != string(schema.SourceSnapshotResume) || ev.Snapshot != snapID {
				t.Errorf("seeded create = %+v, want source=snapshot_resume snapshot=%s", ev, snapID)
			}
		case EventTTFI:
			if ev.Env != leader && ev.Snapshot == snapID {
				seededTTFI++
			} else if ev.Env == leader && ev.Snapshot != "" {
				t.Errorf("leader ttfi has snapshot %q", ev.Snapshot)
			}
		case EventTTFIC:
			if ev.Env != leader && ev.Snapshot == snapID {
				seededTTFIC++
			} else if ev.Env == leader && ev.Snapshot != "" {
				t.Errorf("leader ttfic has snapshot %q", ev.Snapshot)
			}
		case EventTask:
			if ev.Env != leader && ev.Snapshot == snapID {
				seededTask++
			} else if ev.Env == leader && ev.Snapshot != "" {
				t.Errorf("leader task has snapshot %q", ev.Snapshot)
			}
		}
	}
	if !sawCreateSnap || !sawDelSnap || !sawLeaderWake || seededTTFI != 2 || seededTTFIC != 2 || seededTask != 2 {
		t.Errorf("sawCreate=%v sawDel=%v sawWake=%v ttfi=%d ttfic=%d task=%d", sawCreateSnap, sawDelSnap, sawLeaderWake, seededTTFI, seededTTFIC, seededTask)
	}

	validateEventJSONL := func(t *testing.T, data []byte) {
		t.Helper()
		if err := schema.ValidateJSONLAgainstJSONSchema("event.schema.json", bytes.NewReader(data)); err != nil {
			t.Fatalf("event.schema.json validation: %v", err)
		}
		decoded, err := schema.DecodeJSONLStrict[schema.Event](bytes.NewReader(data))
		if err != nil {
			t.Fatalf("DecodeJSONLStrict[schema.Event]: %v", err)
		}
		for i := range decoded {
			if err := decoded[i].Validate(); err != nil {
				t.Fatalf("decoded[%d].Validate(): %v", i, err)
			}
		}
	}
	validateEventJSONL(t, snapJSONL)

	statsPath := filepath.Join(t.TempDir(), "stats.jsonl")
	if err := WriteStatsJSONL(statsPath, snapRep, "snap-on-1", "snap", "test"); err != nil {
		t.Fatalf("WriteStatsJSONL: %v", err)
	}
	statsBytes, err := os.ReadFile(statsPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.ValidateJSONLAgainstJSONSchema("stats_row.schema.json", bytes.NewReader(statsBytes)); err != nil {
		t.Fatalf("stats_row.schema.json validation: %v", err)
	}

	if st, ok := snapRep.StatFor(EventSnapshotCreate, ""); !ok || st.Count != 1 || st.Failed != 0 {
		t.Errorf("snapshot_create stat = (%+v, %v), want count=1 failed=0", st, ok)
	}
	if st, ok := snapRep.StatFor(EventSnapshotDelete, ""); !ok || st.Count != 1 || st.Failed != 0 {
		t.Errorf("snapshot_delete stat = (%+v, %v), want count=1 failed=0", st, ok)
	}
	if got := snapRep.AcquisitionSources[string(schema.SourceSnapshotResume)]; got != 2 {
		t.Errorf("AcquisitionSources[snapshot_resume] = %d, want 2", got)
	}
	if got := snapRep.AcquisitionSources[string(schema.SourceColdCreate)]; got != 1 {
		t.Errorf("AcquisitionSources[cold_create] = %d, want 1", got)
	}

	var txt, md, cmpBuf bytes.Buffer
	snapRep.WriteText(&txt)
	snapRep.WriteMarkdown(&md)
	WriteComparison(&cmpBuf, []*Report{baseRep, snapRep}, []string{"base", "snap"})
	if !strings.Contains(txt.String(), "snapshots: seeded_creates=2 unseeded_creates=1") {
		t.Errorf("WriteText missing snapshot seeding line:\n%s", txt.String())
	}
	if !strings.Contains(md.String(), "- **Snapshot Seeding**: 2 seeded, 1 unseeded creates") {
		t.Errorf("WriteMarkdown missing snapshot seeding line:\n%s", md.String())
	}
	if !strings.Contains(cmpBuf.String(), "snapshot_after_setup") || !strings.Contains(cmpBuf.String(), EventSnapshotCreate) {
		t.Errorf("WriteComparison missing snapshot rows:\n%s", cmpBuf.String())
	}

	// OTel spans carry snapshot attribute when set and omit it on run/leader create.
	var sawSpanSnap, sawRunSpanSnap bool
	for _, sp := range sr.Ended() {
		for _, a := range sp.Attributes() {
			if string(a.Key) == "snapshot" {
				if sp.Name() == EventSnapshotCreate && a.Value.AsString() == snapID {
					sawSpanSnap = true
				}
				if sp.Name() == EventRun {
					sawRunSpanSnap = true
				}
			}
		}
	}
	if !sawSpanSnap || sawRunSpanSnap {
		t.Errorf("span snapshot attr: sawCreate=%v sawRun=%v, want true/false", sawSpanSnap, sawRunSpanSnap)
	}

	// Validate, Compare, and ApplyMetricsPrimaryWithTraceFallback.
	val := Validate(snapRep, ValidateOptions{
		MinTasks:             3,
		CheckRewardRate:      true,
		MinRewardRate:        1.0,
		CheckFailedCreates:   true,
		MaxFailedCreateRatio: 0,
	})
	if !val.Valid {
		t.Errorf("Validate = %+v, want valid", val)
	}
	if res := Compare(baseRep, snapRep, Thresholds{}); !res.Passed {
		t.Errorf("Compare(base, snap) = %+v, want passed", res)
	}
	if res := Compare(snapRep, snapRep2, Thresholds{}); !res.Passed {
		t.Errorf("Compare(snap1, snap2) = %+v, want passed", res)
	}
	snapRep.ApplyMetricsPrimaryWithTraceFallback(&schema.Measurements{})
	if _, ok := snapRep.StatFor(EventSnapshotCreate, ""); !ok {
		t.Error("ApplyMetricsPrimaryWithTraceFallback dropped snapshot_create stat")
	}
	if _, ok := snapRep.StatFor(EventSnapshotDelete, ""); !ok {
		t.Error("ApplyMetricsPrimaryWithTraceFallback dropped snapshot_delete stat")
	}

	// Baseline (SnapshotAfterSetup=false) omits all snapshot fields and lines.
	for _, ev := range parseEvents(t, string(baseJSONL)) {
		if ev.Event == EventSnapshotCreate || ev.Event == EventSnapshotDelete {
			t.Errorf("baseline emitted %s", ev.Event)
		}
		if ev.Snapshot != "" || ev.Source != "" || ev.Phase == PhaseSnapshotWake {
			t.Errorf("baseline event has snapshot=%q source=%q phase=%q", ev.Snapshot, ev.Source, ev.Phase)
		}
		if _, ok := ev.Labels["snapshot_after_setup"]; ok {
			t.Errorf("baseline labels contain snapshot_after_setup: %v", ev.Labels)
		}
	}
	var baseTxt, baseMD bytes.Buffer
	baseRep.WriteText(&baseTxt)
	baseRep.WriteMarkdown(&baseMD)
	if strings.Contains(baseTxt.String(), "snapshots: seeded_creates=") || strings.Contains(baseMD.String(), "Snapshot Seeding") {
		t.Error("baseline report printed snapshot seeding line")
	}

	// FaultClassification: failed snapshot_create -> Tier 3 snapshot_restore_failure.
	t.Run("fault failed snapshot_create", func(t *testing.T) {
		ff := newSnapshotFake()
		ff.onCreateSnapHook = func(context.Context, string, string) error {
			return status.Error(codes.FailedPrecondition, "tag copy failed")
		}
		var out bytes.Buffer
		cfg := baseConfig(t, ff, &out)
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 2, 1, 2
		if _, err := Run(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
		validateEventJSONL(t, out.Bytes())
		rep, err := Summarize(bytes.NewReader(out.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		fc := rep.FaultClassification
		if fc == nil || fc.InfraDropped != 1 || fc.Tier3Dropped != 1 {
			t.Fatalf("FaultClassification = %+v, want InfraDropped=1 Tier3Dropped=1", fc)
		}
		found := false
		for _, c := range fc.Categories {
			if c.Category == schema.FaultCatSnapshotRestoreFailure && c.Tier == schema.FaultTierDuringEpisode && c.Dropped == 1 {
				found = true
			}
		}
		if !found {
			t.Errorf("categories = %+v, want Tier 3 snapshot_restore_failure dropped=1", fc.Categories)
		}
	})

	// FaultClassification: failed snapshot_delete -> post_rollout_errors, 0 dropped.
	t.Run("fault failed snapshot_delete", func(t *testing.T) {
		ff := newSnapshotFake()
		ff.onDeleteSnapHook = func(context.Context, string) error {
			return status.Error(codes.FailedPrecondition, "still borrowed")
		}
		var out bytes.Buffer
		cfg := baseConfig(t, ff, &out)
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 2, 1, 2
		if _, err := Run(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
		validateEventJSONL(t, out.Bytes())
		rep, err := Summarize(bytes.NewReader(out.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		fc := rep.FaultClassification
		if fc == nil || fc.PostRolloutErrors != 1 || fc.InfraDropped != 0 {
			t.Fatalf("FaultClassification = %+v, want PostRolloutErrors=1 InfraDropped=0", fc)
		}
	})

	// Leader post-snapshot wakes and snapshot_create must not inflate Reused,
	// parked-fleet counts, or LifecyclePolicy warming inference.
	t.Run("report excludes snapshot wake and snapshot_create from reused and parked counts", func(t *testing.T) {
		runShape := func(id string, park Park, snapOn bool, imgs, rollouts, steps, width int, hook func(*snapshotFake)) ([]Event, *Report) {
			t.Helper()
			ff := newSnapshotFake()
			if hook != nil {
				hook(ff)
			}
			var out bytes.Buffer
			cfg := baseConfig(t, ff, &out)
			cfg.RunID = id
			cfg.Trajectory = traj
			cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, park, snapOn
			cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(imgs), rollouts, steps, width
			if _, err := Run(context.Background(), cfg); err != nil {
				t.Fatalf("Run(%s): %v", id, err)
			}
			rep, err := Summarize(bytes.NewReader(out.Bytes()))
			if err != nil {
				t.Fatalf("Summarize(%s): %v", id, err)
			}
			rep.AttachClusterTelemetry(&schema.SystemDescription{SchemaVersion: schema.SchemaVersion}, &schema.Measurements{})
			NormalizeLegacyReport(rep)
			return parseEvents(t, out.String()), rep
		}
		assertNoParked := func(label string, rep *Report) {
			t.Helper()
			if rep.PausedSandboxes != 0 || rep.ParkedSandboxes != 0 || rep.PeakParkedSandboxes != 0 {
				t.Errorf("%s: paused=%d parked=%d peakParked=%d, want 0/0/0",
					label, rep.PausedSandboxes, rep.ParkedSandboxes, rep.PeakParkedSandboxes)
			}
		}

		// -park delete -steps 1 -width 1 (and pooled across 2 reps).
		_, delBase := runShape("lc-del-base", ParkDelete, false, 2, 3, 1, 1, nil)
		delEv1, delSnap := runShape("lc-del-1", ParkDelete, true, 2, 3, 1, 1, nil)
		delEv2, _ := runShape("lc-del-2", ParkDelete, true, 2, 3, 1, 1, nil)
		assertNoParked("delete 1-step", delSnap)
		if delSnap.Created != 6 || delSnap.Reused != 0 || delSnap.Steps[0].Reused != 0 {
			t.Errorf("delete 1-step: created=%d reused=%d s1.reused=%d, want 6/0/0",
				delSnap.Created, delSnap.Reused, delSnap.Steps[0].Reused)
		}
		if delSnap.LifecyclePolicy.PerStepWarming != "none" || delSnap.LifecyclePolicy.Mode != delBase.LifecyclePolicy.Mode {
			t.Errorf("delete 1-step policy = %+v, want PerStepWarming=none Mode=%q",
				delSnap.LifecyclePolicy, delBase.LifecyclePolicy.Mode)
		}
		pooled, err := Pool([][]Event{delEv1, delEv2})
		if err != nil {
			t.Fatalf("Pool: %v", err)
		}
		pooled.AttachClusterTelemetry(nil, &schema.Measurements{})
		NormalizeLegacyReport(pooled)
		assertNoParked("delete pooled", pooled)
		if pooled.Reused != 0 || pooled.LifecyclePolicy.PerStepWarming != "none" {
			t.Errorf("delete pooled: reused=%d policy=%+v, want 0 and none", pooled.Reused, pooled.LifecyclePolicy)
		}

		// -park delete -steps 2 with failed step-1 leader (new leader wakes on step 2).
		_, delFail := runShape("lc-del-fail", ParkDelete, true, 1, 3, 2, 1, func(ff *snapshotFake) {
			var calls atomic.Int32
			ff.onCreateSnapHook = func(context.Context, string, string) error {
				if calls.Add(1) == 1 {
					return status.Error(codes.FailedPrecondition, "step 1 refused")
				}
				return nil
			}
		})
		assertNoParked("delete 2-step failed leader", delFail)
		if delFail.Reused != 0 || delFail.Steps[0].Reused != 0 || delFail.Steps[1].Reused != 0 {
			t.Errorf("delete 2-step failed leader: reused=%d s1=%d s2=%d, want 0/0/0",
				delFail.Reused, delFail.Steps[0].Reused, delFail.Steps[1].Reused)
		}
		if delFail.LifecyclePolicy.PerStepWarming != "none" {
			t.Errorf("delete 2-step failed leader policy = %+v, want PerStepWarming=none", delFail.LifecyclePolicy)
		}

		// -park none -steps 1 (and a failed leader post-snapshot wake).
		_, noneSnap := runShape("lc-none-1", ParkNone, true, 2, 3, 1, 1, nil)
		assertNoParked("none 1-step", noneSnap)
		if noneSnap.Created != 6 || noneSnap.Reused != 0 || noneSnap.Steps[0].Reused != 0 {
			t.Errorf("none 1-step: created=%d reused=%d s1.reused=%d, want 6/0/0",
				noneSnap.Created, noneSnap.Reused, noneSnap.Steps[0].Reused)
		}
		if noneSnap.LifecyclePolicy.Mode != "ephemeral" || noneSnap.LifecyclePolicy.PerStepWarming != "none" {
			t.Errorf("none 1-step policy = %+v, want ephemeral/none", noneSnap.LifecyclePolicy)
		}
		_, noneFailWake := runShape("lc-none-fw", ParkNone, true, 1, 1, 1, 1, func(ff *snapshotFake) {
			ff.onRunHook = func(_ context.Context, _, cmd string, _ bool) (Result, bool, error) {
				if cmd == "work-cmd" {
					return Result{}, true, status.Error(codes.InvalidArgument, "wake failed")
				}
				return Result{}, false, nil
			}
		})
		if noneFailWake.LifecyclePolicy.Mode != "ephemeral" || noneFailWake.LifecyclePolicy.PerStepWarming != "none" {
			t.Errorf("none 1-step failed wake policy = %+v, want ephemeral/none", noneFailWake.LifecyclePolicy)
		}

		// -park suspend -steps 2: step 1 fresh (0 reused), step 2 cross-step wakes (6 reused).
		_, suspSnap := runShape("lc-susp-2", ParkSuspend, true, 2, 3, 2, 4, nil)
		if suspSnap.Created != 6 || suspSnap.Reused != 6 || suspSnap.Steps[0].Reused != 0 || suspSnap.Steps[1].Reused != 6 {
			t.Errorf("suspend 2-step: created=%d reused=%d s1=%d s2=%d, want 6/6/0/6",
				suspSnap.Created, suspSnap.Reused, suspSnap.Steps[0].Reused, suspSnap.Steps[1].Reused)
		}
		if suspSnap.LifecyclePolicy.Mode != "warm_pool" || suspSnap.LifecyclePolicy.PerStepWarming != "wake_on_demand" {
			t.Errorf("suspend 2-step policy = %+v, want warm_pool/wake_on_demand", suspSnap.LifecyclePolicy)
		}
		if st, ok := suspSnap.StatFor(EventWake, ""); !ok || st.Count != 8 {
			t.Errorf("suspend 2-step wake stat = (%+v, %v), want count=8 (2 leader + 6 cross-step)", st, ok)
		}

		// Prometheus-replaced EventWake stats must not be compared against
		// snapshotWakes in either direction.
		attachPromWake := func(evs []Event, metric string, count float64) *Report {
			t.Helper()
			rep := Build(evs)
			prom := makePromBuckets(metric, map[string]string{"status": "ok"}, map[string]float64{"1.0": count, "+Inf": count})
			rep.AttachClusterTelemetry(
				&schema.SystemDescription{SchemaVersion: schema.SchemaVersion},
				&schema.Measurements{PromMetrics: prom},
			)
			st, ok := rep.StatFor(EventWake, "")
			if !ok || st.Source != "prom" || st.Count != int(count) {
				t.Fatalf("wake stat = (%+v, %v), want prom count=%d", st, ok, int(count))
			}
			return rep
		}
		// 1 snapshot_wake, 0 cross-step wakes, prom count 2 -> stays "none".
		delOneEvs, _ := runShape("lc-prom-del", ParkDelete, true, 1, 1, 1, 1, nil)
		if rep := attachPromWake(delOneEvs, "ate_env_api_wake_wait_seconds", 2); rep.LifecyclePolicy.PerStepWarming != "none" {
			t.Errorf("delete 1-step with prom wake count 2: policy = %+v, want PerStepWarming=none", rep.LifecyclePolicy)
		}
		// 2 snapshot_wakes, 1 cross-step wake (leader 0 fails step 1 work),
		// prom count 1 (<= snapshotWakes) -> stays "wake_on_demand".
		leader0 := EnvID("lc-prom-susp", instances(2)[0].InstanceID, 0)
		suspOneEvs, _ := runShape("lc-prom-susp", ParkSuspend, true, 2, 1, 2, 2, func(ff *snapshotFake) {
			ff.onRunHook = func(_ context.Context, id, cmd string, _ bool) (Result, bool, error) {
				if id == leader0 && cmd == "work-cmd" {
					return Result{}, true, status.Error(codes.InvalidArgument, "leader 0 failed")
				}
				return Result{}, false, nil
			}
		})
		if rep := attachPromWake(suspOneEvs, "ate_env_client_warm_claim_seconds", 1); rep.LifecyclePolicy.PerStepWarming != "wake_on_demand" {
			t.Errorf("suspend 2-step with prom wake count 1: policy = %+v, want PerStepWarming=wake_on_demand", rep.LifecyclePolicy)
		}
	})
}

// TestSL40SnapshotAfterSetupLabel checks SL-40: LoaderLabelKeys includes
// snapshot_after_setup, run events omit it when false and set "true" when true,
// Pool refuses mixing false and true, and Config.validate refuses -label
// snapshot_after_setup=...
func TestSL40SnapshotAfterSetupLabel(t *testing.T) {
	if !slices.Contains(LoaderLabelKeys, "snapshot_after_setup") {
		t.Fatalf("LoaderLabelKeys missing snapshot_after_setup: %v", LoaderLabelKeys)
	}
	traj := defaultSnapshotTraj(t)
	run := func(id string, on bool) []Event {
		var out bytes.Buffer
		cfg := baseConfig(t, newSnapshotFake(), &out)
		cfg.RunID = id
		cfg.Trajectory = traj
		cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, on
		cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = instances(1), 2, 1, 2
		if _, err := Run(context.Background(), cfg); err != nil {
			t.Fatalf("Run(%s): %v", id, err)
		}
		return parseEvents(t, out.String())
	}
	off := run("lbl-off", false)
	on1 := run("lbl-on-1", true)
	on2 := run("lbl-on-2", true)

	if _, ok := off[len(off)-1].Labels["snapshot_after_setup"]; ok {
		t.Errorf("off labels = %v, want snapshot_after_setup omitted", off[len(off)-1].Labels)
	}
	if got := on1[len(on1)-1].Labels["snapshot_after_setup"]; got != "true" {
		t.Errorf("on labels[snapshot_after_setup] = %q, want true", got)
	}
	if _, err := Pool([][]Event{off, on1}); err == nil || !strings.Contains(err.Error(), "snapshot_after_setup") {
		t.Errorf("Pool(off, on) = %v, want error naming snapshot_after_setup", err)
	}
	if _, err := Pool([][]Event{on1, on2}); err != nil {
		t.Errorf("Pool(on1, on2) = %v, want nil", err)
	}

	var out bytes.Buffer
	cfg := baseConfig(t, newSnapshotFake(), &out)
	cfg.Trajectory = traj
	cfg.Mode, cfg.Park, cfg.Rollouts, cfg.Steps = ModeSteps, ParkDelete, 1, 1
	cfg.Labels = map[string]string{"snapshot_after_setup": "true"}
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "snapshot_after_setup") {
		t.Errorf("validate with reserved label = %v, want error naming snapshot_after_setup", err)
	}
}

// TestSL37RefusedSeededCreateKeepsExistingEnv checks SL-37 on EnvBackend: when
// a seeded CreateEnvironment is refused with AlreadyExists because an
// environment of that id already exists, the loader fails that task and does
// not delete the existing environment, whose UID survives the run.
func TestSL37RefusedSeededCreateKeepsExistingEnv(t *testing.T) {
	const testAtespace = "team-a"
	te := newSnapshotAPITestEnv(t, testAtespace)
	img := "reg/img@" + goodDigest
	b, err := NewEnvBackend(te.addr, testAtespace, "default-template", 1, "")
	if err != nil {
		t.Fatalf("NewEnvBackend: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	b.deletes = deleteLimits{budget: time.Second, minWait: time.Millisecond, maxWait: 2 * time.Millisecond}

	inst := instances(1)[0]
	for k := range 2 {
		te.router.Register(EnvID("snap-e2e", inst.InstanceID, k), te.guestSrv)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	existingID := EnvID("snap-e2e", inst.InstanceID, 1)
	if _, err := b.Create(ctx, existingID, img); err != nil {
		t.Fatalf("Create %s: %v", existingID, err)
	}
	ref := &ateapipb.ObjectRef{Atespace: testAtespace, Name: existingID}
	before, err := te.control.Client().GetActor(ctx, &ateapipb.GetActorRequest{Actor: ref})
	if err != nil {
		t.Fatalf("GetActor %s: %v", existingID, err)
	}
	uid := before.GetMetadata().GetUid()
	if uid == "" {
		t.Fatalf("existing actor %s has no uid", existingID)
	}

	traj := mustParseSnapshotTraj(t, `
name: e2e-snap
setup:
  - name: init
    run: "true"
steps:
  - name: work
    run: "true"
    reward: true
`)
	var out bytes.Buffer
	cfg := baseConfig(t, b, &out)
	cfg.RunID = "snap-e2e"
	cfg.Trajectory = traj
	cfg.Mode, cfg.Park, cfg.SnapshotAfterSetup = ModeSteps, ParkDelete, true
	cfg.Instances, cfg.Rollouts, cfg.Steps, cfg.Width = []Instance{inst}, 2, 1, 1

	sum, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Tasks != 2 || sum.Failed != 1 {
		t.Fatalf("summary = %+v, want 2 tasks, 1 failed\nevents:\n%s", sum, out.String())
	}
	sawRefusal := false
	for _, ev := range parseEvents(t, out.String()) {
		if ev.Event == EventCreate && ev.Env == existingID && ev.Source == string(schema.SourceSnapshotResume) && !ev.OK {
			sawRefusal = true
		}
	}
	if !sawRefusal {
		t.Errorf("missing failed snapshot_resume create event for %s\nevents:\n%s", existingID, out.String())
	}
	after, err := te.control.Client().GetActor(ctx, &ateapipb.GetActorRequest{Actor: ref})
	if err != nil {
		t.Fatalf("existing environment %s was deleted: %v", existingID, err)
	}
	if got := after.GetMetadata().GetUid(); got != uid {
		t.Errorf("existing environment %s uid = %q, want %q", existingID, got, uid)
	}
}
