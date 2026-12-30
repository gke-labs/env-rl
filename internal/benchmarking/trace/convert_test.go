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

package trace

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
)

type chainFakeSandbox struct {
	id        string
	image     string
	backend   *chainFakeBackend
	lastWrite time.Time
}

func (s *chainFakeSandbox) WriteFile(_ context.Context, path string, content []byte, _ fs.FileMode) error {
	now := time.Now()
	s.backend.mu.Lock()
	s.lastWrite = now
	s.backend.writeSizes = append(s.backend.writeSizes, len(content))
	s.backend.writePaths = append(s.backend.writePaths, path)
	s.backend.mu.Unlock()
	return nil
}

func (s *chainFakeSandbox) Run(_ context.Context, command string, _ time.Duration) (swebench.Result, error) {
	now := time.Now()
	s.backend.mu.Lock()
	if !s.lastWrite.IsZero() {
		s.backend.observedThinks = append(s.backend.observedThinks, now.Sub(s.lastWrite))
	}
	s.backend.commands = append(s.backend.commands, command)
	s.backend.mu.Unlock()
	return swebench.Result{ExitCode: 0, Stdout: "1 passed\n"}, nil
}

func (s *chainFakeSandbox) Suspend(_ context.Context) error {
	s.backend.mu.Lock()
	s.backend.suspends++
	s.backend.mu.Unlock()
	return nil
}

func (s *chainFakeSandbox) Delete(_ context.Context) error {
	return s.backend.Delete(context.Background(), s.id)
}

type chainFakeBackend struct {
	mu             sync.Mutex
	live           map[string]*chainFakeSandbox
	writeSizes     []int
	writePaths     []string
	commands       []string
	observedThinks []time.Duration
	suspends       int
}

func newChainFakeBackend() *chainFakeBackend {
	return &chainFakeBackend{live: make(map[string]*chainFakeSandbox)}
}

func (b *chainFakeBackend) Create(_ context.Context, id, image string) (swebench.Sandbox, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sb := &chainFakeSandbox{id: id, image: image, backend: b}
	b.live[id] = sb
	return sb, nil
}

func (b *chainFakeBackend) Delete(_ context.Context, id string) error {
	b.mu.Lock()
	delete(b.live, id)
	b.mu.Unlock()
	return nil
}

// TestTraceToScheduleToWorkingSetChain verifies the end-to-end chain:
// trace.jsonl -> ConvertTrace -> disk artifacts (schedule.json + placement.json +
// trajectory.yaml + instances.jsonl) -> swebench.ReadSchedule & LoadTrajectory
// -> swebench.Run over an in-process fake backend preserves step counts,
// working-set reuse, payload sizes, intra-trajectory think times, and
// inter-step trainer pauses.
func TestTraceToScheduleToWorkingSetChain(t *testing.T) {
	t0 := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	exitZero := 0
	ms := func(d int) time.Time {
		return t0.Add(time.Duration(d) * time.Millisecond)
	}

	// Step 1 runs from t0+0ms to t0+50ms:
	//   - env-1 and env-2 each: create (5ms), write_file (5ms, 64B), think (25ms), exec (10ms).
	//   - env-1 suspends (5ms) and survives to step 2; env-2 deletes (5ms) and retires.
	// Trainer step pause of 30ms between t0+50ms and t0+80ms.
	// Step 2 runs from t0+80ms to t0+130ms:
	//   - env-1 is reused from working set; env-3 is newly created (5ms).
	//   - both run write_file (5ms, 64B), think (25ms), exec (10ms), delete (5ms).
	rawEvents := []schema.TraceEvent{
		// Step 1: env-1
		{SchemaVersion: schema.SchemaVersion, TS: ms(5), Job: "grpo", Step: 1, Env: "env-1", Op: "create", DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(10), Job: "grpo", Step: 1, Env: "env-1", Op: "write_file", Path: "/workspace/patch.diff", Bytes: 64, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(45), Job: "grpo", Step: 1, Env: "env-1", Op: "exec", Command: []string{"sh", "-c", "pytest -q"}, DurMS: 10, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(50), Job: "grpo", Step: 1, Env: "env-1", Op: "suspend", DurMS: 5, OK: true},
		// Step 1: env-2
		{SchemaVersion: schema.SchemaVersion, TS: ms(5), Job: "grpo", Step: 1, Env: "env-2", Op: "create", DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(10), Job: "grpo", Step: 1, Env: "env-2", Op: "write_file", Path: "/workspace/patch.diff", Bytes: 64, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(45), Job: "grpo", Step: 1, Env: "env-2", Op: "exec", Command: []string{"sh", "-c", "pytest -q"}, DurMS: 10, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(50), Job: "grpo", Step: 1, Env: "env-2", Op: "delete", DurMS: 5, OK: true},
		// Step 2 (starts at t0+80ms after 30ms trainer pause): env-1 (reused)
		{SchemaVersion: schema.SchemaVersion, TS: ms(85), Job: "grpo", Step: 2, Env: "env-1", Op: "write_file", Path: "/workspace/patch.diff", Bytes: 64, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(120), Job: "grpo", Step: 2, Env: "env-1", Op: "exec", Command: []string{"sh", "-c", "pytest -q"}, DurMS: 10, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(125), Job: "grpo", Step: 2, Env: "env-1", Op: "delete", DurMS: 5, OK: true},
		// Step 2: env-3 (fresh)
		{SchemaVersion: schema.SchemaVersion, TS: ms(85), Job: "grpo", Step: 2, Env: "env-3", Op: "create", DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(90), Job: "grpo", Step: 2, Env: "env-3", Op: "write_file", Path: "/workspace/patch.diff", Bytes: 64, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(125), Job: "grpo", Step: 2, Env: "env-3", Op: "exec", Command: []string{"sh", "-c", "pytest -q"}, DurMS: 10, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(130), Job: "grpo", Step: 2, Env: "env-3", Op: "delete", DurMS: 5, OK: true},
	}

	var traceBuf bytes.Buffer
	enc := json.NewEncoder(&traceBuf)
	for _, ev := range rawEvents {
		if err := enc.Encode(ev); err != nil {
			t.Fatalf("encode trace event: %v", err)
		}
	}

	conv, err := ConvertTrace(&traceBuf, ConvertOptions{
		ScenarioName: "chain-scenario",
		DefaultJob:   "grpo",
	})
	if err != nil {
		t.Fatalf("ConvertTrace failed: %v", err)
	}

	// Write artifacts to disk and reload via file-only boundaries.
	artDir := t.TempDir()
	if err := WriteConvertedArtifacts(artDir, conv); err != nil {
		t.Fatalf("WriteConvertedArtifacts failed: %v", err)
	}

	diskSched, err := swebench.ReadSchedule(filepath.Join(artDir, "schedule.json"))
	if err != nil {
		t.Fatalf("ReadSchedule failed: %v", err)
	}
	diskTraj, err := swebench.LoadTrajectory(filepath.Join(artDir, "trajectory.yaml"))
	if err != nil {
		t.Fatalf("LoadTrajectory failed: %v", err)
	}
	diskInstances, err := swebench.LoadDataset(filepath.Join(artDir, "instances.jsonl"))
	if err != nil {
		t.Fatalf("LoadDataset(instances.jsonl) failed: %v", err)
	}

	rawPlace, err := os.ReadFile(filepath.Join(artDir, "placement.json"))
	if err != nil {
		t.Fatalf("read placement.json: %v", err)
	}
	diskPlacement, err := schema.DecodeJSONStrict[schema.PlacementPlan](bytes.NewReader(rawPlace))
	if err != nil {
		t.Fatalf("DecodeJSONStrict placement.json: %v", err)
	}

	// Pass through swebench.ResolveSchedule in explicit mode.
	resolvedSched, err := swebench.ResolveSchedule(swebench.ResolveScheduleOptions{
		ScenarioName: "chain-scenario",
		Jobs: []swebench.JobScheduleSpec{
			{
				JobID:       "grpo",
				Source:      swebench.ScheduleSourceExplicit,
				ExplicitJob: &diskSched.Jobs[0],
			},
		},
	})
	if err != nil {
		t.Fatalf("swebench.ResolveSchedule explicit failed: %v", err)
	}

	if len(resolvedSched.Jobs) != 1 || len(resolvedSched.Jobs[0].Steps) != 2 {
		t.Fatalf("expected 1 job with 2 steps, got %+v", resolvedSched.Jobs)
	}
	step1 := resolvedSched.Jobs[0].Steps[0]
	if step1.StepPauseMS != 30 {
		t.Fatalf("expected step 1 step_pause_ms 30, got %v", step1.StepPauseMS)
	}
	if len(diskPlacement.Jobs) != 1 || len(diskPlacement.Jobs[0].Assignments) != 4 {
		t.Fatalf("expected 4 placement assignments, got %+v", diskPlacement.Jobs)
	}
	if !diskPlacement.Jobs[0].Assignments[1].RetireAfter {
		t.Fatalf("expected env-2 to retire after step 1, got %+v", diskPlacement.Jobs[0].Assignments[1])
	}
	if diskPlacement.Jobs[0].Assignments[2].ReuseEnvID != "env-1" {
		t.Fatalf("expected env-1 to be reused in step 2, got %+v", diskPlacement.Jobs[0].Assignments[2])
	}
	if len(diskTraj.Steps) != 2 || time.Duration(diskTraj.Steps[1].Think) != 25*time.Millisecond {
		t.Fatalf("expected 2 trajectory steps with 25ms think time on step 2, got %+v", diskTraj.Steps)
	}

	// Replay through swebench.Run over the in-process fake backend.
	backend := newChainFakeBackend()
	eventsPath := filepath.Join(artDir, "events.jsonl")
	ef, err := os.Create(eventsPath)
	if err != nil {
		t.Fatalf("create events.jsonl: %v", err)
	}
	rec := swebench.NewRecorder(ef)
	rec.SetWorker("worker-0")
	rec.SetJob("grpo")

	sum, err := swebench.Run(context.Background(), swebench.Config{
		RunID:      "chain-run",
		Backend:    backend,
		Instances:  diskInstances,
		Trajectory: diskTraj,
		Recorder:   rec,
		Mode:       swebench.ModeSteps,
		Width:      4,
		Rollouts:   1,
		Steps:      2,
		Park:       swebench.ParkSuspendAsync,
		Schedule:   resolvedSched,
	})
	_ = rec.Close()
	_ = ef.Close()
	if err != nil {
		t.Fatalf("swebench.Run failed: %v", err)
	}
	if sum.Tasks != 4 || sum.Failed != 0 || sum.Rewarded != 4 {
		t.Fatalf("unexpected Run summary: %+v", sum)
	}
	if sum.Created != 3 || sum.Reused != 1 || sum.WorkingSetHits != 1 {
		t.Fatalf("unexpected working-set reuse/churn counts: created=%d reused=%d hits=%d", sum.Created, sum.Reused, sum.WorkingSetHits)
	}
	if len(backend.writeSizes) != 4 || backend.writeSizes[0] != 64 {
		t.Fatalf("expected 4 writes of 64 bytes, got %v", backend.writeSizes)
	}
	if len(backend.commands) != 4 || backend.commands[0] != "pytest -q" {
		t.Fatalf("expected 4 runs of \"pytest -q\", got %v", backend.commands)
	}
	for i, th := range backend.observedThinks {
		if th < 20*time.Millisecond {
			t.Fatalf("rollout %d observed think time %v < 20ms (expected ~25ms)", i, th)
		}
	}
	// Total wall time must include 2 steps * 25ms think + 30ms inter-step pause >= 75ms.
	if sum.Duration < 75*time.Millisecond {
		t.Fatalf("expected total run duration >= 75ms (2x25ms think + 30ms step_pause), got %v", sum.Duration)
	}

	// Verify emitted events shard strictly validates against schema.Event.
	shardBytes, err := os.ReadFile(eventsPath)
	if err != nil {
		t.Fatalf("read events.jsonl: %v", err)
	}
	if err := schema.ValidateJSONLAgainstJSONSchema("event.schema.json", bytes.NewReader(shardBytes)); err != nil {
		t.Fatalf("event.schema.json validation failed: %v", err)
	}
	emitted, err := schema.DecodeJSONLStrict[schema.Event](bytes.NewReader(shardBytes))
	if err != nil {
		t.Fatalf("strict decode emitted events failed: %v", err)
	}
	if len(emitted) == 0 {
		t.Fatal("expected emitted events in shard")
	}
}

func TestConvertTraceRejectsUnknownFieldsAndEmpty(t *testing.T) {
	if _, err := ConvertTrace(strings.NewReader(""), ConvertOptions{}); err == nil {
		t.Fatal("expected error on empty trace")
	}
	bad := `{"schema_version":"v1","ts":"2026-10-22T12:00:00Z","env":"e1","op":"shell","dur_ms":5,"ok":true,"unknown_field":123}` + "\n"
	if _, err := ConvertTrace(strings.NewReader(bad), ConvertOptions{}); err == nil {
		t.Fatal("expected DisallowUnknownFields error on unknown field in trace.jsonl")
	}
}

func TestFormatTraceCommandPreservesBashCQuoting(t *testing.T) {
	if got := formatTraceCommand([]string{"sh", "-c", "pytest -q"}); got != "pytest -q" {
		t.Fatalf("sh -c unwrap = %q, want %q", got, "pytest -q")
	}
	got := formatTraceCommand([]string{"bash", "-c", "cd /testbed && pytest -k 'a b' | head -n 5"})
	want := `bash -c 'cd /testbed && pytest -k '\''a b'\'' | head -n 5'`
	if got != want {
		t.Fatalf("bash -c format = %q, want %q", got, want)
	}
	// Single-element argv with spaces must be quoted for sh -c.
	if got1 := formatTraceCommand([]string{"/dir with space/tool.sh"}); got1 != "'/dir with space/tool.sh'" {
		t.Fatalf("1-element argv with space = %q, want quoted", got1)
	}
	// Empty argument must be preserved as ''.
	if gotEmpty := formatTraceCommand([]string{"cmd", "", "arg"}); gotEmpty != "cmd '' arg" {
		t.Fatalf("empty arg = %q, want %q", gotEmpty, "cmd '' arg")
	}
}

func TestConvertTraceEscapesTemplateBraces(t *testing.T) {
	t0 := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	exitZero := 0
	rawEvents := []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: t0, Job: "j", Step: 1, Env: "e1", Op: "write_file", Path: "/tmp/{{.Foo}}/w.txt", Bytes: 4, DurMS: 1, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: t0.Add(2 * time.Millisecond), Job: "j", Step: 1, Env: "e1", Op: "read_file", Path: "/tmp/{{.Foo}}/w.txt", Bytes: 4, DurMS: 1, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: t0.Add(5 * time.Millisecond), Job: "j", Step: 1, Env: "e1", Op: "exec", Command: []string{"bash", "-c", "echo '{{.Foo}}' && python3 -c 'print(f\"{{x}}\")'"}, DurMS: 2, Exit: &exitZero, OK: true},
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, ev := range rawEvents {
		if err := enc.Encode(ev); err != nil {
			t.Fatal(err)
		}
	}
	conv, err := ConvertTrace(&buf, ConvertOptions{})
	if err != nil {
		t.Fatalf("ConvertTrace: %v", err)
	}
	artDir := t.TempDir()
	if err := WriteConvertedArtifacts(artDir, conv); err != nil {
		t.Fatalf("WriteConvertedArtifacts: %v", err)
	}
	loaded, err := swebench.LoadTrajectory(filepath.Join(artDir, "trajectory.yaml"))
	if err != nil {
		t.Fatalf("LoadTrajectory: %v", err)
	}
	rendered, err := loaded.Render(conv.Instances[0])
	if err != nil {
		t.Fatalf("Render trajectory with {{ braces failed: %v", err)
	}
	if rendered.Steps[0].Write == nil || rendered.Steps[0].Write.Path != "/tmp/{{.Foo}}/w.txt" {
		t.Fatalf("rendered Write.Path = %+v, want /tmp/{{.Foo}}/w.txt", rendered.Steps[0].Write)
	}
	if rendered.Steps[1].Read == nil || rendered.Steps[1].Read.Path != "/tmp/{{.Foo}}/w.txt" {
		t.Fatalf("rendered Read.Path = %+v, want /tmp/{{.Foo}}/w.txt", rendered.Steps[1].Read)
	}
	want := formatTraceCommand(rawEvents[2].Command)
	if rendered.Steps[2].Run != want {
		t.Fatalf("rendered Run = %q, want %q", rendered.Steps[2].Run, want)
	}
}

type readTrackingSandbox struct {
	chainFakeSandbox
	readPaths []string
	stepDelay time.Duration
}

func (s *readTrackingSandbox) ReadFile(_ context.Context, path string) ([]byte, error) {
	s.backend.mu.Lock()
	s.readPaths = append(s.readPaths, path)
	s.backend.mu.Unlock()
	return []byte("ok"), nil
}

func (s *readTrackingSandbox) Run(ctx context.Context, command string, timeout time.Duration) (swebench.Result, error) {
	if s.stepDelay > 0 {
		time.Sleep(s.stepDelay)
	}
	return s.chainFakeSandbox.Run(ctx, command, timeout)
}

type readTrackingBackend struct {
	*chainFakeBackend
	stepDelay time.Duration
	lastSB    *readTrackingSandbox
}

func (*readTrackingBackend) SupportsReadFile() bool { return true }

func (b *readTrackingBackend) Create(_ context.Context, id, image string) (swebench.Sandbox, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sb := &readTrackingSandbox{
		chainFakeSandbox: chainFakeSandbox{id: id, image: image, backend: b.chainFakeBackend},
		stepDelay:        b.stepDelay,
	}
	b.live[id] = &sb.chainFakeSandbox
	b.lastSB = sb
	return sb, nil
}

// TestConvertTraceSafeReplayWritesAndReadFile checks SL-25 (execution of
// Step.Read via FileReader) as well as -safe-replay-writes redirection,
// cleaned-path read remapping, compound /r2e_tests preservation, symlink
// guarding, and convert-stats.json writing (including zero-count overwrites).
func TestConvertTraceSafeReplayWritesAndReadFile(t *testing.T) {
	t0 := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	exitZero := 0
	ms := func(d int) time.Time { return t0.Add(time.Duration(d) * time.Millisecond) }

	rawEvents := []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: ms(5), Job: "qwen", Step: 1, Env: "env-1", Op: "create", DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(10), Job: "qwen", Step: 1, Env: "env-1", Op: "exec", Command: []string{"bash", "-c", "tar -czf /tmp/r2e_tests.tar.gz /r2e_tests && rm -rf /r2e_tests"}, DurMS: 5, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(20), Job: "qwen", Step: 1, Env: "env-1", Op: "write_file", Path: "/tmp/../testbed/app.py", Bytes: 32, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(30), Job: "qwen", Step: 1, Env: "env-1", Op: "read_file", Path: "/testbed/app.py", Bytes: 32, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(31), Job: "qwen", Step: 1, Env: "env-1", Op: "read_file", Path: "/testbed/sub/../app.py", Bytes: 32, DurMS: 2, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(35), Job: "qwen", Step: 1, Env: "env-1", Op: "exec", Command: []string{"bash", "-c", "tar czf /tmp/r2e_tests.tar.gz /r2e_tests && bash run_tests.sh"}, DurMS: 5, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(40), Job: "qwen", Step: 1, Env: "env-1", Op: "exec", Command: []string{"bash", "-c", "bash /testbed/run_tests.sh"}, DurMS: 5, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(45), Job: "qwen", Step: 1, Env: "env-1", Op: "delete", DurMS: 5, OK: true},
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, ev := range rawEvents {
		if err := enc.Encode(ev); err != nil {
			t.Fatal(err)
		}
	}

	conv, err := ConvertTrace(&buf, ConvertOptions{
		ScenarioName:     "qwen-safe",
		SafeReplayWrites: true,
	})
	if err != nil {
		t.Fatalf("ConvertTrace failed: %v", err)
	}
	if conv.Stats.RedirectedWrites != 1 || conv.Stats.RemovedDestructiveOps != 1 || conv.Stats.KeptCompoundR2EOps != 1 || conv.Stats.GuardedRunTestsOps != 2 {
		t.Fatalf("unexpected stats: %+v", conv.Stats)
	}
	if len(conv.Stats.KeptCompoundOps) != 1 || conv.Stats.KeptCompoundOps[0].Trajectory != "qwen-s1-env-1" || conv.Stats.KeptCompoundOps[0].Step != "step-4-run" {
		t.Fatalf("KeptCompoundOps = %+v, want [{qwen-s1-env-1 step-4-run}]", conv.Stats.KeptCompoundOps)
	}
	// Verify convert-stats.json is written by WriteConvertedArtifacts.
	artDir := t.TempDir()
	if err := WriteConvertedArtifacts(artDir, conv); err != nil {
		t.Fatalf("WriteConvertedArtifacts: %v", err)
	}
	statsRaw, err := os.ReadFile(filepath.Join(artDir, "convert-stats.json"))
	if err != nil || !strings.Contains(string(statsRaw), `"removed_destructive_ops": 1`) {
		t.Fatalf("convert-stats.json err=%v content=%s", err, string(statsRaw))
	}

	// Verify -safe-replay-writes with all counts at zero still writes (and overwrites) convert-stats.json.
	var zeroBuf bytes.Buffer
	_ = json.NewEncoder(&zeroBuf).Encode(schema.TraceEvent{
		SchemaVersion: schema.SchemaVersion, TS: ms(10), Job: "qwen", Step: 1, Env: "env-z", Op: "exec", Command: []string{"sh", "-c", "true"}, DurMS: 5, Exit: &exitZero, OK: true,
	})
	zeroConv, err := ConvertTrace(&zeroBuf, ConvertOptions{SafeReplayWrites: true})
	if err != nil {
		t.Fatalf("ConvertTrace(zero safe stats): %v", err)
	}
	if err := WriteConvertedArtifacts(artDir, zeroConv); err != nil {
		t.Fatalf("WriteConvertedArtifacts(zero safe stats): %v", err)
	}
	zeroStatsRaw, err := os.ReadFile(filepath.Join(artDir, "convert-stats.json"))
	if err != nil {
		t.Fatalf("read overwritten convert-stats.json: %v", err)
	}
	var decodedStats ConvertStats
	if err := json.Unmarshal(zeroStatsRaw, &decodedStats); err != nil {
		t.Fatalf("unmarshal zero convert-stats.json: %v", err)
	}
	if decodedStats.Any() {
		t.Fatalf("expected all-zero convert-stats.json overwriting stale file, got %+v", decodedStats)
	}

	traj := conv.Representative
	// Standalone destructive r2e_tests command skipped; compound tar+run_tests kept; total 5 steps: write, read, cleaned read, compound run, run.
	if len(traj.Steps) != 5 {
		t.Fatalf("got %d steps, want 5 (write, read, cleaned read, compound run, run): %+v", len(traj.Steps), traj.Steps)
	}
	if traj.Steps[0].Write == nil || !strings.HasPrefix(traj.Steps[0].Write.Path, "/tmp/replay-write-") {
		t.Fatalf("step 0 write path = %+v, want /tmp/replay-write-* (cleaned from /tmp/../testbed/app.py)", traj.Steps[0].Write)
	}
	if traj.Steps[1].Read == nil || traj.Steps[1].Read.Path != traj.Steps[0].Write.Path {
		t.Fatalf("step 1 read = %+v, want redirected path %s", traj.Steps[1].Read, traj.Steps[0].Write.Path)
	}
	if traj.Steps[2].Read == nil || traj.Steps[2].Read.Path != traj.Steps[0].Write.Path {
		t.Fatalf("step 2 cleaned read = %+v, want redirected path %s", traj.Steps[2].Read, traj.Steps[0].Write.Path)
	}
	if !strings.Contains(traj.Steps[3].Run, "run_tests.sh") {
		t.Fatalf("step 3 compound command should be preserved, got %q", traj.Steps[3].Run)
	}
	if !strings.Contains(traj.Steps[4].Run, "ln -sfn /testbed/r2e_tests /r2e_tests") || !strings.Contains(traj.Steps[4].Run, "bash -c 'bash /testbed/run_tests.sh'") {
		t.Fatalf("step 4 run = %q, want /r2e_tests symlink guard (ln -sfn) + quoted bash -c", traj.Steps[4].Run)
	}

	// Execute end-to-end through swebench.Run to confirm ReadFile steps execute cleanly.
	be := &readTrackingBackend{chainFakeBackend: newChainFakeBackend()}
	var evBuf bytes.Buffer
	sum, err := swebench.Run(context.Background(), swebench.Config{
		RunID:         "safe-read-test",
		Instances:     conv.Instances,
		Trajectory:    traj,
		Backend:       be,
		Recorder:      swebench.NewRecorder(&evBuf),
		Mode:          swebench.ModeEval,
		TasksPerImage: 1,
		Width:         1,
	})
	if err != nil || sum.Failed != 0 || sum.Rewarded != 1 {
		t.Fatalf("swebench.Run failed: err=%v sum=%+v", err, sum)
	}
	if be.lastSB == nil || len(be.lastSB.readPaths) != 2 || be.lastSB.readPaths[0] != traj.Steps[0].Write.Path || be.lastSB.readPaths[1] != traj.Steps[0].Write.Path {
		t.Fatalf("readPaths = %v, want [%s %s]", be.lastSB.readPaths, traj.Steps[0].Write.Path, traj.Steps[0].Write.Path)
	}
}

// TestConvertTraceSafeReplayArchiveProducerAndRead checks that
// -safe-replay-writes does not emit a read whose producer it removed (issue
// #315). A command that only creates an archive under /tmp/ is kept with its
// read. When a removed hide command created the archive, the read is removed
// and counted, until a kept step writes the archive again.
func TestConvertTraceSafeReplayArchiveProducerAndRead(t *testing.T) {
	line := func(ts int, rest string) string {
		return fmt.Sprintf(`{"schema_version":"v1","ts":"2026-01-01T00:00:%02dZ","step":1,"env":"e",%s,"ok":true,"dur_ms":1}`+"\n", ts, rest)
	}
	exec := func(ts int, script string) string {
		return line(ts, fmt.Sprintf(`"op":"exec","command":["bash","-c",%q],"exit":0`, script))
	}
	read := func(ts int, p string) string {
		return line(ts, fmt.Sprintf(`"op":"read_file","path":%q,"bytes":80`, p))
	}
	const archive = "/tmp/r2e_tests.tar.gz"
	const hide = "test -d /r2e_tests && tar -C / -czf /tmp/r2e_tests.tar.gz r2e_tests && rm -rf /r2e_tests"
	create := line(0, `"op":"create"`)
	del := line(9, `"op":"delete"`)

	type step struct{ run, read, write string }
	cases := []struct {
		name  string
		trace string
		safe  bool
		want  []step
		stats ConvertStats
	}{
		{
			name:  "issue sequence, safe: create-only producer and its read are kept",
			trace: create + exec(1, "tar -czf /tmp/r2e_tests.tar.gz /r2e_tests") + read(2, archive) + del,
			safe:  true,
			want:  []step{{run: "bash -c 'tar -czf /tmp/r2e_tests.tar.gz /r2e_tests'"}, {read: archive}},
		},
		{
			name:  "issue sequence, default mode: unchanged",
			trace: create + exec(1, "tar -czf /tmp/r2e_tests.tar.gz /r2e_tests") + read(2, archive) + del,
			want:  []step{{run: "bash -c 'tar -czf /tmp/r2e_tests.tar.gz /r2e_tests'"}, {read: archive}},
		},
		{
			name:  "hide removed: dependent read removed and counted, unrelated read kept",
			trace: create + exec(1, hide) + read(2, "/tmp/sub/../r2e_tests.tar.gz") + read(3, "/testbed/setup.py") + del,
			safe:  true,
			want:  []step{{read: "/testbed/setup.py"}},
			stats: ConvertStats{RemovedDestructiveOps: 1, RemovedDependentReads: 1},
		},
		{
			name:  "hide in default mode: both kept",
			trace: create + exec(1, hide) + read(2, archive) + del,
			want:  []step{{run: "bash -c '" + hide + "'"}, {read: archive}},
		},
		{
			name: "hide removed, then a kept write of the archive: read kept",
			trace: create + exec(1, hide) +
				line(2, `"op":"write_file","path":"/tmp/r2e_tests.tar.gz","bytes":4`) + read(3, archive) + del,
			safe:  true,
			want:  []step{{write: archive}, {read: archive}},
			stats: ConvertStats{RemovedDestructiveOps: 1},
		},
		{
			name:  "attached -f and -C: create-only producer and its read are kept",
			trace: create + exec(1, "tar -C/ -czf/tmp/r2e_tests.tar.gz r2e_tests") + read(2, archive) + del,
			safe:  true,
			want:  []step{{run: "bash -c 'tar -C/ -czf/tmp/r2e_tests.tar.gz r2e_tests'"}, {read: archive}},
		},
		{
			name:  "hide with attached -f removed: dependent read removed and counted",
			trace: create + exec(1, "tar -C/src/f -czf/tmp/r2e_tests.tar.gz r2e_tests && rm -rf /r2e_tests") + read(2, archive) + del,
			safe:  true,
			want:  []step{{run: "true"}},
			stats: ConvertStats{RemovedDestructiveOps: 1, RemovedDependentReads: 1},
		},
		{
			name: "hide removed, then a kept tar recreates the archive: first read dropped, second kept",
			trace: create + exec(1, hide) + read(2, archive) +
				exec(3, "tar -czf /tmp/r2e_tests.tar.gz /r2e_tests") + read(4, archive) + del,
			safe:  true,
			want:  []step{{run: "bash -c 'tar -czf /tmp/r2e_tests.tar.gz /r2e_tests'"}, {read: archive}},
			stats: ConvertStats{RemovedDestructiveOps: 1, RemovedDependentReads: 1},
		},
		{
			name: "redirections are still removed and not tracked as archive producers",
			trace: create +
				exec(1, "tar -czf /tmp/r2e_tests.tar.gz /r2e_tests > /r2e_tests/overwrite") +
				exec(2, "tar -czf /tmp/r2e_tests.tar.gz /r2e_tests < /dev/null") +
				exec(3, "tar -czf /tmp/r2e_tests.tar.gz /r2e_tests 2>/dev/null") +
				read(4, archive) + del,
			safe:  true,
			want:  []step{{read: archive}},
			stats: ConvertStats{RemovedDestructiveOps: 3},
		},
		{
			name: "duplicate -f, attached -C without -c, and dashed -cfz are still removed",
			trace: create +
				exec(1, "tar -czf /testbed/r2e_tests.tar.gz -f /tmp/r2e_tests.tar.gz /r2e_tests") +
				exec(2, "tar -C/abc -f /tmp/r2e_tests.tar.gz /r2e_tests") +
				exec(3, "tar -cfz /tmp/r2e_tests.tar.gz /r2e_tests") + del,
			safe:  true,
			want:  []step{{run: "true"}},
			stats: ConvertStats{RemovedDestructiveOps: 3},
		},
		{
			name:  "extract and archive outside /tmp are still removed",
			trace: create + exec(1, "tar -xzf /tmp/r2e_tests.restore.tar.gz -C /testbed") + exec(2, "tar -czf /testbed/r2e_tests.tar.gz /r2e_tests") + del,
			safe:  true,
			want:  []step{{run: "true"}},
			stats: ConvertStats{RemovedDestructiveOps: 2},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conv, err := ConvertTrace(strings.NewReader(tc.trace), ConvertOptions{SafeReplayWrites: tc.safe})
			if err != nil {
				t.Fatalf("ConvertTrace: %v", err)
			}
			if !reflect.DeepEqual(conv.Stats, tc.stats) {
				t.Errorf("stats = %+v, want %+v", conv.Stats, tc.stats)
			}
			var got []step
			for _, s := range conv.Representative.Steps {
				g := step{run: s.Run}
				if s.Read != nil {
					g.read = s.Read.Path
				}
				if s.Write != nil {
					g.write = s.Write.Path
				}
				got = append(got, g)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("steps = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestTarCreateArchive(t *testing.T) {
	cases := []struct {
		clause string
		want   string
		ok     bool
	}{
		{clause: "tar -C / -czf /tmp/a.tar.gz dir", want: "/tmp/a.tar.gz", ok: true},
		{clause: "tar -czf/tmp/r2e_tests.tar.gz /r2e_tests", want: "/tmp/r2e_tests.tar.gz", ok: true},
		{clause: "tar -czf'/tmp/a.tar.gz' dir", want: "/tmp/a.tar.gz", ok: true},
		{clause: `tar -czf "/tmp/a.tar.gz" dir`, want: "/tmp/a.tar.gz", ok: true},
		{clause: "tar -C/src/x -czf /tmp/a.tar.gz dir", want: "/tmp/a.tar.gz", ok: true},
		{clause: "tar -C/src/f -czf /tmp/a.tar.gz dir", want: "/tmp/a.tar.gz", ok: true},
		{clause: "tar -C -x -czf /tmp/a.tar.gz dir", want: "/tmp/a.tar.gz", ok: true},
		{clause: "tar czf /tmp/a.tar.gz dir", want: "/tmp/a.tar.gz", ok: true},
		{clause: "tar cfz /tmp/a.tar.gz dir", want: "/tmp/a.tar.gz", ok: true},
		{clause: "tar cCf / /tmp/a.tar.gz dir", want: "/tmp/a.tar.gz", ok: true},
		{clause: "tar -cfz /tmp/a.tar.gz dir", want: "z", ok: true},
		{clause: "tar czf/tmp/a.tar.gz dir", ok: false},
		{clause: "tar -C/abc -f /tmp/a.tar.gz dir", ok: false},
		{clause: "tar -C/src/c -f /tmp/a.tar.gz dir", ok: false},
		{clause: "tar -C/src/c -f/tmp/a.tar.gz dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz -f /tmp/b.tar.gz dir", ok: false},
		{clause: `tar -czf "" -f /tmp/b.tar.gz dir`, ok: false},
		{clause: "tar -czf /tmp/a.tar.gz -f", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz -C", ok: false},
		{clause: "tar -czf - dir", ok: false},
		{clause: "tar -czf '/tmp/a b.tar.gz' dir", ok: false},
		{clause: "tar -C '/tmp/a -c' -f /tmp/a.tar.gz dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz dir > /testbed/out", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz dir >> /testbed/out", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz dir < /tmp/in", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz dir 2>/dev/null", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz -I gzip dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz -g /testbed/snap dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz --remove-files dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz '--remove-files' dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz '--exclude=*.pyc' dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz '--checkpoint-action=exec=sh /tmp/x' dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz '-I/bin/sh' dir", ok: false},
		{clause: "tar -f /tmp/a.tar.gz 'foo -c bar'", ok: false},
		{clause: `tar -czf /tmp/a.tar.gz \--remove-files dir`, ok: false},
		{clause: `tar -czf /tmp/\.\./testbed/a.tar.gz dir`, ok: false},
		{clause: `tar -czf /tmp/a\ b.tar.gz dir`, ok: false},
		{clause: `tar -f /tmp/a.tar.gz "a\" -c "b\"`, ok: false},
		{clause: "tar -c /r2e_tests # -f /tmp/a.tar.gz", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz {--remove-files,/r2e_tests}", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz dir{", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz dir}", ok: false},
		{clause: "tar - -czf /tmp/a.tar.gz dir", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz -", ok: false},
		{clause: "tar -czf /tmp/a.tar.gz '-'", ok: false},
		{clause: `tar "" -czf /tmp/a.tar.gz dir`, ok: false},
	}
	for _, tc := range cases {
		t.Run(tc.clause, func(t *testing.T) {
			got, ok := tarCreateArchive(tc.clause)
			if got != tc.want || ok != tc.ok {
				t.Fatalf("tarCreateArchive(%q) = (%q, %v), want (%q, %v)", tc.clause, got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestSL28ConvertTracePaceStartToStart checks SL-28.
func TestSL28ConvertTracePaceStartToStart(t *testing.T) {
	t0 := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	exitZero := 0
	ms := func(d int) time.Time { return t0.Add(time.Duration(d) * time.Millisecond) }

	// Step 1: starts at 0ms, ends at 10ms (dur=10ms).
	// Step 2: starts at 60ms, ends at 70ms (dur=10ms). Start-to-start interval = 60ms.
	rawEvents := []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: ms(10), Job: "j", Step: 1, Env: "e1", Op: "exec", Command: []string{"sh", "-c", "echo 1"}, DurMS: 10, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(70), Job: "j", Step: 1, Env: "e1", Op: "exec", Command: []string{"sh", "-c", "echo 2"}, DurMS: 10, Exit: &exitZero, OK: true},
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, ev := range rawEvents {
		_ = enc.Encode(ev)
	}
	conv, err := ConvertTrace(&buf, ConvertOptions{PaceStartToStart: true})
	if err != nil {
		t.Fatalf("ConvertTrace failed: %v", err)
	}
	if !conv.Representative.PaceStartToStart {
		t.Fatal("expected PaceStartToStart=true on converted trajectory")
	}
	if got := time.Duration(conv.Representative.Steps[1].Think); got != 60*time.Millisecond {
		t.Fatalf("step 2 Think = %v, want 60ms start-to-start", got)
	}

	// Simulate slow step execution (50ms per Run): with PaceStartToStart, sleep is
	// max(0, 60ms - 50ms) = 10ms, so total task wall time is ~110ms rather than 160ms.
	be := &readTrackingBackend{chainFakeBackend: newChainFakeBackend(), stepDelay: 50 * time.Millisecond}
	var evBuf bytes.Buffer
	start := time.Now()
	sum, err := swebench.Run(context.Background(), swebench.Config{
		RunID:         "pace-s2s",
		Instances:     conv.Instances,
		Trajectory:    conv.Representative,
		Backend:       be,
		Recorder:      swebench.NewRecorder(&evBuf),
		Mode:          swebench.ModeEval,
		TasksPerImage: 1,
		Width:         1,
	})
	elapsed := time.Since(start)
	if err != nil || sum.Failed != 0 {
		t.Fatalf("Run failed: err=%v sum=%+v", err, sum)
	}
	if elapsed >= 150*time.Millisecond {
		t.Fatalf("elapsed = %v, expected <150ms (start-to-start pacing should subtract prior step duration)", elapsed)
	}
}

func TestConvertTraceFilesMergesShards(t *testing.T) {
	t0 := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	exitZero := 0
	ms := func(d int) time.Time { return t0.Add(time.Duration(d) * time.Millisecond) }

	dir := t.TempDir()
	writeShard := func(name string, evs []schema.TraceEvent) string {
		p := filepath.Join(dir, name)
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		for _, ev := range evs {
			if err := enc.Encode(ev); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(p, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	// Shard 1 has later event for env-1 (same eventStart=ms(5) as shard 2's
	// write, but later end TS=ms(20)) + later job "job-late"; Shard 2 has
	// earlier event for env-1 (TS=ms(10), DurMS=5 -> eventStart=ms(5)) +
	// earlier job "job-early" at TS=ms(4).
	s1 := writeShard("shard-1.jsonl", []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: ms(40), Job: "qwen", Step: 1, Env: "env-1", Op: "exec", Command: []string{"sh", "-c", "pytest"}, DurMS: 10, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(20), Job: "qwen", Step: 1, Env: "env-1", Op: "exec", Command: []string{"sh", "-c", "echo second"}, DurMS: 15, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(50), Job: "job-late", Step: 1, Env: "env-2", Op: "exec", Command: []string{"sh", "-c", "echo hi"}, DurMS: 5, Exit: &exitZero, OK: true},
	})
	s2 := writeShard("shard-2.jsonl", []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: ms(10), Job: "qwen", Step: 1, Env: "env-1", Op: "write_file", Path: "/tmp/a.txt", Bytes: 12, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(4), Job: "job-early", Step: 1, Env: "env-0", Op: "exec", Command: []string{"sh", "-c", "echo early"}, DurMS: 1, Exit: &exitZero, OK: true},
	})
	emptyShard := filepath.Join(dir, "empty.jsonl")
	if err := os.WriteFile(emptyShard, []byte(" \n"), 0o644); err != nil {
		t.Fatal(err)
	}

	conv, err := ConvertTraceFiles([]string{s1, emptyShard, s2}, ConvertOptions{ScenarioName: "merged"})
	if err != nil {
		t.Fatalf("ConvertTraceFiles failed: %v", err)
	}
	if len(conv.Instances) != 3 {
		t.Fatalf("got %d instances, want 3 across shards", len(conv.Instances))
	}
	// Cross-shard merge sort must order jobs chronologically (job-early before qwen before job-late).
	if len(conv.Schedule.Jobs) != 3 || conv.Schedule.Jobs[0].Job != "job-early" || conv.Schedule.Jobs[1].Job != "qwen" || conv.Schedule.Jobs[2].Job != "job-late" {
		t.Fatalf("Schedule.Jobs order = %+v, want [job-early, qwen, job-late]", conv.Schedule.Jobs)
	}
	traj1 := conv.Trajectories["qwen-s1-env-1"]
	if traj1 == nil || len(traj1.Steps) != 3 {
		t.Fatalf("env-1 merged trajectory = %+v, want 3 steps (write, echo second, pytest)", traj1)
	}
	// When two events share the exact same eventStart (ms(5)), merge sort orders earlier end TS (ms(10) write) before later end TS (ms(20) echo second).
	if traj1.Steps[0].Write == nil || traj1.Steps[1].Run != "echo second" || traj1.Steps[2].Run != "pytest" {
		t.Fatalf("env-1 steps out of chronological order: %+v", traj1.Steps)
	}
	if got := time.Duration(traj1.Steps[2].Think); got != 10*time.Millisecond {
		t.Fatalf("env-1 step 3 think = %v, want 10ms", got)
	}

	// Duplicate event across two shards must be rejected naming the file.
	dupShard := writeShard("dup.jsonl", []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: ms(10), Job: "qwen", Step: 1, Env: "env-1", Op: "write_file", Path: "/tmp/a.txt", Bytes: 12, DurMS: 5, OK: true},
	})
	if _, err := ConvertTraceFiles([]string{s2, dupShard}, ConvertOptions{}); err == nil || !strings.Contains(err.Error(), "duplicate event") || !strings.Contains(err.Error(), dupShard) {
		t.Fatalf("duplicate event err = %v, want duplicate event naming %s", err, dupShard)
	}

	// Invalid shard error must name the file path (not "shard 1").
	badShard := filepath.Join(dir, "bad.jsonl")
	if err := os.WriteFile(badShard, []byte(`{"schema_version":"v1","ts":"2026-10-22T12:00:00Z","env":"e1","op":"badop","dur_ms":1,"ok":true}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ConvertTraceFiles([]string{s1, badShard}, ConvertOptions{}); err == nil || !strings.Contains(err.Error(), badShard) {
		t.Fatalf("invalid shard err = %v, want error naming %s", err, badShard)
	}
}

// SL-49, SL-50, SL-51: convert-trace -portable-replay rewrites paths, seeds reads, and replaces test runners.
func TestConvertTracePortableReplay(t *testing.T) {
	t0 := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	exitZero := 0
	ms := func(d int) time.Time { return t0.Add(time.Duration(d) * time.Millisecond) }

	// Step 1: 0ms..120ms, Step 2: 160ms..180ms (40ms step_pause_ms).
	rawEvents := []schema.TraceEvent{
		{SchemaVersion: schema.SchemaVersion, TS: ms(5), Job: "grpo", Step: 1, Env: "env-1", Op: "create", DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(10), Job: "grpo", Step: 1, Env: "env-1", Op: "exec", Command: []string{"bash", "-c", "tar -czf /tmp/r2e_tests.tar.gz /r2e_tests && rm -rf /r2e_tests"}, DurMS: 5, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(20), Job: "grpo", Step: 1, Env: "env-1", Op: "write_file", Path: "/testbed/src/app.py", Bytes: 128, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(25), Job: "grpo", Step: 1, Env: "env-1", Op: "read_file", Path: "/testbed/src/app.py", Bytes: 128, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(30), Job: "grpo", Step: 1, Env: "env-1", Op: "read_file", Path: "/r2e_tests/test_app.py", Bytes: 64, DurMS: 5, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(40), Job: "grpo", Step: 1, Env: "env-1", Op: "exec", Command: []string{"bash", "-c", "ls -la /testbed/src && tar czf /tmp/r2e_tests.tar.gz /r2e_tests"}, DurMS: 10, Exit: &exitZero, OK: true},
		// 20ms think gap between ms(40) and ms(60) (eventStart=ms(60), TS=ms(85), DurMS=25).
		{SchemaVersion: schema.SchemaVersion, TS: ms(85), Job: "grpo", Step: 1, Env: "env-1", Op: "exec", Command: []string{"bash", "-c", "cd /testbed && python3 -m pytest -q tests/test_app.py"}, DurMS: 25, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(115), Job: "grpo", Step: 1, Env: "env-1", Op: "exec", Command: []string{"bash", "-c", "tar czf /tmp/r2e_tests.tar.gz /r2e_tests && bash /testbed/run_tests.sh"}, DurMS: 30, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(120), Job: "grpo", Step: 1, Env: "env-1", Op: "suspend", DurMS: 5, OK: true},
		// Step 2: starts at ms(160) after 40ms step_pause_ms.
		{SchemaVersion: schema.SchemaVersion, TS: ms(170), Job: "grpo", Step: 2, Env: "env-1", Op: "exec", Command: []string{"sh", "-c", "echo plain-command"}, DurMS: 10, Exit: &exitZero, OK: true},
		{SchemaVersion: schema.SchemaVersion, TS: ms(180), Job: "grpo", Step: 2, Env: "env-1", Op: "delete", DurMS: 5, OK: true},
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, ev := range rawEvents {
		if err := enc.Encode(ev); err != nil {
			t.Fatal(err)
		}
	}

	conv, err := ConvertTrace(&buf, ConvertOptions{
		ScenarioName:   "portable-test",
		PortableReplay: true,
	})
	if err != nil {
		t.Fatalf("ConvertTrace(PortableReplay) failed: %v", err)
	}
	if !conv.PortableReplay || !conv.SafeReplayWrites {
		t.Fatalf("expected PortableReplay=true and SafeReplayWrites=true, got portable=%v safe=%v", conv.PortableReplay, conv.SafeReplayWrites)
	}
	if conv.Stats.RedirectedWrites != 1 || conv.Stats.RedirectedReads != 1 || conv.Stats.RemovedDestructiveOps != 1 || conv.Stats.NormalizedPortableOps != 3 {
		t.Fatalf("unexpected ConvertStats: %+v", conv.Stats)
	}
	if conv.Schedule.Jobs[0].Steps[0].StepPauseMS != 40 {
		t.Fatalf("step 1 step_pause_ms = %v, want 40", conv.Schedule.Jobs[0].Steps[0].StepPauseMS)
	}

	traj1 := conv.Trajectories["grpo-s1-env-1"]
	if traj1 == nil || len(traj1.Steps) != 6 {
		t.Fatalf("grpo-s1-env-1 = %+v, want 6 steps (write, read-written, read-unwritten, ls+tar, pytest, run_tests)", traj1)
	}
	if len(traj1.Setup) != 1 || !strings.Contains(traj1.Setup[0].Run, "/tmp/portable-read-") || !strings.Contains(traj1.Setup[0].Run, "64") {
		t.Fatalf("expected Setup step seeding 64B /tmp/portable-read-* file, got %+v", traj1.Setup)
	}
	// Step 0: write_file preserved at 128B and redirected to /tmp/replay-write-*.
	if traj1.Steps[0].Write == nil || len(traj1.Steps[0].Write.Content) != 128 || !strings.HasPrefix(traj1.Steps[0].Write.Path, "/tmp/replay-write-") {
		t.Fatalf("step 0 write = %+v (len=%d), want 128B /tmp/replay-write-*", traj1.Steps[0].Write, len(traj1.Steps[0].Write.Content))
	}
	// Step 1: read_file on written path maps to same /tmp/replay-write-*.
	if traj1.Steps[1].Read == nil || traj1.Steps[1].Read.Path != traj1.Steps[0].Write.Path {
		t.Fatalf("step 1 read = %+v, want %s", traj1.Steps[1].Read, traj1.Steps[0].Write.Path)
	}
	// Step 2: read_file on unwritten /r2e_tests/test_app.py maps to /tmp/portable-read-*.
	if traj1.Steps[2].Read == nil || !strings.HasPrefix(traj1.Steps[2].Read.Path, "/tmp/portable-read-") {
		t.Fatalf("step 2 read = %+v, want /tmp/portable-read-*", traj1.Steps[2].Read)
	}
	// Step 3: ls+tar normalizes /testbed/src and /r2e_tests without touching /tmp/r2e_tests.tar.gz.
	if !strings.Contains(traj1.Steps[3].Run, "/tmp/portable-replay/testbed/src") ||
		!strings.Contains(traj1.Steps[3].Run, "/tmp/r2e_tests.tar.gz /tmp/portable-replay/r2e_tests") {
		t.Fatalf("step 3 normalized cmd = %q", traj1.Steps[3].Run)
	}
	// Step 4: pytest normalized to real bounded CPU/sleep/stdout load with 20ms Think gap preserved.
	if time.Duration(traj1.Steps[4].Think) != 20*time.Millisecond {
		t.Fatalf("step 4 Think = %v, want 20ms", traj1.Steps[4].Think)
	}
	for _, idx := range []int{4, 5} {
		runCmd := traj1.Steps[idx].Run
		if runCmd == "true" || runCmd == "echo ok" {
			t.Fatalf("step %d must not be replaced with empty no-op %q", idx, runCmd)
		}
		if !strings.Contains(runCmd, "dd if=/dev/zero") || !strings.Contains(runCmd, "sleep ") || !strings.Contains(runCmd, "portable-replay:") {
			t.Fatalf("step %d expected real bounded CPU/sleep/stdout load, got %q", idx, runCmd)
		}
		if strings.Contains(runCmd, " /r2e_tests") || strings.Contains(runCmd, "ln -sfn /testbed/r2e_tests") {
			t.Fatalf("step %d still contains non-portable /r2e_tests reference: %q", idx, runCmd)
		}
	}

	// Step 2 plain command is kept verbatim.
	traj2 := conv.Trajectories["grpo-s2-env-1"]
	if traj2 == nil || len(traj2.Steps) != 1 || traj2.Steps[0].Run != "echo plain-command" {
		t.Fatalf("grpo-s2-env-1 = %+v, want single step 'echo plain-command'", traj2)
	}

	// Execute step 1 trajectory through swebench.Run to confirm Setup + Write + Read + Run execute cleanly.
	be := &readTrackingBackend{chainFakeBackend: newChainFakeBackend()}
	var evBuf bytes.Buffer
	sum, err := swebench.Run(context.Background(), swebench.Config{
		RunID:         "portable-replay-run",
		Instances:     conv.Instances,
		Trajectory:    traj1,
		Backend:       be,
		Recorder:      swebench.NewRecorder(&evBuf),
		Mode:          swebench.ModeEval,
		TasksPerImage: 1,
		Width:         1,
	})
	if err != nil || sum.Failed != 0 || sum.Rewarded != 1 {
		t.Fatalf("swebench.Run failed: err=%v sum=%+v", err, sum)
	}
	if len(be.writeSizes) != 1 || be.writeSizes[0] != 128 {
		t.Fatalf("writeSizes = %v, want [128]", be.writeSizes)
	}
	if be.lastSB == nil || len(be.lastSB.readPaths) != 2 || !strings.HasPrefix(be.lastSB.readPaths[1], "/tmp/portable-read-") {
		t.Fatalf("readPaths = %v, want /tmp/portable-read-* for unwritten read", be.lastSB.readPaths)
	}
}
