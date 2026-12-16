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

package job

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
)

type fakeEnvClient struct {
	seq atomic.Int64
}

func (f *fakeEnvClient) Create(_ context.Context, image, instanceID string) (swebench.EnvHandle, error) {
	id := f.seq.Add(1)
	return swebench.EnvHandle{
		Name:   fmt.Sprintf("env-%d", id),
		Source: string(schema.SourceWarmPool),
	}, nil
}

func (f *fakeEnvClient) Exec(_ context.Context, _, _ string, _ time.Duration) (swebench.ExecResult, error) {
	return swebench.ExecResult{ExitCode: 0, Stdout: "ok"}, nil
}

func (f *fakeEnvClient) Delete(_ context.Context, _ string) error {
	return nil
}

func (f *fakeEnvClient) Snapshot(_ context.Context, envName string) (string, error) {
	return "snap-" + envName, nil
}

func (f *fakeEnvClient) Resume(_ context.Context, snapshot, _, _ string) (swebench.EnvHandle, error) {
	return swebench.EnvHandle{
		Name:   "resumed-" + snapshot,
		Source: string(schema.SourceSnapshotResume),
	}, nil
}

type fakeCmdExecutor struct {
	calls []string
	out   string
}

func (f *fakeCmdExecutor) Run(_ context.Context, name string, _ map[string]string, args ...string) ([]byte, error) {
	f.calls = append(f.calls, name+" "+strings.Join(args, " "))
	if strings.Contains(strings.Join(args, " "), "get job") {
		return []byte(completeJobJSON), nil
	}
	return []byte(f.out), nil
}

// completeJobJSON is what `kubectl get job -o json` returns for a finished Job.
const completeJobJSON = `{"status":{"conditions":[{"type":"Complete","status":"True"}]}}`

func TestScenarioRunnerMultiJobClosedAndOpenLoop(t *testing.T) {
	dir := t.TempDir()
	sc := &schema.Scenario{
		SchemaVersion: schema.VersionV1,
		Name:          "two-job-test",
		Seed:          99,
		SUT: schema.SUTSpec{
			Namespace: "ate-bench",
		},
		Jobs: []schema.JobSpec{
			{
				Name:           "job-closed",
				Mode:           schema.JobModeClosedLoop,
				Steps:          2,
				BatchSize:      2,
				Concurrency:    2,
				StepPauseMS:    5,
				ParkPolicy:     schema.ParkPolicySnapshot,
				LookaheadSteps: 1,
				Instances:      3,
			},
			{
				Name:          "job-open",
				Mode:          schema.JobModeOpenLoop,
				StartOffsetMS: 2,
				Concurrency:   2,
				ArrivalRate:   50.0,
				DurationSec:   0.05,
				Instances:     2,
			},
		},
	}

	runner := &ScenarioRunner{
		RunID:    "run-multi",
		Scenario: sc,
		OutDir:   dir,
		ClientFunc: func(_ schema.JobSpec) swebench.EnvClient {
			return &fakeEnvClient{}
		},
		SleepFunc: func(_ context.Context, _ time.Duration) error { return nil },
	}
	if err := runner.Run(context.Background()); err != nil {
		t.Fatalf("ScenarioRunner.Run: %v", err)
	}

	eventsPath := filepath.Join(dir, "events.jsonl")
	rep, err := swebench.BuildReport(eventsPath)
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if len(rep.Jobs) != 2 {
		t.Fatalf("len(rep.Jobs) = %d, want 2", len(rep.Jobs))
	}
	if rep.Interference == nil || rep.Interference.ActiveJobs != 2 {
		t.Fatalf("expected Interference summary for 2 jobs, got %+v", rep.Interference)
	}
}

func TestRealJobDriverVeRLAndTraceIngestion(t *testing.T) {
	dir := t.TempDir()
	traceDir := filepath.Join(dir, "traces", "qwen3-1p7b-verl")
	if err := os.MkdirAll(traceDir, 0o755); err != nil {
		t.Fatal(err)
	}
	traceLine := `{"schema_version":"v1","ts":"2026-04-19T12:00:00Z","run":"run-verl","job":"qwen3-1p7b-verl","step":1,"op":"create","env":"env-verl-1","dur_ms":145.0,"ok":true}` + "\n" +
		`{"schema_version":"v1","ts":"2026-04-19T12:00:01Z","run":"run-verl","job":"qwen3-1p7b-verl","step":1,"op":"exec","command":["python3","-c","print(42)"],"env":"env-verl-1","dur_ms":420.0,"ok":true,"exit":0}` + "\n"
	for _, rawLine := range strings.Split(strings.TrimSpace(traceLine), "\n") {
		if err := schema.ValidateAgainstJSONSchema("trace_event.schema.json", []byte(rawLine)); err != nil {
			t.Fatalf("ValidateAgainstJSONSchema(trace_event.schema.json): %v", err)
		}
	}
	if err := os.WriteFile(filepath.Join(traceDir, "worker-0.jsonl"), []byte(traceLine), 0o644); err != nil {
		t.Fatal(err)
	}

	execFake := &fakeCmdExecutor{
		out: "step:1 - fully_async/processing_time/tp50:12.500 - fully_async/processing_time/max:25.000 - timing_s/agent_loop/tool_calls/mean:0.120 - timing_s/agent_loop/tool_calls/max:0.240\n" +
			"step:1 - timing_s/step:3.500 - timing_s/gen:2.100 - timing_s/update_actor:1.200 - timing_s/old_log_prob:0.200 - timing_s/reward:2.39e-05 - timing_s/adv:1.5e-03 - critic/score/mean:0.750\n" +
			"[FullyAsyncTrainer] _fit_update_weights:  Parameter sync time: 2.34 s\n" +
			"step:2 - fully_async/processing_time/tp50:11.000 - fully_async/processing_time/max:22.000 - timing_s/agent_loop/tool_calls/mean:0.110 - timing_s/agent_loop/tool_calls/max:0.220\n" +
			"step:2 - timing_s/step:3.200 - timing_s/gen:1.900 - timing_s/update_actor:1.100 - timing_s/old_log_prob:0.180 - timing_s/reward:1.80e-05 - timing_s/adv:1.2e-03 - critic/score/mean:0.812\n",
	}

	eventsPath := filepath.Join(dir, "events.jsonl")
	rec, err := swebench.NewFileRecorder(eventsPath, "run-verl")
	if err != nil {
		t.Fatal(err)
	}

	drv := &RealJobDriver{
		RunID:      "run-verl",
		Namespace:  "default",
		ServerAddr: "http://ate-env:8080",
		OutDir:     dir,
		Executor:   execFake,
		Spec: schema.JobSpec{
			Name:            "qwen3-1p7b-verl",
			Mode:            schema.JobModeReal,
			TrainerManifest: "examples/Qwen3-1.7B-verl/job-fully-async.yaml",
			TraceMode:       "trace",
		},
	}
	if err := drv.Run(context.Background(), rec); err != nil {
		t.Fatalf("RealJobDriver.Run: %v", err)
	}
	_ = rec.Close()

	rep, err := swebench.BuildReport(eventsPath)
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if len(rep.Steps) != 2 {
		t.Fatalf("len(rep.Steps) = %d, want 2", len(rep.Steps))
	}
	if rep.Tasks != 1 || rep.AcquisitionSources["warm_pool"] < 1 {
		t.Fatalf("unexpected Tasks/AcquisitionSources: tasks=%d sources=%+v", rep.Tasks, rep.AcquisitionSources)
	}
	// ttfi ends when the first command is issued: the exec record ends at
	// +1.000 s with dur 420 ms, so it started at +0.580 s; claim 145 ms +
	// 580 ms gap = 725 ms; the 420 ms round trip itself is not in ttfi.
	if rep.Headline == nil || rep.Headline.TTFIP50MS != 725.0 || rep.Headline.WireClaimToReadyP50MS != 145.0 || rep.Headline.ReadyToFirstCmdP50MS != 580.0 {
		t.Fatalf("unexpected Headline TTFI breakdown: %+v", rep.Headline)
	}
	// ttfic runs on to the first command's return: ttfi + the 420 ms round trip.
	if st, ok := rep.StatFor(swebench.EventTTFIC, ""); !ok || st.Count != 1 || st.P50MS != 1145.0 {
		t.Fatalf("ttfic stat = %+v (ok=%v), want Count=1 P50MS=1145", st, ok)
	}
	if rep.RLBreakdown == nil || rep.RLBreakdown.ParamSyncP50MS != 2340.0 || rep.RLBreakdown.RewardP50MS <= 0 {
		t.Fatalf("unexpected RLBreakdown: %+v", rep.RLBreakdown)
	}
	if rep.Convergence == nil || rep.Convergence.TotalStepsRun != 2 || rep.Convergence.Converged {
		t.Fatalf("unexpected Convergence: %+v", rep.Convergence)
	}
}

func TestIngestArtifactDirScopesAndPlugins(t *testing.T) {
	dir := t.TempDir()
	trainerLog := "(TaskRunner pid=1) step:1 - timing_s/step:10.0 - timing_s/gen:6.0 - timing_s/update_actor:3.0 - critic/score/mean:0.50 - val-core/princeton-nlp/SWE-bench_Verified/acc/mean@1:0.25\n"
	if err := os.WriteFile(filepath.Join(dir, "verl-head.log"), []byte(trainerLog), 0o644); err != nil {
		t.Fatal(err)
	}
	traceJSONL := `{"ts":"2026-04-20T18:00:00Z","run":"rlb-1","job":"verl-job","op":"create","env":"sb-1","instance":"inst-1","dur_ms":100,"ok":true}` + "\n" +
		`{"ts":"2026-04-20T18:00:01Z","run":"rlb-1","job":"verl-job","op":"exec","env":"sb-1","instance":"inst-1","dur_ms":200,"ok":true,"exit":0}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "trace.jsonl"), []byte(traceJSONL), 0o644); err != nil {
		t.Fatal(err)
	}

	// Only user-sandbox scope: should ingest trace events and skip trainer step events.
	resUserOnly, err := IngestArtifactDir(IngestContext{
		DestDir: dir,
		Scopes:  []schema.TelemetryScope{schema.ScopeUserSandbox},
		Plugins: []schema.TelemetryPluginSpec{
			{
				Name:  "val_acc",
				Kind:  schema.PluginKindRegexMetric,
				Scope: schema.ScopeUserSandbox,
				Glob:  "verl-head.log",
				Regex: `acc/mean@1:(?P<value>[0-9.]+)`,
			},
		},
	})
	if err != nil {
		t.Fatalf("IngestArtifactDir(user-sandbox): %v", err)
	}
	if len(resUserOnly.StepEvents) != 0 || len(resUserOnly.TraceEvents) == 0 {
		t.Fatalf("expected 0 step events and >0 trace events for ScopeUserSandbox, got steps=%d traces=%d", len(resUserOnly.StepEvents), len(resUserOnly.TraceEvents))
	}
	if got := resUserOnly.CustomMetrics["val_acc"]; got.Count != 1 || got.P50 != 0.25 {
		t.Fatalf("unexpected val_acc plugin metric: %+v", got)
	}

	// Both rl and user-sandbox scopes: should ingest both and extract ValScore on Convergence curve.
	resBoth, err := IngestArtifactDir(IngestContext{
		DestDir: dir,
		Scopes:  []schema.TelemetryScope{schema.ScopeRL, schema.ScopeUserSandbox},
	})
	if err != nil {
		t.Fatalf("IngestArtifactDir(rl,user-sandbox): %v", err)
	}
	if len(resBoth.StepEvents) != 1 || len(resBoth.TraceEvents) == 0 {
		t.Fatalf("expected 1 step event and >0 trace events, got steps=%d traces=%d", len(resBoth.StepEvents), len(resBoth.TraceEvents))
	}
	rep, err := swebench.BuildReport(filepath.Join(dir, "events", "verl.jsonl"))
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if rep.Convergence == nil || len(rep.Convergence.Curve) != 1 || rep.Convergence.Curve[0].ValScore != 0.25 {
		t.Fatalf("expected ValScore=0.25 in convergence curve, got %+v", rep.Convergence)
	}
}

func TestRealJobDriverVeRLBundlesClientsPython(t *testing.T) {
	dir := t.TempDir()
	eventsPath := filepath.Join(dir, "events.jsonl")
	rec, err := swebench.NewFileRecorder(eventsPath, "run-verl-bundle")
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()

	execFake := &fakeCmdExecutor{
		out: "step:1 - timing_s/step:3.0 - critic/score/mean:0.5\n",
	}
	manifestPath := filepath.Join("..", "..", "..", "examples", "Qwen3-1.7B-verl", "job-fully-async.yaml")
	drv := &RealJobDriver{
		RunID:      "run-verl-bundle",
		Namespace:  "default",
		ServerAddr: "http://ate-env:8080",
		OutDir:     dir,
		Executor:   execFake,
		Spec: schema.JobSpec{
			Name:            "qwen3-1p7b-verl",
			Mode:            schema.JobModeReal,
			TrainerManifest: manifestPath,
		},
	}
	if err := drv.Run(context.Background(), rec); err != nil {
		t.Fatalf("RealJobDriver.Run: %v", err)
	}
	if len(execFake.calls) == 0 || !strings.Contains(execFake.calls[0], "--from-file=ate-env-rl.tgz=") {
		t.Fatalf("expected ConfigMap command to bundle ate-env-rl.tgz, got calls: %v", execFake.calls)
	}
}

func TestScenarioRunnerMapsKindToDriver(t *testing.T) {
	// A scenario written in the schema's vocabulary (`kind`) and one written
	// with `mode` must build the same drivers; `kind: real` without `mode`
	// used to fail with "unsupported job mode".
	sr := &ScenarioRunner{
		Scenario:   &schema.Scenario{SUT: schema.SUTSpec{Namespace: "bench-ns", ServerAddr: "http://ate:8080"}},
		ClientFunc: func(schema.JobSpec) swebench.EnvClient { return &fakeEnvClient{} },
	}
	for _, tc := range []struct {
		name string
		spec schema.JobSpec
		want string
	}{
		{"kind real", schema.JobSpec{Name: "r", Kind: "real", RealMode: "measure", TrainerManifest: "m.yaml"}, "*job.RealJobDriver"},
		{"kind simulated closed", schema.JobSpec{Name: "s", Kind: "simulated", Dataset: "d", Trajectory: "t"}, "*job.SimulatedJobDriver"},
		{"kind simulated open-loop", schema.JobSpec{Name: "o", Kind: "simulated", LoaderMode: "open-loop", Dataset: "d", Trajectory: "t"}, "*job.SimulatedJobDriver"},
		{"mode real", schema.JobSpec{Name: "m", Mode: schema.JobModeReal, TrainerManifest: "m.yaml"}, "*job.RealJobDriver"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			drv, err := sr.buildDriver(0, tc.spec, schema.ScheduledJob{}, "run")
			if err != nil {
				t.Fatalf("buildDriver: %v", err)
			}
			if got := fmt.Sprintf("%T", drv); got != tc.want {
				t.Fatalf("driver = %s, want %s", got, tc.want)
			}
			switch d := drv.(type) {
			case *RealJobDriver:
				if d.Spec.Mode != schema.JobModeReal || d.Namespace != "bench-ns" || d.ServerAddr != "http://ate:8080" {
					t.Fatalf("real driver = mode %q ns %q addr %q", d.Spec.Mode, d.Namespace, d.ServerAddr)
				}
			case *SimulatedJobDriver:
				want := schema.JobModeClosedLoop
				if tc.spec.LoaderMode == "open-loop" {
					want = schema.JobModeOpenLoop
				}
				if d.Spec.Mode != want {
					t.Fatalf("simulated driver mode = %q, want %q", d.Spec.Mode, want)
				}
			}
		})
	}
	if _, err := sr.buildDriver(0, schema.JobSpec{Name: "x", Kind: "other"}, schema.ScheduledJob{}, "run"); err == nil || !strings.Contains(err.Error(), "unsupported job mode") {
		t.Fatalf("an unknown kind must still be refused, got %v", err)
	}
}

type slowRecordingEnvClient struct {
	seq         atomic.Int64
	execDelay   time.Duration
	mu          sync.Mutex
	instanceIDs []string
}

func (s *slowRecordingEnvClient) Create(_ context.Context, _, instanceID string) (swebench.EnvHandle, error) {
	s.mu.Lock()
	s.instanceIDs = append(s.instanceIDs, instanceID)
	s.mu.Unlock()
	id := s.seq.Add(1)
	return swebench.EnvHandle{
		Name:   fmt.Sprintf("env-%d", id),
		Source: string(schema.SourceWarmPool),
	}, nil
}

func (s *slowRecordingEnvClient) Exec(ctx context.Context, _, _ string, _ time.Duration) (swebench.ExecResult, error) {
	if s.execDelay > 0 {
		t := time.NewTimer(s.execDelay)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return swebench.ExecResult{}, ctx.Err()
		case <-t.C:
		}
	}
	return swebench.ExecResult{ExitCode: 0, Stdout: "ok"}, nil
}

func (s *slowRecordingEnvClient) Delete(_ context.Context, _ string) error {
	return nil
}

func (s *slowRecordingEnvClient) Snapshot(_ context.Context, envName string) (string, error) {
	return "snap-" + envName, nil
}

func (s *slowRecordingEnvClient) Resume(_ context.Context, snapshot, _, instanceID string) (swebench.EnvHandle, error) {
	s.mu.Lock()
	s.instanceIDs = append(s.instanceIDs, instanceID)
	s.mu.Unlock()
	return swebench.EnvHandle{
		Name:   "resumed-" + snapshot,
		Source: string(schema.SourceSnapshotResume),
	}, nil
}

// SL-42, SL-45: loadTrajectoriesDir loads *.yaml non-recursively and ScenarioRunner runs staggered jobs behind Spec.Concurrency.
func TestScenarioRunnerMultiJobStaggeredTraceReplay(t *testing.T) {
	dir := t.TempDir()
	inputsDir := filepath.Join(dir, "inputs")

	jobConfigs := []struct {
		name     string
		offsetMS float64
	}{
		{name: "job-a", offsetMS: 0},
		{name: "job-b", offsetMS: 50},
		{name: "job-c", offsetMS: 100},
	}

	var specs []schema.JobSpec
	for _, jc := range jobConfigs {
		trajDir := filepath.Join(inputsDir, jc.name, "trajectories")
		if err := os.MkdirAll(trajDir, 0o755); err != nil {
			t.Fatal(err)
		}
		trajName := "trace-" + jc.name + "-0"
		trajYAML := fmt.Sprintf("name: %s\nsteps:\n  - name: step-0\n    run: echo ok\n    reward: true\n", trajName)
		if err := os.WriteFile(filepath.Join(trajDir, trajName+".yaml"), []byte(trajYAML), 0o644); err != nil {
			t.Fatal(err)
		}

		schedPath := filepath.Join(inputsDir, jc.name, "schedule.json")
		jobSched := &schema.Schedule{
			SchemaVersion: schema.SchemaVersion,
			ScenarioName:  jc.name,
			Seed:          7,
			Jobs: []schema.ScheduledJob{
				{
					Job:           jc.name,
					StartOffsetMS: jc.offsetMS,
					ParkPolicy:    schema.ParkPolicyHold,
					Steps: []schema.ScheduledStep{
						{
							Step: 1,
							Tasks: []schema.ScheduledTask{
								{InstanceID: "shared-inst-0", Image: "img:latest", Trajectory: trajName, Rollout: 0},
								{InstanceID: "shared-inst-1", Image: "img:latest", Trajectory: trajName, Rollout: 1},
							},
						},
					},
				},
			},
		}
		if err := swebench.WriteSchedule(schedPath, jobSched); err != nil {
			t.Fatal(err)
		}

		specs = append(specs, schema.JobSpec{
			Name:            jc.name,
			Kind:            "simulated",
			StartOffsetMS:   jc.offsetMS,
			Concurrency:     1,
			ParkPolicy:      schema.ParkPolicyHold,
			TrajectoriesDir: trajDir,
			SchedulePath:    schedPath,
		})
	}

	outDir := filepath.Join(dir, "out")
	sharedClient := &slowRecordingEnvClient{execDelay: 80 * time.Millisecond}
	sc := &schema.Scenario{
		SchemaVersion: schema.SchemaVersion,
		Name:          "staggered-trace-replay",
		Seed:          123,
		SUT: schema.SUTSpec{
			Backend: "substrate",
			Access:  "ate-env-api",
		},
		Jobs: specs,
	}
	if err := sc.Validate(); err != nil {
		t.Fatalf("Scenario.Validate: %v", err)
	}

	runner := &ScenarioRunner{
		RunID:    "run-staggered",
		Scenario: sc,
		OutDir:   outDir,
		ClientFunc: func(_ schema.JobSpec) swebench.EnvClient {
			return sharedClient
		},
	}
	if err := runner.Run(context.Background()); err != nil {
		t.Fatalf("ScenarioRunner.Run: %v", err)
	}

	// 1. Verify merged schedule.json contains all 3 jobs.
	mergedSched, err := swebench.ReadSchedule(filepath.Join(outDir, "schedule.json"))
	if err != nil {
		t.Fatalf("ReadSchedule: %v", err)
	}
	if len(mergedSched.Jobs) != 3 {
		t.Fatalf("len(mergedSched.Jobs) = %d, want 3", len(mergedSched.Jobs))
	}
	for i, jc := range jobConfigs {
		if mergedSched.Jobs[i].Job != jc.name {
			t.Fatalf("mergedSched.Jobs[%d].Job = %q, want %q", i, mergedSched.Jobs[i].Job, jc.name)
		}
		if mergedSched.Jobs[i].StartOffsetMS != jc.offsetMS {
			t.Fatalf("mergedSched.Jobs[%d].StartOffsetMS = %v, want %v", i, mergedSched.Jobs[i].StartOffsetMS, jc.offsetMS)
		}
	}

	// 2. Verify events.jsonl has distinct job names, namespaced env IDs, and genuine temporal overlap.
	eventsPath := filepath.Join(outDir, "events.jsonl")
	f, err := os.Open(eventsPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	type span struct {
		minTS time.Time
		maxTS time.Time
		envs  map[string]bool
	}
	spans := make(map[string]*span)
	envOwners := make(map[string]string)

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var ev swebench.Event
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}
		if ev.Job == "" {
			continue
		}
		sp, ok := spans[ev.Job]
		if !ok {
			sp = &span{minTS: ev.Time, maxTS: ev.Time, envs: make(map[string]bool)}
			spans[ev.Job] = sp
		}
		if ev.Time.Before(sp.minTS) {
			sp.minTS = ev.Time
		}
		if ev.Time.After(sp.maxTS) {
			sp.maxTS = ev.Time
		}
		if ev.Env != "" {
			if !strings.HasPrefix(ev.Env, ev.Job+"-") {
				t.Fatalf("event env %q does not have job prefix %q", ev.Env, ev.Job+"-")
			}
			if prev, exists := envOwners[ev.Env]; exists && prev != ev.Job {
				t.Fatalf("env %q collided across jobs %q and %q", ev.Env, prev, ev.Job)
			}
			envOwners[ev.Env] = ev.Job
			sp.envs[ev.Env] = true
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(spans) != 3 {
		t.Fatalf("len(spans) = %d, want 3", len(spans))
	}

	// Check genuine temporal overlap across all pairs.
	pairs := [][2]string{{"job-a", "job-b"}, {"job-b", "job-c"}, {"job-a", "job-c"}}
	for _, p := range pairs {
		a, b := spans[p[0]], spans[p[1]]
		overlapStart := a.minTS
		if b.minTS.After(overlapStart) {
			overlapStart = b.minTS
		}
		overlapEnd := a.maxTS
		if b.maxTS.Before(overlapEnd) {
			overlapEnd = b.maxTS
		}
		if !overlapStart.Before(overlapEnd) {
			t.Fatalf("expected temporal overlap between %s [%s..%s] and %s [%s..%s]",
				p[0], a.minTS.Format(time.RFC3339Nano), a.maxTS.Format(time.RFC3339Nano),
				p[1], b.minTS.Format(time.RFC3339Nano), b.maxTS.Format(time.RFC3339Nano))
		}
	}

	// Verify sharedClient received namespaced instance IDs for every Create.
	for _, instID := range sharedClient.instanceIDs {
		if !strings.HasPrefix(instID, "job-a--") && !strings.HasPrefix(instID, "job-b--") && !strings.HasPrefix(instID, "job-c--") {
			t.Fatalf("sharedClient received un-namespaced instanceID %q", instID)
		}
	}

	// 3. Verify BuildReport sees all 3 jobs and interference.
	rep, err := swebench.BuildReport(eventsPath)
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if len(rep.Jobs) != 3 {
		t.Fatalf("len(rep.Jobs) = %d, want 3", len(rep.Jobs))
	}
	if rep.Interference == nil || rep.Interference.ActiveJobs != 3 {
		t.Fatalf("expected Interference.ActiveJobs = 3, got %+v", rep.Interference)
	}
}

// SL-43: StageJobInputs stages gs:// inputs via gcloud storage cp -r into <artifactDir>/inputs/<job>/.
func TestStageJobInputsGCSAndLocal(t *testing.T) {
	dir := t.TempDir()
	execFake := &fakeCmdExecutor{}

	// Local paths must not invoke gcloud.
	localSpec := schema.JobSpec{
		Name:            "local-job",
		TrajectoriesDir: "/tmp/local-trajs",
		SchedulePath:    "/tmp/local-sched.json",
	}
	if err := StageJobInputs(context.Background(), dir, &localSpec, execFake); err != nil {
		t.Fatalf("StageJobInputs(local): %v", err)
	}
	if len(execFake.calls) != 0 {
		t.Fatalf("expected no gcloud calls for local paths, got %v", execFake.calls)
	}
	if localSpec.TrajectoriesDir != "/tmp/local-trajs" || localSpec.SchedulePath != "/tmp/local-sched.json" {
		t.Fatalf("local paths were unexpectedly modified: %+v", localSpec)
	}

	// gs:// paths must invoke gcloud storage cp -r into $ARTIFACT_DIR/inputs/<job>/.
	gcsSpec := schema.JobSpec{
		Name:            "gcs-job",
		TrajectoriesDir: "gs://my-bucket/run/trajectories/",
		SchedulePath:    "gs://my-bucket/run/schedule.json",
	}
	if err := StageJobInputs(context.Background(), dir, &gcsSpec, execFake); err != nil {
		t.Fatalf("StageJobInputs(gcs): %v", err)
	}
	if len(execFake.calls) != 2 {
		t.Fatalf("expected 2 gcloud calls, got %d: %v", len(execFake.calls), execFake.calls)
	}
	wantStageDir := filepath.Join(dir, "inputs", "gcs-job")
	if !strings.Contains(execFake.calls[0], "gcloud storage cp -r gs://my-bucket/run/schedule.json "+wantStageDir+"/") {
		t.Fatalf("unexpected schedule stage command: %q", execFake.calls[0])
	}
	wantTrajDir := filepath.Join(wantStageDir, "trajectories")
	if !strings.Contains(execFake.calls[1], "gcloud storage cp -r gs://my-bucket/run/trajectories "+wantTrajDir) {
		t.Fatalf("unexpected trajectories stage command: %q", execFake.calls[1])
	}
	if gcsSpec.SchedulePath != filepath.Join(wantStageDir, "schedule.json") {
		t.Fatalf("staged SchedulePath = %q, want %q", gcsSpec.SchedulePath, filepath.Join(wantStageDir, "schedule.json"))
	}
	if gcsSpec.TrajectoriesDir != wantTrajDir {
		t.Fatalf("staged TrajectoriesDir = %q, want %q", gcsSpec.TrajectoriesDir, wantTrajDir)
	}
}

type runPrefixedEnvClient struct {
	swebench.EnvClient
	returnedName string
	lastInstID   string
	execEnvName  string
	delEnvName   string
}

func (c *runPrefixedEnvClient) Create(_ context.Context, _, instanceID string) (swebench.EnvHandle, error) {
	c.lastInstID = instanceID
	return swebench.EnvHandle{Name: c.returnedName}, nil
}

func (c *runPrefixedEnvClient) Exec(_ context.Context, envName, _ string, _ time.Duration) (swebench.ExecResult, error) {
	c.execEnvName = envName
	return swebench.ExecResult{ExitCode: 0}, nil
}

func (c *runPrefixedEnvClient) Delete(_ context.Context, envName string) error {
	c.delEnvName = envName
	return nil
}

// SL-41: kind=real must reject trajectories_dir and schedule_path.
func TestJobSpecRejectsTraceReplayOnRealJob(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec schema.JobSpec
	}{
		{
			name: "schedule_path",
			spec: schema.JobSpec{Name: "real-sched", Kind: "real", Mode: "measure", SchedulePath: "/tmp/s.json"},
		},
		{
			name: "trajectories_dir",
			spec: schema.JobSpec{Name: "real-trajs", Kind: "real", Mode: "measure", TrajectoriesDir: "/tmp/trajs"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.spec.Validate(); err == nil {
				t.Fatalf("expected Validate() error for real job with %s", tc.name)
			}
		})
	}
}

// SL-44: loadJobSchedule selects matching or sole job and lets non-zero schedule fields win.
func TestLoadJobScheduleSelectionAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	solePath := filepath.Join(dir, "sole.json")
	if err := swebench.WriteSchedule(solePath, &schema.Schedule{
		SchemaVersion: schema.SchemaVersion,
		ScenarioName:  "test-scen",
		Jobs: []schema.ScheduledJob{
			{
				Job:           "other-name",
				StartOffsetMS: 5000,
				ParkPolicy:    schema.ParkDelete,
				Steps:         []schema.ScheduledStep{{Step: 1, Tasks: []schema.ScheduledTask{{InstanceID: "inst-1", Image: "img:1"}}}},
			},
		},
	}); err != nil {
		t.Fatalf("WriteSchedule(sole): %v", err)
	}
	picked, err := loadJobSchedule(schema.JobSpec{
		Name:          "target-job",
		SchedulePath:  solePath,
		StartOffsetMS: 1000,
		Park:          schema.ParkSuspendSync,
	})
	if err != nil {
		t.Fatalf("loadJobSchedule(sole): %v", err)
	}
	if picked.Job != "target-job" || picked.StartOffsetMS != 5000 || picked.ParkPolicy != schema.ParkDelete {
		t.Fatalf("unexpected sole schedule merge: %+v", picked)
	}

	multiPath := filepath.Join(dir, "multi.json")
	if err := swebench.WriteSchedule(multiPath, &schema.Schedule{
		SchemaVersion: schema.SchemaVersion,
		ScenarioName:  "test-scen",
		Jobs: []schema.ScheduledJob{
			{Job: "job-1", Steps: []schema.ScheduledStep{{Step: 1, Tasks: []schema.ScheduledTask{{InstanceID: "inst-1", Image: "img:1"}}}}},
			{Job: "job-2", Steps: []schema.ScheduledStep{{Step: 1, Tasks: []schema.ScheduledTask{{InstanceID: "inst-2", Image: "img:2"}}}}},
		},
	}); err != nil {
		t.Fatalf("WriteSchedule(multi): %v", err)
	}
	if _, err := loadJobSchedule(schema.JobSpec{Name: "missing", SchedulePath: multiPath}); err == nil {
		t.Fatalf("expected mismatch error for multi-job schedule without matching name")
	}
}

// SL-46: namespacedEnvClient keeps run_id-first SUT actor names un-double-prefixed for RestoreWindows.Join.
func TestNamespacedEnvClientPreservesRunPrefixedActorID(t *testing.T) {
	inner := &runPrefixedEnvClient{returnedName: "run1-job-a-inst1-1"}
	cli := newNamespacedEnvClient(inner, "job-a")
	h, err := cli.Create(context.Background(), "img", "inst1")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if inner.lastInstID != "job-a--inst1" {
		t.Fatalf("inner instanceID = %q, want %q", inner.lastInstID, "job-a--inst1")
	}
	if h.Name != "run1-job-a-inst1-1" {
		t.Fatalf("Event.Env = %q, want %q (must not double-prefix)", h.Name, "run1-job-a-inst1-1")
	}
	if _, err := cli.Exec(context.Background(), h.Name, "true", time.Second); err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if inner.execEnvName != "run1-job-a-inst1-1" {
		t.Fatalf("execEnvName = %q, want %q", inner.execEnvName, "run1-job-a-inst1-1")
	}
	if err := cli.Delete(context.Background(), h.Name); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if inner.delEnvName != "run1-job-a-inst1-1" {
		t.Fatalf("delEnvName = %q, want %q", inner.delEnvName, "run1-job-a-inst1-1")
	}

	plainInner := &runPrefixedEnvClient{returnedName: "env-1"}
	plainCli := newNamespacedEnvClient(plainInner, "job-a")
	h2, err := plainCli.Create(context.Background(), "img", "inst1")
	if err != nil {
		t.Fatalf("Create(plain): %v", err)
	}
	if h2.Name != "job-a-env-1" {
		t.Fatalf("plain Event.Env = %q, want %q", h2.Name, "job-a-env-1")
	}
}

func TestScenarioRunnerSpeedMultiplierScalesStartOffset(t *testing.T) {
	dir := t.TempDir()
	var mu sync.Mutex
	var slept []time.Duration

	scen := &schema.Scenario{
		SchemaVersion:   schema.SchemaVersion,
		Name:            "speed-offset",
		SpeedMultiplier: 2.0,
		SUT:             schema.SUTSpec{Backend: "substrate"},
		Jobs: []schema.JobSpec{
			{
				Name:          "job-a",
				Mode:          schema.JobModeClosedLoop,
				StartOffsetMS: 200,
				Steps:         1,
				TasksPerStep:  1,
				GroupSize:     1,
				MaxConcurrent: 1,
			},
		},
	}
	sched := &schema.Schedule{
		SchemaVersion: schema.SchemaVersion,
		ScenarioName:  "speed-offset",
		Jobs: []schema.ScheduledJob{
			{
				Job:           "job-a",
				StartOffsetMS: 200,
				Steps: []schema.ScheduledStep{
					{Step: 1, Tasks: []schema.ScheduledTask{{InstanceID: "inst-1", Image: "img:1"}}},
				},
			},
		},
	}

	sr := &ScenarioRunner{
		RunID:    "run-speed-1",
		Scenario: scen,
		Schedule: sched,
		OutDir:   dir,
		ClientFunc: func(schema.JobSpec) swebench.EnvClient {
			return &fakeEnvClient{}
		},
		SleepFunc: func(_ context.Context, d time.Duration) error {
			mu.Lock()
			slept = append(slept, d)
			mu.Unlock()
			return nil
		},
	}
	if err := sr.Run(context.Background()); err != nil {
		t.Fatalf("ScenarioRunner.Run: %v", err)
	}
	if len(slept) == 0 || slept[0] != 100*time.Millisecond {
		t.Fatalf("expected scaled StartOffsetMS 100ms (200ms / 2.0), got %v", slept)
	}
}
