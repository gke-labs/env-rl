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
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
)

func TestPopulatePrefetchImagesLookahead(t *testing.T) {
	mk := func() []schema.ScheduledStep {
		return []schema.ScheduledStep{
			{Step: 1, Tasks: []schema.ScheduledTask{{Image: "a"}}},
			{Step: 2, Tasks: []schema.ScheduledTask{{Image: "b"}, {Image: "a"}}},
			{Step: 3, Tasks: []schema.ScheduledTask{{Image: "c"}}},
			{Step: 4, Tasks: []schema.ScheduledTask{{Image: "b"}}},
		}
	}
	for _, tc := range []struct {
		lookahead int
		want      [][]string
	}{
		{0, [][]string{{"b"}, {"c"}, {"b"}, nil}},
		{1, [][]string{{"b"}, {"c"}, {"b"}, nil}},
		{2, [][]string{{"b", "c"}, {"c"}, {"b"}, nil}},
		{9, [][]string{{"b", "c"}, {"c"}, {"b"}, nil}},
	} {
		steps := mk()
		PopulatePrefetchImages(steps, tc.lookahead)
		for i := range steps {
			if !slices.Equal(steps[i].PrefetchImages, tc.want[i]) {
				t.Errorf("lookahead %d step %d prefetch_images = %v, want %v", tc.lookahead, i+1, steps[i].PrefetchImages, tc.want[i])
			}
		}
	}
}

func TestResolveScenarioScheduleHonorsLookaheadSteps(t *testing.T) {
	scen := schema.Scenario{
		Name: "lookahead",
		Seed: 11,
		Jobs: []schema.JobSpec{{Name: "sim", Mode: schema.JobModeClosedLoop, Steps: 5, TasksPerStep: 1}},
	}
	ds := map[string][]Instance{"": makeScheduleDataset(6)}
	one, err := ResolveScenarioSchedule(scen, "", ds)
	if err != nil {
		t.Fatalf("ResolveScenarioSchedule(lookahead 1): %v", err)
	}
	scen.Jobs[0].LookaheadSteps = 2
	two, err := ResolveScenarioSchedule(scen, "", ds)
	if err != nil {
		t.Fatalf("ResolveScenarioSchedule(lookahead 2): %v", err)
	}
	want := make([]schema.ScheduledStep, len(one.Jobs[0].Steps))
	for i, st := range one.Jobs[0].Steps {
		want[i] = st
		want[i].PrefetchImages = nil
	}
	PopulatePrefetchImages(want, 2)
	differs := false
	for i, st := range two.Jobs[0].Steps {
		if !slices.Equal(st.PrefetchImages, want[i].PrefetchImages) {
			t.Errorf("step %d prefetch_images = %v, want %v (lookahead 2)", st.Step, st.PrefetchImages, want[i].PrefetchImages)
		}
		if !slices.Equal(st.Tasks, one.Jobs[0].Steps[i].Tasks) {
			t.Errorf("step %d tasks changed with lookahead_steps: %v vs %v", st.Step, st.Tasks, one.Jobs[0].Steps[i].Tasks)
		}
		if !slices.Equal(st.PrefetchImages, one.Jobs[0].Steps[i].PrefetchImages) {
			differs = true
		}
	}
	if !differs {
		t.Fatalf("lookahead 1 and 2 gave the same hints for every step; pick a seed whose steps differ: %+v", one.Jobs[0].Steps)
	}
}

func makeScheduleDataset(n int) []Instance {
	out := make([]Instance, n)
	for i := 0; i < n; i++ {
		out[i] = Instance{
			InstanceID: fmt.Sprintf("repo__task-%03d", i),
			Image:      fmt.Sprintf("us-central1-docker.pkg.dev/proj/swe/task-%03d@%s", i, goodDigest),
			EvalScript: "#!/bin/sh\nexit 0",
			LogParser:  "parse_log_pytest",
		}
	}
	return out
}

func TestResolveScheduleDeterminismAndPrefetchSetDiff(t *testing.T) {
	dataset := makeScheduleDataset(8)

	opts := ResolveScheduleOptions{
		ScenarioName: "sched-det-01",
		Seed:         42,
		Jobs: []JobScheduleSpec{
			{
				JobID:        "job-sampled",
				Source:       ScheduleSourceSampled,
				Seed:         42,
				ParkPolicy:   schema.ParkSuspendAsync,
				Steps:        4,
				TasksPerStep: 3,
				GroupSize:    2,
				Instances:    dataset,
			},
			{
				JobID:        "job-fixed",
				Source:       ScheduleSourceFixed,
				Seed:         99,
				ParkPolicy:   schema.ParkSuspendSync,
				Steps:        4,
				TasksPerStep: 2,
				GroupSize:    2,
				Instances:    dataset,
			},
		},
	}

	s1, err := ResolveSchedule(opts)
	if err != nil {
		t.Fatalf("ResolveSchedule(1): %v", err)
	}
	s2, err := ResolveSchedule(opts)
	if err != nil {
		t.Fatalf("ResolveSchedule(2): %v", err)
	}

	b1, err := json.Marshal(s1)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := json.Marshal(s2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b1, b2) {
		t.Fatal("same seed produced non-identical schedule JSON")
	}
	if err := schema.ValidateAgainstJSONSchema("schedule.schema.json", b1); err != nil {
		t.Fatalf("resolved schedule failed JSON Schema validation: %v", err)
	}

	// Changing seed produces a different sampled schedule.
	optsDiff := opts
	optsDiff.Jobs = append([]JobScheduleSpec(nil), opts.Jobs...)
	optsDiff.Jobs[0].Seed = 43
	s3, err := ResolveSchedule(optsDiff)
	if err != nil {
		t.Fatalf("ResolveSchedule(diff seed): %v", err)
	}
	b3, _ := json.Marshal(s3)
	if bytes.Equal(b1, b3) {
		t.Fatal("different seed produced identical schedule JSON")
	}

	// Verify group_size expansion and prefetch_images = need(s+1) \ active(s).
	sampledJob := s1.Jobs[0]
	for sIdx, st := range sampledJob.Steps {
		if len(st.Tasks) != 6 {
			t.Fatalf("step %d: got %d tasks, want 6 (3*2)", st.Step, len(st.Tasks))
		}
		for i := 0; i < len(st.Tasks); i += 2 {
			if st.Tasks[i].InstanceID != st.Tasks[i+1].InstanceID || st.Tasks[i].Rollout != 0 || st.Tasks[i+1].Rollout != 1 {
				t.Fatalf("step %d pair %d invalid group expansion: %+v vs %+v", st.Step, i, st.Tasks[i], st.Tasks[i+1])
			}
		}
		if sIdx+1 < len(sampledJob.Steps) {
			active := map[string]bool{}
			for _, tk := range st.Tasks {
				active[tk.Image] = true
			}
			for _, pf := range st.PrefetchImages {
				if active[pf] {
					t.Fatalf("step %d prefetch image %s is already active in step %d", st.Step, pf, st.Step)
				}
			}
		} else if len(st.PrefetchImages) != 0 {
			t.Fatalf("last step must have empty prefetch_images, got %v", st.PrefetchImages)
		}
	}

	// Fixed job has 100% overlap across steps, so prefetch_images is always empty.
	fixedJob := s1.Jobs[1]
	for _, st := range fixedJob.Steps {
		if len(st.PrefetchImages) != 0 {
			t.Fatalf("fixed job step %d expected 0 prefetch_images, got %v", st.Step, st.PrefetchImages)
		}
	}

	// Round-trip WriteSchedule and ReadSchedule.
	path := filepath.Join(t.TempDir(), "schedule.json")
	if err := WriteSchedule(path, s1); err != nil {
		t.Fatalf("WriteSchedule: %v", err)
	}
	readBack, err := ReadSchedule(path)
	if err != nil {
		t.Fatalf("ReadSchedule: %v", err)
	}
	if len(readBack.Jobs) != len(s1.Jobs) || readBack.ScenarioName != s1.ScenarioName {
		t.Fatalf("ReadSchedule mismatch: got %+v", readBack)
	}
}

type cmdRecordingSandbox struct {
	backend *cmdRecordingBackend
}

func (s *cmdRecordingSandbox) Run(_ context.Context, command string, _ time.Duration) (Result, error) {
	s.backend.mu.Lock()
	s.backend.runs = append(s.backend.runs, command)
	s.backend.mu.Unlock()
	return Result{ExitCode: 0}, nil
}
func (s *cmdRecordingSandbox) WriteFile(_ context.Context, _ string, _ []byte, _ fs.FileMode) error {
	return nil
}
func (s *cmdRecordingSandbox) Suspend(_ context.Context) error { return nil }
func (s *cmdRecordingSandbox) Delete(_ context.Context) error  { return nil }

type cmdRecordingBackend struct {
	mu   sync.Mutex
	runs []string
}

func (b *cmdRecordingBackend) Create(_ context.Context, _, _ string) (Sandbox, error) {
	return &cmdRecordingSandbox{backend: b}, nil
}
func (b *cmdRecordingBackend) Delete(_ context.Context, _ string) error { return nil }

// TestSL21ScheduledRunHonorsPerTaskTrajectory checks SL-21 and SL-22:
// per-task ScheduledTask.Trajectory lookup (including trimmed whitespace),
// schedule_trajectories run label, fallback for empty names, and warning on
// unresolved non-empty names.
func TestSL21ScheduledRunHonorsPerTaskTrajectory(t *testing.T) {
	imgA := "us-docker.pkg.dev/proj/repo/img-a@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	imgB := "us-docker.pkg.dev/proj/repo/img-b@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	fallbackTraj := &Trajectory{
		Name:  "fallback",
		Steps: []Step{{Name: "run", Run: "echo fallback", Reward: true}},
	}
	trajA := &Trajectory{
		Name:  "job-s1-env-a",
		Steps: []Step{{Name: "run", Run: "echo from-traj-a", Reward: true}},
	}
	trajB := &Trajectory{
		Name:  "job-s1-env-b",
		Steps: []Step{{Name: "run", Run: "echo from-traj-b", Reward: true}},
	}

	sched := &schema.Schedule{
		SchemaVersion: schema.SchemaVersion,
		ScenarioName:  "per-task-traj",
		Jobs: []schema.ScheduledJob{{
			Job:        "job",
			ParkPolicy: schema.ParkDelete,
			Steps: []schema.ScheduledStep{{
				Step: 1,
				Tasks: []schema.ScheduledTask{
					{InstanceID: "inst-a", Image: imgA, Trajectory: " job-s1-env-a ", Rollout: 0},
					{InstanceID: "inst-b", Image: imgB, Trajectory: "job-s1-env-b", Rollout: 1},
					{InstanceID: "inst-c", Image: imgA, Trajectory: "", Rollout: 2},
					{InstanceID: "inst-d", Image: imgB, Trajectory: "unresolved-name", Rollout: 3},
				},
			}},
		}},
	}

	fb := &cmdRecordingBackend{}
	var evBuf bytes.Buffer
	var logBuf bytes.Buffer
	rec := NewRecorder(&evBuf)
	sum, err := Run(t.Context(), Config{
		RunID:      "per-task-traj-run",
		Backend:    fb,
		Instances:  []Instance{{InstanceID: "inst-a", Image: imgA}, {InstanceID: "inst-b", Image: imgB}, {InstanceID: "inst-c", Image: imgA}, {InstanceID: "inst-d", Image: imgB}},
		Trajectory: fallbackTraj,
		TrajectoriesByName: map[string]*Trajectory{
			"job-s1-env-a": trajA,
			"job-s1-env-b": trajB,
		},
		Logger:   slog.New(slog.NewJSONHandler(&logBuf, nil)),
		Recorder: rec,
		Mode:     ModeSteps,
		Width:    4,
		Rollouts: 1,
		Steps:    1,
		Park:     ParkDelete,
		Schedule: sched,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if sum.Tasks != 4 || sum.Failed != 0 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	got := map[string]int{}
	fb.mu.Lock()
	for _, cmd := range fb.runs {
		got[cmd]++
	}
	fb.mu.Unlock()
	if got["echo from-traj-a"] != 1 || got["echo from-traj-b"] != 1 || got["echo fallback"] != 2 {
		t.Fatalf("expected each task to execute its own trajectory (trimmed) or fallback, got commands: %v", got)
	}
	if !strings.Contains(evBuf.String(), `"schedule_trajectories":"2"`) {
		t.Fatalf("run event missing schedule_trajectories=2 label:\n%s", evBuf.String())
	}
	if !strings.Contains(logBuf.String(), "unresolved-name") || !strings.Contains(logBuf.String(), "fell back to global -trajectory") {
		t.Fatalf("expected fallback warning naming unresolved-name, got log:\n%s", logBuf.String())
	}
}
