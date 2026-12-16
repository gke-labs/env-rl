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

// Package job implements the multi-job scenario runner, simulated closed-loop
// and open-loop job drivers, real RL job orchestrator (including PR #112
// Qwen3-1.7B VeRL support), and trainer telemetry/trace adapters.
package job

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
)

// JobDriver executes a single scheduled or real RL job against the SUT and
// emits canonical benchmark Events into the shared Recorder.
type JobDriver interface {
	Name() string
	Run(ctx context.Context, rec *swebench.Recorder) error
}

// ScenarioRunner coordinates one or more concurrent JobDrivers according to a
// Scenario and pre-generated Schedule, writing `schedule.json` and `events.jsonl`
// into the run output directory.
type ScenarioRunner struct {
	RunID      string
	Scenario   *schema.Scenario
	Schedule   *schema.Schedule
	OutDir     string
	ClientFunc func(job schema.JobSpec) swebench.EnvClient
	CmdRunner  CommandExecutor
	// Warnf receives real jobs' non-fatal notes; nil discards them.
	Warnf     func(format string, args ...any)
	SleepFunc func(ctx context.Context, d time.Duration) error
}

// StageJobInputs stages any `gs://` URIs in spec.SchedulePath or
// spec.TrajectoriesDir locally under `<artifactDir>/inputs/<job>/` using
// `gcloud storage cp -r`, rewriting those fields on spec to the staged local
// paths. Local paths are left untouched without invoking `gcloud`.
func StageJobInputs(ctx context.Context, artifactDir string, spec *schema.JobSpec, exec CommandExecutor) error {
	if spec == nil {
		return nil
	}
	hasGCS := strings.HasPrefix(spec.SchedulePath, "gs://") || strings.HasPrefix(spec.TrajectoriesDir, "gs://")
	if !hasGCS {
		return nil
	}
	if artifactDir == "" {
		return fmt.Errorf("job %q: artifactDir is required to stage gs:// inputs", spec.Name)
	}
	if exec == nil {
		exec = OSCommandExecutor{}
	}
	jobDirName := sanitizeJobPrefix(spec.Name)
	if jobDirName == "" {
		jobDirName = "job"
	}
	stageDir := filepath.Join(artifactDir, "inputs", jobDirName)
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		return fmt.Errorf("job %q: mkdir %s: %w", spec.Name, stageDir, err)
	}
	if strings.HasPrefix(spec.SchedulePath, "gs://") {
		trimmed := strings.TrimRight(spec.SchedulePath, "/")
		base := path.Base(trimmed)
		if base == "" || base == "." || base == "/" {
			base = "schedule.json"
		}
		out, err := exec.Run(ctx, "gcloud", nil, "storage", "cp", "-r", spec.SchedulePath, stageDir+"/")
		if err != nil {
			return fmt.Errorf("job %q: stage schedule_path %s: %w (%s)", spec.Name, spec.SchedulePath, err, strings.TrimSpace(string(out)))
		}
		spec.SchedulePath = filepath.Join(stageDir, base)
	}
	if strings.HasPrefix(spec.TrajectoriesDir, "gs://") {
		trimmed := strings.TrimRight(spec.TrajectoriesDir, "/")
		localTrajDir := filepath.Join(stageDir, "trajectories")
		out, err := exec.Run(ctx, "gcloud", nil, "storage", "cp", "-r", trimmed, localTrajDir)
		if err != nil {
			return fmt.Errorf("job %q: stage trajectories_dir %s: %w (%s)", spec.Name, spec.TrajectoriesDir, err, strings.TrimSpace(string(out)))
		}
		spec.TrajectoriesDir = localTrajDir
	}
	return nil
}

// GenerateSchedule builds a deterministic `schema.Schedule` for all jobs in a
// Scenario using the scenario's seed, loading any per-job `schedule_path`
// schedules and merging them.
func GenerateSchedule(sc *schema.Scenario, dataset []swebench.Instance) (*schema.Schedule, error) {
	return GenerateScheduleWithDatasets(sc, "", map[string][]swebench.Instance{"": dataset})
}

// GenerateScheduleWithDatasets builds a deterministic `schema.Schedule` for all
// jobs in a Scenario using the provided dataset map, loading and merging any
// per-job `schedule_path` schedules.
func GenerateScheduleWithDatasets(sc *schema.Scenario, defaultDataset string, datasets map[string][]swebench.Instance) (*schema.Schedule, error) {
	if sc == nil {
		return nil, fmt.Errorf("scenario is nil")
	}
	hasExplicit := false
	for _, j := range sc.Jobs {
		if j.SchedulePath != "" {
			hasExplicit = true
			break
		}
	}
	if !hasExplicit {
		return swebench.ResolveScenarioSchedule(*sc, defaultDataset, datasets)
	}
	scenName := sc.Name
	if scenName == "" {
		scenName = "scenario"
	}
	seed := sc.Seed
	if seed == 0 && len(sc.Jobs) > 0 {
		seed = sc.Jobs[0].Seed
	}
	if seed == 0 {
		seed = 42
	}
	out := &schema.Schedule{
		SchemaVersion: schema.SchemaVersion,
		ScenarioName:  scenName,
		Seed:          seed,
		Jobs:          make([]schema.ScheduledJob, 0, len(sc.Jobs)),
	}
	for idx, j := range sc.Jobs {
		if j.SchedulePath != "" {
			sj, err := loadJobSchedule(j)
			if err != nil {
				return nil, err
			}
			out.Jobs = append(out.Jobs, sj)
			continue
		}
		subScen := *sc
		jCopy := j
		if jCopy.Seed == 0 {
			jCopy.Seed = seed + int64(idx)*1000
		}
		subScen.Jobs = []schema.JobSpec{jCopy}
		subScen.Seed = seed
		subSched, err := swebench.ResolveScenarioSchedule(subScen, defaultDataset, datasets)
		if err != nil {
			return nil, err
		}
		out.Jobs = append(out.Jobs, subSched.Jobs[0])
	}
	if err := out.Validate(); err != nil {
		return nil, err
	}
	return out, nil
}

// Run executes all jobs in the Scenario concurrently (honoring per-job
// `start_offset_ms`), writes `schedule.json` and `events.jsonl` in `OutDir`,
// and returns the first error encountered.
func (sr *ScenarioRunner) Run(ctx context.Context) error {
	if sr.Scenario == nil {
		return fmt.Errorf("ScenarioRunner.Scenario is nil")
	}
	if sr.OutDir == "" {
		return fmt.Errorf("ScenarioRunner.OutDir is required")
	}
	if err := os.MkdirAll(sr.OutDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", sr.OutDir, err)
	}
	runID := sr.RunID
	if runID == "" {
		runID = fmt.Sprintf("%s-%d", sr.Scenario.Name, time.Now().UTC().Unix())
	}

	scen := *sr.Scenario
	scen.Jobs = slices.Clone(sr.Scenario.Jobs)
	for i := range scen.Jobs {
		if err := StageJobInputs(ctx, sr.OutDir, &scen.Jobs[i], sr.CmdRunner); err != nil {
			return err
		}
	}

	sched := sr.Schedule
	if sched == nil {
		var err error
		sched, err = GenerateSchedule(&scen, nil)
		if err != nil {
			return fmt.Errorf("generate schedule: %w", err)
		}
		sr.Schedule = sched
	}

	if err := swebench.WriteSchedule(filepath.Join(sr.OutDir, "schedule.json"), sched); err != nil {
		return fmt.Errorf("write schedule.json: %w", err)
	}

	eventsPath := filepath.Join(sr.OutDir, "events.jsonl")
	rec, err := swebench.NewFileRecorder(eventsPath, runID)
	if err != nil {
		return fmt.Errorf("create recorder: %w", err)
	}
	defer rec.Close()

	schedByJob := make(map[string]schema.ScheduledJob, len(sched.Jobs))
	for _, sj := range sched.Jobs {
		schedByJob[sj.Job] = sj
	}

	sleepFn := sr.SleepFunc
	if sleepFn == nil {
		sleepFn = defaultSleep
	}

	scenSpeed := scen.SpeedMultiplier
	if scenSpeed <= 0 {
		scenSpeed = 1.0
	}

	var wg sync.WaitGroup
	errCh := make(chan error, len(scen.Jobs))

	for idx, jobSpec := range scen.Jobs {
		sj := schedByJob[jobSpec.Name]
		driver, err := sr.buildDriver(idx, jobSpec, sj, runID)
		if err != nil {
			return fmt.Errorf("build driver for job %s: %w", jobSpec.Name, err)
		}
		wg.Add(1)
		go func(spec schema.JobSpec, drv JobDriver) {
			defer wg.Done()
			if spec.StartOffsetMS > 0 {
				offsetDur := time.Duration((spec.StartOffsetMS / scenSpeed) * float64(time.Millisecond))
				if err := sleepFn(ctx, offsetDur); err != nil {
					errCh <- err
					return
				}
			}
			if err := drv.Run(ctx, rec); err != nil {
				errCh <- fmt.Errorf("job %s: %w", spec.Name, err)
			}
		}(jobSpec, driver)
	}

	wg.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil {
			return e
		}
	}
	return nil
}

func (sr *ScenarioRunner) buildDriver(idx int, spec schema.JobSpec, sj schema.ScheduledJob, runID string) (JobDriver, error) {
	// A scenario may declare a job by kind (the schema's vocabulary) rather
	// than mode: `kind: real` runs as a real job, `kind: simulated` as a
	// closed loop unless open-loop was asked for.
	if spec.Mode == "" {
		switch spec.Kind {
		case "real":
			spec.Mode = schema.JobModeReal
		case "simulated":
			if spec.LoaderMode == "open-loop" {
				spec.Mode = schema.JobModeOpenLoop
			} else {
				spec.Mode = schema.JobModeClosedLoop
			}
		}
	}
	switch spec.Mode {
	case schema.JobModeClosedLoop, schema.JobModeOpenLoop:
		var client swebench.EnvClient
		if sr.ClientFunc != nil {
			client = sr.ClientFunc(spec)
		}
		if client == nil {
			return nil, fmt.Errorf("ClientFunc returned nil EnvClient for simulated job %q", spec.Name)
		}
		seed := int64(42)
		if sr.Scenario != nil && sr.Scenario.Seed != 0 {
			seed = sr.Scenario.Seed + int64(idx)*1000
		}
		speed := 1.0
		if sr.Scenario != nil && sr.Scenario.SpeedMultiplier > 0 {
			speed = sr.Scenario.SpeedMultiplier
		}
		if spec.SpeedMultiplier > 0 {
			speed = spec.SpeedMultiplier
		}
		return &SimulatedJobDriver{
			RunID:           runID,
			Spec:            spec,
			Scheduled:       sj,
			Client:          client,
			Seed:            seed,
			SpeedMultiplier: speed,
			SleepFunc:       sr.SleepFunc,
		}, nil
	case schema.JobModeReal:
		ns := "ate-bench"
		serverAddr := "http://ate-env-server.ate-bench.svc.cluster.local:8080"
		if sr.Scenario != nil {
			if sr.Scenario.SUT.Namespace != "" {
				ns = sr.Scenario.SUT.Namespace
			}
			if sr.Scenario.SUT.ServerAddr != "" {
				serverAddr = sr.Scenario.SUT.ServerAddr
			}
		}
		return &RealJobDriver{
			RunID:      runID,
			Namespace:  ns,
			ServerAddr: serverAddr,
			Spec:       spec,
			OutDir:     sr.OutDir,
			Executor:   sr.CmdRunner,
			Warnf:      sr.Warnf,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported job mode %q", spec.Mode)
	}
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
