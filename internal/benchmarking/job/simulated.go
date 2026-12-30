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
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
)

// SimulatedJobDriver runs a closed-loop (step-barrier batch + park policy +
// lookahead prefetch) or open-loop (Poisson arrival rate) simulated RL job
// by delegating to swebench.Runner.
type SimulatedJobDriver struct {
	RunID           string
	Spec            schema.JobSpec
	Scheduled       schema.ScheduledJob
	Client          swebench.EnvClient
	Seed            int64
	SpeedMultiplier float64
	SleepFunc       func(ctx context.Context, d time.Duration) error
}

// Name returns the job's unique name.
func (d *SimulatedJobDriver) Name() string {
	return d.Spec.Name
}

// Run executes the simulated job in either `open-loop` or `closed-loop` mode.
func (d *SimulatedJobDriver) Run(ctx context.Context, rec *swebench.Recorder) error {
	if d.Client == nil {
		return fmt.Errorf("SimulatedJobDriver (%s): Client is nil", d.Spec.Name)
	}
	if rec == nil {
		return fmt.Errorf("SimulatedJobDriver (%s): Recorder is nil", d.Spec.Name)
	}

	var (
		traj        *swebench.Trajectory
		trajs       []*swebench.Trajectory
		trajsByName map[string]*swebench.Trajectory
	)
	if d.Spec.TrajectoriesDir != "" {
		var err error
		trajsByName, trajs, err = loadTrajectoriesDir(d.Spec.TrajectoriesDir)
		if err != nil {
			return fmt.Errorf("SimulatedJobDriver (%s): %w", d.Spec.Name, err)
		}
		if d.Spec.Trajectory != "" {
			traj = trajsByName[d.Spec.Trajectory]
		}
		if traj == nil && len(trajs) > 0 {
			traj = trajs[0]
		}
	}

	scheduled := d.Scheduled
	if len(scheduled.Steps) == 0 && d.Spec.SchedulePath != "" {
		var err error
		scheduled, err = loadJobSchedule(d.Spec)
		if err != nil {
			return fmt.Errorf("SimulatedJobDriver (%s): %w", d.Spec.Name, err)
		}
	}

	client := newNamespacedEnvClient(d.Client, d.Spec.Name)
	labels := map[string]string{
		"job": d.Spec.Name,
	}

	concurrency := d.Spec.Concurrency
	if concurrency <= 0 {
		concurrency = 4
	}

	if d.Spec.Mode == schema.JobModeOpenLoop {
		var instances []swebench.Instance
		seen := make(map[string]bool)
		for _, st := range scheduled.Steps {
			for _, t := range st.Tasks {
				if !seen[t.InstanceID] {
					seen[t.InstanceID] = true
					instances = append(instances, swebench.Instance{
						InstanceID: t.InstanceID,
						Image:      t.Image,
					})
				}
			}
		}
		if len(instances) == 0 {
			n := d.Spec.Instances
			if n <= 0 {
				n = 4
			}
			instances = swebench.SyntheticInstances(n, d.Spec.ImagePrefix)
		}
		dur := time.Duration(d.Spec.DurationSec * float64(time.Second))
		if dur <= 0 {
			dur = 500 * time.Millisecond
		}
		rate := d.Spec.ArrivalRate
		if rate <= 0 {
			rate = 10.0
		}

		speed := d.SpeedMultiplier
		if speed <= 0 {
			speed = d.Spec.SpeedMultiplier
		}
		if speed <= 0 {
			speed = 1.0
		}

		runner := &swebench.Runner{
			Config: swebench.Config{
				RunID:              d.RunID,
				JobName:            d.Spec.Name,
				Mode:               swebench.ModeOpenLoop,
				Concurrency:        concurrency,
				ArrivalRate:        rate,
				Duration:           dur,
				SpeedMultiplier:    speed,
				Seed:               d.Seed,
				SnapshotLoop:       d.Spec.SnapshotLoop,
				Instances:          instances,
				Labels:             labels,
				Trajectory:         traj,
				Trajectories:       trajs,
				TrajectoriesByName: trajsByName,
			},
			Client:   client,
			Recorder: rec,
		}
		return runner.Run(ctx)
	}

	speed := d.SpeedMultiplier
	if speed <= 0 {
		speed = d.Spec.SpeedMultiplier
	}
	if speed <= 0 {
		speed = 1.0
	}

	runner := &swebench.Runner{
		Config: swebench.Config{
			RunID:              d.RunID,
			JobName:            d.Spec.Name,
			Mode:               swebench.ModeSteps,
			Concurrency:        concurrency,
			SpeedMultiplier:    speed,
			Seed:               d.Seed,
			SnapshotLoop:       d.Spec.SnapshotLoop,
			Labels:             labels,
			Trajectory:         traj,
			Trajectories:       trajs,
			TrajectoriesByName: trajsByName,
		},
		Client:     client,
		Recorder:   rec,
		Scheduled:  scheduled,
		ParkPolicy: d.Spec.ParkPolicy,
		SleepFunc:  d.SleepFunc,
	}
	return runner.Run(ctx)
}

func loadTrajectoriesDir(dir string) (map[string]*swebench.Trajectory, []*swebench.Trajectory, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("read trajectories_dir %q: %w", dir, err)
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	if len(names) == 0 {
		return nil, nil, fmt.Errorf("trajectories_dir %q contains no *.yaml files", dir)
	}
	byName := make(map[string]*swebench.Trajectory, len(names))
	list := make([]*swebench.Trajectory, 0, len(names))
	for _, name := range names {
		p := filepath.Join(dir, name)
		t, err := swebench.LoadTrajectoryFile(p)
		if err != nil {
			return nil, nil, fmt.Errorf("load trajectory %s: %w", p, err)
		}
		byName[t.Name] = t
		list = append(list, t)
	}
	return byName, list, nil
}

func loadJobSchedule(spec schema.JobSpec) (schema.ScheduledJob, error) {
	sched, err := swebench.ReadSchedule(spec.SchedulePath)
	if err != nil {
		return schema.ScheduledJob{}, fmt.Errorf("load schedule_path %q for job %q: %w", spec.SchedulePath, spec.Name, err)
	}
	var (
		picked schema.ScheduledJob
		found  bool
	)
	for _, sj := range sched.Jobs {
		if sj.Job == spec.Name {
			picked = sj
			found = true
			break
		}
	}
	if !found {
		if len(sched.Jobs) == 1 {
			picked = sched.Jobs[0]
			picked.Job = spec.Name
			found = true
		} else {
			return schema.ScheduledJob{}, fmt.Errorf("schedule_path %q has %d jobs and none named %q", spec.SchedulePath, len(sched.Jobs), spec.Name)
		}
	}
	if spec.StartOffsetMS > 0 && picked.StartOffsetMS == 0 {
		picked.StartOffsetMS = spec.StartOffsetMS
	}
	park := spec.Park
	if park == "" {
		park = spec.ParkPolicy
	}
	if picked.ParkPolicy == "" && park != "" {
		norm, err := schema.NormalizeParkPolicy(park)
		if err != nil {
			return schema.ScheduledJob{}, fmt.Errorf("job %q: %w", spec.Name, err)
		}
		picked.ParkPolicy = norm
	}
	if spec.Prefetch {
		swebench.PopulatePrefetchImages(picked.Steps, spec.LookaheadSteps)
	}
	return picked, nil
}

func sanitizeJobPrefix(name string) string {
	var b strings.Builder
	prevDash := false
	for _, r := range strings.ToLower(name) {
		isAlnum := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if isAlnum {
			b.WriteRune(r)
			prevDash = false
		} else if !prevDash && b.Len() > 0 {
			b.WriteByte('-')
			prevDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

// namespacedEnvClient wraps an swebench.EnvClient to namespace instance IDs and
// returned environment names by jobSpec.Name so concurrent jobs sharing one
// ate-env-api / Substrate atespace never collide.
type namespacedEnvClient struct {
	inner    swebench.EnvClient
	prefix   string
	extToInt sync.Map
}

func newNamespacedEnvClient(inner swebench.EnvClient, jobName string) swebench.EnvClient {
	prefix := sanitizeJobPrefix(jobName)
	if prefix == "" {
		return inner
	}
	return &namespacedEnvClient{inner: inner, prefix: prefix}
}

func (c *namespacedEnvClient) namespaceInstance(instanceID string) string {
	if instanceID == "" || strings.HasPrefix(instanceID, c.prefix+"--") {
		return instanceID
	}
	return c.prefix + "--" + instanceID
}

func (c *namespacedEnvClient) namespaceEnv(envName string) string {
	if envName == "" || strings.HasPrefix(envName, c.prefix+"-") || strings.Contains(envName, "-"+c.prefix+"-") {
		return envName
	}
	return c.prefix + "-" + envName
}

func (c *namespacedEnvClient) resolveInternal(envName string) string {
	if v, ok := c.extToInt.Load(envName); ok {
		return v.(string)
	}
	return envName
}

func (c *namespacedEnvClient) Create(ctx context.Context, image, instanceID string) (swebench.EnvHandle, error) {
	h, err := c.inner.Create(ctx, image, c.namespaceInstance(instanceID))
	if err != nil {
		return h, err
	}
	ext := c.namespaceEnv(h.Name)
	c.extToInt.Store(ext, h.Name)
	h.Name = ext
	return h, nil
}

func (c *namespacedEnvClient) Exec(ctx context.Context, envName, cmd string, timeout time.Duration) (swebench.ExecResult, error) {
	return c.inner.Exec(ctx, c.resolveInternal(envName), cmd, timeout)
}

func (c *namespacedEnvClient) Delete(ctx context.Context, envName string) error {
	return c.inner.Delete(ctx, c.resolveInternal(envName))
}

func (c *namespacedEnvClient) Snapshot(ctx context.Context, envName string) (string, error) {
	return c.inner.Snapshot(ctx, c.resolveInternal(envName))
}

func (c *namespacedEnvClient) Resume(ctx context.Context, snapshot, image, instanceID string) (swebench.EnvHandle, error) {
	h, err := c.inner.Resume(ctx, snapshot, image, c.namespaceInstance(instanceID))
	if err != nil {
		return h, err
	}
	ext := c.namespaceEnv(h.Name)
	c.extToInt.Store(ext, h.Name)
	h.Name = ext
	return h, nil
}
