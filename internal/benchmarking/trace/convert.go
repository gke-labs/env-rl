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

// Package trace converts verbose SDK call traces (trace.jsonl) into replayable
// RL benchmark schedules, placement plans, and trajectories.
package trace

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/agent-substrate/env/internal/benchmarking/schema"
	"github.com/agent-substrate/env/internal/benchmarking/swebench"
	"sigs.k8s.io/yaml"
)

const (
	defaultScenarioName = "traced-scenario"
	defaultJobName      = "traced-job"
	defaultTracedImage  = "gcr.io/substrate/traced@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

// ConvertOptions configures trace-to-schedule and trajectory conversion.
type ConvertOptions struct {
	ScenarioName      string
	DefaultJob        string
	DefaultImage      string
	DefaultParkPolicy schema.ParkPolicy
	EnvImages         map[string]string
	EnvInstances      map[string]string
	// SafeReplayWrites redirects synthetic ("x"*size) write_file operations
	// targeting repository files outside /tmp/ to a deterministic /tmp/ path,
	// skips destructive /r2e_tests hide/restore commands (and reads of an
	// archive that a skipped command created), and guards the /r2e_tests
	// symlink before run_tests.sh so real test suites remain executable during
	// trace replay.
	SafeReplayWrites bool
	// PortableReplay extends SafeReplayWrites to normalize repo-specific paths
	// (/r2e_tests, /testbed, /workspace, /repo, /app) and repo-local test
	// runners to image-agnostic /tmp/ equivalents so traced trajectories can
	// run cleanly on arbitrary primeintswe images while preserving real sandbox
	// load (write_file byte sizes, read_file operations, Step.Think gaps,
	// step_pause_ms, and bounded CPU/sleep/stdout execution).
	PortableReplay bool
	// PaceStartToStart records start-to-start inter-step intervals in Step.Think
	// and sets Trajectory.PaceStartToStart = true so replay subtracts prior step
	// execution time rather than double-counting slow commands on top of think
	// gaps.
	PaceStartToStart bool
}

func (o *ConvertOptions) defaults() {
	if o.ScenarioName == "" {
		o.ScenarioName = defaultScenarioName
	}
	if o.DefaultJob == "" {
		o.DefaultJob = defaultJobName
	}
	if o.DefaultImage == "" {
		o.DefaultImage = defaultTracedImage
	}
}

// KeptCompoundOp identifies a trajectory step whose compound /r2e_tests
// command was kept under -safe-replay-writes so operators know which step to
// inspect or edit.
type KeptCompoundOp struct {
	Trajectory string `json:"trajectory"`
	Step       string `json:"step"`
}

// ConvertStats summarizes transformations applied during trace conversion
// (such as -safe-replay-writes and -portable-replay redirects, removals, and
// normalizations).
type ConvertStats struct {
	RedirectedWrites      int `json:"redirected_writes"`
	RedirectedReads       int `json:"redirected_reads,omitempty"`
	RemovedDestructiveOps int `json:"removed_destructive_ops"`
	// RemovedDependentReads counts read_file operations dropped because a
	// removed destructive command created the file they read.
	RemovedDependentReads int              `json:"removed_dependent_reads"`
	KeptCompoundR2EOps    int              `json:"kept_compound_r2e_ops"`
	GuardedRunTestsOps    int              `json:"guarded_run_tests_ops"`
	NormalizedPortableOps int              `json:"normalized_portable_ops,omitempty"`
	KeptCompoundOps       []KeptCompoundOp `json:"kept_compound_ops,omitempty"`
}

// Any reports whether any safe-replay or portable-replay transformation counter is non-zero.
func (s ConvertStats) Any() bool {
	return s.RedirectedWrites > 0 || s.RedirectedReads > 0 || s.RemovedDestructiveOps > 0 || s.RemovedDependentReads > 0 || s.KeptCompoundR2EOps > 0 || s.GuardedRunTestsOps > 0 || s.NormalizedPortableOps > 0
}

// ConvertedTrace holds the resolved Schedule, PlacementPlan, Trajectories, and
// Instances recovered from a trace.jsonl stream.
type ConvertedTrace struct {
	Schedule         *schema.Schedule
	Placement        *schema.PlacementPlan
	Trajectories     map[string]*swebench.Trajectory
	Representative   *swebench.Trajectory
	Instances        []swebench.Instance
	Stats            ConvertStats
	SafeReplayWrites bool
	PortableReplay   bool
}

type envRollout struct {
	env       string
	firstSeen time.Time
	events    []schema.TraceEvent
	deleted   bool
	suspended bool
}

func eventDuration(ev schema.TraceEvent) time.Duration {
	return time.Duration(math.Round(ev.DurMS * float64(time.Microsecond) * 1000))
}

func eventStart(ev schema.TraceEvent) time.Time {
	return ev.TS.Add(-eventDuration(ev))
}

func eventEnd(ev schema.TraceEvent) time.Time {
	return ev.TS
}

// ConvertTrace reads a single JSONL trace stream via strict schema decoding and
// reconstructs a schema.Schedule, schema.PlacementPlan, and swebench.Trajectory
// set preserving intra-trajectory think times, payload sizes, commands,
// working-set reuse, and inter-step trainer pauses.
func ConvertTrace(r io.Reader, opts ConvertOptions) (*ConvertedTrace, error) {
	return ConvertTraceReaders([]io.Reader{r}, opts)
}

type shardSource struct {
	name string
	open func() (io.ReadCloser, error)
}

// ConvertTraceFiles reads and merges one or more JSONL trace shard files
// sequentially (closing each file before opening the next) before converting
// them into a unified schedule, placement plan, and trajectory set.
func ConvertTraceFiles(paths []string, opts ConvertOptions) (*ConvertedTrace, error) {
	if len(paths) == 0 {
		return nil, errors.New("convert trace: no input trace files provided")
	}
	shards := make([]shardSource, 0, len(paths))
	for _, p := range paths {
		pathCopy := p
		shards = append(shards, shardSource{
			name: pathCopy,
			open: func() (io.ReadCloser, error) {
				f, err := os.Open(pathCopy)
				if err != nil {
					return nil, fmt.Errorf("convert trace: open %s: %w", pathCopy, err)
				}
				return f, nil
			},
		})
	}
	return convertShardSources(shards, opts)
}

// ConvertTraceReaders reads, validates, and chronologically merges events across
// one or more JSONL trace shards before converting them into replayable
// artifacts.
func ConvertTraceReaders(readers []io.Reader, opts ConvertOptions) (*ConvertedTrace, error) {
	if len(readers) == 0 {
		return nil, errors.New("convert trace: no trace streams provided")
	}
	shards := make([]shardSource, len(readers))
	for i, r := range readers {
		readerCopy := r
		shards[i] = shardSource{
			name: fmt.Sprintf("shard %d", i),
			open: func() (io.ReadCloser, error) {
				return io.NopCloser(readerCopy), nil
			},
		}
	}
	return convertShardSources(shards, opts)
}

func convertShardSources(shards []shardSource, opts ConvertOptions) (*ConvertedTrace, error) {
	opts.defaults()
	if len(shards) == 0 {
		return nil, errors.New("convert trace: no trace streams provided")
	}
	var events []schema.TraceEvent
	seenAcrossShards := make(map[string]string)
	for _, sh := range shards {
		rc, err := sh.open()
		if err != nil {
			return nil, err
		}
		raw, rerr := io.ReadAll(rc)
		_ = rc.Close()
		if rerr != nil {
			return nil, fmt.Errorf("convert trace: %s read: %w", sh.name, rerr)
		}
		if len(bytes.TrimSpace(raw)) == 0 {
			continue
		}
		if err := schema.ValidateJSONLAgainstJSONSchema("trace_event.schema.json", bytes.NewReader(raw)); err != nil {
			return nil, fmt.Errorf("convert trace: %s schema validation: %w", sh.name, err)
		}
		shardEvents, err := schema.DecodeJSONLStrict[schema.TraceEvent](bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("convert trace: %s: %w", sh.name, err)
		}
		if len(shards) > 1 {
			shardKeys := make([]string, 0, len(shardEvents))
			for _, ev := range shardEvents {
				b, merr := json.Marshal(ev)
				if merr != nil {
					return nil, fmt.Errorf("convert trace: %s marshal event key: %w", sh.name, merr)
				}
				key := string(b)
				if prev, dup := seenAcrossShards[key]; dup {
					return nil, fmt.Errorf("convert trace: duplicate event in %s (already seen in %s)", sh.name, prev)
				}
				shardKeys = append(shardKeys, key)
			}
			for _, key := range shardKeys {
				seenAcrossShards[key] = sh.name
			}
		}
		events = append(events, shardEvents...)
	}
	if len(events) == 0 {
		return nil, errors.New("convert trace: trace contains no events")
	}
	if len(shards) > 1 {
		sort.SliceStable(events, func(i, j int) bool {
			si, sj := eventStart(events[i]), eventStart(events[j])
			if !si.Equal(sj) {
				return si.Before(sj)
			}
			if !events[i].TS.Equal(events[j].TS) {
				return events[i].TS.Before(events[j].TS)
			}
			return events[i].Env < events[j].Env
		})
	}
	return convertEvents(events, opts)
}

func convertEvents(events []schema.TraceEvent, opts ConvertOptions) (*ConvertedTrace, error) {

	type stepGroup struct {
		stepNum  int
		startTS  time.Time
		endTS    time.Time
		rollouts map[string]*envRollout
	}
	jobSteps := make(map[string]map[int]*stepGroup)
	var jobOrder []string
	seenJob := make(map[string]bool)

	knownEnvImage := make(map[string]string)
	knownEnvInstance := make(map[string]string)
	for k, v := range opts.EnvImages {
		knownEnvImage[k] = v
	}
	for k, v := range opts.EnvInstances {
		knownEnvInstance[k] = v
	}

	for _, ev := range events {
		if ev.Image != "" && strings.Contains(ev.Image, "@sha256:") {
			knownEnvImage[ev.Env] = ev.Image
		}
		if ev.Instance != "" {
			knownEnvInstance[ev.Env] = ev.Instance
		}
		job := ev.Job
		if job == "" {
			job = opts.DefaultJob
		}
		if !seenJob[job] {
			seenJob[job] = true
			jobOrder = append(jobOrder, job)
			jobSteps[job] = make(map[int]*stepGroup)
		}
		stepNum := ev.Step
		if stepNum <= 0 {
			stepNum = 1
		}
		sg, ok := jobSteps[job][stepNum]
		if !ok {
			sg = &stepGroup{
				stepNum:  stepNum,
				rollouts: make(map[string]*envRollout),
			}
			jobSteps[job][stepNum] = sg
		}
		st := eventStart(ev)
		et := eventEnd(ev)
		if sg.startTS.IsZero() || st.Before(sg.startTS) {
			sg.startTS = st
		}
		if sg.endTS.IsZero() || et.After(sg.endTS) {
			sg.endTS = et
		}
		er, ok := sg.rollouts[ev.Env]
		if !ok {
			er = &envRollout{env: ev.Env, firstSeen: st}
			sg.rollouts[ev.Env] = er
		} else if st.Before(er.firstSeen) {
			er.firstSeen = st
		}
		er.events = append(er.events, ev)
		switch ev.Op {
		case "delete":
			er.deleted = true
		case "suspend":
			er.suspended = true
		}
	}

	sched := &schema.Schedule{
		SchemaVersion: schema.SchemaVersion,
		ScenarioName:  opts.ScenarioName,
	}
	placementPlan := &schema.PlacementPlan{
		SchemaVersion: schema.SchemaVersion,
		ScenarioName:  opts.ScenarioName,
	}
	trajectories := make(map[string]*swebench.Trajectory)
	var representative *swebench.Trajectory
	instanceMap := make(map[string]swebench.Instance)
	var instanceOrder []string

	var stats ConvertStats
	for _, job := range jobOrder {
		stepsMap := jobSteps[job]
		stepNums := make([]int, 0, len(stepsMap))
		for s := range stepsMap {
			stepNums = append(stepNums, s)
		}
		sort.Ints(stepNums)

		lastStepForEnv := make(map[string]int)
		sawSuspend := false
		for _, s := range stepNums {
			for envID, er := range stepsMap[s].rollouts {
				lastStepForEnv[envID] = s
				if er.suspended {
					sawSuspend = true
				}
			}
		}

		parkPolicy := opts.DefaultParkPolicy
		if parkPolicy == "" {
			if sawSuspend || len(stepNums) > 1 {
				parkPolicy = schema.ParkSuspendAsync
			} else {
				parkPolicy = schema.ParkDelete
			}
		}

		aliveEnvs := make(map[string]bool)
		sj := schema.ScheduledJob{
			Job:        job,
			ParkPolicy: parkPolicy,
		}
		jp := schema.JobPlacementPlan{
			Job: job,
		}

		for idx, s := range stepNums {
			sg := stepsMap[s]
			envs := make([]*envRollout, 0, len(sg.rollouts))
			for _, er := range sg.rollouts {
				sort.SliceStable(er.events, func(i, j int) bool {
					return eventStart(er.events[i]).Before(eventStart(er.events[j]))
				})
				envs = append(envs, er)
			}
			sort.Slice(envs, func(i, j int) bool {
				if !envs[i].firstSeen.Equal(envs[j].firstSeen) {
					return envs[i].firstSeen.Before(envs[j].firstSeen)
				}
				return envs[i].env < envs[j].env
			})

			schedStep := schema.ScheduledStep{Step: idx + 1}
			if idx+1 < len(stepNums) {
				nextSG := stepsMap[stepNums[idx+1]]
				if pause := nextSG.startTS.Sub(sg.endTS); pause > 0 {
					schedStep.StepPauseMS = float64(pause.Round(time.Microsecond)) / float64(time.Millisecond)
				}
			}

			for rolloutIdx, er := range envs {
				img := knownEnvImage[er.env]
				if img == "" {
					// Give each distinct traced env its own deterministic digest when
					// not explicitly mapped so WorkingSet image matching preserves
					// per-env reuse across steps.
					img = defaultImageForEnv(er.env, opts.DefaultImage)
					knownEnvImage[er.env] = img
				}
				instID := knownEnvInstance[er.env]
				if instID == "" {
					instID = er.env
					knownEnvInstance[er.env] = instID
				}

				if _, exists := instanceMap[instID]; !exists {
					instanceOrder = append(instanceOrder, instID)
					mat, _ := json.Marshal(swebench.CommandTask{
						Kind:       swebench.CommandKind,
						InstanceID: instID,
						Image:      img,
						Command:    "true",
					})
					instanceMap[instID] = swebench.Instance{
						Kind:       swebench.CommandKind,
						InstanceID: instID,
						Image:      img,
						Material:   mat,
					}
				}

				trajName := fmt.Sprintf("%s-s%d-%s", job, idx+1, er.env)
				traj := buildTrajectory(trajName, er.events, opts, &stats)
				trajectories[trajName] = traj
				if representative == nil || len(traj.Steps) > len(representative.Steps) {
					cp := *traj
					cp.Name = opts.ScenarioName
					representative = &cp
				}

				schedStep.Tasks = append(schedStep.Tasks, schema.ScheduledTask{
					InstanceID: instID,
					Image:      img,
					Trajectory: trajName,
					Rollout:    rolloutIdx,
				})

				tp := schema.TaskPlacement{
					Step:       idx + 1,
					InstanceID: instID,
					Rollout:    rolloutIdx,
					EnvID:      er.env,
				}
				if aliveEnvs[er.env] {
					tp.ReuseEnvID = er.env
				}
				if er.deleted || s == lastStepForEnv[er.env] {
					tp.RetireAfter = true
					delete(aliveEnvs, er.env)
				} else {
					aliveEnvs[er.env] = true
				}
				jp.Assignments = append(jp.Assignments, tp)
			}
			sj.Steps = append(sj.Steps, schedStep)
		}

		// Populate PrefetchImages = need(s+1) \ active(s).
		for s := 0; s+1 < len(sj.Steps); s++ {
			active := make(map[string]bool, len(sj.Steps[s].Tasks))
			for _, t := range sj.Steps[s].Tasks {
				active[t.Image] = true
			}
			seen := make(map[string]bool, len(sj.Steps[s+1].Tasks))
			for _, t := range sj.Steps[s+1].Tasks {
				if !active[t.Image] && !seen[t.Image] {
					seen[t.Image] = true
					sj.Steps[s].PrefetchImages = append(sj.Steps[s].PrefetchImages, t.Image)
				}
			}
		}

		sched.Jobs = append(sched.Jobs, sj)
		placementPlan.Jobs = append(placementPlan.Jobs, jp)
	}

	if err := sched.Validate(); err != nil {
		return nil, err
	}
	if err := placementPlan.Validate(); err != nil {
		return nil, err
	}
	if representative == nil {
		return nil, errors.New("convert trace: failed to build representative trajectory")
	}
	if err := representative.Validate(); err != nil {
		return nil, err
	}

	instances := make([]swebench.Instance, 0, len(instanceOrder))
	for _, id := range instanceOrder {
		instances = append(instances, instanceMap[id])
	}

	return &ConvertedTrace{
		Schedule:         sched,
		Placement:        placementPlan,
		Trajectories:     trajectories,
		Representative:   representative,
		Instances:        instances,
		Stats:            stats,
		SafeReplayWrites: opts.SafeReplayWrites || opts.PortableReplay,
		PortableReplay:   opts.PortableReplay,
	}, nil
}

func defaultImageForEnv(envID, fallback string) string {
	repo := fallback
	if at := strings.Index(fallback, "@sha256:"); at > 0 {
		repo = fallback[:at]
	}
	var sum [32]byte
	b := []byte(envID)
	for i := range sum {
		if len(b) > 0 {
			sum[i] = b[i%len(b)] ^ byte(i*31+len(b))
		}
	}
	return fmt.Sprintf("%s@sha256:%x", repo, sum[:])
}

// shellQuoteArg POSIX single-quotes s if it is empty or contains whitespace or
// shell metacharacters, so replaying an argv slice through `sh -c` preserves
// exact argument boundaries (e.g. `bash -c '<script>'`).
func shellQuoteArg(s string) string {
	if s == "" {
		return "''"
	}
	needsQuote := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '/' || c == '.' || c == '_' || c == '-' || c == ':' || c == '@' || c == '+' || c == ',' || c == '=' {
			continue
		}
		needsQuote = true
		break
	}
	if !needsQuote {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// formatTraceCommand formats a traced exec argv slice into a shell command
// string suitable for Step.Run (executed via sh -c). Plain `sh -c <cmd>` is
// unwrapped directly; single-element paths with spaces, `bash -c <script>`,
// and other multi-argument invocations are POSIX-quoted per argument so
// quoting, pipes, and semicolons stay intact. Note: YAML serialization has
// inherent character limits — invalid non-UTF-8 byte sequences are replaced
// with U+FFFD, U+0085 (NEL) becomes a space, and YAML-disallowed control
// characters (such as DEL / U+007F) cause yaml.Marshal to fail with
// "yaml: control characters are not allowed" when writing trajectories.
func formatTraceCommand(argv []string) string {
	if len(argv) == 0 {
		return ""
	}
	if len(argv) == 1 {
		return shellQuoteArg(argv[0])
	}
	if len(argv) == 3 && (argv[0] == "sh" || argv[0] == "/bin/sh") && argv[1] == "-c" {
		return argv[2]
	}
	quoted := make([]string, len(argv))
	for i, a := range argv {
		quoted[i] = shellQuoteArg(a)
	}
	return strings.Join(quoted, " ")
}

// escapeTemplateBraces escapes literal "{{" sequences in traced commands and
// file paths so Go text/template parsing in Trajectory.Render reproduces them
// verbatim instead of treating them as template actions (for example Python
// f-strings or Go templates inside traced shell commands).
func escapeTemplateBraces(s string) string {
	if !strings.Contains(s, "{{") {
		return s
	}
	return strings.ReplaceAll(s, "{{", `{{"{{"}}`)
}

func safeReplayWritePath(orig string) string {
	if orig == "" {
		return orig
	}
	cleaned := path.Clean(orig)
	if strings.HasPrefix(cleaned, "/tmp/") {
		return cleaned
	}
	sum := sha256.Sum256([]byte(cleaned))
	return fmt.Sprintf("/tmp/replay-write-%s.bin", hex.EncodeToString(sum[:6]))
}

func hasDestructiveR2ETestsPattern(cmd string) bool {
	return strings.Contains(cmd, "r2e_tests.tar.gz") ||
		strings.Contains(cmd, "r2e_tests.restore.tar.gz") ||
		strings.Contains(cmd, "rm -rf /r2e_tests")
}

// unwrapShellC extracts the inner script from a formatted `bash -c '...'` or
// `sh -c '...'` command so compound clauses can be inspected.
func unwrapShellC(cmd string) string {
	s := strings.TrimSpace(cmd)
	for _, prefix := range []string{"bash -c ", "/bin/bash -c ", "bash -lc ", "/bin/bash -lc ", "sh -c ", "/bin/sh -c "} {
		if rest, ok := strings.CutPrefix(s, prefix); ok {
			rest = strings.TrimSpace(rest)
			if len(rest) >= 2 && rest[0] == '\'' && rest[len(rest)-1] == '\'' {
				return strings.ReplaceAll(rest[1:len(rest)-1], `'\''`, `'`)
			}
			if len(rest) >= 2 && rest[0] == '"' && rest[len(rest)-1] == '"' {
				return rest[1 : len(rest)-1]
			}
			return rest
		}
	}
	return s
}

// splitShellClauses splits a shell script on top-level command separators
// (&&, ||, ;, newline) to check whether every clause is a standalone r2e_tests
// hide/restore operation.
func splitShellClauses(script string) []string {
	var clauses []string
	var cur strings.Builder
	for i := 0; i < len(script); i++ {
		c := script[i]
		if c == ';' || c == '\n' {
			if t := strings.TrimSpace(cur.String()); t != "" {
				clauses = append(clauses, t)
			}
			cur.Reset()
			continue
		}
		if (c == '&' || c == '|') && i+1 < len(script) && script[i+1] == c {
			if t := strings.TrimSpace(cur.String()); t != "" {
				clauses = append(clauses, t)
			}
			cur.Reset()
			i++
			continue
		}
		cur.WriteByte(c)
	}
	if t := strings.TrimSpace(cur.String()); t != "" {
		clauses = append(clauses, t)
	}
	return clauses
}

// tarCreateArchive returns the archive path of a shell clause that only
// creates a tar archive with short options, such as
// `tar -C / -czf /tmp/a.tar.gz dir` or `tar -czf/tmp/a.tar.gz dir`. It
// accepts only -c, one -f, -C, and the no-argument flags z, j, J, a, Z, v, h,
// p, P, and S, including old-style options without a leading dash in the first
// argument. It strips one matching pair of quotes around a non-dash argument
// or a -C/-f value, and refuses any remaining quote (including quoted
// arguments split on whitespace). It also refuses any other option (including
// other tar modes, long options, and --), an empty option bundle (such as a
// bare - or an empty first argument), a duplicate -f, a missing option
// argument, and any clause containing |, &, `, $, (, ), <, >, \, #, {, or },
// so the caller treats that clause as before.
func tarCreateArchive(clause string) (string, bool) {
	if strings.ContainsAny(clause, "|&`$()<>\\#{}") {
		return "", false
	}
	fields := strings.Fields(clause)
	if len(fields) < 2 || fields[0] != "tar" {
		return "", false
	}
	create := false
	seenFile := false
	archive := ""
	for i := 1; i < len(fields); i++ {
		arg := fields[i]
		if !strings.HasPrefix(arg, "-") {
			var ok bool
			arg, ok = unquoteTarArg(arg)
			if !ok {
				return "", false
			}
		}
		if strings.HasPrefix(arg, "--") {
			return "", false
		}
		dashed := strings.HasPrefix(arg, "-")
		if i > 1 && !dashed {
			continue // An operand.
		}
		bundle := strings.TrimPrefix(arg, "-")
		if len(bundle) == 0 {
			return "", false
		}
		for j := 0; j < len(bundle); j++ {
			opt := bundle[j]
			switch opt {
			case 'c':
				create = true
			case 'z', 'j', 'J', 'a', 'Z', 'v', 'h', 'p', 'P', 'S':
			case 'C', 'f':
				var raw string
				if dashed && j+1 < len(bundle) {
					raw = bundle[j+1:]
					j = len(bundle)
				} else {
					if i+1 >= len(fields) {
						return "", false
					}
					i++
					raw = fields[i]
				}
				val, ok := unquoteTarArg(raw)
				if !ok {
					return "", false
				}
				if opt == 'f' {
					if seenFile {
						return "", false
					}
					seenFile = true
					archive = val
				}
			default:
				return "", false
			}
		}
	}
	if !create || archive == "" || archive == "-" {
		return "", false
	}
	return archive, true
}

// unquoteTarArg strips one matching pair of single or double quotes and
// refuses any remaining quote, such as a quoted path split on whitespace.
func unquoteTarArg(raw string) (string, bool) {
	if len(raw) >= 2 && (raw[0] == '\'' || raw[0] == '"') && raw[len(raw)-1] == raw[0] {
		raw = raw[1 : len(raw)-1]
	}
	if strings.ContainsAny(raw, `'"`) {
		return "", false
	}
	return raw, true
}

// createdArchives returns the cleaned absolute paths of the archives written
// by the clauses of cmd that tarCreateArchive accepts.
func createdArchives(cmd string) []string {
	var out []string
	for _, cl := range splitShellClauses(unwrapShellC(cmd)) {
		if archive, ok := tarCreateArchive(cl); ok && path.IsAbs(archive) {
			out = append(out, path.Clean(archive))
		}
	}
	return out
}

// classifyR2ETestsOp reports whether cmd is a standalone destructive
// /r2e_tests hide/restore command (safe to remove) vs a compound command that
// also performs other work such as running tests (kept, not removed). A
// command that only creates archives under /tmp/ removes nothing, so it is
// neither.
func classifyR2ETestsOp(cmd string) (standaloneDestructive, compoundDestructive bool) {
	if !hasDestructiveR2ETestsPattern(cmd) {
		return false, false
	}
	clauses := splitShellClauses(unwrapShellC(cmd))
	if len(clauses) == 0 {
		return false, false
	}
	createOnly := true
	for _, cl := range clauses {
		archive, ok := tarCreateArchive(cl)
		if !ok || !strings.HasPrefix(path.Clean(archive), "/tmp/") {
			createOnly = false
			break
		}
	}
	if createOnly {
		return false, false
	}
	for _, cl := range clauses {
		if strings.Contains(cl, "run_tests.sh") || !strings.Contains(cl, "r2e_tests") {
			return false, true
		}
	}
	return true, false
}

func guardR2ETestsCommand(cmd string) (string, bool) {
	if !strings.Contains(cmd, "run_tests.sh") {
		return cmd, false
	}
	return "if [ ! -e /r2e_tests ] && [ -d /testbed/r2e_tests ]; then ln -sfn /testbed/r2e_tests /r2e_tests; fi && " + cmd, true
}

var portableRepoPrefixes = []struct {
	from string
	to   string
}{
	{"/r2e_tests", "/tmp/portable-replay/r2e_tests"},
	{"/testbed", "/tmp/portable-replay/testbed"},
	{"/workspace", "/tmp/portable-replay/workspace"},
	{"/repo", "/tmp/portable-replay/repo"},
	{"/app", "/tmp/portable-replay/app"},
}

func isRepoSpecificPath(p string) bool {
	if p == "" {
		return false
	}
	cleaned := path.Clean(p)
	if cleaned == "/tmp" || strings.HasPrefix(cleaned, "/tmp/") {
		return false
	}
	if !strings.HasPrefix(cleaned, "/") {
		return true
	}
	for _, pref := range portableRepoPrefixes {
		if cleaned == pref.from || strings.HasPrefix(cleaned, pref.from+"/") {
			return true
		}
	}
	return false
}

func portableReadPath(orig string) string {
	cleaned := path.Clean(orig)
	sum := sha256.Sum256([]byte(cleaned))
	return fmt.Sprintf("/tmp/portable-read-%s.bin", hex.EncodeToString(sum[:6]))
}

func isPathPrefixBoundaryBefore(b byte) bool {
	return !((b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '.' || b == '-' || b == '/')
}

func isPathPrefixBoundaryAfter(b byte) bool {
	return b == '/' || b == ' ' || b == '\t' || b == '\n' || b == '\'' || b == '"' || b == ')' || b == ';' || b == '&' || b == '|' || b == ',' || b == ':' || b == '`' || b == '>'
}

func normalizePortablePaths(cmd string) (string, bool) {
	out := cmd
	changed := false
	for _, pref := range portableRepoPrefixes {
		var b strings.Builder
		i := 0
		for i < len(out) {
			idx := strings.Index(out[i:], pref.from)
			if idx < 0 {
				b.WriteString(out[i:])
				break
			}
			pos := i + idx
			beforeOK := pos == 0 || isPathPrefixBoundaryBefore(out[pos-1])
			afterPos := pos + len(pref.from)
			afterOK := afterPos == len(out) || isPathPrefixBoundaryAfter(out[afterPos])
			if beforeOK && afterOK {
				b.WriteString(out[i:pos])
				b.WriteString(pref.to)
				i = afterPos
				changed = true
			} else {
				b.WriteString(out[i : pos+len(pref.from)])
				i = pos + len(pref.from)
			}
		}
		out = b.String()
	}
	return out, changed
}

func isRepoLocalTestRunner(cmd string) bool {
	clauses := splitShellClauses(unwrapShellC(cmd))
	for _, cl := range clauses {
		if strings.Contains(cl, "run_tests.sh") {
			return true
		}
		fields := strings.Fields(cl)
		// Strip leading env assignments (KEY=VAL) and wrapper commands (env, timeout, bash, sh).
		i := 0
		for i < len(fields) {
			tok := fields[i]
			if strings.Contains(tok, "=") && !strings.HasPrefix(tok, "-") && !strings.HasPrefix(tok, "/") {
				i++
				continue
			}
			base := path.Base(tok)
			if base == "env" || base == "bash" || base == "sh" || base == "timeout" {
				i++
				if base == "timeout" && i < len(fields) {
					i++ // skip duration arg
				}
				continue
			}
			break
		}
		if i >= len(fields) {
			continue
		}
		base := path.Base(fields[i])
		switch base {
		case "pytest", "py.test", "nosetests", "tox", "run_tests":
			return true
		case "python", "python3":
			if i+2 < len(fields) && fields[i+1] == "-m" && (fields[i+2] == "pytest" || fields[i+2] == "unittest") {
				return true
			}
		case "go", "cargo", "npm", "yarn", "pnpm", "mvn", "gradle", "gradlew":
			if i+1 < len(fields) && fields[i+1] == "test" {
				return true
			}
		}
	}
	return false
}

func portableTestRunnerCommand(durMS float64) string {
	// Preserve real sandbox load with bounded CPU work, bounded sleep
	// proportional to traced DurMS, and real stdout output.
	sleepPart := ""
	if durMS > 0 {
		clamped := durMS
		if clamped > 5000 {
			clamped = 5000
		}
		if clamped < 1 {
			clamped = 1
		}
		sleepPart = fmt.Sprintf(" && sleep %.3f", clamped/1000.0)
	}
	return fmt.Sprintf(
		"mkdir -p /tmp/portable-replay/testbed /tmp/portable-replay/r2e_tests && dd if=/dev/zero bs=4096 count=64 2>/dev/null | cksum >/dev/null%s && printf 'portable-replay: test-runner workload (traced_dur_ms=%.0f)\\n'",
		sleepPart, math.Max(durMS, 0),
	)
}

func buildTrajectory(name string, events []schema.TraceEvent, opts ConvertOptions, stats *ConvertStats) *swebench.Trajectory {
	var steps []swebench.Step
	var prevActionStart time.Time
	var prevActionEnd time.Time
	lastRunIdx := -1
	safeWrites := opts.SafeReplayWrites || opts.PortableReplay
	redirected := make(map[string]string)
	// removedOutputs holds the archives that removed destructive commands
	// created. A replay does not have them until a kept step writes them.
	removedOutputs := make(map[string]bool)
	portableReads := make(map[string]int)
	var portableReadOrder []string
	needsPortableDirs := false

	computeThink := func(st time.Time) time.Duration {
		ref := prevActionEnd
		if opts.PaceStartToStart {
			ref = prevActionStart
		}
		if !ref.IsZero() {
			if gap := st.Sub(ref); gap > 0 {
				return gap.Round(time.Microsecond)
			}
		}
		return 0
	}

	for _, ev := range events {
		st := eventStart(ev)
		et := eventEnd(ev)

		switch ev.Op {
		case "write_file", "write":
			origPath := ev.Path
			if origPath == "" {
				origPath = "/tmp/traced-payload"
			}
			writePath := origPath
			if safeWrites {
				cleaned := path.Clean(origPath)
				delete(removedOutputs, cleaned)
				writePath = safeReplayWritePath(origPath)
				if writePath != cleaned {
					redirected[origPath] = writePath
					redirected[cleaned] = writePath
					if stats != nil {
						stats.RedirectedWrites++
					}
				}
			}
			size := int(ev.Bytes)
			if size < 0 {
				size = 0
			}
			think := computeThink(st)
			steps = append(steps, swebench.Step{
				Name:  fmt.Sprintf("step-%d-write", len(steps)+1),
				Think: swebench.Duration(think),
				Write: &swebench.WriteSpec{
					// Write.Path is literal (not rendered via text/template), unlike Run and Read.Path.
					Path:    writePath,
					Content: strings.Repeat("x", size),
				},
			})
			prevActionStart = st
			prevActionEnd = et
		case "read_file", "read":
			readPath := ev.Path
			if readPath == "" {
				continue
			}
			if safeWrites {
				if removedOutputs[path.Clean(readPath)] {
					if stats != nil {
						stats.RemovedDependentReads++
					}
					continue
				}
				if mapped, ok := redirected[readPath]; ok {
					readPath = mapped
				} else if mapped, ok := redirected[path.Clean(readPath)]; ok {
					readPath = mapped
				} else if opts.PortableReplay && isRepoSpecificPath(readPath) {
					mapped := portableReadPath(readPath)
					readSize := int(ev.Bytes)
					if readSize < 0 {
						readSize = 0
					}
					if prev, exists := portableReads[mapped]; !exists {
						portableReads[mapped] = readSize
						portableReadOrder = append(portableReadOrder, mapped)
					} else if readSize > prev {
						portableReads[mapped] = readSize
					}
					readPath = mapped
					if stats != nil {
						stats.RedirectedReads++
					}
				}
			}
			think := computeThink(st)
			steps = append(steps, swebench.Step{
				Name:  fmt.Sprintf("step-%d-read", len(steps)+1),
				Think: swebench.Duration(think),
				Read: &swebench.ReadSpec{
					Path: escapeTemplateBraces(readPath),
				},
			})
			prevActionStart = st
			prevActionEnd = et
		case "shell", "start_process", "run", "exec":
			cmd := formatTraceCommand(ev.Command)
			stepName := fmt.Sprintf("step-%d-run", len(steps)+1)
			if safeWrites {
				standalone, compound := classifyR2ETestsOp(cmd)
				if standalone {
					if stats != nil {
						stats.RemovedDestructiveOps++
					}
					for _, archive := range createdArchives(cmd) {
						removedOutputs[archive] = true
					}
					continue
				}
				for _, archive := range createdArchives(cmd) {
					delete(removedOutputs, archive)
				}
				if opts.PortableReplay {
					if isRepoLocalTestRunner(cmd) {
						cmd = portableTestRunnerCommand(ev.DurMS)
						needsPortableDirs = true
						if stats != nil {
							stats.NormalizedPortableOps++
						}
					} else {
						normCmd, changed := normalizePortablePaths(cmd)
						if changed {
							cmd = normCmd
							needsPortableDirs = true
							if stats != nil {
								stats.NormalizedPortableOps++
							}
						}
					}
				} else {
					if compound && stats != nil {
						stats.KeptCompoundR2EOps++
						stats.KeptCompoundOps = append(stats.KeptCompoundOps, KeptCompoundOp{
							Trajectory: name,
							Step:       stepName,
						})
					}
					var guarded bool
					cmd, guarded = guardR2ETestsCommand(cmd)
					if guarded && stats != nil {
						stats.GuardedRunTestsOps++
					}
				}
			}
			if cmd == "" {
				cmd = "true"
			}
			think := computeThink(st)
			lastRunIdx = len(steps)
			steps = append(steps, swebench.Step{
				Name:  stepName,
				Think: swebench.Duration(think),
				Run:   escapeTemplateBraces(cmd),
			})
			prevActionStart = st
			prevActionEnd = et
		}
	}

	if len(steps) == 0 {
		steps = append(steps, swebench.Step{
			Name:   "step-1-noop",
			Run:    "true",
			Reward: true,
		})
	} else if lastRunIdx >= 0 {
		steps[lastRunIdx].Reward = true
	}

	var setup []swebench.Step
	if opts.PortableReplay && (needsPortableDirs || len(portableReadOrder) > 0) {
		var setupParts []string
		setupParts = append(setupParts, "mkdir -p /tmp/portable-replay/testbed /tmp/portable-replay/r2e_tests /tmp/portable-replay/workspace /tmp/portable-replay/repo /tmp/portable-replay/app")
		for _, p := range portableReadOrder {
			sz := portableReads[p]
			if sz == 0 {
				setupParts = append(setupParts, fmt.Sprintf(": > %s", p))
			} else {
				setupParts = append(setupParts, fmt.Sprintf("(truncate -s %d %s 2>/dev/null || dd if=/dev/zero of=%s bs=1 count=%d 2>/dev/null)", sz, p, p, sz))
			}
		}
		setup = append(setup, swebench.Step{
			Name: "setup-portable-replay",
			Run:  strings.Join(setupParts, " && "),
		})
	}

	return &swebench.Trajectory{
		Name:             name,
		Setup:            setup,
		Steps:            steps,
		PaceStartToStart: opts.PaceStartToStart,
	}
}

// WriteConvertedArtifacts writes the converted schedule.json, placement.json,
// trajectory.yaml, per-rollout trajectories/*.yaml, and instances.jsonl to dir.
func WriteConvertedArtifacts(dir string, conv *ConvertedTrace) error {
	if conv == nil || conv.Schedule == nil || conv.Representative == nil {
		return errors.New("converted trace is incomplete")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	schedPath := filepath.Join(dir, "schedule.json")
	if err := swebench.WriteSchedule(schedPath, conv.Schedule); err != nil {
		return fmt.Errorf("write schedule.json: %w", err)
	}

	if conv.Placement != nil {
		if err := conv.Placement.Validate(); err != nil {
			return fmt.Errorf("validate placement.json: %w", err)
		}
		placeBytes, err := json.MarshalIndent(conv.Placement, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal placement.json: %w", err)
		}
		placeBytes = append(placeBytes, '\n')
		if err := os.WriteFile(filepath.Join(dir, "placement.json"), placeBytes, 0o644); err != nil {
			return fmt.Errorf("write placement.json: %w", err)
		}
	}

	if err := conv.Representative.Validate(); err != nil {
		return fmt.Errorf("validate representative trajectory: %w", err)
	}
	trajBytes, err := yaml.Marshal(conv.Representative)
	if err != nil {
		return fmt.Errorf("marshal trajectory.yaml: %w", err)
	}
	trajPath := filepath.Join(dir, "trajectory.yaml")
	if err := os.WriteFile(trajPath, trajBytes, 0o644); err != nil {
		return fmt.Errorf("write trajectory.yaml: %w", err)
	}

	if len(conv.Trajectories) > 0 {
		trajDir := filepath.Join(dir, "trajectories")
		if err := os.MkdirAll(trajDir, 0o755); err != nil {
			return err
		}
		names := make([]string, 0, len(conv.Trajectories))
		for name := range conv.Trajectories {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			tb, err := yaml.Marshal(conv.Trajectories[name])
			if err != nil {
				return fmt.Errorf("marshal trajectory %s: %w", name, err)
			}
			if err := os.WriteFile(filepath.Join(trajDir, name+".yaml"), tb, 0o644); err != nil {
				return fmt.Errorf("write trajectory %s: %w", name, err)
			}
		}
	}

	if len(conv.Instances) > 0 {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		for _, in := range conv.Instances {
			if err := enc.Encode(in); err != nil {
				return fmt.Errorf("encode instances.jsonl: %w", err)
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "instances.jsonl"), buf.Bytes(), 0o644); err != nil {
			return fmt.Errorf("write instances.jsonl: %w", err)
		}
	}

	if conv.SafeReplayWrites || conv.PortableReplay || conv.Stats.Any() {
		statsBytes, err := json.MarshalIndent(conv.Stats, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal convert-stats.json: %w", err)
		}
		statsBytes = append(statsBytes, '\n')
		if err := os.WriteFile(filepath.Join(dir, "convert-stats.json"), statsBytes, 0o644); err != nil {
			return fmt.Errorf("write convert-stats.json: %w", err)
		}
	}

	return nil
}
