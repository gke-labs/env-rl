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
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"time"

	"sigs.k8s.io/yaml"
)

//go:embed trajectories/*
var trajectoryFS embed.FS

// DefaultTrajectory is the built-in trajectory used when none is given.
const DefaultTrajectory = "swebench-gold"

// phaseGrade is the only Step.Phase value: the phase SandboxHandle.exec
// records in ate_env_client_grade_seconds.
const phaseGrade = "grade"

// Duration is a time.Duration that decodes from a string such as "1s".
type Duration time.Duration

// UnmarshalJSON accepts a quoted Go duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	s, err := strconv.Unquote(string(b))
	if err != nil {
		return fmt.Errorf("duration must be a quoted string like \"500ms\": %s", string(b))
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON writes the duration back as a string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return []byte(strconv.Quote(time.Duration(d).String())), nil
}

// WriteSpec puts a file into the sandbox. Content is a template over the
// Instance, so a step can write the gold patch or the eval script.
type WriteSpec struct {
	Path    string `json:"path"`
	Content string `json:"content"`
	// File names a file next to the trajectory whose contents become
	// Content when the trajectory is loaded: a built-in asset for built-in
	// trajectories, a path relative to the YAML file otherwise. File
	// contents are written as they are; only inline Content is a template.
	File string `json:"file,omitempty"`
	// Mode is an octal file mode string; empty means 0644.
	Mode string `json:"mode,omitempty"`

	// raw marks Content as loaded from File, so Render leaves it alone.
	raw bool
}

// FileMode parses Mode.
func (w WriteSpec) FileMode() (fs.FileMode, error) {
	if w.Mode == "" {
		return 0o644, nil
	}
	v, err := strconv.ParseUint(w.Mode, 8, 32)
	if err != nil {
		return 0, fmt.Errorf("mode %q: %w", w.Mode, err)
	}
	return fs.FileMode(v), nil
}

// ReadSpec reads a file from the sandbox (used when replaying traced read_file
// operations). Path may be a text/template evaluated against the Instance.
type ReadSpec struct {
	Path string `json:"path"`
}

// Step is one action of a trajectory: exactly one of Run, Write, or Read. Run,
// Write.Content, and Read.Path are text/template strings evaluated against the
// Instance.
type Step struct {
	Name  string     `json:"name"`
	Run   string     `json:"run,omitempty"`
	Write *WriteSpec `json:"write,omitempty"`
	Read  *ReadSpec  `json:"read,omitempty"`
	// Think is the simulated model latency before the step (an RL rollout
	// waits for the policy between commands).
	Think Duration `json:"think,omitempty"`
	// Timeout bounds a Run step; zero means the runner's default. A step
	// the guest kills at its timeout fails the task, reward step or not.
	Timeout Duration `json:"timeout,omitempty"`
	// ExpectExit, when set, fails the task if the exit code differs. A
	// Reward step never fails the task on exit code: its output or exit
	// code decides the reward.
	ExpectExit *int `json:"expect_exit,omitempty"`
	// Reward marks the step that decides the task reward: the dataset
	// adapter's Grader parses its output when present, falling back to 1
	// when the step exits 0 and 0 otherwise. At most one step per
	// trajectory.
	Reward bool `json:"reward,omitempty"`
	// Phase names what a Run step is for in the client metrics: "grade"
	// marks the command that runs the tests, which the Python driver
	// (run_fleet_bench.py) passes to SandboxHandle.exec so it lands in
	// ate_env_client_grade_seconds. Empty means no phase.
	Phase string `json:"phase,omitempty"`

	// thinkTemplate holds an unrendered {{var ...}} duration expression from
	// YAML until Render resolves it into Think.
	thinkTemplate string
}

type rawThink struct {
	dur  Duration
	tmpl string
}

func (rt *rawThink) UnmarshalJSON(b []byte) error {
	if s, err := strconv.Unquote(string(b)); err == nil && strings.Contains(s, "{{") {
		rt.tmpl = s
		return nil
	}
	return rt.dur.UnmarshalJSON(b)
}

// UnmarshalJSON decodes a Step while preserving DisallowUnknownFields and
// allowing Step.Think to carry a {{var ...}} template string before Render.
func (s *Step) UnmarshalJSON(b []byte) error {
	type stepAlias Step
	var aux struct {
		stepAlias
		Think rawThink `json:"think,omitempty"`
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	*s = Step(aux.stepAlias)
	s.Think = aux.Think.dur
	s.thinkTemplate = aux.Think.tmpl
	return nil
}

// Trajectory is the scripted rollout replayed in every environment.
type Trajectory struct {
	Name string `json:"name"`
	// Setup runs once per environment, before its first rollout, for
	// example to record the image's working state as the baseline that
	// Reset returns to.
	Setup []Step `json:"setup,omitempty"`
	// Reset runs before Steps on every later step an environment survives
	// into, so a rollout starts from the image's state again (the gold patch
	// cannot be applied twice).
	Reset []Step `json:"reset,omitempty"`
	Steps []Step `json:"steps"`
	// PaceStartToStart interprets each step's Think as the target start-to-start
	// interval from the previous step's start rather than an unconditional
	// post-completion sleep: replay subtracts the prior step's actual duration
	// from Think (clamped at 0), preventing slow replay commands from inflating
	// inter-step cadence.
	PaceStartToStart bool `json:"pace_start_to_start,omitempty"`
	// Vars are the operator's -set KEY=VALUE values, read by the var
	// template function; not part of the YAML.
	Vars map[string]string `json:"-"`
}

// Names lists the built-in trajectories.
func Names() []string {
	entries, err := fs.ReadDir(trajectoryFS, "trajectories")
	if err != nil {
		return nil
	}
	var names []string
	for _, e := range entries {
		if n, ok := strings.CutSuffix(e.Name(), ".yaml"); ok {
			names = append(names, n)
		}
	}
	return names
}

// LoadTrajectoryFile reads and parses a trajectory YAML file from disk without
// falling back to built-in trajectories, preserving OS errors such as EACCES
// or ENOENT.
func LoadTrajectoryFile(path string) (*Trajectory, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(path)
	return parseWithAssets(data, func(name string) ([]byte, error) {
		return os.ReadFile(filepath.Join(dir, name))
	})
}

// LoadTrajectory returns a built-in trajectory by name or one read from a
// file when source names an existing path. Empty means DefaultTrajectory.
func LoadTrajectory(source string) (*Trajectory, error) {
	if source == "" {
		source = DefaultTrajectory
	}
	if data, err := os.ReadFile(source); err == nil {
		dir := filepath.Dir(source)
		return parseWithAssets(data, func(name string) ([]byte, error) {
			return os.ReadFile(filepath.Join(dir, name))
		})
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read trajectory %q: %w", source, err)
	}
	if source == CommandTrajectoryName {
		return ParseTrajectory([]byte(CommandAdapter{}.DefaultTrajectory()))
	}
	data, err := trajectoryFS.ReadFile("trajectories/" + source + ".yaml")
	if err != nil {
		return nil, fmt.Errorf("no file or built-in trajectory %q (built-in: %s)", source, strings.Join(Names(), ", "))
	}
	return parseWithAssets(data, func(name string) ([]byte, error) {
		return trajectoryFS.ReadFile("trajectories/" + name)
	})
}

// parseWithAssets parses the trajectory and resolves every write.file
// through read, so the loaded trajectory carries its contents.
func parseWithAssets(data []byte, read func(name string) ([]byte, error)) (*Trajectory, error) {
	t, err := ParseTrajectory(data)
	if err != nil {
		return nil, err
	}
	for _, steps := range [][]Step{t.Setup, t.Reset, t.Steps} {
		for i := range steps {
			w := steps[i].Write
			if w == nil || w.File == "" {
				continue
			}
			if !plainFileName(w.File) {
				return nil, fmt.Errorf("trajectory %s step %s: write.file must be a plain file name", t.Name, steps[i].Name)
			}
			b, err := read(w.File)
			if err != nil {
				return nil, fmt.Errorf("trajectory %s step %s: %w", t.Name, steps[i].Name, err)
			}
			w.Content = string(b)
			w.File = ""
			w.raw = true
		}
	}
	return t, nil
}

// plainFileName reports whether name is a bare file name: no directory, no
// "..", which is all a write.file may name.
func plainFileName(name string) bool {
	return name != "" && !strings.Contains(name, "/") && !strings.Contains(name, "..")
}

// TrajectoryAssets returns the files the write steps of the trajectory at
// path name, each once, sorted: what must travel next to the file when it is
// copied somewhere else (run-in-cluster.sh bakes them into the loader image).
// The names are checked the way LoadTrajectory checks them.
func TrajectoryAssets(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	t, err := ParseTrajectory(data)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, steps := range [][]Step{t.Setup, t.Reset, t.Steps} {
		for i := range steps {
			w := steps[i].Write
			if w == nil || w.File == "" {
				continue
			}
			if !plainFileName(w.File) {
				return nil, fmt.Errorf("trajectory %s step %s: write.file must be a plain file name", t.Name, steps[i].Name)
			}
			names = append(names, w.File)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

// ParseTrajectory decodes and validates a YAML trajectory.
func ParseTrajectory(data []byte) (*Trajectory, error) {
	var t Trajectory
	if err := yaml.UnmarshalStrict(data, &t); err != nil {
		return nil, fmt.Errorf("decode trajectory: %w", err)
	}
	if err := t.Validate(); err != nil {
		return nil, err
	}
	return &t, nil
}

// Validate checks the trajectory's shape without rendering it.
func (t *Trajectory) Validate() error {
	if t.Name == "" {
		return errors.New("trajectory: name is required")
	}
	if len(t.Steps) == 0 {
		return fmt.Errorf("trajectory %s: at least one step is required", t.Name)
	}
	rewards := 0
	for _, s := range t.Steps {
		if err := s.validate(); err != nil {
			return fmt.Errorf("trajectory %s: %w", t.Name, err)
		}
		if s.Reward {
			rewards++
		}
	}
	if rewards > 1 {
		return fmt.Errorf("trajectory %s: more than one reward step", t.Name)
	}
	for section, steps := range map[string][]Step{"setup": t.Setup, "reset": t.Reset} {
		for _, s := range steps {
			if err := s.validate(); err != nil {
				return fmt.Errorf("trajectory %s %s: %w", t.Name, section, err)
			}
			if s.Reward {
				return fmt.Errorf("trajectory %s %s: step %s cannot be a reward step", t.Name, section, s.Name)
			}
		}
	}
	return nil
}

func (s Step) validate() error {
	if s.Name == "" {
		return errors.New("step without a name")
	}
	actions := 0
	if s.Run != "" {
		actions++
	}
	if s.Write != nil {
		actions++
	}
	if s.Read != nil {
		actions++
	}
	switch {
	case actions > 1:
		return fmt.Errorf("step %s: run, write, and read are exclusive", s.Name)
	case actions == 0:
		return fmt.Errorf("step %s: one of run, write, or read is required", s.Name)
	case s.Write != nil && s.Write.Path == "":
		return fmt.Errorf("step %s: write.path is required", s.Name)
	case s.Write != nil && s.Write.File != "" && s.Write.Content != "":
		return fmt.Errorf("step %s: write.file and write.content are exclusive", s.Name)
	case s.Read != nil && s.Read.Path == "":
		return fmt.Errorf("step %s: read.path is required", s.Name)
	case (s.Write != nil || s.Read != nil) && (s.Reward || s.ExpectExit != nil || s.Phase != ""):
		return fmt.Errorf("step %s: reward, expect_exit and phase apply to run steps only", s.Name)
	case s.Phase != "" && s.Phase != phaseGrade:
		return fmt.Errorf("step %s: phase %q: want %q or none", s.Name, s.Phase, phaseGrade)
	}
	if s.Write != nil {
		if _, err := s.Write.FileMode(); err != nil {
			return fmt.Errorf("step %s: %w", s.Name, err)
		}
	}
	if s.Think < 0 || s.Timeout < 0 {
		return fmt.Errorf("step %s: think and timeout cannot be negative", s.Name)
	}
	return nil
}

// Grades reports whether the trajectory uses the instance's grading
// material for any of the given dataset kinds (defaulting to DefaultKind when
// no kinds are specified; for SWE-bench, a step references the eval script or
// the log parser, or hands the whole instance to a script). Adapter lookups are
// snapshotted before invoking Adapter.Grades so a recursive AdapterFor inside
// an adapter cannot deadlock on adaptersMu.
func (t *Trajectory) Grades(kinds ...string) bool {
	if len(kinds) == 0 {
		kinds = []string{DefaultKind}
	}
	snapshot := make([]Adapter, 0, len(kinds))
	adaptersMu.RLock()
	for _, k := range kinds {
		if k == "" {
			k = DefaultKind
		}
		if a := adapters[k]; a != nil {
			snapshot = append(snapshot, a)
		}
	}
	adaptersMu.RUnlock()
	for _, a := range snapshot {
		if a.Grades(t) {
			return true
		}
	}
	return false
}

// HasReward reports whether a step decides the task reward.
func (t *Trajectory) HasReward() bool {
	for _, s := range t.Steps {
		if s.Reward {
			return true
		}
	}
	return false
}

// HasReadSteps reports whether t contains any Step.Read action in Setup,
// Reset, or Steps.
func (t *Trajectory) HasReadSteps() bool {
	if t == nil {
		return false
	}
	for _, list := range [][]Step{t.Setup, t.Reset, t.Steps} {
		for _, s := range list {
			if s.Read != nil {
				return true
			}
		}
	}
	return false
}

// Render evaluates every template in the trajectory against in and returns
// the concrete copy to replay. The original is not modified.
func (t *Trajectory) Render(in Instance) (*Trajectory, error) {
	return t.render(in, nil)
}

// VarsUsed renders t for in and returns the value each var call read, the
// -set value or the default: the loader records them as the run's set.KEY
// labels and refuses a -set key that no trajectory reads.
func (t *Trajectory) VarsUsed(in Instance) (map[string]string, error) {
	used := map[string]string{}
	if _, err := t.render(in, used); err != nil {
		return nil, err
	}
	return used, nil
}

func (t *Trajectory) render(in Instance, used map[string]string) (*Trajectory, error) {
	a := AdapterFor(in.Kind)
	if a == nil {
		return nil, fmt.Errorf("swebench: unknown dataset kind %q", in.Kind)
	}
	data, err := a.TemplateData(in)
	if err != nil {
		return nil, fmt.Errorf("trajectory %s instance %s: %w", t.Name, in.InstanceID, err)
	}
	out := &Trajectory{Name: t.Name, PaceStartToStart: t.PaceStartToStart, Vars: t.Vars}
	funcs := templateFuncs(t.Vars, used, true)
	rawFuncs := templateFuncs(t.Vars, used, false)
	if out.Setup, err = renderSteps(t.Name, t.Setup, data, funcs, rawFuncs); err != nil {
		return nil, err
	}
	if out.Reset, err = renderSteps(t.Name, t.Reset, data, funcs, rawFuncs); err != nil {
		return nil, err
	}
	if out.Steps, err = renderSteps(t.Name, t.Steps, data, funcs, rawFuncs); err != nil {
		return nil, err
	}
	return out, nil
}

func renderSteps(tname string, steps []Step, data any, funcs, rawFuncs template.FuncMap) ([]Step, error) {
	out := make([]Step, len(steps))
	for i, s := range steps {
		r := s
		var err error
		if r.Run, err = renderText(s.Run, data, funcs); err != nil {
			return nil, fmt.Errorf("trajectory %s step %s run: %w", tname, s.Name, err)
		}
		if s.thinkTemplate != "" {
			raw, err := renderText(s.thinkTemplate, data, rawFuncs)
			if err != nil {
				return nil, fmt.Errorf("trajectory %s step %s think: %w", tname, s.Name, err)
			}
			d, err := time.ParseDuration(raw)
			if err != nil {
				return nil, fmt.Errorf("trajectory %s step %s think %q: %w", tname, s.Name, raw, err)
			}
			if d < 0 {
				return nil, fmt.Errorf("trajectory %s step %s: think cannot be negative", tname, s.Name)
			}
			r.Think = Duration(d)
			r.thinkTemplate = ""
		}
		if s.Write != nil {
			w := *s.Write
			if !w.raw {
				if w.Content, err = renderText(s.Write.Content, data, funcs); err != nil {
					return nil, fmt.Errorf("trajectory %s step %s write: %w", tname, s.Name, err)
				}
			}
			r.Write = &w
		}
		if s.Read != nil {
			rd := *s.Read
			if rd.Path, err = renderText(s.Read.Path, data, rawFuncs); err != nil {
				return nil, fmt.Errorf("trajectory %s step %s read: %w", tname, s.Name, err)
			}
			r.Read = &rd
		}
		out[i] = r
	}
	return out, nil
}

// templateFuncs returns the functions available in step templates. json
// renders a value as JSON, for handing an instance's fields to a script in
// the sandbox. var reads an operator value (-set KEY=VALUE): the value when
// set, else the default given as the second argument, else an error, so a
// workload names its knobs and their defaults in one place. When quoteShell is
// true, the value comes back as one single-quoted shell word, so a step writes
// {{var "X"}} bare and a value with quotes or spaces cannot change the
// command. used, when non-nil, collects the value each name resolved to.
func templateFuncs(vars map[string]string, used map[string]string, quoteShell bool) template.FuncMap {
	return template.FuncMap{
		"json": func(v any) (string, error) {
			b, err := json.Marshal(v)
			return string(b), err
		},
		"var": func(name string, def ...string) (string, error) {
			if len(def) > 1 {
				return "", fmt.Errorf("var %s: one default at most, got %d", name, len(def))
			}
			v, ok := vars[name]
			if !ok && len(def) > 0 {
				v, ok = def[0], true
			}
			if !ok {
				return "", fmt.Errorf("variable %s is not set and has no default; pass -set %s=VALUE", name, name)
			}
			if used != nil {
				used[name] = v
			}
			if !quoteShell {
				return v, nil
			}
			return shellQuote(v), nil
		},
	}
}

// shellQuote makes s one shell word: single-quoted, with every quote inside
// closed, escaped and reopened.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func renderText(text string, data any, funcs template.FuncMap) (string, error) {
	if !strings.Contains(text, "{{") {
		return text, nil
	}
	tmpl, err := template.New("step").Option("missingkey=error").Funcs(funcs).Parse(text)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}
