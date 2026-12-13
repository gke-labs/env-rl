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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBuiltinTrajectoriesLoadAndRender(t *testing.T) {
	names := Names()
	if len(names) == 0 {
		t.Fatal("no built-in trajectories")
	}
	in := Instance{InstanceID: "x", Image: "reg/img@" + goodDigest, Patch: "PATCH", EvalScript: "EVAL"}
	for _, n := range names {
		tr, err := LoadTrajectory(n)
		if err != nil {
			t.Fatalf("%s: %v", n, err)
		}
		// The knob without a default; the others take theirs.
		tr.Vars = map[string]string{"READ_FILE": "/testbed/setup.py"}
		r, err := tr.Render(in)
		if err != nil {
			t.Fatalf("%s render: %v", n, err)
		}
		if len(r.Steps) != len(tr.Steps) {
			t.Fatalf("%s: rendered %d steps, want %d", n, len(r.Steps), len(tr.Steps))
		}
		for _, s := range r.Steps {
			if s.Write != nil && (s.Write.Content == "" || s.Write.File != "") {
				t.Fatalf("%s step %s: write.file not resolved into content", n, s.Name)
			}
		}
		if len(r.Setup) != len(tr.Setup) || len(r.Reset) != len(tr.Reset) {
			t.Fatalf("%s: setup/reset not rendered", n)
		}
	}
	def, err := LoadTrajectory("")
	if err != nil || def.Name != DefaultTrajectory {
		t.Fatalf("default: %v %v", def, err)
	}
	if !def.HasReward() {
		t.Fatal("default trajectory has no reward step")
	}
}

func TestRenderSubstitutesInstanceFields(t *testing.T) {
	tr, err := ParseTrajectory([]byte(`
name: t
steps:
  - name: w
    write: {path: /tmp/p, content: "{{.Patch}}", mode: "0755"}
  - name: r
    run: "echo {{.InstanceID}}"
    think: 250ms
    timeout: 1m
    reward: true
`))
	if err != nil {
		t.Fatal(err)
	}
	r, err := tr.Render(Instance{InstanceID: "id-1", Patch: "line1\nline2"})
	if err != nil {
		t.Fatal(err)
	}
	if r.Steps[0].Write.Content != "line1\nline2" || r.Steps[1].Run != "echo id-1" {
		t.Fatalf("render: %+v", r.Steps)
	}
	if tr.Steps[1].Run != "echo {{.InstanceID}}" {
		t.Fatal("Render must not modify the original")
	}
	if time.Duration(r.Steps[1].Think) != 250*time.Millisecond || time.Duration(r.Steps[1].Timeout) != time.Minute {
		t.Fatalf("durations: %+v", r.Steps[1])
	}
	if m, _ := r.Steps[0].Write.FileMode(); m != 0o755 {
		t.Fatalf("mode: %v", m)
	}
}

func TestRenderUnknownFieldFails(t *testing.T) {
	tr, err := ParseTrajectory([]byte("name: t\nsteps:\n  - name: r\n    run: \"{{.Nope}}\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.Render(Instance{}); err == nil {
		t.Fatal("unknown field must fail at render")
	}
}

func TestParseTrajectoryRejects(t *testing.T) {
	cases := map[string]string{
		"no name":       "steps:\n  - name: a\n    run: true\n",
		"no steps":      "name: t\n",
		"run and write": "name: t\nsteps:\n  - name: a\n    run: x\n    write: {path: /p}\n",
		"neither":       "name: t\nsteps:\n  - name: a\n",
		"two rewards":   "name: t\nsteps:\n  - {name: a, run: x, reward: true}\n  - {name: b, run: y, reward: true}\n",
		"reward reset":  "name: t\nreset:\n  - {name: a, run: x, reward: true}\nsteps:\n  - {name: b, run: y}\n",
		"reward setup":  "name: t\nsetup:\n  - {name: a, run: x, reward: true}\nsteps:\n  - {name: b, run: y}\n",
		"write reward":  "name: t\nsteps:\n  - name: a\n    write: {path: /p}\n    reward: true\n",
		"bad mode":      "name: t\nsteps:\n  - name: a\n    write: {path: /p, mode: \"zz\"}\n",
		"bad think":     "name: t\nsteps:\n  - name: a\n    run: x\n    think: soon\n",
		"null think":    "name: t\nsteps:\n  - name: a\n    run: x\n    think: null\n",
		"blank think":   "name: t\nsteps:\n  - name: a\n    run: x\n    think:\n",
		"neg think":     "name: t\nsteps:\n  - name: a\n    run: x\n    think: -1s\n",
		"neg timeout":   "name: t\nsteps:\n  - name: a\n    run: x\n    timeout: -1m\n",
		"unknown field": "name: t\nsteps:\n  - name: a\n    run: x\n    bogus: 1\n",
	}
	for name, in := range cases {
		if _, err := ParseTrajectory([]byte(in)); err == nil {
			t.Errorf("%s: expected an error", name)
		} else if strings.Contains(err.Error(), "panic") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestWriteFileResolvesNextToTrajectory(t *testing.T) {
	dir := t.TempDir()
	// The asset contains template syntax on purpose: file contents are not
	// rendered.
	if err := os.WriteFile(filepath.Join(dir, "asset.py"), []byte("print('{{not a template}}')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	yamlPath := filepath.Join(dir, "t.yaml")
	if err := os.WriteFile(yamlPath, []byte("name: t\nsteps:\n  - name: w\n    write: {path: /tmp/a.py, file: asset.py}\n  - name: r\n    run: \"true\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tr, err := LoadTrajectory(yamlPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := tr.Steps[0].Write.Content; got != "print('{{not a template}}')\n" {
		t.Fatalf("content %q", got)
	}
	r, err := tr.Render(Instance{InstanceID: "x"})
	if err != nil {
		t.Fatalf("rendering a trajectory with a file asset: %v", err)
	}
	if r.Steps[0].Write.Content != tr.Steps[0].Write.Content {
		t.Fatal("file asset contents must not be rendered")
	}
	for _, bad := range []string{"missing.py", "../asset.py", "sub/asset.py"} {
		if err := os.WriteFile(yamlPath, []byte("name: t\nsteps:\n  - name: w\n    write: {path: /tmp/a, file: "+bad+"}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadTrajectory(yamlPath); err == nil {
			t.Errorf("write.file %q must fail", bad)
		}
	}
	if _, err := ParseTrajectory([]byte("name: t\nsteps:\n  - name: w\n    write: {path: /p, file: a, content: b}\n")); err == nil {
		t.Error("file and content together must fail")
	}
}

func TestJSONTemplateFunc(t *testing.T) {
	tr, err := ParseTrajectory([]byte("name: t\nsteps:\n  - name: w\n    write: {path: /tmp/i.json, content: \"{{json .}}\"}\n"))
	if err != nil {
		t.Fatal(err)
	}
	in := Instance{InstanceID: "x", Image: "reg/img@" + goodDigest, FailToPass: []string{"a::b[1]"}, LogParser: "parse_log_pytest"}
	r, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	var back Instance
	if err := json.Unmarshal([]byte(r.Steps[0].Write.Content), &back); err != nil {
		t.Fatalf("not JSON: %v: %s", err, r.Steps[0].Write.Content)
	}
	if back.InstanceID != "x" || back.LogParser != "parse_log_pytest" || len(back.FailToPass) != 1 {
		t.Fatalf("round trip: %+v", back)
	}
}

func TestGrades(t *testing.T) {
	def, err := LoadTrajectory("")
	if err != nil {
		t.Fatal(err)
	}
	if !def.Grades() {
		t.Fatal("the default trajectory grades")
	}
	for _, n := range []string{"workload-file-read-one", "workload-file-read", "workload-compile", "workload-read-all", "workload-rl-think", "workload-rl-coding"} {
		tr, err := LoadTrajectory(n)
		if err != nil {
			t.Fatalf("%s: %v", n, err)
		}
		if tr.Grades() {
			t.Fatalf("%s must not need grading material", n)
		}
		if tr.Steps[0].Name != "probe" || tr.Steps[0].Run != "true" {
			t.Fatalf("%s must start with the probe step so ttfi is the cold start alone", n)
		}
		if !tr.HasReward() {
			t.Fatalf("%s needs a reward step so a failed workload is visible", n)
		}
	}
	plain, err := ParseTrajectory([]byte("name: t\nsteps:\n  - {name: w, write: {path: /tmp/p, content: \"{{.Patch}}\"}}\n  - {name: r, run: \"true\"}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if plain.Grades() {
		t.Fatal("a trajectory that uses only the patch does not grade")
	}
}

type customTemplateAdapter struct {
	kind string
	err  error
}

func (a customTemplateAdapter) Kind() string                  { return a.kind }
func (a customTemplateAdapter) Validate(Instance) error       { return nil }
func (a customTemplateAdapter) RequireGrading(Instance) error { return nil }
func (a customTemplateAdapter) TemplateData(in Instance) (any, error) {
	if a.err != nil {
		return nil, a.err
	}
	var m map[string]any
	if err := json.Unmarshal(in.Material, &m); err != nil {
		return nil, err
	}
	m["InstanceID"] = in.InstanceID
	return m, nil
}
func (a customTemplateAdapter) Grades(*Trajectory) bool { return false }
func (a customTemplateAdapter) Grader() Grader          { return nil }

func TestRenderCustomAdapterTemplateData(t *testing.T) {
	RegisterAdapter(customTemplateAdapter{kind: "custom-tmpl"})
	t.Cleanup(func() { unregisterAdapter("custom-tmpl") })

	tr, err := ParseTrajectory([]byte(`
name: custom
steps:
  - name: w
    write: {path: /tmp/custom.txt, content: "{{.InstanceID}}:{{.Prompt}}"}
  - name: r
    run: "echo {{.Prompt}}"
`))
	if err != nil {
		t.Fatal(err)
	}
	in := Instance{
		InstanceID: "task-1",
		Image:      "reg/img@" + goodDigest,
		Kind:       "custom-tmpl",
		Material:   json.RawMessage(`{"Prompt":"solve-me"}`),
	}
	rendered, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if rendered.Steps[0].Write.Content != "task-1:solve-me" || rendered.Steps[1].Run != "echo solve-me" {
		t.Fatalf("rendered custom template data = %+v", rendered.Steps)
	}

	RegisterAdapter(customTemplateAdapter{kind: "custom-tmpl-err", err: os.ErrInvalid})
	t.Cleanup(func() { unregisterAdapter("custom-tmpl-err") })
	if _, err := tr.Render(Instance{InstanceID: "task-2", Kind: "custom-tmpl-err"}); err == nil {
		t.Fatal("TemplateData error must fail Render")
	}

	if _, err := tr.Render(Instance{InstanceID: "task-3", Kind: "unregistered-kind"}); err == nil || !strings.Contains(err.Error(), `swebench: unknown dataset kind "unregistered-kind"`) {
		t.Fatalf("Render with unknown kind = %v, want unknown dataset kind error", err)
	}
}

type alwaysGradesAdapter struct{}

func (alwaysGradesAdapter) Kind() string            { return "always-grades" }
func (alwaysGradesAdapter) Validate(Instance) error { return nil }
func (alwaysGradesAdapter) RequireGrading(in Instance) error {
	if len(in.Material) == 0 {
		return os.ErrInvalid
	}
	return nil
}
func (alwaysGradesAdapter) TemplateData(in Instance) (any, error) { return in, nil }
func (alwaysGradesAdapter) Grades(*Trajectory) bool {
	// Exercise a recursive AdapterFor lookup inside Grades while a concurrent
	// writer might contend on adaptersMu.
	_ = AdapterFor(DefaultKind)
	return true
}
func (alwaysGradesAdapter) Grader() Grader { return nil }

func TestGradesPerInstanceKindAndLockSafety(t *testing.T) {
	RegisterAdapter(alwaysGradesAdapter{})
	t.Cleanup(func() { unregisterAdapter("always-grades") })

	workload, err := LoadTrajectory("workload-file-read")
	if err != nil {
		t.Fatal(err)
	}
	// An unrelated registered adapter that always returns true from Grades must
	// not cause default SWE-bench trajectories or instances to require grading.
	if workload.Grades() || workload.Grades(DefaultKind) {
		t.Fatal("workload-file-read must not grade for DefaultKind even when always-grades is registered")
	}
	if !workload.Grades("always-grades") {
		t.Fatal("workload-file-read must report Grades=true when queried for always-grades")
	}

	sweImageOnly := []Instance{{InstanceID: "swe-1", Image: "reg/img@" + goodDigest}}
	if err := RequireGrading(sweImageOnly, workload); err != nil {
		t.Fatalf("SWE-bench image-only instance with non-grading trajectory: got %v, want nil", err)
	}
	customMissing := []Instance{{InstanceID: "cust-1", Image: "reg/img@" + goodDigest, Kind: "always-grades"}}
	if err := RequireGrading(customMissing, workload); err == nil {
		t.Fatal("always-grades instance without grading material must fail RequireGrading")
	}
}

func TestVarTemplateFunc(t *testing.T) {
	tr, err := ParseTrajectory([]byte(`
name: vars
steps:
  - {name: a, run: "cat {{var \"READ_FILE\" \"/default.py\"}} && echo {{var \"COUNT\" \"200\"}}", reward: true}
`))
	if err != nil {
		t.Fatal(err)
	}
	in := Instance{InstanceID: "x", Image: "reg/img@" + goodDigest}
	got, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if got.Steps[0].Run != "cat '/default.py' && echo '200'" {
		t.Fatalf("defaults: %q", got.Steps[0].Run)
	}
	used, err := tr.VarsUsed(in)
	if err != nil || used["READ_FILE"] != "/default.py" || used["COUNT"] != "200" || len(used) != 2 {
		t.Fatalf("VarsUsed = %v, %v", used, err)
	}
	// A value is one shell word whatever it holds: a quote cannot end it.
	tr.Vars = map[string]string{"READ_FILE": "/testbed/it's.py; rm -rf /"}
	got, err = tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if got.Steps[0].Run != `cat '/testbed/it'\''s.py; rm -rf /' && echo '200'` {
		t.Fatalf("set value: %q", got.Steps[0].Run)
	}
	if used, err := tr.VarsUsed(in); err != nil || used["READ_FILE"] != "/testbed/it's.py; rm -rf /" {
		t.Fatalf("VarsUsed after -set = %v, %v: want the set value, unquoted", used, err)
	}
	twoDefaults, err := ParseTrajectory([]byte(`
name: twodefaults
steps:
  - {name: a, run: "echo {{var \"X\" \"1\" \"2\"}}", reward: true}
`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := twoDefaults.Render(in); err == nil || !strings.Contains(err.Error(), "one default at most") {
		t.Fatalf("two defaults must fail to render: %v", err)
	}
	noDefault, err := ParseTrajectory([]byte(`
name: nodefault
steps:
  - {name: a, run: "cat {{var \"MUST\"}}", reward: true}
`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := noDefault.Render(in); err == nil || !strings.Contains(err.Error(), "MUST") {
		t.Fatalf("a variable without a value or a default must fail to render: %v", err)
	}
	noDefault.Vars = map[string]string{"MUST": "/x"}
	got, err = noDefault.Render(in)
	if err != nil || got.Steps[0].Run != "cat '/x'" {
		t.Fatalf("set without default: %v, %v", got, err)
	}
}

// TrajectoryAssets names the files a trajectory's write steps need next to
// it, and refuses a name with a directory, as LoadTrajectory does.
func TestTrajectoryAssets(t *testing.T) {
	names, err := TrajectoryAssets("trajectories/swebench-gold.yaml")
	if err != nil || strings.Join(names, ",") != "swebench-grade.py" {
		t.Fatalf("gold assets = %v, %v", names, err)
	}
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	two := write("two.yaml", `
name: two
steps:
  - {name: a, write: {path: /tmp/a, file: b.txt}}
  - name: b
    write:
      path: /tmp/b
      file: a.txt
  - {name: c, write: {path: /tmp/c, file: a.txt}}
  - {name: d, run: "echo file: not-an-asset", reward: true}
`)
	if names, err := TrajectoryAssets(two); err != nil || strings.Join(names, ",") != "a.txt,b.txt" {
		t.Fatalf("assets = %v, %v; want a.txt,b.txt once each, flow style included, run text ignored", names, err)
	}
	sub := write("sub.yaml", `
name: sub
steps:
  - {name: a, write: {path: /tmp/a, file: sub/x.txt}}
  - {name: b, run: "true", reward: true}
`)
	if _, err := TrajectoryAssets(sub); err == nil || !strings.Contains(err.Error(), "plain file name") {
		t.Fatalf("a directory in write.file must be refused: %v", err)
	}
}

// SL-11 (docs/plans/swebench-loader/acceptance-criteria.md): workload-file-read
// defaults READ_GLOB to *.py and overrides the find -name pattern via -set.
func TestSL11WorkloadFileReadGlob(t *testing.T) {
	tr, err := LoadTrajectory("workload-file-read")
	if err != nil {
		t.Fatal(err)
	}
	in := Instance{InstanceID: "x", Image: "reg/img@" + goodDigest}
	def, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(def.Steps[1].Run, "-name '*.py'") {
		t.Fatalf("default render = %q, want -name '*.py'", def.Steps[1].Run)
	}
	used, err := tr.VarsUsed(in)
	if err != nil || used["READ_GLOB"] != "*.py" {
		t.Fatalf("VarsUsed = %v, %v, want READ_GLOB=*.py", used, err)
	}

	tr.Vars = map[string]string{"READ_ROOT": "/testbed", "READ_GLOB": "*", "READ_FILES": "50"}
	poly, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(poly.Steps[1].Run, "find '/testbed' -xdev -type f -name '*'") {
		t.Fatalf("polyglot render = %q", poly.Steps[1].Run)
	}
}

// SL-12 (docs/plans/swebench-loader/acceptance-criteria.md): Step.Think
// evaluates {{var ...}} duration expressions during Render, records VarsUsed
// and RenderedStep.ThinkMS, rejects bad or negative durations, and powers
// built-in workload-rl-think.
func TestSL12StepThinkTemplateAndWorkloadRLThink(t *testing.T) {
	tr, err := LoadTrajectory("workload-rl-think")
	if err != nil {
		t.Fatal(err)
	}
	in := Instance{InstanceID: "x", Image: "reg/img@" + goodDigest}
	def, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if time.Duration(def.Steps[1].Think) != 10*time.Second {
		t.Fatalf("default think = %s, want 10s", time.Duration(def.Steps[1].Think))
	}
	used, err := tr.VarsUsed(in)
	if err != nil || used["THINK"] != "10s" {
		t.Fatalf("VarsUsed = %v, %v, want THINK=10s", used, err)
	}

	tr.Vars = map[string]string{"THINK": "25s"}
	custom, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if time.Duration(custom.Steps[1].Think) != 25*time.Second {
		t.Fatalf("custom think = %s, want 25s", time.Duration(custom.Steps[1].Think))
	}
	plan, err := BuildRenderedPlan("ds.jsonl", "ds.jsonl", "", "", []Instance{in}, []*Trajectory{tr}, 1, 1, map[string]string{"THINK": "25s"})
	if err != nil {
		t.Fatal(err)
	}
	if got := plan.Instances[0].Steps[1].ThinkMS; got != 25000 {
		t.Fatalf("RenderedStep.ThinkMS = %v, want 25000", got)
	}

	for _, bad := range []string{"soon", "-5s"} {
		tr.Vars = map[string]string{"THINK": bad}
		if _, err := tr.Render(in); err == nil {
			t.Errorf("THINK=%q: expected Render error, got nil", bad)
		}
	}
}

// SL-18 (docs/plans/swebench-loader/acceptance-criteria.md): a run step's
// phase parses, survives Render and reaches the rendered plan; "grade" is the
// only value, and a write step cannot carry one. swebench-gold tags run_tests,
// not the log parser that decides the reward, and command-default and
// r2e-gold tag their reward step.
func TestSL18StepPhaseParsesValidatesAndRenders(t *testing.T) {
	tr, err := ParseTrajectory([]byte(`
name: t
steps:
  - {name: tests, run: "echo {{.InstanceID}}", phase: grade}
  - {name: parse, run: "true", reward: true}
`))
	if err != nil {
		t.Fatal(err)
	}
	in := Instance{InstanceID: "x", Image: "reg/img@" + goodDigest}
	plan, err := BuildRenderedPlan("ds.jsonl", "ds.jsonl", "", "", []Instance{in}, []*Trajectory{tr}, 1, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	steps := plan.Instances[0].Steps
	if steps[0].Phase != "grade" || steps[1].Phase != "" {
		t.Fatalf("rendered phases = %q, %q, want grade and none", steps[0].Phase, steps[1].Phase)
	}
	b, err := json.Marshal(steps)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(b); !strings.Contains(got, `"phase":"grade"`) || strings.Count(got, `"phase"`) != 1 {
		t.Fatalf("plan JSON = %s, want one phase key on the tests step", got)
	}

	for name, bad := range map[string]string{
		"unknown phase": "name: t\nsteps:\n  - {name: a, run: x, phase: setup}\n",
		"write phase":   "name: t\nsteps:\n  - name: a\n    write: {path: /p}\n    phase: grade\n  - {name: b, run: z}\n",
	} {
		if _, err := ParseTrajectory([]byte(bad)); err == nil || !strings.Contains(err.Error(), "phase") {
			t.Errorf("%s: err = %v, want a phase error", name, err)
		}
	}

	phases := func(name string) map[string]string {
		t.Helper()
		tr, err := LoadTrajectory(name)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]string{}
		for _, s := range tr.Steps {
			if s.Phase != "" {
				got[s.Name] = s.Phase
			}
		}
		return got
	}
	if got := phases("swebench-gold"); len(got) != 1 || got["run_tests"] != "grade" {
		t.Errorf("swebench-gold phases = %v, want only run_tests: grade", got)
	}
	if got := phases(CommandTrajectoryName); len(got) != 1 || got["grade"] != "grade" {
		t.Errorf("command-default phases = %v, want only grade: grade", got)
	}
	if got := phases(filepath.Join("..", "..", "..", "benchmarking", "swebench", "r2e-gold.yaml")); len(got) != 1 || got["grade"] != "grade" {
		t.Errorf("r2e-gold phases = %v, want only grade: grade", got)
	}
}

func TestWorkloadRLCodingRenderAndVars(t *testing.T) {
	tr, err := LoadTrajectory("workload-rl-coding")
	if err != nil {
		t.Fatal(err)
	}
	in := Instance{InstanceID: "x", Image: "reg/img@" + goodDigest}
	def, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if time.Duration(def.Steps[1].Think) != 3*time.Second {
		t.Fatalf("default think = %s, want 3s", time.Duration(def.Steps[1].Think))
	}
	used, err := tr.VarsUsed(in)
	if err != nil {
		t.Fatalf("VarsUsed: %v", err)
	}
	wantDefaults := map[string]string{
		"THINK":      "3s",
		"DIRTY_MB":   "0",
		"DIRTY_FILE": "/tmp/.rl-coding-dirty.bin",
		"READ_ROOT":  ".",
		"READ_FILES": "15",
		"CPU_ITERS":  "1150000",
	}
	for k, want := range wantDefaults {
		if used[k] != want {
			t.Errorf("VarsUsed[%q] = %q, want %q", k, used[k], want)
		}
	}

	tr.Vars = map[string]string{
		"THINK":      "5s",
		"DIRTY_MB":   "24",
		"READ_ROOT":  "/testbed",
		"READ_FILES": "20",
		"CPU_ITERS":  "500000",
	}
	custom, err := tr.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if time.Duration(custom.Steps[1].Think) != 5*time.Second {
		t.Fatalf("custom think = %s, want 5s", time.Duration(custom.Steps[1].Think))
	}
	for _, wantSub := range []string{"dirty_mb='24'", "cpu_iters='500000'", "read_files='20'", "dirty_file='/tmp/.rl-coding-dirty.bin'", "find '/testbed'", `head -n "$read_files"`, "tr '\\n' '\\0' | xargs -0 -r cat --"} {
		if !strings.Contains(custom.Steps[1].Run, wantSub) {
			t.Errorf("custom render missing %q in:\n%s", wantSub, custom.Steps[1].Run)
		}
	}
}

func TestWorkloadRLCodingShellExecution(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not available")
	}
	// DIRTY_FILE points every subtest at a file of its own, so the test never
	// touches the default /tmp/.rl-coding-dirty.bin that other runs on this
	// host share.
	dirtyFile := filepath.Join(t.TempDir(), "rl-coding-dirty.bin")
	dirtyTmp := dirtyFile + ".tmp"
	cleanupDirty := func() {
		_ = os.Remove(dirtyFile)
		_ = os.Remove(dirtyTmp)
	}

	// The only file under readRoot has a space in its name, so a read count
	// of len(readContent) proves the file list reached cat NUL-separated.
	const readContent = "hello world\n"
	wantRead := fmt.Sprintf("ok read_bytes=%d", len(readContent))
	readRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(readRoot, "file with spaces.txt"), []byte(readContent), 0o644); err != nil {
		t.Fatal(err)
	}

	renderCmd := func(t *testing.T, vars map[string]string) string {
		t.Helper()
		tr, err := LoadTrajectory("workload-rl-coding")
		if err != nil {
			t.Fatal(err)
		}
		tr.Vars = map[string]string{"DIRTY_FILE": dirtyFile}
		for k, v := range vars {
			tr.Vars[k] = v
		}
		out, err := tr.Render(Instance{InstanceID: "x", Image: "reg/img@" + goodDigest})
		if err != nil {
			t.Fatal(err)
		}
		return out.Steps[1].Run
	}

	t.Run("rejects non-integer DIRTY_MB, CPU_ITERS and READ_FILES", func(t *testing.T) {
		for _, tc := range []struct {
			vars    map[string]string
			wantErr string
		}{
			{map[string]string{"DIRTY_MB": "abc", "CPU_ITERS": "0", "READ_ROOT": readRoot}, "invalid DIRTY_MB"},
			{map[string]string{"DIRTY_MB": "-1", "CPU_ITERS": "0", "READ_ROOT": readRoot}, "invalid DIRTY_MB"},
			{map[string]string{"DIRTY_MB": "0", "CPU_ITERS": "abc", "READ_ROOT": readRoot}, "invalid CPU_ITERS"},
			{map[string]string{"DIRTY_MB": "0", "CPU_ITERS": "0", "READ_FILES": "abc", "READ_ROOT": readRoot}, "invalid READ_FILES"},
			{map[string]string{"DIRTY_MB": "0", "CPU_ITERS": "0", "READ_FILES": "", "READ_ROOT": readRoot}, "invalid READ_FILES"},
		} {
			cmd := exec.Command("sh", "-c", renderCmd(t, tc.vars))
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Errorf("vars=%v: expected non-zero exit, got success (%q)", tc.vars, string(out))
			}
			if !strings.Contains(string(out), tc.wantErr) {
				t.Errorf("vars=%v: output = %q, want it to contain %q", tc.vars, string(out), tc.wantErr)
			}
		}
	})

	t.Run("fails step and leaves no partial file when dd fails", func(t *testing.T) {
		cleanupDirty()
		fakeBin := t.TempDir()
		fakeDD := filepath.Join(fakeBin, "dd")
		// Simulate dd writing a partial file and exiting 1 (e.g. ENOSPC).
		script := "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in of=*) printf partial > \"${a#of=}\" ;; esac; done\nexit 1\n"
		if err := os.WriteFile(fakeDD, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "-c", renderCmd(t, map[string]string{
			"DIRTY_MB":  "1",
			"CPU_ITERS": "0",
			"READ_ROOT": readRoot,
		}))
		cmd.Env = append(os.Environ(), "PATH="+fakeBin+":"+os.Getenv("PATH"))
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected failure when dd exits 1, got success (%q)", string(out))
		}
		if _, err := os.Stat(dirtyFile); !os.IsNotExist(err) {
			t.Errorf("expected %s not to exist after dd failure", dirtyFile)
		}
		if _, err := os.Stat(dirtyTmp); !os.IsNotExist(err) {
			t.Errorf("expected %s to be cleaned up after dd failure", dirtyTmp)
		}
	})

	t.Run("writes dirty file atomically and reads a file with spaces in its name", func(t *testing.T) {
		cleanupDirty()
		cmd := exec.Command("sh", "-c", renderCmd(t, map[string]string{
			"DIRTY_MB":  "1",
			"CPU_ITERS": "10",
			"READ_ROOT": readRoot,
		}))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("expected success, got %v: %s", err, string(out))
		}
		if got := strings.TrimSpace(string(out)); got != wantRead {
			t.Errorf("output = %q, want %q", got, wantRead)
		}
		info, err := os.Stat(dirtyFile)
		if err != nil {
			t.Fatalf("expected %s to exist: %v", dirtyFile, err)
		}
		if info.Size() != 1048576 {
			t.Errorf("dirty file size = %d, want 1048576", info.Size())
		}
		if _, err := os.Stat(dirtyTmp); !os.IsNotExist(err) {
			t.Errorf("expected %s to be moved away", dirtyTmp)
		}
	})

	t.Run("fallback without awk respects CPU_ITERS", func(t *testing.T) {
		cleanupDirty()
		noAwkBin := t.TempDir()
		for _, tool := range []string{"find", "head", "tr", "xargs", "cat", "wc"} {
			p, err := exec.LookPath(tool)
			if err != nil {
				t.Skipf("tool %s not available: %v", tool, err)
			}
			if err := os.Symlink(p, filepath.Join(noAwkBin, tool)); err != nil {
				t.Fatal(err)
			}
		}
		cmd := exec.Command("sh", "-c", renderCmd(t, map[string]string{
			"DIRTY_MB":  "0",
			"CPU_ITERS": "0",
			"READ_ROOT": readRoot,
		}))
		cmd.Env = []string{"PATH=" + noAwkBin}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("fallback without awk (CPU_ITERS=0) failed: %v: %s", err, string(out))
		}
		if got := strings.TrimSpace(string(out)); got != wantRead {
			t.Errorf("output = %q, want %q", got, wantRead)
		}
	})

	t.Run("reports zero bytes and still succeeds when READ_ROOT has no file", func(t *testing.T) {
		cleanupDirty()
		cmd := exec.Command("sh", "-c", renderCmd(t, map[string]string{
			"DIRTY_MB":  "0",
			"CPU_ITERS": "0",
			"READ_ROOT": t.TempDir(),
		}))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("expected success, got %v: %s", err, string(out))
		}
		if got := strings.TrimSpace(string(out)); got != "ok read_bytes=0" {
			t.Errorf("output = %q, want %q", got, "ok read_bytes=0")
		}
	})
}

// TestSL24ReadStepValidationAndRender checks SL-24: read.path is required,
// read steps are mutually exclusive with run/write and reject
// reward/expect_exit/phase, read.path is rendered via text/template, and
// HasReadSteps detects read steps in Setup, Reset, and Steps.
func TestSL24ReadStepValidationAndRender(t *testing.T) {
	if _, err := ParseTrajectory([]byte("name: bad-empty\nsteps:\n  - name: r\n    read: {}\n")); err == nil || !strings.Contains(err.Error(), "read.path is required") {
		t.Fatalf("empty read.path err = %v, want read.path is required", err)
	}
	if _, err := ParseTrajectory([]byte("name: bad-run-and-read\nsteps:\n  - name: r\n    run: \"true\"\n    read: {path: /tmp/a}\n")); err == nil || !strings.Contains(err.Error(), "exclusive") {
		t.Fatalf("run+read err = %v, want exclusive error", err)
	}
	if _, err := ParseTrajectory([]byte("name: bad-write-and-read\nsteps:\n  - name: r\n    write: {path: /tmp/a, content: x}\n    read: {path: /tmp/a}\n")); err == nil || !strings.Contains(err.Error(), "exclusive") {
		t.Fatalf("write+read err = %v, want exclusive error", err)
	}
	if _, err := ParseTrajectory([]byte("name: bad-reward\nsteps:\n  - name: r\n    read: {path: /tmp/a}\n    reward: true\n")); err == nil || !strings.Contains(err.Error(), "run steps only") {
		t.Fatalf("read with reward err = %v, want run steps only", err)
	}
	if _, err := ParseTrajectory([]byte("name: bad-expect-exit\nsteps:\n  - name: r\n    read: {path: /tmp/a}\n    expect_exit: 0\n")); err == nil || !strings.Contains(err.Error(), "run steps only") {
		t.Fatalf("read with expect_exit err = %v, want run steps only", err)
	}
	if _, err := ParseTrajectory([]byte("name: bad-phase\nsteps:\n  - name: r\n    read: {path: /tmp/a}\n    phase: grade\n")); err == nil || !strings.Contains(err.Error(), "run steps only") {
		t.Fatalf("read with phase err = %v, want run steps only", err)
	}
	tr, err := ParseTrajectory([]byte("name: ok-read\nsteps:\n  - name: r\n    read: {path: \"/tmp/{{.InstanceID}}.txt\"}\n  - name: run\n    run: \"true\"\n    reward: true\n"))
	if err != nil {
		t.Fatalf("ParseTrajectory(ok-read): %v", err)
	}
	if !tr.HasReadSteps() {
		t.Fatal("HasReadSteps() in Steps = false, want true")
	}
	setupRead := &Trajectory{
		Name:  "setup-read",
		Setup: []Step{{Name: "sr", Read: &ReadSpec{Path: "/tmp/s"}}},
		Steps: []Step{{Name: "run", Run: "true"}},
	}
	if !setupRead.HasReadSteps() {
		t.Fatal("HasReadSteps() in Setup = false, want true")
	}
	resetRead := &Trajectory{
		Name:  "reset-read",
		Reset: []Step{{Name: "rr", Read: &ReadSpec{Path: "/tmp/r"}}},
		Steps: []Step{{Name: "run", Run: "true"}},
	}
	if !resetRead.HasReadSteps() {
		t.Fatal("HasReadSteps() in Reset = false, want true")
	}
	noRead := &Trajectory{
		Name:  "no-read",
		Steps: []Step{{Name: "run", Run: "true"}},
	}
	if noRead.HasReadSteps() {
		t.Fatal("HasReadSteps() without read steps = true, want false")
	}
	var nilTraj *Trajectory
	if nilTraj.HasReadSteps() {
		t.Fatal("nil.HasReadSteps() = true, want false")
	}
	rendered, err := tr.Render(Instance{InstanceID: "inst-42", Image: "reg/img@" + goodDigest})
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	if rendered.Steps[0].Read == nil || rendered.Steps[0].Read.Path != "/tmp/inst-42.txt" {
		t.Fatalf("rendered read path = %+v, want /tmp/inst-42.txt", rendered.Steps[0].Read)
	}
}

type nonFileReaderSandbox struct{}

func (nonFileReaderSandbox) Run(context.Context, string, time.Duration) (Result, error) {
	return Result{}, nil
}
func (nonFileReaderSandbox) WriteFile(context.Context, string, []byte, fs.FileMode) error {
	return nil
}
func (nonFileReaderSandbox) Suspend(context.Context) error { return nil }
func (nonFileReaderSandbox) Delete(context.Context) error  { return nil }

type claimingReadNoReaderBackend struct{}

func (claimingReadNoReaderBackend) SupportsReadFile() bool { return true }
func (claimingReadNoReaderBackend) Create(context.Context, string, string) (Sandbox, error) {
	return nonFileReaderSandbox{}, nil
}
func (claimingReadNoReaderBackend) Delete(context.Context, string) error { return nil }

type flakyReadSandbox struct {
	nonFileReaderSandbox
	firstErr error
	reads    atomic.Int32
}

func (s *flakyReadSandbox) ReadFile(_ context.Context, _ string) ([]byte, error) {
	if s.reads.Add(1) == 1 && s.firstErr != nil {
		return nil, s.firstErr
	}
	return []byte("ok"), nil
}

type flakyReadBackend struct {
	sb *flakyReadSandbox
}

func (flakyReadBackend) SupportsReadFile() bool { return true }
func (b flakyReadBackend) Create(context.Context, string, string) (Sandbox, error) {
	return b.sb, nil
}
func (flakyReadBackend) Delete(context.Context, string) error { return nil }

// TestSL25SubstrateBackendsSupportReadFile checks SL-25: EnvBackend and
// DirectSubstrateBackend advertise SupportsReadFile() == true, their sandboxes
// implement FileReader, Config.validate accepts them for read trajectories,
// first-step read retries transient errors (e.g. codes.Unavailable) without
// retrying non-transient errors, and a sandbox missing FileReader fails the
// read step.
func TestSL25SubstrateBackendsSupportReadFile(t *testing.T) {
	var _ ReadFileCapability = (*EnvBackend)(nil)
	var _ ReadFileCapability = (*DirectSubstrateBackend)(nil)
	var _ ReadFileCapability = (*AgentSandboxBackend)(nil)
	var _ FileReader = (*envSandbox)(nil)
	var _ FileReader = (*directSubstrateSandbox)(nil)

	if !((*EnvBackend)(nil)).SupportsReadFile() {
		t.Fatal("(*EnvBackend).SupportsReadFile() = false, want true")
	}
	if !((*DirectSubstrateBackend)(nil)).SupportsReadFile() {
		t.Fatal("(*DirectSubstrateBackend).SupportsReadFile() = false, want true")
	}
	if ((*AgentSandboxBackend)(nil)).SupportsReadFile() {
		t.Fatal("(*AgentSandboxBackend).SupportsReadFile() = true, want false")
	}

	readTraj := &Trajectory{
		Name:  "has-read",
		Steps: []Step{{Name: "r", Read: &ReadSpec{Path: "/tmp/a"}}, {Name: "run", Run: "true", Reward: true}},
	}
	for _, tc := range []struct {
		name string
		be   Backend
	}{
		{"EnvBackend", &EnvBackend{}},
		{"DirectSubstrateBackend", &DirectSubstrateBackend{}},
	} {
		cfg := Config{
			RunID:         "read-ok",
			Backend:       tc.be,
			Instances:     []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
			Trajectory:    readTraj,
			Mode:          ModeEval,
			TasksPerImage: 1,
			Width:         1,
		}
		if err := cfg.validate(); err != nil {
			t.Fatalf("Config.validate(%s) with read step = %v, want nil", tc.name, err)
		}
	}

	// If a backend passes validate() but hands back a Sandbox without FileReader,
	// replay fails the step with an explicit error naming read_file.
	var evBuf bytes.Buffer
	sum, err := Run(context.Background(), Config{
		RunID:         "no-reader-sb",
		Backend:       claimingReadNoReaderBackend{},
		Recorder:      NewRecorder(&evBuf),
		Instances:     []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
		Trajectory:    readTraj,
		Mode:          ModeEval,
		TasksPerImage: 1,
		Width:         1,
	})
	if err != nil {
		t.Fatalf("Run unexpected fatal err = %v", err)
	}
	if sum.Failed != 1 {
		t.Fatalf("sum.Failed = %d, want 1", sum.Failed)
	}
	if !strings.Contains(evBuf.String(), "does not support read_file") {
		t.Fatalf("expected non-FileReader error in events, got:\n%s", evBuf.String())
	}

	// First-step read retries transient errors (e.g. codes.Unavailable) and succeeds.
	transientSB := &flakyReadSandbox{firstErr: status.Error(codes.Unavailable, "worker waking")}
	var transientBuf bytes.Buffer
	sum, err = Run(context.Background(), Config{
		RunID:         "read-retry",
		Backend:       flakyReadBackend{sb: transientSB},
		Recorder:      NewRecorder(&transientBuf),
		Instances:     []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
		Trajectory:    readTraj,
		Mode:          ModeEval,
		TasksPerImage: 1,
		Width:         1,
		WakeBackoff:   time.Millisecond,
		WakeBudget:    time.Second,
	})
	if err != nil {
		t.Fatalf("Run(transient read) unexpected fatal err = %v", err)
	}
	if sum.Tasks != 1 || sum.Failed != 0 || sum.Rewarded != 1 {
		t.Fatalf("Run(transient read) tasks=%d failed=%d rewarded=%d, want 1/0/1; events:\n%s", sum.Tasks, sum.Failed, sum.Rewarded, transientBuf.String())
	}
	if got := transientSB.reads.Load(); got != 2 {
		t.Fatalf("transient read attempts = %d, want 2", got)
	}

	// Non-transient first-step read errors (e.g. codes.NotFound) are not retried.
	permSB := &flakyReadSandbox{firstErr: status.Error(codes.NotFound, "missing file")}
	var permBuf bytes.Buffer
	sum, err = Run(context.Background(), Config{
		RunID:         "read-notfound",
		Backend:       flakyReadBackend{sb: permSB},
		Recorder:      NewRecorder(&permBuf),
		Instances:     []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
		Trajectory:    readTraj,
		Mode:          ModeEval,
		TasksPerImage: 1,
		Width:         1,
		WakeBackoff:   time.Millisecond,
		WakeBudget:    time.Second,
	})
	if err != nil {
		t.Fatalf("Run(non-transient read) unexpected fatal err = %v", err)
	}
	if sum.Failed != 1 {
		t.Fatalf("Run(non-transient read) failed=%d, want 1", sum.Failed)
	}
	if got := permSB.reads.Load(); got != 1 {
		t.Fatalf("non-transient read attempts = %d, want 1", got)
	}
}

// TestSL26ValidateReadFileDriverAndBackend checks SL-26: agent-sandbox and
// Backends without ReadFileCapability are refused before any sandbox is created
// when any trajectory (Trajectory, Trajectories, or TrajectoriesByName) has a
// read step, while ValidateConfig with nil Backend (placeholder noBackend)
// accepts read trajectories.
func TestSL26ValidateReadFileDriverAndBackend(t *testing.T) {
	if err := ValidateReadFileDriver("agent-sandbox", "sdk", true); err == nil || !strings.Contains(err.Error(), "require -backend substrate") {
		t.Fatalf("ValidateReadFileDriver(agent-sandbox) = %v, want require -backend substrate error", err)
	}
	if err := ValidateReadFileDriver("substrate", "ate-env-api", true); err != nil {
		t.Fatalf("ValidateReadFileDriver(substrate/ate-env-api) = %v, want nil", err)
	}
	if err := ValidateReadFileDriver("substrate", "direct", true); err != nil {
		t.Fatalf("ValidateReadFileDriver(substrate/direct) = %v, want nil", err)
	}
	if err := ValidateReadFileDriver("agent-sandbox", "sdk", false); err != nil {
		t.Fatalf("ValidateReadFileDriver(agent-sandbox, hasRead=false) = %v, want nil", err)
	}

	readTraj := &Trajectory{
		Name:  "has-read",
		Steps: []Step{{Name: "r", Read: &ReadSpec{Path: "/tmp/a"}}, {Name: "run", Run: "true", Reward: true}},
	}
	noReadTraj := &Trajectory{
		Name:  "no-read",
		Steps: []Step{{Name: "run", Run: "true", Reward: true}},
	}

	// ValidateConfig with nil Backend uses placeholder noBackend and must NOT fail on read steps.
	dryCfg := Config{
		RunID:         "read-dry",
		Instances:     []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
		Trajectory:    readTraj,
		Mode:          ModeEval,
		TasksPerImage: 1,
		Width:         1,
	}
	if err := ValidateConfig(dryCfg); err != nil {
		t.Fatalf("ValidateConfig(nil Backend) with read step = %v, want nil", err)
	}

	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{
			name: "Trajectory",
			cfg: Config{
				RunID:         "read-check",
				Backend:       &AgentSandboxBackend{},
				Instances:     []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
				Trajectory:    readTraj,
				Mode:          ModeEval,
				TasksPerImage: 1,
				Width:         1,
			},
		},
		{
			name: "Trajectories",
			cfg: Config{
				RunID:         "read-check",
				Backend:       &AgentSandboxBackend{},
				Instances:     []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
				Trajectory:    noReadTraj,
				Trajectories:  []*Trajectory{noReadTraj, readTraj},
				Mode:          ModeEval,
				TasksPerImage: 1,
				Width:         1,
			},
		},
		{
			name: "TrajectoriesByName",
			cfg: Config{
				RunID:              "read-check",
				Backend:            &AgentSandboxBackend{},
				Instances:          []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
				Trajectory:         noReadTraj,
				TrajectoriesByName: map[string]*Trajectory{"task-read": readTraj},
				Mode:               ModeEval,
				TasksPerImage:      1,
				Width:              1,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.validate(); err == nil || !strings.Contains(err.Error(), "ReadFile") {
				t.Fatalf("Config.validate(%s) with AgentSandboxBackend and read step = %v, want ReadFile error", tc.name, err)
			}
		})
	}
}

// TestSL27RenderPlanRefusesReadAndPaceStartToStart checks SL-27 and SL-28:
// BuildRenderedPlan refuses trajectories with Step.Read or PaceStartToStart.
func TestSL27RenderPlanRefusesReadAndPaceStartToStart(t *testing.T) {
	inst := []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}}
	readTraj := &Trajectory{
		Name:  "has-read",
		Steps: []Step{{Name: "r", Read: &ReadSpec{Path: "/tmp/a"}}, {Name: "run", Run: "true", Reward: true}},
	}
	if _, err := BuildRenderedPlan("ds", "ds", "", "", inst, []*Trajectory{readTraj}, 1, 1, nil); err == nil || !strings.Contains(err.Error(), "read steps") {
		t.Fatalf("BuildRenderedPlan(read) err = %v, want read steps refusal", err)
	}
	paceTraj := &Trajectory{
		Name:             "has-pace",
		PaceStartToStart: true,
		Steps:            []Step{{Name: "run", Run: "true", Reward: true}},
	}
	if _, err := BuildRenderedPlan("ds", "ds", "", "", inst, []*Trajectory{paceTraj}, 1, 1, nil); err == nil || !strings.Contains(err.Error(), "pace_start_to_start") {
		t.Fatalf("BuildRenderedPlan(pace) err = %v, want pace_start_to_start refusal", err)
	}
}

type slowRunSandbox struct {
	nonFileReaderSandbox
	delay time.Duration
}

func (s slowRunSandbox) Run(context.Context, string, time.Duration) (Result, error) {
	time.Sleep(s.delay)
	return Result{}, nil
}

type slowRunBackend struct {
	delay time.Duration
}

func (b slowRunBackend) Create(context.Context, string, string) (Sandbox, error) {
	return slowRunSandbox{delay: b.delay}, nil
}
func (b slowRunBackend) Delete(context.Context, string) error { return nil }

// TestSL28PaceStartToStartZeroClamp checks SL-28: when a prior step takes
// longer than the next step's Think duration, PaceStartToStart clamps the
// sleep to 0 rather than sleeping or bursting.
func TestSL28PaceStartToStartZeroClamp(t *testing.T) {
	traj := &Trajectory{
		Name:             "slow-clamp",
		PaceStartToStart: true,
		Steps: []Step{
			{Name: "s1", Run: "true"},
			{Name: "s2", Run: "true", Think: Duration(20 * time.Millisecond), Reward: true},
		},
	}
	var evBuf bytes.Buffer
	sum, err := Run(context.Background(), Config{
		RunID:         "pace-clamp",
		Backend:       slowRunBackend{delay: 50 * time.Millisecond},
		Recorder:      NewRecorder(&evBuf),
		Instances:     []Instance{{InstanceID: "a", Image: "reg/a@" + goodDigest}},
		Trajectory:    traj,
		Mode:          ModeEval,
		TasksPerImage: 1,
		Width:         1,
	})
	if err != nil || sum.Failed != 0 {
		t.Fatalf("Run failed: err=%v sum=%+v", err, sum)
	}
	// Since prior step (50ms) > Think (20ms), waitDur clamps to 0 and llm_think_ms is not recorded.
	if strings.Contains(evBuf.String(), "llm_think_ms") {
		t.Fatalf("expected 0 think sleep (no llm_think_ms) when prior step > Think, got:\n%s", evBuf.String())
	}
}
